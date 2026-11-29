package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.cdc.TargetMigrationJournals.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** Offline rename for all subscriptions using a PostgreSQL receipt schema. */
public final class PostgresTargetObjectMigration {
    private static final String CURRENT = PostgresqlTargetProtocol.CURRENT_RECEIPT_PREFIX;
    private static final String LEGACY = PostgresqlTargetProtocol.LEGACY_RECEIPT_PREFIX;
    private static final Set<String> TABLES = PostgresqlTargetProtocol.RECEIPT_TABLES;

    private PostgresTargetObjectMigration() {}

    public record Result(String pipelineId, String target, String schema, String generation, long acknowledged,
                         String prefix, String checkpointSha256, int affectedSubscriptions) {}

    public record OwnershipResult(String schema, String table, long objectId, int affectedSubscriptions,
                                  String checkpointSha256) {}

    private record Relation(long oid, String name) {}

    static String name(String suffix) {
        return PostgresqlTargetProtocol.receiptName(suffix);
    }

    static boolean openGauss(Connection connection) throws SQLException {
        return GaussTargetProfile.isOpenGauss(GaussTargetProfile.serverVersion(connection));
    }

    static void requireCurrentLayout(Connection connection, String schema) throws SQLException {
        PostgresqlTargetProtocol.requireCurrentLayout(connection, schema);
    }

    public static Result migrate(PipelineConfig config, String targetId, String rollbackReceipt,
                                 List<Subscription> peers) throws Exception {
        if (rollbackReceipt != null && !rollbackReceipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_RECEIPT_INVALID");
        Member primary = member(new Subscription(config, targetId));
        String schema = primary.target.metadataSchema;
        var members = new TreeMap<MemberKey,Member>(TargetMigrationJournals.ORDER);
        members.put(primary.key(), primary);
        var schemas = new TreeSet<>(primary.target.routing().namespaces());
        for (var peer : peers) {
            Member declared = member(peer);
            requireSameProduct(primary, declared);
            if (!schema.equals(declared.target.metadataSchema))
                throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_SCHEMA_MISMATCH");
            if (members.putIfAbsent(declared.key(), declared) != null)
                throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_DUPLICATE_SUBSCRIPTION");
            schemas.addAll(declared.target.routing().namespaces());
        }
        String from = rollbackReceipt == null ? LEGACY : CURRENT;
        String to = rollbackReceipt == null ? CURRENT : LEGACY;
        boolean gauss = gaussCatalog(primary.target.product);
        try (var journals = new TargetMigrationJournals(); var db = connect(primary); var ddl = db.createStatement()) {
            db.setAutoCommit(false);
            setTimeouts(ddl,primary.target.product);
            if (!peers.isEmpty()) requireSameDatabase(db, primary.key(), members);
            var cuts = journals.lockCuts(members, "POSTGRES_TARGET_MIGRATION");
            var tables = inventory(db, schema, from, to, gauss);
            var owners = owners(db, schemas, gauss);
            var locks = new TreeSet<>(owners);
            for (var table : tables) locks.add(qualified(schema, table.name));
            ddl.execute("LOCK TABLE " + String.join(", ", locks) + " IN ACCESS EXCLUSIVE MODE NOWAIT");
            if (!tables.equals(inventory(db, schema, from, to, gauss)) || !owners.equals(owners(db, schemas, gauss)))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CATALOG_CHANGED");
            PostgresTargetWriteWitness.requireReleasedForMigration(db, schema);
            if (tables.stream().anyMatch(table -> table.name.equals(from + "writer_handoff"))) {
                try (var rows = ddl.executeQuery("SELECT 1 FROM " + qualified(schema, from + "writer_handoff")
                        + " WHERE phase='TARGET_WRITER' LIMIT 1")) {
                    if (rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_RELEASE_TARGET_WRITER_REQUIRED");
                }
            }
            verifyReceipts(db, schema, from, members, cuts);
            String proof = proof(db, schema, from, tables, owners, cuts.values(), gauss);
            if (rollbackReceipt != null && !rollbackReceipt.equals(proof))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED");

            for (var table : tables) {
                String relation = qualified(schema, table.name);
                if (!names(db, table.oid, true, to).isEmpty() || !names(db, table.oid, false, to).isEmpty())
                    throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
                for (String constraint : names(db, table.oid, true, from))
                    ddl.execute("ALTER TABLE " + relation + " RENAME CONSTRAINT " + Sql.pg(constraint)
                            + " TO " + Sql.pg(rename(constraint, from, to)));
                for (String index : names(db, table.oid, false, from))
                    ddl.execute("ALTER INDEX " + qualified(schema, index) + " RENAME TO " + Sql.pg(rename(index, from, to)));
                ddl.execute("ALTER TABLE " + relation + " RENAME TO " + Sql.pg(rename(table.name, from, to)));
            }
            var after = inventory(db, schema, to, from, gauss);
            if (!after.equals(tables.stream().map(table -> new Relation(table.oid, rename(table.name, from, to))).toList())
                    || !proof.equals(proof(db, schema, to, after, owners, cuts.values(), gauss)))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED");
            journals.verify();
            db.commit();
            Cut cut = cuts.get(primary.key());
            return new Result(config.pipelineId, targetId, schema, (String) cut.task().get("generation"),
                    cut.subscriber().acknowledged, to, proof, cuts.size());
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState()))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_LOCK_UNAVAILABLE", failure);
            if ("42P07".equals(failure.getSQLState()) || "42710".equals(failure.getSQLState()))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION", failure);
            throw failure;
        }
    }

    public static OwnershipResult migrateOwnership(PipelineConfig config, String targetId, String schema,
                                                   String rollbackReceipt, List<Subscription> peers) throws Exception {
        if (rollbackReceipt != null && !rollbackReceipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_RECEIPT_INVALID");
        Member primary = member(new Subscription(config, targetId));
        var members = new TreeMap<MemberKey,Member>(TargetMigrationJournals.ORDER);
        members.put(primary.key(), primary);
        for (var peer : peers) {
            Member declared = member(peer);
            requireSameProduct(primary, declared);
            if (members.putIfAbsent(declared.key(), declared) != null)
                throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_DUPLICATE_SUBSCRIPTION");
        }
        var locks = new TreeSet<String>();
        for (Member member : members.values()) {
            if (!member.target.routing().namespaces().contains(schema))
                throw new IllegalArgumentException("POSTGRES_OWNERSHIP_SCHEMA_NOT_MAPPED");
            locks.add(qualified(member.target.metadataSchema, name("job")));
        }
        String from = rollbackReceipt == null ? TargetOwnership.TABLE : TargetOwnership.CURRENT_TABLE;
        String to = rollbackReceipt == null ? TargetOwnership.CURRENT_TABLE : TargetOwnership.TABLE;
        String relation = qualified(schema, from);
        locks.add(relation);
        boolean gauss = gaussCatalog(primary.target.product);
        try (var journals = new TargetMigrationJournals(); var db = connect(primary); var ddl = db.createStatement()) {
            db.setAutoCommit(false);
            setTimeouts(ddl,primary.target.product);
            if (!peers.isEmpty()) requireSameDatabase(db, primary.key(), members);
            var cuts = journals.lockCuts(members, "POSTGRES_TARGET_MIGRATION");
            for (Member member : members.values()) requireCurrentLayout(db, member.target.metadataSchema);
            long oid = ownershipObject(db, schema, from, to, gauss);
            ddl.execute("LOCK TABLE " + String.join(", ", locks) + " IN ACCESS EXCLUSIVE MODE NOWAIT");
            if (oid != ownershipObject(db, schema, from, to, gauss))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CATALOG_CHANGED");
            String proof = ownershipProof(db, schema, from, oid, members, cuts, gauss);
            if (rollbackReceipt != null && !rollbackReceipt.equals(proof))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED");
            if (!ownershipNames(db, oid, true, to).isEmpty() || !ownershipNames(db, oid, false, to).isEmpty())
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
            for (String constraint : ownershipNames(db, oid, true, from))
                ddl.execute("ALTER TABLE " + relation + " RENAME CONSTRAINT " + Sql.pg(constraint)
                        + " TO " + Sql.pg(rename(constraint, from, to)));
            for (String index : ownershipNames(db, oid, false, from))
                ddl.execute("ALTER INDEX " + qualified(schema, index) + " RENAME TO " + Sql.pg(rename(index, from, to)));
            ddl.execute("ALTER TABLE " + relation + " RENAME TO " + Sql.pg(to));
            if (oid != ownershipObject(db, schema, to, from, gauss) || !proof.equals(ownershipProof(db, schema, to, oid, members, cuts, gauss)))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED");
            journals.verify();
            db.commit();
            return new OwnershipResult(schema, to, oid, cuts.size(), proof);
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState()))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_LOCK_UNAVAILABLE", failure);
            if ("42P07".equals(failure.getSQLState()) || "42710".equals(failure.getSQLState()))
                throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION", failure);
            throw failure;
        }
    }

    private static long ownershipObject(Connection db, String schema, String expected, String conflicting, boolean gauss) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,c.relpersistence,%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname IN (?,?)
                """.formatted(TargetOwnership.postgresRowSecurity(gauss)))) {
            query.setString(1, schema);
            query.setString(2, expected);
            query.setString(3, conflicting);
            long oid = 0;
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (conflicting.equals(rows.getString(2)))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
                    if (!"r".equals(rows.getString(3)) || !"p".equals(rows.getString(4)) || rows.getBoolean(5))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_UNSUPPORTED_OBJECT");
                    oid = rows.getLong(1);
                }
            }
            if (oid == 0) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_LAYOUT_NOT_FOUND");
            return oid;
        }
    }

    private static List<String> ownershipNames(Connection db, long oid, boolean constraints, String table) throws SQLException {
        return names(db, oid, constraints, table + "_").stream()
                .filter(name -> !TargetOwnership.CURRENT_TABLE.equals(table) || !name.startsWith(TargetOwnership.TABLE + "_"))
                .toList();
    }

    private static String ownershipProof(Connection db, String schema, String table, long oid, Map<MemberKey,Member> members,
                                         Map<MemberKey,Cut> cuts, boolean gauss) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        add(digest, Codec.encode(List.of(schema, oid, cuts.values())));
        for (var entry : members.entrySet()) {
            var key = entry.getKey();
            Member member = entry.getValue();
            try (var query = db.prepareStatement("""
                    SELECT fingerprint,generation,epoch,stream_seq,%s
                    FROM %s j WHERE pipeline_id=? AND subscription_id=?
                    """.formatted(json("j", gauss), qualified(member.target.metadataSchema, name("job"))))) {
                query.setString(1, key.pipelineId());
                query.setString(2, key.targetId());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_SUBSCRIPTION_MISSING");
                    verifyReceipt(rows, 1, member, cuts.get(key));
                    add(digest, rows.getString(5));
                    if (rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_IDENTITY_MISMATCH");
                }
            }
        }
        try (var query = db.createStatement()) {
            query.setFetchSize(256);
            try (var rows = query.executeQuery("""
                    SELECT pipeline_id,subscription_id,generation,%s
                    FROM %s o ORDER BY table_name COLLATE "C"
                    """.formatted(json("o", gauss), qualified(schema, table)))) {
                while (rows.next()) {
                    Cut cut = cuts.get(new MemberKey(rows.getString(1), rows.getString(2)));
                    if (cut == null) throw new IllegalStateException("POSTGRES_OWNERSHIP_SUBSCRIPTION_MISSING");
                    if (!Objects.equals(cut.task().get("generation"), rows.getString(3)))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_IDENTITY_MISMATCH");
                    add(digest, rows.getString(4));
                }
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static Member member(Subscription subscription) {
        var config = subscription.config();
        var target = config.targets.stream().filter(item -> item.id.equals(subscription.targetId())).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("SINK_ID_INVALID"));
        if (target.product != TargetProduct.POSTGRESQL && target.product != TargetProduct.GAUSS
                && target.product != TargetProduct.OPENGAUSS
                && target.product != TargetProduct.KINGBASE && target.product != TargetProduct.GBASE_8C)
            throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_PROFILE_UNSUPPORTED");
        return new Member(config, target);
    }

    private static boolean gaussCatalog(TargetProduct product) {
        return product == TargetProduct.GAUSS || product == TargetProduct.OPENGAUSS || product == TargetProduct.GBASE_8C;
    }

    private static void setTimeouts(java.sql.Statement sql,TargetProduct product)throws SQLException{
        // GBase restricts lockwait_timeout to administrators. Relation locks below use NOWAIT.
        if(product!=TargetProduct.GBASE_8C)
            sql.execute(gaussCatalog(product)?"SET LOCAL lockwait_timeout='5s'":"SET LOCAL lock_timeout='5s'");
        sql.execute("SET LOCAL statement_timeout='30s'");
    }

    private static void requireSameProduct(Member primary, Member peer) {
        var product = primary.target.product;
        var other = peer.target.product;
        if (product != other && !(product.gaussFamily() && other.gaussFamily()))
            throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_PROFILE_UNSUPPORTED");
    }

    private static Connection connect(Member member) throws SQLException {
        var target = member.target;
        var db = JdbcConnections.open(member.config.targetSettings(target, null).driver, target.url, target.username, target.password);
        try {
            boolean supported = switch (target.product) {
                case GAUSS -> openGauss(db);
                case OPENGAUSS -> { GaussTargetProfile.check(db, target.product); yield true; }
                case KINGBASE -> { KingbaseProfile.check(db); yield true; }
                case GBASE_8C -> { Gbase8cProfile.check(db); yield true; }
                default -> "PostgreSQL".equals(db.getMetaData().getDatabaseProductName());
            };
            if (!supported)
                throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_PROFILE_UNSUPPORTED");
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private static void requireSameDatabase(Connection db, MemberKey primary, Map<MemberKey,Member> members) throws SQLException {
        // Advisory locks are database-scoped. This also verifies aliases without requiring superuser catalog access.
        long challenge = new SecureRandom().nextLong();
        if (!tryDatabaseLock(db, challenge))
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_LOCK_UNAVAILABLE");
        for (var entry : members.entrySet()) {
            if (primary.equals(entry.getKey())) continue;
            try (var peer = connect(entry.getValue())) {
                peer.setAutoCommit(false);
                if (tryDatabaseLock(peer, challenge))
                    throw new IllegalArgumentException("POSTGRES_TARGET_MIGRATION_DATABASE_MISMATCH");
            }
        }
    }

    private static boolean tryDatabaseLock(Connection db, long key) throws SQLException {
        try (var query = db.prepareStatement("SELECT pg_catalog.pg_try_advisory_xact_lock(?)")) {
            query.setQueryTimeout(5);
            query.setLong(1, key);
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getBoolean(1);
            }
        }
    }

    private static List<Relation> inventory(Connection db, String schema, String prefix, String other, boolean gauss) throws SQLException {
        var tables = new ArrayList<Relation>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,c.relpersistence,%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? ORDER BY c.oid
                """.formatted(TargetOwnership.postgresRowSecurity(gauss)))) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(2);
                    if (name.startsWith(other) && TABLES.contains(name.substring(other.length())))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
                    if (!name.startsWith(prefix) || !TABLES.contains(name.substring(prefix.length()))) continue;
                    if (!"r".equals(rows.getString(3)) || !"p".equals(rows.getString(4)) || rows.getBoolean(5))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_UNSUPPORTED_OBJECT");
                    tables.add(new Relation(rows.getLong(1), name));
                }
            }
        }
        if (!tables.stream().map(Relation::name).collect(Collectors.toSet()).containsAll(List.of(prefix + "job", prefix + "table")))
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_LAYOUT_NOT_FOUND");
        return tables;
    }

    private static Set<String> owners(Connection db, Collection<String> schemas, boolean gauss) throws SQLException {
        var result = new TreeSet<String>();
        try (var query = db.prepareStatement("SELECT c.relkind,c.relpersistence," + TargetOwnership.postgresRowSecurity(gauss) + ",c.relname FROM pg_catalog.pg_class c"
                + " JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=? AND c.relname IN (?,?)")) {
            query.setString(2, TargetOwnership.TABLE);
            query.setString(3, TargetOwnership.CURRENT_TABLE);
            for (String schema : schemas) {
                query.setString(1, schema);
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) continue;
                    if (!"r".equals(rows.getString(1)) || !"p".equals(rows.getString(2)) || rows.getBoolean(3))
                        throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_UNSUPPORTED_OBJECT");
                    result.add(qualified(schema, rows.getString(4)));
                    if (rows.next()) throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_NAME_COLLISION");
                }
            }
        }
        return result;
    }

    private static List<String> names(Connection db, long table, boolean constraints, String prefix) throws SQLException {
        String sql = constraints ? "SELECT conname FROM pg_catalog.pg_constraint WHERE conrelid=?::oid"
                : "SELECT c.relname FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid WHERE i.indrelid=?::oid";
        var result = new ArrayList<String>();
        try (var query = db.prepareStatement(sql)) {
            query.setLong(1, table);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (name.startsWith(prefix)) result.add(name);
                }
            }
        }
        result.sort(null);
        return result;
    }

    private static void verifyReceipts(Connection db, String schema, String prefix, Map<MemberKey,Member> members,
                                       Map<MemberKey,Cut> cuts) throws SQLException {
        var found = new HashSet<MemberKey>();
        try (var query = db.createStatement(); var rows = query.executeQuery(
                "SELECT pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq FROM "
                        + qualified(schema, prefix + "job"))) {
            while (rows.next()) {
                var key = new MemberKey(rows.getString(1), rows.getString(2));
                var cut = cuts.get(key);
                if (cut == null || !found.add(key))
                    throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_SHARED_SCHEMA");
                verifyReceipt(rows, 3, members.get(key), cut);
            }
        }
        if (found.size() != members.size())
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_SUBSCRIPTION_MISSING");
    }

    private static void verifyReceipt(java.sql.ResultSet rows, int column, Member member, Cut cut) throws SQLException {
        if (!member.fingerprint().equals(rows.getString(column)) || !Objects.equals(cut.task().get("generation"), rows.getString(column + 1)))
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_IDENTITY_MISMATCH");
        long epoch = rows.getLong(column + 2);
        if (rows.wasNull() || epoch < 0 || epoch > (long) cut.task().get("epoch"))
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CHECKPOINT_MISMATCH");
        long acknowledged = rows.getLong(column + 3);
        if (rows.wasNull() || acknowledged < 0 || acknowledged != cut.subscriber().acknowledged
                || acknowledged >= (long) cut.task().get("next"))
            throw new IllegalStateException("POSTGRES_TARGET_MIGRATION_CHECKPOINT_MISMATCH");
    }

    private static String proof(Connection db, String schema, String prefix, List<Relation> tables, Set<String> owners,
                                Collection<Cut> cuts, boolean gauss) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        if (cuts.size() == 1) {
            // Preserve receipts issued by the single-subscription command.
            Cut cut = cuts.iterator().next();
            add(digest, Codec.encode(List.of(schema, cut.task(), cut.subscriber())));
        } else {
            add(digest, Codec.encode(List.of(schema, cuts)));
        }
        for (var table : tables) {
            add(digest, Codec.encode(List.of(table.oid, table.name.substring(prefix.length()))));
            digestRows(db, digest, qualified(schema, table.name), gauss);
        }
        for (String owner : owners) {
            add(digest, Codec.encode(owner));
            digestRows(db, digest, owner, gauss);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String json(String alias, boolean gauss) {
        return (gauss ? "pg_catalog.row_to_json(" : "to_jsonb(") + alias + ")::text";
    }

    private static void digestRows(Connection db, MessageDigest digest, String relation, boolean gauss) throws SQLException {
        try (var query = db.createStatement()) {
            query.setFetchSize(256);
            try (var rows = query.executeQuery("SELECT " + json("r", gauss) + " COLLATE \"C\" FROM " + relation + " r ORDER BY 1")) {
                while (rows.next()) add(digest, rows.getString(1));
            }
        }
    }

    private static void add(MessageDigest digest, String value) {
        digest.update(value.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
    }

    private static String rename(String name, String from, String to) {
        return to + name.substring(from.length());
    }

    private static String qualified(String schema, String name) {
        return Sql.pg(schema) + "." + Sql.pg(name);
    }
}

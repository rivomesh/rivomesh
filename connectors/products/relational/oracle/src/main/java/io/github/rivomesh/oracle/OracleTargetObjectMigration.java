package io.github.rivomesh.oracle;

import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.api.JdbcTargetObjectMigration;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.PgIdentifier;
import io.github.rivomesh.cdc.RepairConnectionGuard;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Recoverable offline renames for one Oracle PDB management schema and its business ownership tables. */
final class OracleTargetObjectMigration implements JdbcTargetObjectMigration {
    static final OracleTargetObjectMigration INSTANCE = new OracleTargetObjectMigration();
    private static final String CURRENT = "rm_sink_";
    private static final String LEGACY = "rm3_sink_";
    private static final String PREFIX = "ORACLE_TARGET_MIGRATION";
    private static final String CHANGED = PREFIX + "_CHECKPOINT_CHANGED";
    private static final String COLLISION = PREFIX + "_NAME_COLLISION";
    private static final String UNSUPPORTED = PREFIX + "_PROFILE_UNSUPPORTED";
    private static final String SHARED = PREFIX + "_SHARED_SCOPE";
    private static final int LOCK_SECONDS = 5;
    private static final List<String> RECEIPTS = List.of("table", "skip", "repair", "compensation", "job");
    private static final List<String> RECEIPT_NAMES = RECEIPTS.stream()
            .flatMap(suffix -> Stream.of(LEGACY + suffix, CURRENT + suffix)).toList();
    private static final List<String> OWNERSHIP_NAMES = List.of(JdbcOwnershipLayout.LEGACY_TABLE, JdbcOwnershipLayout.CURRENT_TABLE);
    private static final List<String> SUBSCRIPTION_KEY = List.of("PIPELINE_ID", "SUBSCRIPTION_ID");

    private static io.github.rivomesh.api.JdbcVendorProfile profile() {
        return new OracleVendorProfile();
    }

    private OracleTargetObjectMigration() {}

    private record CatalogObject(long id, String type) {}
    private record Table(String schema, String legacyName, String currentName, List<String> key,
                         long id, boolean legacy) {
        String name(boolean old) { return old ? legacyName : currentName; }
        String name() { return name(legacy); }
        String qualified() { return PgIdentifier.quote(schema) + "." + PgIdentifier.quote(name()); }
        boolean ownership() { return legacyName.equals(JdbcOwnershipLayout.LEGACY_TABLE); }
        boolean job() { return legacyName.equals(LEGACY + "job"); }
    }

    @Override public void requireCurrentLayout(Connection db, String metadata, Iterable<String> destinations) throws SQLException {
        var receipts = catalog(db, metadata, RECEIPT_NAMES, false);
        if (receipts.keySet().stream().anyMatch(name -> name.startsWith(LEGACY)))
            throw new IllegalStateException(PREFIX + "_REQUIRED");
        if (receipts.values().stream().anyMatch(object -> !object.type.equals("TABLE")))
            throw new IllegalStateException("ORACLE_TARGET_RECEIPT_OBJECT_INVALID");
        for (String schema : destinations) requireCurrentOwnership(db, schema);
    }

    @Override public void requireCurrentOwnership(Connection db, String schema) throws SQLException {
        var names = catalog(db, schema, OWNERSHIP_NAMES, false);
        if (names.containsKey(JdbcOwnershipLayout.LEGACY_TABLE)) throw new IllegalStateException(PREFIX + "_REQUIRED");
        var current = names.get(JdbcOwnershipLayout.CURRENT_TABLE);
        if (current != null && !current.type.equals("TABLE"))
            throw new IllegalStateException("ORACLE_TARGET_OWNERSHIP_OBJECT_INVALID");
    }

    @Override public Result migrate(Member primary, List<Member> peers, String receipt, Fences journals) throws Exception {
        if (receipt != null && !receipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException(PREFIX + "_RECEIPT_INVALID");
        String metadata = primary.metadata();
        var members = new TreeMap<MemberKey, Member>(ORDER);
        members.put(primary.key(), primary);
        for (Member member : peers) {
            if (!metadata.equals(member.metadata())) throw new IllegalArgumentException(SHARED);
            if (members.putIfAbsent(member.key(), member) != null)
                throw new IllegalArgumentException(PREFIX + "_DUPLICATE_SUBSCRIPTION");
        }
        var destinations = new TreeSet<String>();
        for (Member member : members.values()) destinations.addAll(member.destinations());
        boolean forward = receipt == null;
        try (var db = primary.connect().open();
             var deadline = new RepairConnectionGuard(db, 60000); var ddl = db.createStatement()) {
            List<String> identity = databaseIdentity(db);
            for (Member member : members.values()) {
                if (member == primary) continue;
                try (var peer = member.connect().open(); var guard = new RepairConnectionGuard(peer, 10000)) {
                    if (!identity.equals(databaseIdentity(peer)))
                        throw new IllegalArgumentException(PREFIX + "_DATABASE_MISMATCH");
                    guard.verify();
                }
            }
            var cuts = journals.lock(PREFIX, 60000);
            profile().sqlTarget().schemaExists(db, metadata);
            for (String schema : destinations) profile().sqlTarget().schemaExists(db, schema);
            ddl.setQueryTimeout(LOCK_SECONDS + 1);
            ddl.execute("ALTER SESSION SET DDL_LOCK_TIMEOUT=" + LOCK_SECONDS);
            ddl.execute("ALTER SESSION SET NLS_SORT=BINARY");
            ddl.execute("ALTER SESSION SET NLS_COMP=BINARY");
            db.setAutoCommit(false);
            List<Table> tables = inventory(db, metadata, destinations);
            try {
                ddl.execute("LOCK TABLE " + tables.stream().map(Table::qualified).collect(Collectors.joining(", "))
                        + " IN EXCLUSIVE MODE NOWAIT");
                if (!tables.equals(inventory(db, metadata, destinations))) throw new IllegalStateException(CHANGED);
                for (Table table : tables) requireSafeTable(db, table);
                String before = proof(db, identity, tables, members, cuts);
                if (!forward && !receipt.equals(before)) throw new IllegalStateException(CHANGED);
                // The legacy job name blocks all workers using this schema until the last forward rename.
                // Oracle commits each DDL independently. Rollback moves the job first to keep the same fence.
                for (Table table : forward ? tables : tables.reversed()) {
                    if (table.legacy != forward) continue;
                    if (forward && table.job()) requireProof(db, identity, metadata, destinations, members, cuts, before);
                    journals.verify((LOCK_SECONDS + 1) * 1000L);
                    deadline.verify((LOCK_SECONDS + 1) * 1000L);
                    rename(ddl, table, !forward);
                }
                var after = requireProof(db, identity, metadata, destinations, members, cuts, before);
                if (after.stream().anyMatch(table -> table.legacy == forward)) throw new IllegalStateException(CHANGED);
                journals.verify();
                deadline.verify();
                Cut cut = cuts.get(primary.key());
                db.rollback();
                return new Result(primary.key().targetId(), (String) cut.task().get("generation"), cut.subscriber().acknowledged,
                        forward ? CURRENT : LEGACY, tables.size(), before, cuts.size());
            } catch (Exception | Error failure) {
                try { db.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
                throw failure;
            }
        } catch (SQLException error) {
            if (error.getErrorCode() == 54 || error.getErrorCode() == 4021)
                throw new IllegalStateException(PREFIX + "_LOCK_UNAVAILABLE", error);
            if (error.getErrorCode() == 955) throw new IllegalStateException(COLLISION, error);
            throw error;
        }
    }

    private static List<String> databaseIdentity(Connection db) throws SQLException {
        profile().checkWriter(db);
        var identity = new ArrayList<>(profile().physicalIdentity(db));
        try (var query = db.createStatement(); var rows = query.executeQuery("""
                SELECT CON_ID_TO_DBID(TO_NUMBER(SYS_CONTEXT('USERENV','CON_ID'))),
                       SYS_CONTEXT('USERENV','DATABASE_ROLE') FROM DUAL
                """)) {
            if (!rows.next() || !"PRIMARY".equals(rows.getString(2))) throw new IllegalStateException(UNSUPPORTED);
            long pdb = rows.getLong(1);
            if (pdb <= 0 || rows.wasNull()) throw new IllegalStateException(UNSUPPORTED);
            identity.add(Long.toString(pdb));
        }
        return identity;
    }

    private static List<Table> inventory(Connection db, String metadata, Set<String> destinations) throws SQLException {
        var result = new ArrayList<Table>();
        for (String schema : destinations)
            addTable(result, catalog(db, schema, OWNERSHIP_NAMES, true), schema, JdbcOwnershipLayout.LEGACY_TABLE,
                    JdbcOwnershipLayout.CURRENT_TABLE, List.of("TABLE_NAME"), false);
        var catalog = catalog(db, metadata, RECEIPT_NAMES, true);
        for (String suffix : RECEIPTS) {
            List<String> key = switch (suffix) {
                case "table" -> List.of("PIPELINE_ID", "SUBSCRIPTION_ID", "TABLE_ID");
                case "repair" -> List.of("PIPELINE_ID", "SUBSCRIPTION_ID", "PLAN_ID", "TABLE_ID");
                case "skip", "compensation" -> List.of("PIPELINE_ID", "SUBSCRIPTION_ID", "OPERATION_ID");
                default -> SUBSCRIPTION_KEY;
            };
            addTable(result, catalog, metadata, LEGACY + suffix, CURRENT + suffix, key,
                    suffix.equals("job") || suffix.equals("table"));
        }
        return result;
    }

    private static void addTable(List<Table> result, Map<String, CatalogObject> catalog, String schema,
                                 String legacy, String current, List<String> key, boolean required) {
        CatalogObject old = catalog.get(legacy);
        CatalogObject next = catalog.get(current);
        if (old != null && next != null) throw new IllegalStateException(COLLISION);
        CatalogObject found = old == null ? next : old;
        if (found == null) {
            if (required) throw new IllegalStateException(PREFIX + "_LAYOUT_NOT_FOUND");
            return;
        }
        if (!found.type.equals("TABLE")) throw new IllegalStateException(UNSUPPORTED);
        result.add(new Table(schema, legacy, current, key, found.id, old != null));
    }

    private static Map<String, CatalogObject> catalog(Connection db, String schema, List<String> names, boolean allSchemas)
            throws SQLException {
        var result = new TreeMap<String, CatalogObject>();
        String placeholders = String.join(",", Collections.nCopies(names.size(), "?"));
        try (var query = db.prepareStatement("""
                SELECT OBJECT_NAME,OBJECT_ID,OBJECT_TYPE FROM %s
                WHERE OWNER=? AND OBJECT_NAME IN (%s) AND SUBOBJECT_NAME IS NULL
                  AND OBJECT_TYPE IN ('TABLE','VIEW','MATERIALIZED VIEW','SYNONYM','SEQUENCE',
                                      'PROCEDURE','FUNCTION','PACKAGE','TYPE','OPERATOR')
                """.formatted(allSchemas ? "SYS.DBA_OBJECTS" : "ALL_OBJECTS", placeholders))) {
            query.setQueryTimeout(LOCK_SECONDS);
            query.setString(1, schema);
            for (int i = 0; i < names.size(); i++) query.setString(i + 2, names.get(i));
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    var object = new CatalogObject(rows.getLong(2), rows.getString(3));
                    // Oracle lists the underlying table as well as its materialized view.
                    result.merge(name, object, (left, right) -> left.type.equals("TABLE") ? right : left);
                }
            }
        }
        return result;
    }

    private static void requireSafeTable(Connection db, Table table) throws SQLException {
        if (!lookup(db, table, """
                SELECT 1 FROM ALL_TABLES WHERE OWNER=? AND TABLE_NAME=? AND TEMPORARY='N'
                  AND NESTED='NO' AND SECONDARY='N' AND PARTITIONED='NO' AND READ_ONLY='NO'
                  AND CLUSTER_NAME IS NULL AND IOT_TYPE IS NULL
                """) || lookup(db, table, "SELECT 1 FROM ALL_EXTERNAL_TABLES WHERE OWNER=? AND TABLE_NAME=?")
                || lookup(db, table, "SELECT 1 FROM ALL_OBJECT_TABLES WHERE OWNER=? AND TABLE_NAME=?")
                || lookup(db, table, "SELECT 1 FROM ALL_POLICIES WHERE OBJECT_OWNER=? AND OBJECT_NAME=?")
                || lookup(db, table, "SELECT 1 FROM ALL_MVIEW_LOGS WHERE LOG_OWNER=? AND MASTER=?"))
            throw new IllegalStateException(UNSUPPORTED);
        profile().sqlTarget().checkOwnershipDependencies(db, table.schema, table.name());
        if (lookup(db, table, """
                SELECT 1 FROM SYS.DBA_DEPENDENCIES WHERE REFERENCED_OWNER=? AND REFERENCED_NAME=?
                  AND REFERENCED_TYPE='TABLE' AND REFERENCED_LINK_NAME IS NULL
                """) || lookup(db, table, "SELECT 1 FROM SYS.DBA_SYNONYMS WHERE TABLE_OWNER=? AND TABLE_NAME=? AND DB_LINK IS NULL"))
            throw new IllegalStateException(PREFIX + "_DEPENDENT_OBJECT");
    }

    private static boolean lookup(Connection db, Table table, String sql) throws SQLException {
        try (var query = db.prepareStatement(sql)) {
            query.setQueryTimeout(LOCK_SECONDS);
            query.setString(1, table.schema);
            query.setString(2, table.name());
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    private static List<Table> requireProof(Connection db, List<String> identity, String metadata, Set<String> destinations,
                                            Map<MemberKey, Member> members, Map<MemberKey, Cut> cuts, String before)
            throws Exception {
        var tables = inventory(db, metadata, destinations);
        if (!before.equals(proof(db, identity, tables, members, cuts))) throw new IllegalStateException(CHANGED);
        return tables;
    }

    private static String proof(Connection db, List<String> identity, List<Table> tables, Map<MemberKey, Member> members,
                                Map<MemberKey, Cut> cuts) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        add(digest, identity);
        add(digest, cuts.values());
        var jobs = new HashSet<MemberKey>();
        for (Table table : tables) {
            add(digest, List.of(table.schema, table.legacyName, table.currentName, table.id));
            addPrimaryKeyProof(db, table, digest);
            try (var query = db.createStatement()) {
                query.setQueryTimeout(LOCK_SECONDS);
                String keys = table.key.stream().map(PgIdentifier::quote).collect(Collectors.joining(", "));
                try (var rows = query.executeQuery("SELECT * FROM " + table.qualified() + " ORDER BY " + keys)) {
                    var columns = rows.getMetaData();
                    var definition = new ArrayList<List<?>>(columns.getColumnCount());
                    for (int column = 1; column <= columns.getColumnCount(); column++)
                        definition.add(List.of(columns.getColumnName(column), columns.getColumnType(column),
                                columns.getPrecision(column), columns.getScale(column), columns.isNullable(column)));
                    add(digest, definition);
                    while (rows.next()) {
                        var key = new MemberKey(rows.getString("PIPELINE_ID"), rows.getString("SUBSCRIPTION_ID"));
                        Member member = members.get(key);
                        if (member == null) throw new IllegalStateException(SHARED);
                        Cut cut = cuts.get(key);
                        if (table.ownership()) {
                            if (!member.destinations().contains(table.schema))
                                throw new IllegalStateException(SHARED);
                            if (!cut.task().get("generation").equals(rows.getString("GENERATION")))
                                throw new IllegalStateException(CHANGED);
                        }
                        if (table.job()) {
                            if (!jobs.add(key)) throw new IllegalStateException(SHARED);
                            verifyJob(rows, member, cut);
                        }
                        var values = new ArrayList<String>(columns.getColumnCount());
                        for (int column = 1; column <= columns.getColumnCount(); column++) {
                            int type = columns.getColumnType(column);
                            if (type == Types.NUMERIC || type == Types.DECIMAL) {
                                var value = rows.getBigDecimal(column);
                                values.add(value == null ? null : value.toPlainString());
                            } else {
                                values.add(rows.getString(column));
                            }
                        }
                        add(digest, values);
                    }
                }
            }
        }
        if (!jobs.equals(cuts.keySet())) throw new IllegalStateException(CHANGED);
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void addPrimaryKeyProof(Connection db, Table table, MessageDigest digest) throws SQLException {
        var keys = new ArrayList<String>();
        try (var query = db.prepareStatement("""
                SELECT k.COLUMN_NAME,p.CONSTRAINT_NAME,p.INDEX_OWNER,p.INDEX_NAME,i.OBJECT_ID
                FROM ALL_CONSTRAINTS p JOIN ALL_CONS_COLUMNS k
                  ON p.OWNER=k.OWNER AND p.CONSTRAINT_NAME=k.CONSTRAINT_NAME
                JOIN ALL_OBJECTS i ON p.INDEX_OWNER=i.OWNER AND p.INDEX_NAME=i.OBJECT_NAME
                  AND i.OBJECT_TYPE='INDEX' AND i.SUBOBJECT_NAME IS NULL
                WHERE p.OWNER=? AND p.TABLE_NAME=? AND p.CONSTRAINT_TYPE='P'
                  AND p.STATUS='ENABLED' AND p.VALIDATED='VALIDATED' ORDER BY k.POSITION
                """)) {
            query.setQueryTimeout(LOCK_SECONDS);
            query.setString(1, table.schema);
            query.setString(2, table.name());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    keys.add(rows.getString(1));
                    add(digest, List.of(rows.getString(2), rows.getString(3), rows.getString(4), rows.getLong(5)));
                }
            }
        }
        if (!keys.equals(table.key)) throw new IllegalStateException(UNSUPPORTED);
    }

    private static void verifyJob(ResultSet row, Member member, Cut cut) throws SQLException {
        if (!member.fingerprint().equals(row.getString("FINGERPRINT"))
                || !cut.task().get("generation").equals(row.getString("GENERATION")))
            throw new IllegalStateException(CHANGED);
        long epoch = row.getLong("EPOCH");
        if (row.wasNull() || epoch < 0 || epoch > (long) cut.task().get("epoch"))
            throw new IllegalStateException(CHANGED);
        long sequence = row.getLong("STREAM_SEQ");
        if (row.wasNull() || sequence < 0 || sequence != cut.subscriber().acknowledged
                || sequence >= (long) cut.task().get("next")) throw new IllegalStateException(CHANGED);
    }

    private static void rename(Statement ddl, Table table, boolean legacy) throws SQLException {
        ddl.execute("ALTER TABLE " + table.qualified() + " RENAME TO " + PgIdentifier.quote(table.name(legacy)));
    }

    private static void add(MessageDigest digest, Object value) {
        digest.update(Codec.encode(value).getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.cdc.TargetMigrationJournals.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

/** Transactional receipt and ownership rename for offline SQL Server subscriptions. */
public final class SqlServerTargetObjectMigration {
    private static final String CURRENT = "rm_sink_";
    private static final String LEGACY = "rm3_sink_";
    private static final Set<String> RECEIPTS = Set.of("job", "table", "skip", "repair", "compensation");
    private static final String COLLISION = "SQLSERVER_TARGET_MIGRATION_NAME_COLLISION";
    private static final String CHANGED = "SQLSERVER_TARGET_MIGRATION_CHECKPOINT_CHANGED";
    private static final String SHARED = "SQLSERVER_TARGET_MIGRATION_SHARED_SCOPE";
    private static final String UNSUPPORTED = "SQLSERVER_TARGET_MIGRATION_PROFILE_UNSUPPORTED";

    private SqlServerTargetObjectMigration() {}

    public record Result(String target, String generation, long acknowledged, String prefix, int objects,
                         String checkpointSha256, int affectedSubscriptions) {}
    private record Scope(String metadata, Set<String> destinations) {}
    private record Relation(String schema, String legacy, String current, int oid) {
        String qualified(boolean old) { return q(schema) + "." + q(old ? legacy : current); }
    }

    static String name(String suffix) { return CURRENT + suffix; }

    static void requireCurrentLayout(Connection db, String metadata, Iterable<String> destinations) throws SQLException {
        for (String suffix : RECEIPTS)
            if (object(db, metadata, LEGACY + suffix, false) != 0)
                throw new IllegalStateException("SQLSERVER_TARGET_MIGRATION_REQUIRED");
        for (String schema : destinations) requireCurrentOwnership(db, schema);
    }

    static void requireCurrentOwnership(Connection db, String schema) throws SQLException {
        if (object(db, schema, TargetOwnership.TABLE, false) != 0)
            throw new IllegalStateException("SQLSERVER_TARGET_MIGRATION_REQUIRED");
        object(db, schema, TargetOwnership.CURRENT_TABLE, true);
    }

    public static Result migrate(PipelineConfig config, String targetId, String receipt, List<Subscription> peers) throws Exception {
        if (receipt != null && !receipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("SQLSERVER_TARGET_MIGRATION_RECEIPT_INVALID");
        Member primary = member(new Subscription(config, targetId));
        var members = new TreeMap<MemberKey,Member>(TargetMigrationJournals.ORDER);
        members.put(primary.key(), primary);
        for (Subscription peer : peers) {
            Member member = member(peer);
            if (members.putIfAbsent(member.key(), member) != null)
                throw new IllegalArgumentException("SQLSERVER_TARGET_MIGRATION_DUPLICATE_SUBSCRIPTION");
        }
        boolean legacy = receipt == null;
        try (var journals = new TargetMigrationJournals();
             var db = connect(primary);
             var ddl = db.createStatement()) {
            SqlServerSinkProfile.check(db);
            if (!peers.isEmpty()) requireSameDatabase(db, primary.key(), members);
            var cuts = journals.lockCuts(members, "SQLSERVER_TARGET_MIGRATION");
            var scopes = new TreeMap<MemberKey,Scope>(TargetMigrationJournals.ORDER);
            var metadata = new TreeSet<String>();
            var destinations = new TreeSet<String>();
            for (Member member : members.values()) {
                String management = schemaName(db, member.target.metadataSchema);
                var business = new TreeSet<String>();
                for (String mapping : member.target.routing().namespaces()) business.add(schemaName(db, mapping));
                scopes.put(member.key(), new Scope(management, business));
                metadata.add(management);
                destinations.addAll(business);
            }
            ddl.execute("SET LOCK_TIMEOUT 5000");
            ddl.execute("SET XACT_ABORT ON");
            db.setAutoCommit(false);
            List<Relation> tables = inventory(db, metadata, destinations, legacy);
            for (Relation table : tables) {
                try (var lock = ddl.executeQuery("SELECT COUNT_BIG(*) FROM " + table.qualified(legacy) + " WITH (TABLOCKX,HOLDLOCK)")) {
                    lock.next();
                }
            }
            if (!tables.equals(inventory(db, metadata, destinations, legacy))) throw new IllegalStateException(CHANGED);
            for (Relation table : tables) requireNoDependencies(db, table, legacy);
            verifyJobs(db, metadata, legacy, members, scopes, cuts);
            String proof = proof(db, tables, legacy, scopes, cuts);
            if (!legacy && !receipt.equals(proof)) throw new IllegalStateException(CHANGED);
            for (Relation table : tables) {
                renameNamedKeys(db, table, legacy);
                rename(db, table.qualified(legacy), legacy ? table.current : table.legacy, "OBJECT");
            }
            if (!tables.equals(inventory(db, metadata, destinations, !legacy))
                    || !proof.equals(proof(db, tables, !legacy, scopes, cuts)))
                throw new IllegalStateException(CHANGED);
            journals.verify();
            db.commit();
            Cut cut = cuts.get(primary.key());
            return new Result(targetId, (String)cut.task().get("generation"), cut.subscriber().acknowledged,
                    legacy ? CURRENT : LEGACY, tables.size(), proof, cuts.size());
        } catch (SQLException error) {
            if (error.getErrorCode() == 1222) throw new IllegalStateException("SQLSERVER_TARGET_MIGRATION_LOCK_UNAVAILABLE", error);
            if (error.getErrorCode() == 15335 || error.getErrorCode() == 2714)
                throw new IllegalStateException(COLLISION, error);
            throw error;
        }
    }

    private static Member member(Subscription subscription) {
        return TargetMigrationJournals.member(subscription, TargetProduct.SQLSERVER, UNSUPPORTED);
    }

    private static Connection connect(Member member) throws SQLException {
        var settings = member.config.targetSettings(member.target, null);
        return JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
    }

    private static void requireSameDatabase(Connection db, MemberKey primary, Map<MemberKey,Member> members)
            throws SQLException {
        // The lock lives in the selected database and is automatically released when the session closes.
        String challenge = "rivomesh-target-" + UUID.randomUUID();
        try (var query = db.prepareStatement("""
                SET NOCOUNT ON;
                DECLARE @result int;
                EXEC @result=sys.sp_getapplock @Resource=?, @LockMode='Exclusive',
                     @LockOwner='Session', @LockTimeout=0, @DbPrincipal='public';
                SELECT @result;
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, challenge);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getInt(1) < 0 || rows.wasNull())
                    throw new IllegalStateException("SQLSERVER_TARGET_MIGRATION_LOCK_UNAVAILABLE");
            }
        }
        for (var entry : members.entrySet()) {
            if (primary.equals(entry.getKey())) continue;
            try (var peer = connect(entry.getValue()); var query = peer.prepareStatement(
                    "SELECT APPLOCK_TEST(N'public',?,N'Exclusive',N'Session')")) {
                query.setQueryTimeout(5);
                query.setString(1, challenge);
                try (var rows = query.executeQuery()) {
                    if (!rows.next() || rows.getInt(1) != 0 || rows.wasNull())
                        throw new IllegalArgumentException("SQLSERVER_TARGET_MIGRATION_DATABASE_MISMATCH");
                }
            }
        }
    }

    private static String schemaName(Connection db, String configured) throws SQLException {
        try (var query = db.prepareStatement("SELECT name FROM sys.schemas WHERE name=?")) {
            query.setQueryTimeout(5);
            query.setString(1, configured);
            try (var rows = query.executeQuery()) {
                return rows.next() ? rows.getString(1) : configured;
            }
        }
    }

    private static List<Relation> inventory(Connection db, Set<String> metadata, Set<String> destinations,
                                            boolean legacy) throws SQLException {
        var result = new ArrayList<Relation>();
        for (String schema : metadata)
            for (String suffix : new TreeSet<>(RECEIPTS))
                add(db, result, schema, LEGACY + suffix, CURRENT + suffix, legacy,
                        "job".equals(suffix) || "table".equals(suffix));
        for (String schema : destinations)
            add(db, result, schema, TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE, legacy, false);
        return result;
    }

    private static void add(Connection db, List<Relation> result, String schema, String legacyName, String currentName,
                            boolean legacy, boolean required) throws SQLException {
        if (object(db, schema, legacy ? currentName : legacyName, false) != 0)
            throw new IllegalStateException(COLLISION);
        int oid = object(db, schema, legacy ? legacyName : currentName, true);
        if (oid != 0) result.add(new Relation(schema, legacyName, currentName, oid));
        else if (required) throw new IllegalStateException("SQLSERVER_TARGET_MIGRATION_LAYOUT_NOT_FOUND");
    }

    private static int object(Connection db, String schema, String name, boolean requireOrdinary) throws SQLException {
        int oid;
        try (var query = db.prepareStatement("SELECT OBJECT_ID(QUOTENAME(?) + N'.' + QUOTENAME(?))")) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, name);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new SQLException("SQLSERVER_TARGET_OBJECT_LOOKUP_FAILED");
                oid = rows.getInt(1);
            }
        }
        if (oid == 0 || !requireOrdinary) return oid;
        try (var query = db.prepareStatement("""
                SELECT temporal_type,is_memory_optimized,is_tracked_by_cdc,is_replicated
                FROM sys.tables WHERE object_id=?
                """)) {
            query.setQueryTimeout(5);
            query.setInt(1, oid);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getInt(1) != 0 || rows.getBoolean(2)
                        || rows.getBoolean(3) || rows.getBoolean(4))
                    throw new IllegalStateException(UNSUPPORTED);
            }
        }
        return oid;
    }

    private static void requireNoDependencies(Connection db, Relation table, boolean legacy) throws SQLException {
        SqlServerSinkProfile.checkDependencies(db, table.schema, legacy ? table.legacy : table.current);
        try (var query = db.prepareStatement("""
                SELECT 1 FROM sys.sql_expression_dependencies d
                WHERE d.referenced_id=?
                AND EXISTS (SELECT 1 FROM sys.sql_modules m WHERE m.object_id=d.referencing_id)
                """)) {
            query.setInt(1, table.oid);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("SQLSERVER_TARGET_MIGRATION_DEPENDENT_MODULE");
            }
        }
    }

    private static void renameNamedKeys(Connection db, Relation relation, boolean legacy) throws SQLException {
        String from = legacy ? LEGACY.substring(0, LEGACY.length() - 1) : CURRENT.substring(0, CURRENT.length() - 1);
        String to = legacy ? CURRENT.substring(0, CURRENT.length() - 1) : LEGACY.substring(0, LEGACY.length() - 1);
        var constraints = new ArrayList<String>();
        try (var query = db.prepareStatement("SELECT name FROM sys.key_constraints WHERE parent_object_id=? ORDER BY name")) {
            query.setInt(1, relation.oid);
            try (var rows = query.executeQuery()) {
                while (rows.next()) constraints.add(rows.getString(1));
            }
        }
        for (String constraint : constraints)
            if (constraint.contains(from))
                rename(db, q(relation.schema) + "." + q(constraint), constraint.replace(from, to), "OBJECT");
    }

    private static void rename(Connection db, String old, String next, String type) throws SQLException {
        try (var command = db.prepareStatement("EXEC sys.sp_rename @objname=?, @newname=?, @objtype=?")) {
            command.setString(1, old);
            command.setString(2, next);
            command.setString(3, type);
            command.execute();
        }
    }

    private static void verifyJobs(Connection db, Set<String> metadata, boolean legacy, Map<MemberKey,Member> members,
                                   Map<MemberKey,Scope> scopes, Map<MemberKey,Cut> cuts) throws SQLException {
        var found = new HashSet<MemberKey>();
        for (String schema : metadata) {
            String table = q(schema) + "." + q((legacy ? LEGACY : CURRENT) + "job");
            try (var statement = db.createStatement(); var rows = statement.executeQuery(
                    "SELECT pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq FROM " + table)) {
                while (rows.next()) {
                    var key = new MemberKey(rows.getString(1), rows.getString(2));
                    Cut cut = cuts.get(key);
                    if (cut == null || !schema.equals(scopes.get(key).metadata) || !found.add(key))
                        throw new IllegalStateException(SHARED);
                    if (!members.get(key).fingerprint().equals(rows.getString(3))
                            || !cut.task().get("generation").equals(rows.getString(4)))
                        throw new IllegalStateException(CHANGED);
                    long epoch = rows.getLong(5);
                    if (rows.wasNull() || epoch < 0 || epoch > (long)cut.task().get("epoch"))
                        throw new IllegalStateException(CHANGED);
                    long sequence = rows.getLong(6);
                    if (rows.wasNull() || sequence < 0 || sequence != cut.subscriber().acknowledged
                            || sequence >= (long)cut.task().get("next"))
                        throw new IllegalStateException(CHANGED);
                }
            }
        }
        if (found.size() != cuts.size()) throw new IllegalStateException(CHANGED);
    }

    private static String proof(Connection db, List<Relation> tables, boolean legacy,
                                Map<MemberKey,Scope> scopes, Map<MemberKey,Cut> cuts) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        add(digest, Codec.encode(cuts.size() == 1 ? cuts.values().iterator().next() : cuts.values()));
        for (Relation table : tables) {
            add(digest, Codec.encode(table));
            var keys = new ArrayList<String>();
            try (var query = db.prepareStatement("""
                    SELECT c.name FROM sys.indexes i
                    JOIN sys.index_columns k ON k.object_id=i.object_id AND k.index_id=i.index_id
                    JOIN sys.columns c ON c.object_id=k.object_id AND c.column_id=k.column_id
                    WHERE i.object_id=? AND i.is_primary_key=1 AND k.key_ordinal>0 ORDER BY k.key_ordinal
                    """)) {
                query.setInt(1, table.oid);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) keys.add(q(rows.getString(1)));
                }
            }
            if (keys.isEmpty()) throw new IllegalStateException(UNSUPPORTED);
            try (var query = db.createStatement();
                 var rows = query.executeQuery("SELECT * FROM " + table.qualified(legacy) + " ORDER BY " + String.join(", ", keys))) {
                int count = rows.getMetaData().getColumnCount();
                while (rows.next()) {
                    var key = new MemberKey(rows.getString("pipeline_id"), rows.getString("subscription_id"));
                    Scope scope = scopes.get(key);
                    if (scope == null) throw new IllegalStateException(SHARED);
                    if (TargetOwnership.TABLE.equals(table.legacy)) {
                        if (!scope.destinations.contains(table.schema)) throw new IllegalStateException(SHARED);
                        if (!cuts.get(key).task().get("generation").equals(rows.getString("generation")))
                            throw new IllegalStateException(CHANGED);
                    } else if (!scope.metadata.equals(table.schema)) throw new IllegalStateException(SHARED);
                    var fields = new ArrayList<String>(count);
                    for (int column = 1; column <= count; column++) fields.add(rows.getString(column));
                    add(digest, Codec.encode(fields));
                }
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String q(String name) { return "[" + name.replace("]", "]]") + "]"; }

    private static void add(MessageDigest digest, String value) {
        digest.update(value.getBytes(StandardCharsets.UTF_8));
        digest.update((byte)'\n');
    }
}

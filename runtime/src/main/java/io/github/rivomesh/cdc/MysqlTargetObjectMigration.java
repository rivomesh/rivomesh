package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.cdc.TargetMigrationJournals.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;

/** Atomic offline rename for the MySQL receipt and ownership tables in a declared subscription group. */
public final class MysqlTargetObjectMigration {
    private static final String CURRENT = "rm_sink_";
    private static final String LEGACY = "rm3_sink_";
    private static final Set<String> RECEIPTS = Set.of("job", "table", "skip", "repair", "compensation");
    private static final List<String> RECEIPT_NAMES = RECEIPTS.stream().sorted()
            .flatMap(suffix -> java.util.stream.Stream.of(LEGACY + suffix, CURRENT + suffix)).toList();
    private static final String COLLISION = "MYSQL_TARGET_MIGRATION_NAME_COLLISION";
    private static final String SHARED = "MYSQL_TARGET_MIGRATION_SHARED_SCOPE";
    private static final String CHECKPOINT = "MYSQL_TARGET_MIGRATION_CHECKPOINT_CHANGED";
    private static final String UNSUPPORTED = "MYSQL_TARGET_MIGRATION_PROFILE_UNSUPPORTED";
    private static final String VIEW = "MYSQL_TARGET_MIGRATION_DEPENDENT_VIEW";

    private MysqlTargetObjectMigration() {}

    public record Result(String target, String generation, long acknowledged, String prefix, int objects,
                         String checkpointSha256, int affectedSubscriptions) {}

    private record ObjectName(String schema, String legacy, String current) {
        String qualified(boolean legacyLayout) {
            return Sql.mysql(schema) + "." + Sql.mysql(legacyLayout ? legacy : current);
        }
    }

    static String name(String suffix) { return CURRENT + suffix; }

    static void requireCurrentLayout(Connection db, String metadata, Iterable<String> destinations) throws SQLException {
        if (catalog(db, metadata, RECEIPT_NAMES).keySet().stream().anyMatch(name -> name.startsWith(LEGACY)))
            throw new IllegalStateException("MYSQL_TARGET_MIGRATION_REQUIRED");
        for (String schema : destinations) requireCurrentOwnership(db, schema);
    }

    static void requireCurrentOwnership(Connection db, String schema) throws SQLException {
        var objects = catalog(db, schema, List.of(TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE));
        if (objects.containsKey(TargetOwnership.TABLE))
            throw new IllegalStateException("MYSQL_TARGET_MIGRATION_REQUIRED");
        if (Boolean.FALSE.equals(objects.get(TargetOwnership.CURRENT_TABLE)))
            throw new IllegalStateException("MYSQL_TARGET_OWNERSHIP_OBJECT_INVALID");
    }

    public static Result migrate(PipelineConfig config, String targetId, String receipt, List<Subscription> peers) throws Exception {
        if (receipt != null && !receipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("MYSQL_TARGET_MIGRATION_RECEIPT_INVALID");
        Member primary = member(new Subscription(config, targetId));
        var members = new TreeMap<MemberKey,Member>(TargetMigrationJournals.ORDER);
        members.put(primary.key(), primary);
        for (var peer : peers) {
            Member member = member(peer);
            if (members.putIfAbsent(member.key(), member) != null)
                throw new IllegalArgumentException("MYSQL_TARGET_MIGRATION_DUPLICATE_SUBSCRIPTION");
        }
        boolean forward = receipt == null;
        try (var journals = new TargetMigrationJournals(); var db = connect(primary); var ddl = db.createStatement()) {
            MysqlJournalObjectMigration.requireSupportedServer(db, UNSUPPORTED);
            if (!peers.isEmpty()) requireSameServer(db, primary.key(), members);
            var cuts = journals.lockCuts(members, "MYSQL_TARGET_MIGRATION");
            boolean folded;
            try (var rows = ddl.executeQuery("SELECT @@lower_case_table_names<>0")) {
                rows.next();
                folded = rows.getBoolean(1);
            }
            var metadata = new TreeSet<String>();
            var destinations = new TreeSet<String>();
            for (Member member : members.values()) {
                metadata.add(schemaName(member.target.metadataSchema, folded));
                member.target.routing().namespaces().forEach(scope -> destinations.add(schemaName(scope, folded)));
            }
            ddl.execute("SET SESSION lock_wait_timeout=5");
            List<ObjectName> objects = inventory(db, metadata, destinations, forward);
            ddl.execute("LOCK TABLES " + objects.stream().map(object -> object.qualified(forward) + " WRITE")
                    .collect(Collectors.joining(", ")));
            if (!objects.equals(inventory(db, metadata, destinations, forward)))
                throw new IllegalStateException(CHECKPOINT);
            for (ObjectName object : objects) MysqlJournalObjectMigration.requireNoDependentViews(
                    db, object.schema, forward ? object.legacy : object.current, VIEW);
            verifyJobs(db, metadata, members, cuts, folded, forward);
            String before = proof(db, objects, members, cuts, folded, forward);
            if (!forward && !receipt.equals(before)) throw new IllegalStateException(CHECKPOINT);
            journals.verify();
            ddl.execute("RENAME TABLE " + objects.stream()
                    .map(o -> o.qualified(forward) + " TO " + o.qualified(!forward)).collect(Collectors.joining(", ")));
            if (!objects.equals(inventory(db, metadata, destinations, !forward))
                    || !before.equals(proof(db, objects, members, cuts, folded, !forward)))
                throw new IllegalStateException(CHECKPOINT);
            Cut cut = cuts.get(primary.key());
            return new Result(targetId, (String) cut.task().get("generation"), cut.subscriber().acknowledged,
                    forward ? CURRENT : LEGACY, objects.size(), before, cuts.size());
        } catch (SQLException error) {
            if (error.getErrorCode() == 1205) throw new IllegalStateException("MYSQL_TARGET_MIGRATION_LOCK_UNAVAILABLE", error);
            if (error.getErrorCode() == 1050) throw new IllegalStateException(COLLISION, error);
            throw error;
        }
    }

    private static Member member(Subscription subscription) {
        return TargetMigrationJournals.member(subscription, TargetProduct.MYSQL, UNSUPPORTED);
    }

    private static Connection connect(Member member) throws SQLException {
        var target = member.target;
        return JdbcConnections.open(member.config.targetSettings(target, null).driver, target.url, target.username, target.password);
    }

    private static void requireSameServer(Connection db, MemberKey primary, Map<MemberKey,Member> members) throws SQLException {
        // A random session lock proves that the JDBC connections reach the same MySQL server.
        String challenge = "rivomesh-target-" + UUID.randomUUID();
        long holder;
        try (var query = db.prepareStatement("SELECT CONNECTION_ID(), GET_LOCK(?,0)")) {
            query.setQueryTimeout(5);
            query.setString(1, challenge);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getInt(2) != 1)
                    throw new IllegalStateException("MYSQL_TARGET_MIGRATION_LOCK_UNAVAILABLE");
                holder = rows.getLong(1);
            }
        }
        for (var entry : members.entrySet()) {
            if (primary.equals(entry.getKey())) continue;
            try (var peer = connect(entry.getValue()); var query = peer.prepareStatement("SELECT IS_USED_LOCK(?)")) {
                query.setQueryTimeout(5);
                query.setString(1, challenge);
                try (var rows = query.executeQuery()) {
                    if (!rows.next() || rows.getLong(1) != holder || rows.wasNull())
                        throw new IllegalArgumentException("MYSQL_TARGET_MIGRATION_SERVER_MISMATCH");
                }
            }
        }
    }

    private static String schemaName(String name, boolean folded) {
        return folded ? name.toLowerCase(Locale.ROOT) : name;
    }

    private static List<ObjectName> inventory(Connection db, Set<String> metadata, Set<String> destinations,
                                              boolean legacy) throws SQLException {
        var result = new ArrayList<ObjectName>();
        for (String schema : metadata) {
            var tables = catalog(db, schema, RECEIPT_NAMES);
            for (String suffix : new TreeSet<>(RECEIPTS)) {
                var object = new ObjectName(schema, LEGACY + suffix, CURRENT + suffix);
                if (include(tables, object, legacy)) result.add(object);
                else if ("job".equals(suffix) || "table".equals(suffix))
                    throw new IllegalStateException("MYSQL_TARGET_MIGRATION_LAYOUT_NOT_FOUND");
            }
        }
        for (String scope : destinations) {
            var object = new ObjectName(scope, TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE);
            if (include(catalog(db, scope, List.of(object.legacy, object.current)), object, legacy)) result.add(object);
        }
        return result;
    }

    private static boolean include(Map<String,Boolean> catalog, ObjectName name, boolean legacy) {
        if (catalog.containsKey(legacy ? name.current : name.legacy)) throw new IllegalStateException(COLLISION);
        Boolean safe = catalog.get(legacy ? name.legacy : name.current);
        if (Boolean.FALSE.equals(safe)) throw new IllegalStateException(UNSUPPORTED);
        return Boolean.TRUE.equals(safe);
    }

    private static Map<String,Boolean> catalog(Connection db, String schema, List<String> names) throws SQLException {
        var result = new TreeMap<String,Boolean>();
        String markers = String.join(",", Collections.nCopies(names.size(), "?"));
        try (var query = db.prepareStatement("""
                SELECT TABLE_NAME,TABLE_TYPE,ENGINE,TABLE_COLLATION FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?)
                AND TABLE_NAME IN (%s)
                """.formatted(markers))) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, schema);
            for (int i = 0; i < names.size(); i++) query.setString(i + 3, names.get(i));
            try (var rows = query.executeQuery()) {
                while (rows.next()) result.put(rows.getString(1), "BASE TABLE".equals(rows.getString(2))
                        && "InnoDB".equals(rows.getString(3)) && "utf8mb4_bin".equals(rows.getString(4)));
            }
        }
        return result;
    }

    private static void verifyJobs(Connection db, Set<String> metadata, Map<MemberKey,Member> members, Map<MemberKey,Cut> cuts,
                                   boolean folded, boolean legacy) throws SQLException {
        var found = new HashSet<MemberKey>();
        for (String schema : metadata) {
            var job = new ObjectName(schema, LEGACY + "job", CURRENT + "job");
            try (var query = db.createStatement(); var rows = query.executeQuery(
                    "SELECT pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq FROM " + job.qualified(legacy))) {
                while (rows.next()) {
                    var key = new MemberKey(rows.getString(1), rows.getString(2));
                    var member = members.get(key);
                    if (member == null || !schema.equals(schemaName(member.target.metadataSchema, folded)) || !found.add(key))
                        throw new IllegalStateException(SHARED);
                    Cut cut = cuts.get(key);
                    if (!member.fingerprint().equals(rows.getString(3)) || !cut.task().get("generation").equals(rows.getString(4)))
                        throw new IllegalStateException("MYSQL_TARGET_MIGRATION_IDENTITY_MISMATCH");
                    long epoch = rows.getLong(5);
                    if (rows.wasNull() || epoch < 0 || epoch > (long) cut.task().get("epoch"))
                        throw new IllegalStateException(CHECKPOINT);
                    long acknowledged = rows.getLong(6);
                    if (rows.wasNull() || acknowledged < 0 || acknowledged != cut.subscriber().acknowledged
                            || acknowledged >= (long) cut.task().get("next")) throw new IllegalStateException(CHECKPOINT);
                }
            }
        }
        if (found.size() != members.size()) throw new IllegalStateException("MYSQL_TARGET_MIGRATION_SUBSCRIPTION_MISSING");
    }

    private static String proof(Connection db, List<ObjectName> objects, Map<MemberKey,Member> members,
                                Map<MemberKey,Cut> cuts, boolean folded, boolean legacy) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        if (cuts.size() == 1) {
            Cut cut = cuts.values().iterator().next();
            add(digest, Codec.encode(List.of(cut.task(), cut.subscriber())));
        } else {
            add(digest, Codec.encode(cuts.values()));
        }
        for (ObjectName object : objects) {
            add(digest, Codec.encode(object));
            try (var query = db.createStatement()) {
                // Read rows in primary-key order without buffering the entire table in Connector/J.
                query.setFetchSize(Integer.MIN_VALUE);
                var keys = primaryKey(db, object, legacy);
                try (var rows = query.executeQuery("SELECT * FROM " + object.qualified(legacy) + " ORDER BY " + String.join(", ", keys))) {
                    while (rows.next()) {
                        int count = rows.getMetaData().getColumnCount();
                        var values = new ArrayList<String>(count);
                        for (int i = 1; i <= count; i++) values.add(rows.getString(i));
                        var key = new MemberKey(rows.getString("pipeline_id"), rows.getString("subscription_id"));
                        var member = members.get(key);
                        if (member == null) throw new IllegalStateException(SHARED);
                        if (TargetOwnership.TABLE.equals(object.legacy)) {
                            if (!cuts.get(key).task().get("generation").equals(rows.getString("generation"))
                                    || member.target.routing().namespaces().stream().noneMatch(scope -> object.schema.equals(schemaName(scope, folded))))
                                throw new IllegalStateException(SHARED);
                        } else if (!object.schema.equals(schemaName(member.target.metadataSchema, folded))) {
                            throw new IllegalStateException(SHARED);
                        }
                        add(digest, Codec.encode(values));
                    }
                }
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static List<String> primaryKey(Connection db, ObjectName object, boolean legacy) throws SQLException {
        var keys = new ArrayList<String>();
        try (var query = db.prepareStatement("""
                SELECT COLUMN_NAME FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?)
                AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX
                """)) {
            query.setString(1, object.schema);
            query.setString(2, object.schema);
            query.setString(3, legacy ? object.legacy : object.current);
            try (var rows = query.executeQuery()) {
                while (rows.next()) keys.add(Sql.mysql(rows.getString(1)));
            }
        }
        if (keys.isEmpty()) throw new IllegalStateException(UNSUPPORTED);
        return keys;
    }

    private static void add(MessageDigest digest, String value) {
        digest.update(value.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
    }
}

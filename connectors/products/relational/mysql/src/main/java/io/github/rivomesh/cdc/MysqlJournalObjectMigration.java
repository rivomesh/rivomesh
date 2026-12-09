package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JournalStoreProvider.OfflineLayout;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Offline migration for an external MySQL InnoDB journal. */
public final class MysqlJournalObjectMigration implements OfflineLayout {
    private static final String CURRENT = JournalObjectNames.CURRENT_PREFIX;
    private static final String LEGACY = JournalObjectNames.LEGACY_PREFIX;

    @Override public String product() { return "MYSQL"; }

    @Override public String driver() { return "com.mysql.cj.jdbc.Driver"; }

    private record Layout(String prefix, List<String> tables) {
        String table(String schema, String suffix) {
            return MysqlLayoutSql.quote(schema) + "." + MysqlLayoutSql.quote(prefix + suffix);
        }
    }

    private record Cut(Map<String,Object> job, List<Journal.Subscription> subscriptions) {
        Map<String,Long> acknowledgments() {
            Map<String,Long> result = new TreeMap<>();
            for (var subscription : subscriptions) result.put(subscription.id, subscription.acknowledged);
            return result;
        }
    }

    private record Peers(List<List<String>> jobs, List<List<String>> subscriptions) {}

    @Override public void requireCurrentLayout(Connection connection, String schema, Set<String> suffixes) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT TABLE_NAME FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?)
                  AND (LEFT(TABLE_NAME,4)=? OR TABLE_NAME=?)
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, schema);
            query.setString(3, LEGACY);
            query.setString(4, CURRENT + "job");
            boolean legacy = false, current = false;
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (name.startsWith(LEGACY) && suffixes.contains(name.substring(LEGACY.length()))) legacy = true;
                    if ((CURRENT + "job").equals(name)) current = true;
                }
            }
            if (legacy) throw new IllegalStateException(current ? "MYSQL_JOURNAL_MIGRATION_NAME_COLLISION"
                    : "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED");
            if (current && indexExists(connection, schema, CURRENT, LEGACY))
                throw new IllegalStateException("JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED");
        }
    }

    @Override public Result migrate(Connection db, Scope scope, Access original, Access candidate,
                                    Runnable authorize) throws Exception {
        String pipelineId = scope.pipelineId(), schema = scope.namespace();
        Set<String> suffixes = scope.tables();
        String source = scope.sourcePrefix(), destination = scope.destinationPrefix();
        String rollbackReceipt = scope.rollbackReceipt();
        boolean shared = scope.shared();
        try (var ddl = db.createStatement()) {
            MysqlLayoutSql.requireSupportedServer(db, "MYSQL_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
            ddl.execute("SET SESSION lock_wait_timeout=5");
            var before = inventory(db, schema, suffixes);
            ddl.execute("LOCK TABLES " + before.tables.stream().map(name -> before.table(schema, name) + " WRITE")
                    .collect(Collectors.joining(", ")));
            if (!before.equals(inventory(db, schema, suffixes)))
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CATALOG_CHANGED");
            MysqlLayoutSql.requireNoDependentViews(db, schema, before.prefix, "MYSQL_JOURNAL_MIGRATION_DEPENDENT_VIEW");

            var currentJournal = before.prefix.equals(source) ? original : candidate;
            var cut = checkpoint(db, currentJournal, pipelineId);
            var peers = peers(db, currentJournal, pipelineId, shared);
            String proof = proof(schema, before, cut, peers);
            if (rollbackReceipt != null && !rollbackReceipt.equals(proof))
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");

            boolean oldIndex = indexExists(db, schema, before.prefix, source);
            boolean newIndex = indexExists(db, schema, before.prefix, destination);
            if (oldIndex == newIndex)
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_IDENTITY_INDEX_UNEXPECTED");
            var after = new Layout(destination, before.tables);
            if (before.prefix.equals(source)) {
                if (authorize != null) authorize.run();
                ddl.execute("RENAME TABLE " + before.tables.stream()
                        .map(name -> before.table(schema, name) + " TO " + after.table(schema, name))
                        .collect(Collectors.joining(", ")));
            }
            // The table rename and index rename commit independently in MySQL. On a lost
            // response, the same command resumes from the observed table and index names.
            if (oldIndex) {
                if (authorize != null) authorize.run();
                ddl.execute("ALTER TABLE " + after.table(schema, "identity") + " RENAME INDEX "
                        + MysqlLayoutSql.quote(source + "identity_hash") + " TO " + MysqlLayoutSql.quote(destination + "identity_hash"));
            }
            if (!after.equals(inventory(db, schema, suffixes)) || !indexExists(db, schema, destination, destination)
                    || !proof.equals(proof(schema, after, checkpoint(db, candidate, pipelineId), peers(db, candidate, pipelineId, shared))))
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");
            return new Result(pipelineId, schema, destination, (String) cut.job.get("generation"),
                    (long) cut.job.get("next") - 1, (long) cut.job.get("normalized"), cut.acknowledgments(), proof,
                    Math.addExact(1, peers.jobs.size()));
        } catch (SQLException failure) {
            if (failure.getErrorCode() == 1205)
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_LOCK_UNAVAILABLE", failure);
            throw failure;
        }
    }

    private static Layout inventory(Connection db, String schema, Set<String> suffixes) throws SQLException {
        List<String> current = new ArrayList<>(), legacy = new ArrayList<>();
        try (var query = db.prepareStatement("""
                SELECT TABLE_NAME,TABLE_TYPE,ENGINE,TABLE_COLLATION FROM information_schema.TABLES
                WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?) ORDER BY TABLE_NAME
                """)) {
            query.setString(1, schema);
            query.setString(2, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    String prefix = name.startsWith(CURRENT) ? CURRENT : name.startsWith(LEGACY) ? LEGACY : null;
                    if (prefix == null || !suffixes.contains(name.substring(prefix.length()))
                            || !"BASE TABLE".equals(rows.getString(2)) || !"InnoDB".equalsIgnoreCase(rows.getString(3))
                            || !"utf8mb4_bin".equals(rows.getString(4)))
                        throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_DEDICATED_SCHEMA_REQUIRED");
                    (prefix.equals(CURRENT) ? current : legacy).add(name.substring(prefix.length()));
                }
            }
        }
        if (!current.isEmpty() && !legacy.isEmpty())
            throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_NAME_COLLISION");
        if (current.contains("job")) return new Layout(CURRENT, current);
        if (legacy.contains("job")) return new Layout(LEGACY, legacy);
        throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_LAYOUT_NOT_FOUND");
    }

    private static boolean indexExists(Connection db, String schema, String tablePrefix, String indexPrefix) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT 1 FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?)
                  AND TABLE_NAME=? AND INDEX_NAME=? LIMIT 1
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, schema);
            query.setString(3, tablePrefix + "identity");
            query.setString(4, indexPrefix + "identity_hash");
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static Cut checkpoint(Connection db, Access journal, String pipelineId) throws Exception {
        journal.verifyIdentity(db);
        var job = journal.locked(db);
        if (job.get("owner") != null && (long) job.get("lease") > journal.now(db))
            throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
        var subscriptions = journal.subscriptions(db);
        long next = (long) job.get("next"), normalized = (long) job.get("normalized");
        if (next < 1 || normalized < 0 || normalized >= next
                || subscriptions.stream().anyMatch(sub -> sub.acknowledged < 0 || sub.acknowledged >= next))
            throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
        requireValidTail(db, journal, pipelineId, next);
        return new Cut(new TreeMap<>(job), subscriptions);
    }

    private static Peers peers(Connection db, Access journal, String pipelineId, boolean shared) throws SQLException {
        long now = journal.now(db);
        var nextByTask = new TreeMap<String,Long>();
        var jobs = new ArrayList<List<String>>();
        var subscriptions = new ArrayList<List<String>>();
        try (var query = db.prepareStatement("SELECT * FROM " + journal.table("job") + " WHERE pipeline_id<>? ORDER BY pipeline_id")) {
            query.setString(1, pipelineId);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (!shared) throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_SHARED_NAMESPACE");
                    if (rows.getString("owner") != null && rows.getLong("lease_until") > now)
                        throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
                    long next = rows.getLong("next_seq"), normalized = rows.getLong("normalized_seq");
                    if (next < 1 || normalized < 0 || normalized >= next)
                        throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
                    nextByTask.put(rows.getString("pipeline_id"), next);
                    jobs.add(row(rows));
                }
            }
        }
        try (var query = db.prepareStatement("SELECT * FROM " + journal.table("subscription")
                + " WHERE pipeline_id<>? ORDER BY pipeline_id,subscription_id")) {
            query.setString(1, pipelineId);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var next = nextByTask.get(rows.getString("pipeline_id"));
                    long acknowledged = rows.getLong("acknowledged");
                    if (next == null || acknowledged < 0 || acknowledged >= next)
                        throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
                    subscriptions.add(row(rows));
                }
            }
        }
        for (var task : nextByTask.entrySet()) requireValidTail(db, journal, task.getKey(), task.getValue());
        return new Peers(jobs, subscriptions);
    }

    private static List<String> row(ResultSet rows) throws SQLException {
        int count = rows.getMetaData().getColumnCount();
        var values = new ArrayList<String>(count);
        for (int column = 1; column <= count; column++) values.add(rows.getString(column));
        return values;
    }

    private static void requireValidTail(Connection db, Access journal, String task, long next) throws SQLException {
        try (var query = db.prepareStatement("SELECT 1 FROM " + journal.table("log")
                + " WHERE pipeline_id=? AND stream_seq>=? LIMIT 1")) {
            query.setString(1, task);
            query.setLong(2, next);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
            }
        }
    }

    private static String proof(String schema, Layout layout, Cut cut, Peers peers) {
        return Codec.sha256(Codec.encode(List.of(schema, layout.tables, cut, peers)));
    }
}

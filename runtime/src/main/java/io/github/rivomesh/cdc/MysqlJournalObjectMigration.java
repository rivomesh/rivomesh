package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Offline migration for an external MySQL InnoDB journal. */
public final class MysqlJournalObjectMigration {
    private static final String CURRENT = JdbcJournal.OBJECT_PREFIX;
    private static final String LEGACY = JdbcJournal.LEGACY_OBJECT_PREFIX;

    private MysqlJournalObjectMigration() {}

    public record Result(String pipelineId, String namespace, String prefix, String generation, long lastSequence,
                         long normalizedSequence, Map<String,Long> acknowledgments, String checkpointSha256,
                         int affectedTasks) {}

    private record Layout(String prefix, List<String> tables) {
        String table(String schema, String suffix) {
            return Sql.mysql(schema) + "." + Sql.mysql(prefix + suffix);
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

    static void requireCurrentLayout(Connection connection, String schema) throws SQLException {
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
                    if (name.startsWith(LEGACY) && JdbcJournal.MIGRATABLE_TABLES.contains(name.substring(LEGACY.length()))) legacy = true;
                    if ((CURRENT + "job").equals(name)) current = true;
                }
            }
            if (legacy) throw new IllegalStateException(current ? "MYSQL_JOURNAL_MIGRATION_NAME_COLLISION"
                    : "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED");
            if (current && indexExists(connection, schema, CURRENT, LEGACY))
                throw new IllegalStateException("JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED");
        }
    }

    public static Result migrate(PipelineConfig config, String rollbackReceipt, boolean shared) throws Exception {
        return migrate(config, rollbackReceipt, shared, null);
    }

    public static boolean supportsManaged(PipelineConfig config) {
        return "EXTERNAL".equals(config.journal.mode) && config.journal.product == TargetProduct.MYSQL
                && config.journal.writerAssignment == null && !config.journal.managedWriter
                && !config.journal.replicateLocalJournal && !config.journal.splitStoreHandoff;
    }

    /** Each DDL statement commits separately. After interruption the saved request rechecks the layout. */
    public static Result migrateManaged(PipelineConfig config, Runnable authorize) throws Exception {
        if (!supportsManaged(config))
            throw new IllegalArgumentException("MYSQL_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
        java.util.Objects.requireNonNull(authorize).run();
        return migrate(config, null, false, authorize);
    }

    private static Result migrate(PipelineConfig config, String rollbackReceipt, boolean shared,
                                  Runnable authorize) throws Exception {
        if (!"EXTERNAL".equals(config.journal.mode) || config.journal.product != TargetProduct.MYSQL
                || config.journal.writerAssignment != null || config.journal.managedWriter)
            throw new IllegalArgumentException("MYSQL_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
        if (rollbackReceipt != null && !rollbackReceipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("MYSQL_JOURNAL_MIGRATION_RECEIPT_INVALID");
        String source = rollbackReceipt == null ? LEGACY : CURRENT;
        String destination = rollbackReceipt == null ? CURRENT : LEGACY;
        String schema = config.journal.namespace;
        try (var original = JdbcJournal.openForMysqlMigration(config.existingJournalSettings(), source);
             var candidate = JdbcJournal.openForMysqlMigration(config.existingJournalSettings(), destination);
             var db = original.connect(); var ddl = db.createStatement()) {
            requireSupportedServer(db, "MYSQL_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
            ddl.execute("SET SESSION lock_wait_timeout=5");
            var before = inventory(db, schema);
            ddl.execute("LOCK TABLES " + before.tables.stream().map(name -> before.table(schema, name) + " WRITE")
                    .collect(Collectors.joining(", ")));
            if (!before.equals(inventory(db, schema)))
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CATALOG_CHANGED");
            requireNoDependentViews(db, schema, before.prefix, "MYSQL_JOURNAL_MIGRATION_DEPENDENT_VIEW");

            var currentJournal = before.prefix.equals(source) ? original : candidate;
            var cut = checkpoint(db, currentJournal, config);
            var peers = peers(db, currentJournal, shared);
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
                        + Sql.mysql(source + "identity_hash") + " TO " + Sql.mysql(destination + "identity_hash"));
            }
            if (!after.equals(inventory(db, schema)) || !indexExists(db, schema, destination, destination)
                    || !proof.equals(proof(schema, after, checkpoint(db, candidate, config), peers(db, candidate, shared))))
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");
            return new Result(config.pipelineId, schema, destination, (String) cut.job.get("generation"),
                    (long) cut.job.get("next") - 1, (long) cut.job.get("normalized"), cut.acknowledgments(), proof,
                    Math.addExact(1, peers.jobs.size()));
        } catch (SQLException failure) {
            if (failure.getErrorCode() == 1205)
                throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_LOCK_UNAVAILABLE", failure);
            throw failure;
        }
    }

    static void requireSupportedServer(Connection db, String unsupported) throws SQLException {
        try (var query = db.createStatement(); var rows = query.executeQuery("SELECT VERSION()")) {
            if (!rows.next()) throw new IllegalStateException(unsupported);
            String version = rows.getString(1);
            var match = java.util.regex.Pattern.compile("^(\\d+)\\.(\\d+)\\.(\\d+)").matcher(version);
            if (version.toLowerCase(java.util.Locale.ROOT).contains("mariadb") || !match.find()
                    || Integer.parseInt(match.group(1)) < 8
                    || match.group(1).equals("8") && match.group(2).equals("0") && Integer.parseInt(match.group(3)) < 13)
                throw new IllegalStateException(unsupported);
        }
    }

    private static Layout inventory(Connection db, String schema) throws SQLException {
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
                    if (prefix == null || !JdbcJournal.MIGRATABLE_TABLES.contains(name.substring(prefix.length()))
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

    static void requireNoDependentViews(Connection db, String schema, String prefix, String dependent) throws SQLException {
        try (var query = db.prepareStatement("""
                SELECT 1 FROM information_schema.VIEW_TABLE_USAGE
                WHERE TABLE_SCHEMA=? AND (@@lower_case_table_names<>0 OR BINARY TABLE_SCHEMA=BINARY ?)
                  AND LEFT(TABLE_NAME,?)=? LIMIT 1
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, schema);
            query.setInt(3, prefix.length());
            query.setString(4, prefix);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException(dependent);
            }
        }
    }

    private static Cut checkpoint(Connection db, JdbcJournal journal, PipelineConfig config) throws Exception {
        journal.verifyIdentity(db, config.fingerprint(), config.subscribers());
        var job = journal.locked(db);
        if (job.get("owner") != null && (long) job.get("lease") > journal.now(db))
            throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
        var subscriptions = journal.subscriptions(db);
        long next = (long) job.get("next"), normalized = (long) job.get("normalized");
        if (next < 1 || normalized < 0 || normalized >= next
                || subscriptions.stream().anyMatch(sub -> sub.acknowledged < 0 || sub.acknowledged >= next))
            throw new IllegalStateException("MYSQL_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
        requireValidTail(db, journal, config.pipelineId, next);
        return new Cut(new TreeMap<>(job), subscriptions);
    }

    private static Peers peers(Connection db, JdbcJournal journal, boolean shared) throws SQLException {
        long now = journal.now(db);
        var nextByTask = new TreeMap<String,Long>();
        var jobs = new ArrayList<List<String>>();
        var subscriptions = new ArrayList<List<String>>();
        try (var query = db.prepareStatement("SELECT * FROM " + journal.table("job") + " WHERE pipeline_id<>? ORDER BY pipeline_id")) {
            query.setString(1, journal.settings.pipelineId);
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
            query.setString(1, journal.settings.pipelineId);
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

    private static void requireValidTail(Connection db, JdbcJournal journal, String task, long next) throws SQLException {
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

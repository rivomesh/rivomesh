package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Transactional object rename for a stopped PostgreSQL or Gauss journal namespace. */
public final class PostgresJournalObjectMigration {
    private static final String CURRENT = JdbcJournal.OBJECT_PREFIX;
    private static final String LEGACY = JdbcJournal.LEGACY_OBJECT_PREFIX;

    private PostgresJournalObjectMigration() {}

    public record Result(String pipelineId, String namespace, String prefix, String generation,
                         long lastSequence, long normalizedSequence, Map<String,Long> acknowledgments,
                         String checkpointSha256, int affectedTasks) {}

    private record Relation(long oid, String name, char kind) {}
    private record Constraint(long oid, long table, String name) {}
    private record Catalog(List<Relation> tables, List<Relation> indexes, List<Constraint> constraints) {
        Catalog renamed(String from, String to) {
            return new Catalog(tables.stream().map(table -> renamed(table, from, to)).toList(),
                    indexes.stream().map(index -> renamed(index, from, to)).toList(),
                    constraints.stream().map(constraint -> new Constraint(constraint.oid, constraint.table,
                            rename(constraint.name, from, to))).toList());
        }

        private static Relation renamed(Relation relation, String from, String to) {
            return new Relation(relation.oid, rename(relation.name, from, to), relation.kind);
        }
    }

    private record Checkpoint(Map<String,Object> job, List<Journal.Subscription> subscriptions) {
        Map<String,Long> acknowledgments() {
            Map<String,Long> result = new TreeMap<>();
            for (var subscription : subscriptions) result.put(subscription.id, subscription.acknowledged);
            return result;
        }
    }

    private record Peers(List<List<String>> jobs, List<List<String>> subscriptions) {}

    static void requireCurrentLayout(Connection connection, String namespace) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT c.relname FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname IN (?,?)
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, namespace);
            query.setString(2, LEGACY + "job");
            query.setString(3, CURRENT + "job");
            boolean legacy = false, current = false;
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if ((LEGACY + "job").equals(rows.getString(1))) legacy = true;
                    else current = true;
                }
            }
            if (legacy) throw new IllegalStateException(current ? "POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION"
                    : "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED");
        }
    }

    /** Rollback requires the receipt from migration and a checkpoint that has not changed. */
    public static Result migrate(PipelineConfig config, String rollbackReceipt, boolean shared) throws Exception {
        return migrate(config, rollbackReceipt, shared, null);
    }

    /** A persisted console operation can safely resume if its database transaction already committed. */
    public static Result migrateManaged(PipelineConfig config, Runnable authorize) throws Exception {
        if (!supportsManaged(config))
            throw new IllegalArgumentException("POSTGRES_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
        java.util.Objects.requireNonNull(authorize).run();
        return migrate(config, null, false, authorize);
    }

    public static boolean supportsManaged(PipelineConfig config) {
        var journal = config.journal;
        return "EXTERNAL".equals(journal.mode)
                && (journal.product == TargetProduct.POSTGRESQL || journal.product == TargetProduct.GAUSS)
                && journal.writerAssignment == null && !journal.managedWriter
                && !journal.replicateLocalJournal && !journal.splitStoreHandoff;
    }

    private static Result migrate(PipelineConfig config, String rollbackReceipt, boolean shared,
                                  Runnable authorize) throws Exception {
        boolean gauss = config.journal.product == TargetProduct.GAUSS;
        if (!"EXTERNAL".equals(config.journal.mode) || (!gauss && config.journal.product != TargetProduct.POSTGRESQL))
            throw new IllegalArgumentException("POSTGRES_JOURNAL_MIGRATION_PROFILE_UNSUPPORTED");
        if (rollbackReceipt != null && !rollbackReceipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("POSTGRES_JOURNAL_MIGRATION_RECEIPT_INVALID");
        boolean rollback = rollbackReceipt != null;
        String from = rollback ? CURRENT : LEGACY, to = rollback ? LEGACY : CURRENT;
        String schema = config.journal.namespace;
        try (var original = JdbcJournal.openForPostgresMigration(config.existingJournalSettings(), from);
             var candidate = JdbcJournal.openForPostgresMigration(config.existingJournalSettings(), to);
             var db = original.connect(); var ddl = db.createStatement()) {
            if (gauss && !PostgresTargetObjectMigration.openGauss(db)) GaussLegacyTargetLayout.requireEngine(db);
            db.setAutoCommit(false);
            // openGauss reserves lockwait_timeout for administrators. The table lock itself uses NOWAIT.
            if (!gauss) ddl.execute("SET LOCAL lock_timeout='5s'");
            ddl.execute("SET LOCAL statement_timeout='30s'");
            if (authorize != null && !hasRelation(db, schema, LEGACY + "job")) {
                Catalog current = inventory(db, schema, CURRENT, LEGACY);
                lockCatalog(db, ddl, schema, CURRENT, LEGACY, current);
                Checkpoint cut = checkpoint(db, config, candidate);
                Peers members = peers(db, candidate, false);
                String digest = proof(schema, cut, current, members);
                authorize.run();
                db.commit();
                return result(config, CURRENT, cut, digest, members);
            }
            Catalog before = inventory(db, schema, from, to);
            lockCatalog(db, ddl, schema, from, to, before);
            Checkpoint cut = checkpoint(db, config, original);
            Peers peers = peers(db, original, shared);
            String digest = proof(schema, cut, before.renamed(from, CURRENT), peers);
            if (rollback && !rollbackReceipt.equals(digest))
                throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");

            Map<Long,String> tableNames = new LinkedHashMap<>();
            before.tables.forEach(table -> tableNames.put(table.oid, table.name));
            for (Constraint constraint : before.constraints) {
                String next = rename(constraint.name, from, to);
                if (!next.equals(constraint.name)) ddl.execute("ALTER TABLE " + qualified(schema, tableNames.get(constraint.table))
                        + " RENAME CONSTRAINT " + Sql.pg(constraint.name) + " TO " + Sql.pg(next));
            }
            // PostgreSQL renames the backing index with a constraint. Refresh before renaming independent indexes.
            for (Relation index : indexes(db, schema, tableNames.keySet())) {
                String next = rename(index.name, from, to);
                if (!next.equals(index.name)) ddl.execute("ALTER INDEX " + qualified(schema, index.name)
                        + " RENAME TO " + Sql.pg(next));
            }
            for (Relation table : before.tables) ddl.execute("ALTER TABLE " + qualified(schema, table.name)
                    + " RENAME TO " + Sql.pg(rename(table.name, from, to)));
            Catalog after = inventory(db, schema, to, from);
            Checkpoint verified = checkpoint(db, config, candidate);
            if (!before.renamed(from, to).equals(after)
                    || !digest.equals(proof(schema, verified, after.renamed(to, CURRENT), peers(db, candidate, shared))))
                throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_CHANGED");
            if (authorize != null) authorize.run();
            db.commit();
            return result(config, to, cut, digest, peers);
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState()))
                throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED", failure);
            if (Set.of("42P07", "42710", "42701").contains(String.valueOf(failure.getSQLState())))
                throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION", failure);
            throw failure;
        }
    }

    private static void lockCatalog(Connection db, java.sql.Statement ddl, String schema,
                                    String active, String other, Catalog catalog) throws SQLException {
        String tables = catalog.tables.stream().map(table -> qualified(schema, table.name)).collect(Collectors.joining(", "));
        ddl.execute("LOCK TABLE " + tables + " IN ACCESS EXCLUSIVE MODE NOWAIT");
        if (!catalog.equals(inventory(db, schema, active, other)))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_CATALOG_CHANGED");
    }

    private static boolean hasRelation(Connection db, String schema, String name) throws SQLException {
        try (var query = db.prepareStatement("SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n"
                + " ON n.oid=c.relnamespace WHERE n.nspname=? AND c.relname=?")) {
            query.setString(1, schema);
            query.setString(2, name);
            try (var rows = query.executeQuery()) { return rows.next(); }
        }
    }

    private static Result result(PipelineConfig config, String prefix, Checkpoint cut, String digest, Peers peers) {
        return new Result(config.pipelineId, config.journal.namespace, prefix, (String)cut.job.get("generation"),
                (long)cut.job.get("next") - 1, (long)cut.job.get("normalized"), cut.acknowledgments(), digest,
                Math.addExact(1, peers.jobs.size()));
    }

    private static Checkpoint checkpoint(Connection db, PipelineConfig config, JdbcJournal journal) throws Exception {
        journal.verifyIdentity(db, config.fingerprint(), config.subscribers());
        var job = journal.locked(db);
        if (job.get("owner") != null && (long)job.get("lease") > journal.now(db))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
        var subscriptions = journal.subscriptions(db);
        long next = (long)job.get("next"), normalized = (long)job.get("normalized");
        if (next < 1 || normalized < 0 || normalized >= next
                || subscriptions.stream().anyMatch(sub -> sub.acknowledged < 0 || sub.acknowledged >= next))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
        try (var query = db.prepareStatement("SELECT 1 FROM " + journal.table("log")
                + " WHERE pipeline_id=? AND stream_seq>=? LIMIT 1")) {
            query.setString(1, config.pipelineId);
            query.setLong(2, next);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
            }
        }
        return new Checkpoint(new TreeMap<>(job), subscriptions);
    }

    private static Peers peers(Connection db, JdbcJournal journal, boolean shared) throws SQLException {
        String jobs = journal.table("job"), subscriptions = journal.table("subscription"), log = journal.table("log");
        String task = journal.settings.pipelineId;
        try (var query = db.prepareStatement("SELECT 1 FROM " + jobs + " WHERE pipeline_id<>? LIMIT 1")) {
            query.setString(1, task);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return new Peers(List.of(), List.of());
                if (!shared) throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_SHARED_NAMESPACE");
            }
        }
        long now = journal.now(db);
        try (var query = db.prepareStatement("SELECT 1 FROM " + jobs + " WHERE pipeline_id<>?"
                + " AND owner IS NOT NULL AND lease_until>? LIMIT 1")) {
            query.setString(1, task);
            query.setLong(2, now);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
            }
        }
        requireEmpty(db, "SELECT 1 FROM " + jobs + " j WHERE next_seq<1 OR normalized_seq<0 OR normalized_seq>=next_seq"
                + " OR EXISTS (SELECT 1 FROM " + log + " l WHERE l.pipeline_id=j.pipeline_id AND l.stream_seq>=j.next_seq) LIMIT 1");
        requireEmpty(db, "SELECT 1 FROM " + subscriptions + " s LEFT JOIN " + jobs + " j ON s.pipeline_id=j.pipeline_id"
                + " WHERE j.pipeline_id IS NULL OR s.acknowledged<0 OR s.acknowledged>=j.next_seq LIMIT 1");
        return new Peers(peerRows(db, jobs, task, "pipeline_id"), peerRows(db, subscriptions, task, "pipeline_id,subscription_id"));
    }

    private static void requireEmpty(Connection db, String sql) throws SQLException {
        try (var query = db.createStatement(); var rows = query.executeQuery(sql)) {
            if (rows.next()) throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_INVALID");
        }
    }

    private static List<List<String>> peerRows(Connection db, String table, String pipeline, String order) throws SQLException {
        List<List<String>> result = new ArrayList<>();
        try (var query = db.prepareStatement("SELECT * FROM " + table + " WHERE pipeline_id<>? ORDER BY " + order)) {
            query.setString(1, pipeline);
            try (var rows = query.executeQuery()) {
                int columns = rows.getMetaData().getColumnCount();
                while (rows.next()) {
                    List<String> row = new ArrayList<>(columns);
                    for (int i = 1; i <= columns; i++) row.add(rows.getString(i));
                    result.add(row);
                }
            }
        }
        return result;
    }

    private static Catalog inventory(Connection db, String schema, String prefix, String other) throws SQLException {
        List<Relation> tables = new ArrayList<>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,c.relpersistence FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? ORDER BY c.oid
                """)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(2);
                    char kind = rows.getString(3).charAt(0);
                    if (name.startsWith(other) && JdbcJournal.MIGRATABLE_TABLES.contains(name.substring(other.length())))
                        throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION");
                    if (!name.startsWith(prefix) || kind == 'i') continue;
                    if (!JdbcJournal.MIGRATABLE_TABLES.contains(name.substring(prefix.length())) || kind != 'r' || !"p".equals(rows.getString(4)))
                        throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_UNSUPPORTED_OBJECT");
                    tables.add(new Relation(rows.getLong(1), name, kind));
                }
            }
        }
        if (tables.stream().noneMatch(table -> table.name.equals(prefix + "job")))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_LAYOUT_NOT_FOUND");
        Set<Long> tableIds = tables.stream().map(Relation::oid).collect(Collectors.toSet());
        List<Constraint> constraints = new ArrayList<>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.conrelid,c.conname FROM pg_catalog.pg_constraint c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.connamespace WHERE n.nspname=? ORDER BY c.oid
                """)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) if (tableIds.contains(rows.getLong(2)))
                    constraints.add(new Constraint(rows.getLong(1), rows.getLong(2), rows.getString(3)));
            }
        }
        List<Relation> indexes = indexes(db, schema, tableIds);
        if (indexes.stream().anyMatch(index -> index.name.startsWith(other))
                || constraints.stream().anyMatch(constraint -> constraint.name.startsWith(other)))
            throw new IllegalStateException("POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION");
        return new Catalog(tables, indexes, constraints);
    }

    private static List<Relation> indexes(Connection db, String schema, Set<Long> tables) throws SQLException {
        List<Relation> indexes = new ArrayList<>();
        try (var query = db.prepareStatement("""
                SELECT c.oid,c.relname,c.relkind,i.indrelid FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? ORDER BY c.oid
                """)) {
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                while (rows.next()) if (tables.contains(rows.getLong(4)))
                    indexes.add(new Relation(rows.getLong(1), rows.getString(2), rows.getString(3).charAt(0)));
            }
        }
        return indexes;
    }

    private static String proof(String schema, Checkpoint cut, Catalog catalog, Peers peers) {
        return Codec.sha256(Codec.encode(peers.jobs.isEmpty() ? List.of(schema, cut, catalog) : List.of(schema, cut, catalog, peers)));
    }

    private static String rename(String name, String from, String to) {
        return name.startsWith(from) ? to + name.substring(from.length()) : name;
    }

    private static String qualified(String schema, String name) {
        return Sql.pg(schema) + "." + Sql.pg(name);
    }
}

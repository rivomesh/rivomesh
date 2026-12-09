package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JournalStoreProvider.ObjectCatalog;
import io.github.rivomesh.api.JournalStoreProvider.ObjectMigration;
import io.github.rivomesh.api.JournalStoreProvider.OfflineLayout;
import io.github.rivomesh.cdc.JournalStores.MigrationProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Transactional object rename for a stopped journal namespace with a native object migration profile. */
public final class JournalObjectMigration {
    private static final String CURRENT = JdbcJournal.OBJECT_PREFIX;
    private static final String LEGACY = JdbcJournal.LEGACY_OBJECT_PREFIX;

    private JournalObjectMigration() {}

    public record Result(String pipelineId, String namespace, String prefix, String generation,
                         long lastSequence, long normalizedSequence, Map<String,Long> acknowledgments,
                         String checkpointSha256, int affectedTasks) {}

    private record Checkpoint(Map<String,Object> job, List<Journal.Subscription> subscriptions) {
        Map<String,Long> acknowledgments() {
            Map<String,Long> result = new TreeMap<>();
            for (var subscription : subscriptions) result.put(subscription.id, subscription.acknowledged);
            return result;
        }
    }

    private record Peers(List<List<String>> jobs, List<List<String>> subscriptions) {}

    /** Rollback requires the receipt from migration and a checkpoint that has not changed. */
    public static Result migrate(PipelineConfig config, String rollbackReceipt, boolean shared) throws Exception {
        return migrate(config, rollbackReceipt, shared, null);
    }

    public static Result migrate(PipelineConfig config, MigrationProfile requested, String rollbackReceipt,
                                 boolean shared) throws Exception {
        var configured = JournalStores.migration(config.journal.productId());
        if (configured == null || requested.offlineLayout() != configured.offlineLayout()
                || requested.offlineLayout() && !requested.equals(configured))
            throw new IllegalArgumentException((requested.offlineLayout() ? requested : JournalStores.defaultMigration())
                    .code("PROFILE_UNSUPPORTED"));
        return migrate(config, rollbackReceipt, shared);
    }

    /** A persisted console operation can safely resume if its database transaction already committed. */
    public static Result migrateManaged(PipelineConfig config, Runnable authorize) throws Exception {
        if (managedProfile(config) == null)
            throw new IllegalArgumentException(JournalStores.defaultMigration().code("PROFILE_UNSUPPORTED"));
        java.util.Objects.requireNonNull(authorize).run();
        return migrate(config, null, false, authorize);
    }

    public static MigrationProfile managedProfile(PipelineConfig config) {
        var journal = config.journal;
        if (!"EXTERNAL".equals(journal.mode) || journal.writerAssignment != null || journal.managedWriter
                || journal.replicateLocalJournal || journal.splitStoreHandoff)
            return null;
        return JournalStores.migration(journal.productId());
    }

    private static Result migrate(PipelineConfig config, String rollbackReceipt, boolean shared,
                                  Runnable authorize) throws Exception {
        String product = config.journal.productId();
        var profile = JournalStores.migration(product);
        if (!"EXTERNAL".equals(config.journal.mode) || profile == null)
            throw new IllegalArgumentException(JournalStores.defaultMigration().code("PROFILE_UNSUPPORTED"));
        if (profile.offlineLayout() && (config.journal.writerAssignment != null || config.journal.managedWriter))
            throw new IllegalArgumentException(profile.code("PROFILE_UNSUPPORTED"));
        if (rollbackReceipt != null && !rollbackReceipt.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException(profile.code("RECEIPT_INVALID"));
        boolean rollback = rollbackReceipt != null;
        String from = rollback ? CURRENT : LEGACY, to = rollback ? LEGACY : CURRENT;
        String schema = config.journal.namespace;
        if (profile.offlineLayout())
            return migrateWithOfflineLayout(config, profile, from, to, rollbackReceipt, shared, authorize);
        var provider = JournalStores.provider(product);
        ObjectMigration objects = JournalStores.objectMigration(product);
        if (objects == null) throw new IllegalStateException("JOURNAL_OBJECT_MIGRATION_UNAVAILABLE");
        try (var original = JdbcJournal.openForRelationalMigration(config.existingJournalSettings(), from);
             var candidate = JdbcJournal.openForRelationalMigration(config.existingJournalSettings(), to);
             var db = original.connect(); var ddl = db.createStatement()) {
            if (provider == null && JdbcTargets.selectedLegacyReceipt(db, product) == null) {
                var layout = JdbcTargets.nativeReceipt(product);
                if (layout == null) throw new IllegalStateException("JOURNAL_OBJECT_MIGRATION_UNAVAILABLE");
                layout.requireLegacyJournalEngine(db);
            }
            db.setAutoCommit(false);
            objects.prepare(ddl, profile.configureLockTimeout());
            if (authorize != null && !objects.hasRelation(db, schema, LEGACY + "job")) {
                ObjectCatalog current = objects.inventory(db, schema, CURRENT, LEGACY, JdbcJournal.MIGRATABLE_TABLES);
                objects.lock(db, ddl, schema, CURRENT, LEGACY, JdbcJournal.MIGRATABLE_TABLES, current);
                Checkpoint cut = checkpoint(db, config, candidate, profile);
                Peers members = peers(db, candidate, false, profile);
                String digest = proof(schema, cut, current, members);
                authorize.run();
                db.commit();
                return result(config, CURRENT, cut, digest, members);
            }
            ObjectCatalog before = objects.inventory(db, schema, from, to, JdbcJournal.MIGRATABLE_TABLES);
            objects.lock(db, ddl, schema, from, to, JdbcJournal.MIGRATABLE_TABLES, before);
            Checkpoint cut = checkpoint(db, config, original, profile);
            Peers peers = peers(db, original, shared, profile);
            String digest = proof(schema, cut, before.renamed(from, CURRENT), peers);
            if (rollback && !rollbackReceipt.equals(digest))
                throw new IllegalStateException(profile.code("CHECKPOINT_CHANGED"));

            objects.rename(db, ddl, schema, from, to, before);
            ObjectCatalog after = objects.inventory(db, schema, to, from, JdbcJournal.MIGRATABLE_TABLES);
            Checkpoint verified = checkpoint(db, config, candidate, profile);
            if (!before.renamed(from, to).equals(after)
                    || !digest.equals(proof(schema, verified, after.renamed(to, CURRENT), peers(db, candidate, shared, profile))))
                throw new IllegalStateException(profile.code("CHECKPOINT_CHANGED"));
            if (authorize != null) authorize.run();
            db.commit();
            return result(config, to, cut, digest, peers);
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState()))
                throw new IllegalStateException(profile.code("STOP_WORKER_REQUIRED"), failure);
            if (Set.of("42P07", "42710", "42701").contains(String.valueOf(failure.getSQLState())))
                throw new IllegalStateException(profile.code("NAME_COLLISION"), failure);
            throw failure;
        }
    }

    private static Result migrateWithOfflineLayout(PipelineConfig config, MigrationProfile profile, String from,
                                                     String to, String receipt, boolean shared, Runnable authorize)
            throws Exception {
        var layout = JournalStores.offlineLayout(config.journal.productId());
        if (layout == null) throw new IllegalStateException("JOURNAL_OFFLINE_LAYOUT_PROVIDER_NOT_INSTALLED");
        var settings = config.existingJournalSettings();
        try (var original = JdbcJournal.openForOfflineLayout(settings, from);
             var candidate = JdbcJournal.openForOfflineLayout(settings, to);
             var db = original.connect()) {
            var scope = new OfflineLayout.Scope(config.pipelineId, config.journal.namespace,
                    JdbcJournal.MIGRATABLE_TABLES, from, to, receipt, shared);
            var result = layout.migrate(db, scope, new OfflineAccess(config, original),
                    new OfflineAccess(config, candidate), authorize);
            return new Result(result.pipelineId(), result.namespace(), result.prefix(), result.generation(),
                    result.lastSequence(), result.normalizedSequence(), result.acknowledgments(),
                    result.checkpointSha256(), result.affectedTasks());
        }
    }

    private record OfflineAccess(PipelineConfig config, JdbcJournal journal) implements OfflineLayout.Access {
        @Override public void verifyIdentity(Connection db) throws Exception {
            journal.verifyIdentity(db, config.fingerprint(), config.subscribers());
        }

        @Override public Map<String, Object> locked(Connection db) throws SQLException { return journal.locked(db); }
        @Override public long now(Connection db) throws SQLException { return journal.now(db); }
        @Override public List<Journal.Subscription> subscriptions(Connection db) throws SQLException {
            return journal.subscriptions(db);
        }
        @Override public String table(String suffix) { return journal.table(suffix); }
    }

    private static Result result(PipelineConfig config, String prefix, Checkpoint cut, String digest, Peers peers) {
        return new Result(config.pipelineId, config.journal.namespace, prefix, (String)cut.job.get("generation"),
                (long)cut.job.get("next") - 1, (long)cut.job.get("normalized"), cut.acknowledgments(), digest,
                Math.addExact(1, peers.jobs.size()));
    }

    private static Checkpoint checkpoint(Connection db, PipelineConfig config, JdbcJournal journal, MigrationProfile profile) throws Exception {
        journal.verifyIdentity(db, config.fingerprint(), config.subscribers());
        var job = journal.locked(db);
        if (job.get("owner") != null && (long)job.get("lease") > journal.now(db))
            throw new IllegalStateException(profile.code("STOP_WORKER_REQUIRED"));
        var subscriptions = journal.subscriptions(db);
        long next = (long)job.get("next"), normalized = (long)job.get("normalized");
        if (next < 1 || normalized < 0 || normalized >= next
                || subscriptions.stream().anyMatch(sub -> sub.acknowledged < 0 || sub.acknowledged >= next))
            throw new IllegalStateException(profile.code("CHECKPOINT_INVALID"));
        try (var query = db.prepareStatement("SELECT 1 FROM " + journal.table("log")
                + " WHERE pipeline_id=? AND stream_seq>=? LIMIT 1")) {
            query.setString(1, config.pipelineId);
            query.setLong(2, next);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException(profile.code("CHECKPOINT_INVALID"));
            }
        }
        return new Checkpoint(new TreeMap<>(job), subscriptions);
    }

    private static Peers peers(Connection db, JdbcJournal journal, boolean shared, MigrationProfile profile) throws SQLException {
        String jobs = journal.table("job"), subscriptions = journal.table("subscription"), log = journal.table("log");
        String task = journal.settings.pipelineId;
        try (var query = db.prepareStatement("SELECT 1 FROM " + jobs + " WHERE pipeline_id<>? LIMIT 1")) {
            query.setString(1, task);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return new Peers(List.of(), List.of());
                if (!shared) throw new IllegalStateException(profile.code("SHARED_NAMESPACE"));
            }
        }
        long now = journal.now(db);
        try (var query = db.prepareStatement("SELECT 1 FROM " + jobs + " WHERE pipeline_id<>?"
                + " AND owner IS NOT NULL AND lease_until>? LIMIT 1")) {
            query.setString(1, task);
            query.setLong(2, now);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException(profile.code("STOP_WORKER_REQUIRED"));
            }
        }
        requireEmpty(db, "SELECT 1 FROM " + jobs + " j WHERE next_seq<1 OR normalized_seq<0 OR normalized_seq>=next_seq"
                + " OR EXISTS (SELECT 1 FROM " + log + " l WHERE l.pipeline_id=j.pipeline_id AND l.stream_seq>=j.next_seq) LIMIT 1", profile);
        requireEmpty(db, "SELECT 1 FROM " + subscriptions + " s LEFT JOIN " + jobs + " j ON s.pipeline_id=j.pipeline_id"
                + " WHERE j.pipeline_id IS NULL OR s.acknowledged<0 OR s.acknowledged>=j.next_seq LIMIT 1", profile);
        return new Peers(peerRows(db, jobs, task, "pipeline_id"), peerRows(db, subscriptions, task, "pipeline_id,subscription_id"));
    }

    private static void requireEmpty(Connection db, String sql, MigrationProfile profile) throws SQLException {
        try (var query = db.createStatement(); var rows = query.executeQuery(sql)) {
            if (rows.next()) throw new IllegalStateException(profile.code("CHECKPOINT_INVALID"));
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

    private static String proof(String schema, Checkpoint cut, ObjectCatalog catalog, Peers peers) {
        return Codec.sha256(Codec.encode(peers.jobs.isEmpty() ? List.of(schema, cut, catalog) : List.of(schema, cut, catalog, peers)));
    }

}

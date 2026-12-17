package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSources;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.TargetCatalog;
import io.github.rivomesh.api.JdbcTargetMaintenance.RelationLock;
import io.github.rivomesh.api.JdbcTargetSchemaChanges;
import java.sql.SQLException;
import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.IndexChange;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.RecoveryBudget;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.RecoveryRole;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Participant;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Session;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Target;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Task;

import java.sql.Connection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Binds a product migration to the task's configured journal and target transactions. */
record JdbcSchemaMigrationTask(PipelineConfig config, java.util.function.BiConsumer<String,Integer> progress) implements Task {
    JdbcSchemaMigrationTask(PipelineConfig config) { this(config, (stage, attempt) -> {}); }
    @Override public void reportProgress(String stage, int attempt) { progress.accept(stage,attempt); }
    @Override public boolean externalSchemaRecovery() {
        return !config.targets.isEmpty() && "EXTERNAL".equals(config.journal.mode)
                && config.targets.stream().allMatch(target ->
                JournalStores.supportsColocatedSchemaRecovery(config.journal, target.productId())
                && JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.TRANSACTIONAL_SCHEMA_REPLAY));
    }

    @Override public boolean managedLocalJournal() { return LocalJournalNamespaceMigration.supportsManaged(config); }
    @Override public Object sourceSettings() { return PipelineSources.legacyTaskSettings(config); }
    @Override public String policy(String field) { return config.schemaPolicy(field); }

    @Override public String pipelineId() { return config.pipelineId; }
    @Override public String fingerprint() { return config.fingerprint(); }

    @Override public List<Target> targets() {
        return config.targets.stream().sorted(Comparator.comparing(target -> target.id))
                .map(target -> (Target) new Destination(target)).toList();
    }

    @Override public SourceAdapter openSource(String generation) throws Exception {
        return PipelineSources.open(config, generation);
    }

    @Override public Session open() throws Exception {
        var first = ((Destination) targets().getFirst()).target();
        boolean shared = config.targets.stream().allMatch(target -> Objects.equals(config.journal.url, target.url)
                && Objects.equals(first.username, target.username) && Objects.equals(first.password, target.password));
        var journal = new JdbcJournal(config.existingJournalSettings());
        try {
            journal.verifyIdentity(fingerprint(), config.subscribers());
            return new Ledger(config, journal, shared ? JdbcSchemaRecovery.openTarget(first, RecoveryBudget.STANDARD)
                    : journal.connect(), shared, first);
        } catch (Exception failure) {
            try { journal.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private record Destination(PipelineConfig.Target target) implements Target {
        @Override public String id() { return target.id; }
        @Override public boolean includes(TableSchema table) { return target.includes(table); }
        @Override public boolean transactionalReplay() {
            return JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.TRANSACTIONAL_SCHEMA_REPLAY);
        }
    }

    private record Ledger(PipelineConfig config, JdbcJournal journal, Connection connection, boolean shared,
                          PipelineConfig.Target first) implements Session {
        @Override public void beginRecovery() throws Exception {
            if (shared) JdbcSchemaRecovery.targetChanges(first).beginRecovery(connection, RecoveryRole.PARTICIPANT);
            else journal.schemaRecovery().beginRecovery(connection, RecoveryRole.COORDINATOR);
        }

        @Override public Map<String, Object> lockedJob() throws Exception { return journal.locked(connection); }
        @Override public Map<String, Object> readJob() throws Exception { return journal.readJob(connection); }

        @Override public void requireDrained(long sequence, Map<String, Object> job, String errorPrefix)
                throws Exception {
            JdbcSchemaRecovery.requireDrained(connection, journal, config.targets, sequence, job, errorPrefix);
        }

        @Override public void requireDrainedAtBaseline(long sequence, Map<String,Object> job, String prefix,
                java.util.function.BiPredicate<String, Map<String,Object>> baseline) throws Exception {
            JdbcSchemaRecovery.requireDrained(connection, journal, config.targets, sequence, job, prefix, baseline);
        }

        @Override public List<TableSchema> currentSchemas() throws Exception { return journal.currentSchemas(connection); }

        @Override public Map<String, Object> failureEvidence(String code, long generation, SourcePosition position)
                throws Exception {
            return journal.sourceFailureEvidence(code, generation, position);
        }

        @Override public Journal.SnapshotState snapshot(String tableId) throws Exception {
            return journal.snapshot(connection, "source", tableId, true);
        }

        @Override public void requireSnapshotAcknowledged(Target target, Journal.SnapshotState snapshot, String errorPrefix)
                throws Exception {
            JdbcSchemaRecovery.requireSnapshotAcknowledged(connection, journal, target.id(), snapshot, errorPrefix);
        }

        @Override public Participant openParticipant(Target destination, String generation, boolean applyDeadline)
                throws Exception {
            return openParticipant(destination, generation, applyDeadline, RecoveryBudget.STANDARD);
        }

        @Override public Participant openParticipant(Target destination, String generation, boolean applyDeadline,
                                                     RecoveryBudget budget) throws Exception {
            var target = ((Destination) destination).target();
            var settings = config.targetSettings(target, generation);
            if (shared) return new BoundParticipant(target, connection, JdbcSink.openSchemaReview(settings, connection),
                    false, null);
            var remote = JdbcSchemaRecovery.openTarget(target, budget);
            RepairConnectionGuard deadline = null;
            try {
                if (applyDeadline) deadline = new RepairConnectionGuard(remote, 30000);
                JdbcSchemaRecovery.targetChanges(target).beginRecovery(remote, RecoveryRole.PARTICIPANT);
                return new BoundParticipant(target, remote, JdbcSink.openSchemaReview(settings, remote), true, deadline);
            } catch (Exception failure) {
                if (deadline != null) deadline.close();
                try { remote.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }

        @Override public void requireSafeDdlSession(String errorPrefix) throws Exception {
            journal.schemaRecovery().requireSafeDdlSession(connection, errorPrefix);
        }

        @Override public String table(String name) { return journal.table(name); }
        @Override public boolean receiptExists(String name) throws Exception {
            return JdbcSchemaRecovery.receiptExists(connection, journal, name);
        }
        @Override public void requirePhysicalEvidenceTable(String name) throws Exception {
            journal.requirePhysicalEvidenceTable(connection, name);
        }
        @Override public void executeDdl(String sql) throws Exception { journal.ddl(connection, sql); }
        @Override public void update(String sql, Object... values) throws Exception { JdbcJournal.execute(connection, sql, values); }
        @Override public void close() throws Exception {
            try (journal; connection) {
                // Close the transaction before its journal.
            }
        }
    }

    private record BoundParticipant(PipelineConfig.Target target, Connection connection, JdbcSink sink,
                                    boolean standalone, RepairConnectionGuard deadline) implements Participant {
        @Override public JsonNode review(TableSchema before, TableSchema after, IndexChange index,
                Journal.SnapshotState snapshot, long sequence, boolean applying, boolean completed) throws Exception {
            return Codec.JSON.valueToTree(sink.reviewSchemaCut(connection, before, after, index, snapshot,
                    sequence, applying, standalone, completed));
        }

        @Override public boolean alreadyApplied(TableSchema before, TableSchema after) throws Exception {
            return sink.schemaChangeApplied(connection, before, after);
        }

        @Override public void requireSafeDdlSession(String errorPrefix) throws Exception {
            JdbcTargets.requireMaintenance(target.productId()).requireSafeDdlSession(connection, errorPrefix);
        }

        @Override public void apply(TableSchema before, TableSchema after, IndexChange index, JsonNode cut) throws Exception {
            sink.applyReviewedSchema(connection, before, after, index, Codec.JSON.treeToValue(cut, JdbcSchemaRecovery.TargetCut.class));
            if (deadline != null) deadline.verify();
        }

        @Override public TargetCatalog catalog() { return new BoundCatalog(sink); }
        @Override public void verifyDeadline() { if (deadline != null) deadline.verify(); }

        @Override public void rollback() throws Exception { connection.rollback(); }
        @Override public void commit() throws Exception { connection.commit(); }
        @Override public void close() throws Exception {
            if (standalone) {
                try (connection; deadline) {
                    // Cancel the deadline before closing the participant connection.
                }
            }
        }
    }

    private record BoundCatalog(JdbcSink sink) implements TargetCatalog {
        @Override public boolean includes(TableSchema table) { return sink.includes(table); }
        @Override public boolean segmentedRoute(TableSchema table) { return sink.segmentedRoute(table); }
        @Override public boolean explicitRoute(TableSchema table) { return sink.explicitRoute(table); }
        @Override public boolean reservedTable(String name) { return TargetOwnership.reserved(name); }
        @Override public String destination(TableSchema table) { return sink.destination(table); }
        @Override public String targetName(TableSchema table) { return sink.targetName(table); }
        @Override public String table(TableSchema table) { return sink.table(table); }
        @Override public String type(TableSchema.Column column) { return sink.type(column); }
        @Override public SinkAdapter.Checkpoint locked(Connection c, Long epoch) throws Exception { return sink.locked(c, epoch); }
        @Override public SinkAdapter.SnapshotCheckpoint snapshotCheckpoint(Connection c, TableSchema table) throws Exception {
            return sink.snapshotCheckpoint(c, table);
        }
        @Override public JdbcTargetSchemaChanges nativeSchemaChanges() { return sink.nativeSchemaChanges(); }
        @Override public io.github.rivomesh.api.JdbcTargetMaintenance.Relation maintenanceRelation(TableSchema table) {
            return sink.maintenanceRelation(table);
        }
        @Override public void lockMaintenanceTable(Connection c, TableSchema table, RelationLock mode) throws SQLException {
            sink.lockMaintenanceTable(c, table, mode);
        }
        @Override public void verifySchemaDependencies(Connection c, TableSchema table) throws Exception {
            sink.verifySchemaDependencies(c, table);
        }
        @Override public void verifySchemaOwnership(Connection c, TableSchema table, boolean lock) throws SQLException {
            sink.verifySchemaOwnership(c, table, lock);
        }
        @Override public void renameSchemaOwnership(Connection c, TableSchema before, TableSchema after) throws SQLException {
            sink.renameSchemaOwnership(c, before, after);
        }
        @Override public void validateShape(Connection c, TableSchema table) throws Exception { sink.validateShape(c, table); }
        @Override public void updateMigratedSchema(Connection c, TableSchema before, TableSchema after, String conflict)
                throws SQLException {
            sink.updateMigratedSchema(c, before, after, conflict);
        }
        @Override public JsonNode reviewedIndexProjection(TableSchema table, String index) {
            return Codec.JSON.valueToTree(sink.reviewedIndexProjection(table, index));
        }
        @Override public List<JsonNode> schemaIndexes(TableSchema table) {
            return sink.schemaIndexes(table).stream().map(index -> (JsonNode) Codec.JSON.valueToTree(index)).toList();
        }
        @Override public String verifyReviewedIndex(Connection c, TableSchema table, JsonNode index, boolean present)
                throws SQLException {
            return sink.verifyReviewedIndex(c, table, Codec.JSON.convertValue(index, IndexPolicy.Decision.class), present);
        }
        @Override public void createIndexes(Connection c, TableSchema table, List<JsonNode> indexes) throws Exception {
            sink.createIndexes(c, table, indexes.stream().map(index -> Codec.JSON.convertValue(index, IndexPolicy.Decision.class)).toList());
        }
    }
}

package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.IndexChange;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.util.List;
import java.util.Map;

/** A source's schema migration against host-controlled journal and target transactions. */
public interface SourceSchemaMigrationProvider {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    String sourceProduct();
    String action();
    String pendingCode();
    String unsupportedCode();
    String appliedCode();
    default boolean authorizeBeforeStop() { return false; }
    default boolean supports(Task task) { return task.externalSchemaRecovery(); }
    default Map<String, Object> taskPolicy(Task task) { return Map.of(); }
    default AutomaticReplay automatic(Task task, String failureCode) { return null; }
    default String replay(Task task, long generation, Runnable authorize) throws Exception {
        throw new IllegalStateException("SOURCE_DDL_AUTOMATIC_REPLAY_UNAVAILABLE");
    }

    record AutomaticReplay(String deferredCode, String replayedEvent, String outsideScopeEvent, String blockedEvent) {}

    @FunctionalInterface
    interface SchemaHistory { List<TableSchema> read() throws Exception; }
    @FunctionalInterface
    interface ConfirmCut { void verify() throws Exception; }

    record Observation(Map<String,Object> state, SourcePosition checkpoint, String phase,
                       Map<String,Object> evidence, SchemaHistory schemaHistory, ConfirmCut cut,
                       java.util.function.Function<Throwable,String> errorCode) {}

    default void addReviewEvidence(Task task, Observation observation, Map<String, Object> report) {
        addReviewEvidence(observation.state(), observation.evidence(), report);
    }
    boolean canReview(String failureCode);
    void validateApproval(String digest, String requestId);

    Map<String, Object> review(Task task, long generation) throws Exception;
    Map<String, Object> apply(Task task, long generation, String digest, String requestId, Runnable authorize) throws Exception;

    default void addReviewEvidence(Map<String, Object> state, Map<String, Object> evidence, Map<String, Object> report) {}
    default List<Command> commands() { return List.of(); }

    @FunctionalInterface
    interface Cli {
        Map<String, Object> execute(Task task, String[] arguments) throws Exception;
    }

    record Command(String name, int argumentCount, String usage, boolean prettyPrint, Cli operation) {}

    interface Task {
        default void reportProgress(String stage, int attempt) {}
        String pipelineId();
        String fingerprint();
        boolean externalSchemaRecovery();
        boolean managedLocalJournal();
        Object sourceSettings();
        String policy(String field);
        List<Target> targets();
        SourceAdapter openSource(String generation) throws Exception;
        Session open() throws Exception;
    }

    interface Target {
        String id();
        boolean includes(TableSchema table);
        boolean transactionalReplay();
    }

    interface Session extends AutoCloseable {
        Connection connection();
        boolean shared();
        void beginRecovery() throws Exception;
        Map<String, Object> lockedJob() throws Exception;
        Map<String, Object> readJob() throws Exception;
        void requireDrained(long sequence, Map<String, Object> job, String errorPrefix) throws Exception;
        /** Only verified pre-snapshot decisions may be carried into a reviewed schema-only plan. */
        default void requireDrainedAtBaseline(long sequence, Map<String, Object> job, String errorPrefix,
                java.util.function.BiPredicate<String, Map<String,Object>> baseline) throws Exception {
            requireDrained(sequence, job, errorPrefix);
        }
        List<TableSchema> currentSchemas() throws Exception;
        Map<String, Object> failureEvidence(String code, long generation, SourcePosition position) throws Exception;
        Journal.SnapshotState snapshot(String tableId) throws Exception;
        void requireSnapshotAcknowledged(Target target, Journal.SnapshotState snapshot, String errorPrefix) throws Exception;
        Participant openParticipant(Target target, String generation, boolean applyDeadline) throws Exception;
        Participant openParticipant(Target target, String generation, boolean applyDeadline,
                                    JdbcTargetSchemaChanges.RecoveryBudget budget) throws Exception;
        void requireSafeDdlSession(String errorPrefix) throws Exception;
        String table(String name);
        boolean receiptExists(String name) throws Exception;
        void requirePhysicalEvidenceTable(String name) throws Exception;
        void executeDdl(String sql) throws Exception;
        void update(String sql, Object... values) throws Exception;
        @Override void close() throws Exception;
    }

    /** The serialized cut is owned by the target and must be carried through approval unchanged. */
    interface Participant extends AutoCloseable {
        Connection connection();
        TargetCatalog catalog();
        void verifyDeadline();
        JsonNode review(TableSchema before, TableSchema after, IndexChange index,
                        Journal.SnapshotState snapshot, long sequence, boolean applying, boolean completed) throws Exception;
        boolean alreadyApplied(TableSchema before, TableSchema after) throws Exception;
        void requireSafeDdlSession(String errorPrefix) throws Exception;
        void apply(TableSchema before, TableSchema after, IndexChange index, JsonNode cut) throws Exception;
        void rollback() throws Exception;
        void commit() throws Exception;
        @Override void close() throws Exception;
    }

    /** Routed target access used when a source-owned transition spans columns, indexes or table lifecycle actions. */
    interface TargetCatalog {
        boolean includes(TableSchema table);
        boolean segmentedRoute(TableSchema table);
        boolean explicitRoute(TableSchema table);
        boolean reservedTable(String name);
        String destination(TableSchema table);
        String targetName(TableSchema table);
        String table(TableSchema table);
        String type(TableSchema.Column column);
        io.github.rivomesh.cdc.SinkAdapter.Checkpoint locked(Connection connection, Long epoch) throws Exception;
        io.github.rivomesh.cdc.SinkAdapter.SnapshotCheckpoint snapshotCheckpoint(Connection connection, TableSchema table) throws Exception;
        JdbcTargetSchemaChanges nativeSchemaChanges();
        JdbcTargetMaintenance.Relation maintenanceRelation(TableSchema table);
        void lockMaintenanceTable(Connection connection, TableSchema table, JdbcTargetMaintenance.RelationLock mode) throws java.sql.SQLException;
        void verifySchemaDependencies(Connection connection, TableSchema table) throws Exception;
        void verifySchemaOwnership(Connection connection, TableSchema table, boolean lock) throws java.sql.SQLException;
        void renameSchemaOwnership(Connection connection, TableSchema before, TableSchema after) throws java.sql.SQLException;
        void validateShape(Connection connection, TableSchema table) throws Exception;
        void updateMigratedSchema(Connection connection, TableSchema before, TableSchema after, String conflict) throws java.sql.SQLException;
        JsonNode reviewedIndexProjection(TableSchema table, String index);
        List<JsonNode> schemaIndexes(TableSchema table);
        String verifyReviewedIndex(Connection connection, TableSchema table, JsonNode index, boolean present) throws java.sql.SQLException;
        void createIndexes(Connection connection, TableSchema table, List<JsonNode> indexes) throws Exception;
    }
}

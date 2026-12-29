package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Function;

/** Database capture through an explicitly typed product profile. */
public interface DatabaseSourceProvider<S> {
    /** Persisted task discriminator for newly registered products using NativeSettings. */
    String KIND = "DATABASE_SOURCE";

    record Context(String pipelineId, String generation, int maximumRows, List<String> databases,
                   Map<String, List<String>> tables, NativeSnapshotProvider.JdbcAccess jdbc,
                   Function<String, String> resolveVariables, boolean sameProduct) {
        public Context(String pipelineId, String generation, int maximumRows, List<String> databases,
                       Map<String,List<String>> tables, NativeSnapshotProvider.JdbcAccess jdbc,
                       Function<String,String> resolveVariables) {
            this(pipelineId,generation,maximumRows,databases,tables,jdbc,resolveVariables,false);
        }
        public Context(String pipelineId, String generation, int maximumRows, List<String> databases,
                       Map<String, List<String>> tables, NativeSnapshotProvider.JdbcAccess jdbc) {
            this(pipelineId, generation, maximumRows, databases, tables, jdbc, Function.identity());
        }
    }

    @FunctionalInterface
    interface Probe { Map<String, Object> inspect(java.nio.file.Path file, Context context) throws Exception; }
    record FileProbe(String command, Probe probe) {}

    default FileProbe fileProbe() { return null; }

    /** Historical status fields still published alongside the typed source position. */
    default void addPositionStatus(SourcePosition position, Map<String, Object> status) {}

    /** Projects a stored V1 status that predates typed source positions. */
    default SourcePosition legacyStatusPosition(String clusterId, Map<String, Object> status) { return null; }

    /** Successful source-connect diagnostic before capture has made a durable position. */
    default String initialConnectionReviewCode() { return null; }

    /** Controls for a configured logical replication source using an existing options group. */
    record CaptureWizard(String optionGroup, boolean publication, boolean exactPublicationScope,
                         boolean failoverSlot, boolean secondaryIndexes, boolean historicalStart) {}

    default CaptureWizard captureWizard() { return null; }

    /** Read-only observations used by the connection role check. */
    default List<JdbcWorkspaceProvider.SourceReadiness> readinessChecks() { return List.of(); }

    default JdbcSourceRoleReview topologyReadiness() { return null; }

    enum ObjectLevel { CATALOG, SCHEMA, TABLE }

    /** Source selection for the saved connection's catalog. */
    record ObjectScope(ObjectLevel level, boolean explicitTables, boolean wholeDatabase, String endpointPrefix) {}

    default ObjectScope objectScope() { return null; }

    /** V1 wizard pairings for legacy relational targets; other targets declare their own peers. */
    default Set<String> legacyWizardTargets() { return null; }

    /** V1 integrations qualified for this source. Each workflow retains its own layout and recovery guards. */
    enum LegacyTaskFeature {
        EXPLICIT_TABLES, DEFAULT_TARGET_PAIRING, HASH_ROUTING, AUTOMATIC_FAILOVER, WRITER_ASSIGNMENT, QUALIFIED_PLACEMENT,
        ADOPT_EXISTING_TARGET, RESTORE_TARGET_UNIQUENESS, OFFLINE_TARGET_ADDITION, COORDINATED_ROUTE_CHANGE
    }

    default Set<LegacyTaskFeature> legacyTaskFeatures() { return Set.of(); }

    record JournalEvidence(boolean relationChanges, boolean deliveryTiming) {}
    default boolean allowsDeliveryTimingPosition() { return journalEvidence().deliveryTiming(); }


    /** Optional native failure payload stored with the host's already-fenced journal failure. */
    record FailureEvidence<T>(String failureCode, String table, String reviewKey, String diagnosticPrefix,
                              Class<T> type, int maximumChars, String modeKey, String mode,
                              BiPredicate<T, SourcePosition> binds, Function<Throwable, T> observe) {
        public FailureEvidence {
            if (!failureCode.matches("[A-Z][A-Z0-9_]{1,127}")
                    || !table.matches("[a-z][a-z0-9_]{0,44}")
                    || !reviewKey.matches("[a-zA-Z][a-zA-Z0-9]{0,63}")
                    || !diagnosticPrefix.matches("[A-Z][A-Z0-9_]{1,110}")
                    || maximumChars < 1 || maximumChars > 2 * 1024 * 1024)
                throw new IllegalArgumentException("SOURCE_FAILURE_EVIDENCE_PROFILE_INVALID");
            Objects.requireNonNull(type);
            Objects.requireNonNull(modeKey);
            Objects.requireNonNull(mode);
            Objects.requireNonNull(binds);
            Objects.requireNonNull(observe);
        }
    }

    /** Binding for server-native sources whose scope is expressed as database and table names. */
    record NativeSettings(String clusterId, String endpoint, String username, String credential,
                          String expectedVersion, boolean singlePrimary, boolean streaming,
                          List<String> databases, Map<String, List<String>> tables, boolean noPeerNodes,
                          String topology, long healthCheckMillis, long pollIntervalMillis) {
        public NativeSettings(String clusterId, String endpoint, String username, String credential,
                              String expectedVersion, boolean singlePrimary, boolean streaming,
                              List<String> databases, Map<String, List<String>> tables, boolean noPeerNodes) {
            this(clusterId, endpoint, username, credential, expectedVersion, singlePrimary, streaming,
                    databases, tables, noPeerNodes, singlePrimary ? "SINGLE" : "AUTO", 1000, 1000);
        }
        public NativeSettings(String clusterId, String endpoint, String username, String credential,
                              String expectedVersion, boolean singlePrimary, boolean streaming,
                              List<String> databases, Map<String, List<String>> tables) {
            this(clusterId, endpoint, username, credential, expectedVersion, singlePrimary, streaming,
                    databases, tables, singlePrimary);
        }

        @Override public String toString() { return "Native source settings"; }
    }

    /** A source that translates the task's versioned options into its own settings. */
    interface Configured<S> extends DatabaseSourceProvider<S> {
        default boolean transactionalOutbox() { return false; }

        S settings(NativeSettings source, String database, JsonNode options);

        /** Canonical option values to retain in the original persisted configuration. */
        default Map<String, String> normalizedOptions(S settings) { return Map.of(); }

        default Connection openInspection(S settings, NativeSnapshotProvider.JdbcAccess jdbc) throws Exception {
            throw new UnsupportedOperationException("STRUCTURE_PROFILE_UNSUPPORTED");
        }

        default Connection openInspection(S settings, Context context) throws Exception {
            return openInspection(settings, context.jdbc());
        }

        default JdbcTableCatalog tableCatalog() { return null; }

        /** Whether JDBC metadata can omit the catalog for rows bound to the connected database. */
        default boolean metadataMayOmitCatalog() { return false; }
    }

    /** A source whose first task format stores connection and protocol fields directly under source. */
    interface LegacyFlat<S> extends DatabaseSourceProvider<S> {
        S settings(JsonNode source, NativeSnapshotProvider.JdbcAccess jdbc,
                   java.util.function.Predicate<java.sql.SQLException> retryable);

        /** Compatibility projection from a saved JDBC profile into this native capture protocol. */
        interface CompatibleCapture {
            String providerProduct();
            JsonNode project(JsonNode source);
            Map<String, Object> identity(JsonNode source);
        }

        default CompatibleCapture compatibleCapture(String product) { return null; }

        /** A pre-provider JDBC profile may share the wire adapter for snapshot-only sources. */
        interface CompatibleSnapshot extends CaptureProvider {
            default String changeProtocol() { return null; }
            default String captureLabel() { return changeProtocol(); }
            default SourceAdapter openChanges(NativeSnapshotProvider.SourceSettings settings, String journalNamespace,
                                              int maxRows) throws Exception {
                throw new UnsupportedOperationException("CATALOG_SOURCE_SNAPSHOT_ONLY");
            }
            default void requireInstalled() {}
            SourceAdapter open(NativeSnapshotProvider.SourceSettings settings, String journalNamespace) throws Exception;
            Connection openInspection(NativeSnapshotProvider.Login login) throws java.sql.SQLException;
            boolean reservedDatabase(String database);
        }

        default CompatibleSnapshot compatibleSnapshot(String product) { return null; }

        /** Stable claim namespace for capture protocols with exclusive numeric server IDs. */
        default String serverIdClaimNamespace() { return null; }

        default boolean deliveryTimingEvidence(S settings) { return false; }

        default Connection openInspection(S settings) throws Exception {
            throw new UnsupportedOperationException("STRUCTURE_PROFILE_UNSUPPORTED");
        }
    }

    /** V1 task settings whose capture profile depends on the selected targets and journal. */
    interface LegacyTask<S> extends DatabaseSourceProvider<S> {
        record Options(Context source, long pollIntervalMillis, boolean snapshotOnly, boolean fullAndIncremental,
                       boolean jdbcHistoricalStart, java.util.function.BooleanSupplier decodedDdlSupported,
                       Function<Throwable, String> errorCode, Function<Throwable, String> sqlState) {}

        record HistoricalCapture(JdbcTargetProvider.CapturePairing pairing, boolean jdbcByDefault,
                                 boolean incompleteTopologyApproval, boolean checkpointRepair,
                                 String jdbcRequiredCode, String messageRequiredCode) {}

        default HistoricalCapture historicalCapture(Map<String, JsonNode> sourceOptions, boolean allTargetsFull) {
            return null;
        }

        S settings(JsonNode sourceDocument, JsonNode jdbcOptions, Options options);
    }

    /** Validates and binds saved endpoints for V1 sources with fields outside a JDBC option group. */
    interface SavedSourceBinding {
        record Members(List<String> additionalMembers) {
            public Members { additionalMembers = List.copyOf(additionalMembers); }
        }

        final class Conflict extends IllegalStateException {
            public Conflict(String code) { super(code); }
        }

        String versionPattern();

        default String membersField() { return null; }

        default boolean sameEndpoint(JsonNode saved, JsonNode resolved, JsonNode defaults) {
            return saved.equals(resolved);
        }
        Members members(JsonNode settings);
        void validateEndpoint(String endpoint, Members members);
        void bind(com.fasterxml.jackson.databind.node.ObjectNode source, JsonNode defaults, String endpoint,
                  Members members, boolean existing);
    }

    default SavedSourceBinding savedSourceBinding() { return null; }

    /** Optional product-owned comparison of retained failure evidence with the current catalog. */
    record FailureCatalog<T>(String eventKey, String catalogKey, String coLocatedExternalReviewFlag,
                             Class<T> type, BiFunction<SourceAdapter, T, Map<String, Object>> compare) {
        public T event(Map<String, Object> evidence) {
            if (evidence.get(eventKey) instanceof Map<?, ?> proof && type.isInstance(proof.get("event")))
                return type.cast(proof.get("event"));
            return null;
        }

        public Map<String, Object> inspect(SourceAdapter source, Map<String, Object> evidence) {
            T event = event(evidence);
            return event == null ? null : compare.apply(source, event);
        }
    }

    record RecoveryCatalog(String schemaScope, BiFunction<TableSchema, TableSchema.Column, String> columnModifier,
                           List<FailureCatalog<?>> failures, Set<String> newBaselineFailures) {
        public RecoveryCatalog {
            failures = List.copyOf(failures);
            newBaselineFailures = Set.copyOf(newBaselineFailures);
        }
    }

    default RecoveryCatalog recoveryCatalog() { return null; }

    /** Whether V1 exposes review and archival of the original failed transaction. */
    default boolean supportsRetainedTransactionReview() { return false; }
    default RetainedCaptureArchive retainedCaptureArchive() { return null; }

    /** Product-specific actions for a source admission result. An empty list uses the host's common guidance. */
    default List<String> recoveryActions(String admission) { return List.of(); }

    default SourceRecoveryApprovalProvider recoveryApproval() { return null; }

    /** Compare durable checkpoints according to the source protocol's retained history. */
    default boolean coversRetainedPosition(SourcePosition captured, SourcePosition required) { return false; }

    String product();
    default String publishedChangeProtocol(){return null;}

    /** Whether the adapter implements a source snapshot tied to a CDC position. */
    default boolean supportsCommonCutValidation() { return false; }
    record ProtocolFailure(java.sql.SQLException diagnostic, boolean retryable) {}

    /** Recognizes a native protocol error before the host applies transport-level retry rules. */
    default ProtocolFailure protocolFailure(Throwable error) { return null; }

    /** Optional product interpretation of the stored source phase and driver SQL state. */
    default String sourceFailureCode(String phase, String fallback, String sqlState) { return null; }

    default List<String> workerDependencies() { return List.of(); }
    Class<S> settingsType();
    default void validateTask(TaskScope.Source scope) {}
    /** Opt in when the source adapter can describe its read-only projected snapshot structure. */
    default boolean supportsProjectedStructure() { return false; }
    /** Determines whether a journaled table is eligible for a transaction exclusion. */
    default boolean permitsTransactionExclusion(TableSchema table) { return false; }
    /** Require physical database separation checks on actual external JDBC handles. */
    default boolean requiresOpenedJdbcIdentity() { return false; }
    default JournalEvidence journalEvidence() { return new JournalEvidence(false, false); }
    default List<FailureEvidence<?>> failureEvidence() { return List.of(); }
    default Set<String> publicDiagnosticCodes() { return Set.of(); }

    default int spiVersion() {
        return ConnectorProtocol.SPI.version();
    }

    /** Returns the normalized historical start position when the configuration declares one. */
    default String validate(S settings, int maximumRows) {
        return null;
    }

    SourceAdapter open(S settings, Context context) throws Exception;
}

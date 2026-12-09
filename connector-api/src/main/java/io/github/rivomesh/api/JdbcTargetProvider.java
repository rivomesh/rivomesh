package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Product policy for a shared transactional JDBC engine. The engine owns the DML and receipt commit. */
public interface JdbcTargetProvider extends JdbcSourceIsolation {
    /** Catalog and receipt behavior for established targets which predate the target-provider format. */
    interface LegacyReceiptProfile {
        default int spiVersion() { return ConnectorProtocol.SPI.version(); }
        Set<String> products();
        String family();
        JdbcReceiptLayout layout();
        boolean select(Connection connection, String product) throws SQLException;
        boolean matchesMigrationServer(Connection connection, String product) throws SQLException;
        String baselineMismatchCode();
        void configureBaselineLock(java.sql.Statement session) throws SQLException;

        record ColumnMapping(String declaration, int catalogType, Set<String> typeNames, int bindingType) {
            public ColumnMapping { typeNames = Set.copyOf(typeNames); }

            public boolean matches(int type, String name) {
                return catalogType == type && typeNames.contains(name);
            }
        }

        default ColumnMapping columnMapping(TableSchema.Column column) { return null; }
    }

    /** Business catalog behavior for pre-provider JDBC target profiles. */
    interface LegacyBusinessCatalog {
        default int spiVersion() { return ConnectorProtocol.SPI.version(); }
        Set<String> products();
        boolean matchesDatabaseProduct(String metadataName);
        boolean namespaceExists(Connection connection, String namespace) throws SQLException;
        default String stringDeclaration(TableSchema.Column column) { return null; }
        default Boolean matchesColumn(TableSchema.Column column, int jdbcType, String typeName) { return null; }
        void requireNoImportedKeys(Connection connection, String namespace, String table) throws SQLException;
        Map<String, JdbcSqlTarget.Index> indexes(Connection connection, String namespace, String table) throws SQLException;
    }

    /** Product checks for historical layouts whose relation identities must be preserved across connections. */
    interface NativeReceiptProfile {
        default int spiVersion() { return ConnectorProtocol.SPI.version(); }
        Set<String> products();

        record Scope(String product, String metadata, Set<String> namespaces, String pipeline,
                     String subscription, String fingerprint, String generation) {
            public Scope { namespaces = Set.copyOf(namespaces); }
        }

        interface Layout {
            String receiptName(String role);
            String ownershipTable();
            void requireEngine(Connection connection) throws SQLException;
            Layout requireCurrent(Connection connection, Scope scope) throws SQLException;
            void requireOwnership(Connection connection, String namespace) throws SQLException;
        }

        /** Admission for a target stored under its historical product ID. */
        default void validateTask(TaskScope.Target target, boolean configuredDatabaseSource) {}

        Layout select(Connection connection, Scope scope) throws SQLException;

        void requireLegacyJournalEngine(Connection connection) throws SQLException;
    }

    enum Engine { POSTGRESQL, PROVIDER }

    enum RecoveryCapability {
        VERIFIED_BASELINE, TRANSACTIONAL_SCHEMA_REPLAY, LOCAL_CHECKPOINT_REBUILD, AUTOMATIC_FAILOVER,
        HASH_PARTITIONS, ROUTE_CUTOVER, CROSS_DATABASE_ROUTES, TARGET_ADOPTION, UNIQUE_RESTORATION
    }

    /** Supported sources and modes for initial admission. The host still checks recovery invariants. */
    record TaskProfile(Set<String> sourceProducts, Set<TaskScope.Mode> modes) {
        public TaskProfile {
            sourceProducts = Set.copyOf(sourceProducts);
            modes = Set.copyOf(modes);
        }

        public boolean supports(TaskScope.Target target) {
            return sourceProducts.contains(target.sourceProduct()) && modes.contains(target.mode());
        }
    }

    record Wizard(Set<String> baselineSources, Set<String> hashShardSources, Set<String> automaticFailoverSources,
                  boolean gaussCapture) {
        public Wizard {
            baselineSources = Set.copyOf(baselineSources);
            hashShardSources = Set.copyOf(hashShardSources);
            automaticFailoverSources = Set.copyOf(automaticFailoverSources);
        }
    }

    default Wizard wizard() { return null; }

    /** Source protocol and synchronization mode qualified against a destination implementation. */
    record CapturePairing(String source, String profile, TaskScope.Mode mode) {}

    default Set<CapturePairing> capturePairings() { return Set.of(); }

    enum GaussCapture {
        CENTRALIZED_B, CENTRALIZED_B_FULL, CN_INCREMENTAL, CN_FULL, DISTRIBUTED;

        public CapturePairing pairing() {
            return new CapturePairing("GAUSSDB", name(), this == CENTRALIZED_B_FULL || this == CN_FULL
                    ? TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL : TaskScope.Mode.INCREMENTAL_ONLY);
        }
    }

    /** Null retains the V1 pairing profile for established products. */
    default Set<GaussCapture> gaussCaptureProfiles() { return null; }

    enum Namespace { CATALOG, SCHEMA }

    default Namespace targetNamespace() { return Namespace.SCHEMA; }

    /** An incremental-only task displays baseline progress when the task records an existing baseline. */
    default boolean incrementalBaselineProgress() { return false; }

    record Profile(String product, String name, String id, Engine engine, String logoResource,
                   List<ConnectorProvider.Option> options) {
        public Profile { options = List.copyOf(options); }
    }

    record Database(String name, String version, String identity) {}

    default JdbcTargetMaintenance maintenance() { return null; }

    /** Optional cross-product compatibility ID for physically identical receipt layouts on this engine. */
    default String receiptMigrationFamily() { return null; }

    default JdbcPermissionReview.Target permissionReview() { return null; }

    default JdbcTargetDialect dialect() { return null; }

    /** Required for Engine.PROVIDER. Changing this identifier changes the destination fingerprint. */
    default String engineId() { return null; }

    /** Required for Engine.PROVIDER. Null retains admission for established JDBC profiles. */
    default TaskProfile taskProfile() { return null; }

    default TaskScope.Pairing taskPairing() {
        var profile = taskProfile();
        return profile == null ? null
                : new TaskScope.Pairing(profile.sourceProducts(), profile.modes(), externalJournalProducts());
    }

    /** Qualified external journal products for this target. Local storage is the default. */
    default Set<String> externalJournalProducts() { return Set.of(); }

    default void validateTask(TaskScope.Target target) {}

    default String endpointExample() { return null; }

    /** Driver parameters for a bounded read-only connection test or catalog lookup. */
    default Map<String, String> observationProperties(int timeoutMillis) { return null; }

    /** Null selects the established compatibility profile. An empty set explicitly disables maintenance. */
    default Set<RecoveryCapability> recoveryCapabilities() { return null; }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();

    /** Driver for this product, or null to use the shared engine's driver. */
    default String jdbcDriver() { return null; }

    /** Validate the URL without contacting the database or reading credentials. */
    void validateEndpoint(String endpoint);

    default String endpointDatabase(String endpoint) { return null; }

    default boolean supportsReferenceConstraints(String sourceProduct) { return false; }

    /** Validate normalized per-task options. */
    void validateOptions(Map<String, String> options);

    /** Return a canonical endpoint/database key for task-level resource admission. */
    String destinationKey(String endpoint);

    /** Read product version and physical database identity using the task login. */
    Database inspect(Connection connection) throws SQLException;

    /** Read visible schemas in lexical order. Return up to limit entries after the exclusive cursor. */
    List<String> schemas(Connection connection, String after, int limit) throws SQLException;

    default JdbcTableCatalog tableCatalog() { return null; }

    /** Refuse a receipt layout that this profile cannot read. This operation is read-only. */
    void checkReceiptLayout(Connection connection, String schema) throws SQLException;

    /** Adapt a type produced by the shared engine. Binding and receipt semantics remain those of that engine. */
    String columnType(TableSchema.Column column, String engineType, Map<String, String> options);
}

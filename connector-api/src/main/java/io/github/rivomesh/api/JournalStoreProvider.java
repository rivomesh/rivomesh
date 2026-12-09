package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetSchemaChanges.RecoveryRole;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import io.github.rivomesh.cdc.Journal;
import java.util.Set;

/** Native database profile behind the host-owned journal transaction and lease protocol. */
public interface JournalStoreProvider extends JdbcSourceIsolation {
    record Profile(String product, String id) {}
    record Observation(String version, boolean writable) {}

    enum Feature { FILE_SNAPSHOT, PHYSICAL_PUBLICATION, COLOCATED_SCHEMA_CHANGE, QUALIFIED_PLACEMENT }

    enum Maintenance { COLOCATED, CROSS_DATABASE }

    /**
     * Native journal operations that can share a transaction with the named JDBC target engines.
     * CROSS_DATABASE also requires an implementation of readCutReceipt.
     */
    record TargetMaintenance(Set<String> jdbcEngines, Set<Maintenance> operations) {
        public TargetMaintenance {
            jdbcEngines = Set.copyOf(jdbcEngines);
            operations = Set.copyOf(operations);
        }
    }

    /** Null uses the frozen compatibility profile for established products. */
    default TargetMaintenance targetMaintenance() { return null; }

    record ConnectionProfile(String driver, String endpointPrefix, String probeParameters,
                             int probeTimeoutSeconds, List<String> verificationQueries) {
        public ConnectionProfile {
            verificationQueries = List.copyOf(verificationQueries);
        }

        public String probeUrl(String url) {
            return url + (url.contains("?") ? "&" : "?") + probeParameters;
        }
    }

    interface TransactionDialect {
        String epochMillisQuery();
        String durableTableQuery();
        String journalObjectsQuery();
        void boundAcknowledgementIdle(Connection connection, long leaseMillis) throws SQLException;
        default SQLException acknowledgementFailure(SQLException failure) { return failure; }
    }

    record Relation(long oid, String name, char kind) {}
    record Constraint(long oid, long table, String name) {}

    record ObjectCatalog(List<Relation> tables, List<Relation> indexes, List<Constraint> constraints) {
        public ObjectCatalog {
            tables = List.copyOf(tables);
            indexes = List.copyOf(indexes);
            constraints = List.copyOf(constraints);
        }

        public ObjectCatalog renamed(String from, String to) {
            return new ObjectCatalog(tables.stream().map(relation -> renamed(relation, from, to)).toList(),
                    indexes.stream().map(relation -> renamed(relation, from, to)).toList(),
                    constraints.stream().map(constraint -> new Constraint(constraint.oid(), constraint.table(),
                            rename(constraint.name(), from, to))).toList());
        }

        private static Relation renamed(Relation relation, String from, String to) {
            return new Relation(relation.oid(), rename(relation.name(), from, to), relation.kind());
        }

        public static String rename(String name, String from, String to) {
            return name.startsWith(from) ? to + name.substring(from.length()) : name;
        }
    }

    interface ObjectMigration {
        void prepare(Statement ddl, boolean configureLockTimeout) throws SQLException;
        boolean hasRelation(Connection connection, String schema, String name) throws SQLException;
        ObjectCatalog inventory(Connection connection, String schema, String prefix, String other,
                                Set<String> migratableTables) throws SQLException;
        void lock(Connection connection, Statement ddl, String schema, String prefix, String other,
                  Set<String> migratableTables, ObjectCatalog expected) throws SQLException;
        void rename(Connection connection, Statement ddl, String schema, String from, String to,
                    ObjectCatalog catalog) throws SQLException;
    }

    interface PlacementProbe {
        ConnectionProfile connectionProfile();
        Connection connect(String url, String username, String password) throws SQLException;
    }

    /** SQL and session rules for a V1 journal backed by a transactional catalog. */
    interface LegacyCatalog {
        String driver();
        default PlacementProbe placementProbe(String product) { return null; }
        boolean matchesMetadata(String name);
        void checkWriter(Connection connection, String product) throws SQLException;
        String quote(String identifier);
        String textType();
        String createNamespace(String identifier);
        String createObject(String sql);
        String epochMillisQuery();
        String journalObjectsQuery();
        String durableEvidenceQuery(String product);
        boolean duplicate(SQLException failure);
        boolean missingNamespace(SQLException failure);
        /** Handles engines lacking conditional index creation. */
        default boolean createIndexIfAbsent(Connection connection, String namespace, String table, String index,
                                            String qualifiedTable, String columns) throws SQLException { return false; }
        Set<String> retainedObjects();
        void requireTransactionalTables(Connection connection, String product, String namespace,
                                        List<String> tables, String nonTransactional, String missing) throws SQLException;
        void verifyDeliveryTiming(Connection connection, String namespace, List<String> tables) throws SQLException;
    }

    /**
     * Native layout maintenance for engines whose DDL cannot join the journal transaction.
     * The host provides identity-checked access to both prefixes and retains action authority.
     */
    interface OfflineLayout {
        String product();
        String driver();
        void requireCurrentLayout(Connection connection, String namespace, Set<String> tables) throws SQLException;

        interface Access {
            void verifyIdentity(Connection connection) throws Exception;
            Map<String, Object> locked(Connection connection) throws SQLException;
            long now(Connection connection) throws SQLException;
            List<Journal.Subscription> subscriptions(Connection connection) throws SQLException;
            String table(String suffix);
        }

        record Scope(String pipelineId, String namespace, Set<String> tables, String sourcePrefix,
                     String destinationPrefix, String rollbackReceipt, boolean shared) {}

        record Result(String pipelineId, String namespace, String prefix, String generation, long lastSequence,
                      long normalizedSequence, Map<String, Long> acknowledgments, String checkpointSha256,
                      int affectedTasks) {}

        Result migrate(Connection connection, Scope scope, Access original, Access candidate, Runnable authorize) throws Exception;
    }

    default ObjectMigration objectMigration() { return null; }

    default TransactionDialect transactionDialect() { return null; }

    default ConnectionProfile connectionProfile() { return null; }

    default Set<Feature> features() { return Set.of(); }

    default boolean supportsPhysicalPublication(Connection connection) throws SQLException {
        return features().contains(Feature.PHYSICAL_PUBLICATION);
    }

    default boolean supportsWriterAssignment() { return false; }

    default boolean supportsWriterTarget(String targetProduct) { return false; }

    default boolean supportsWriterConnection(Connection connection) throws SQLException { return false; }

    default String writerEpochMillisExpression() {
        throw new IllegalStateException("JOURNAL_WRITER_CLOCK_UNAVAILABLE");
    }

    default void validateEndpoint(String endpoint) {}

    default void validateEngine(Connection connection) throws SQLException {}

    /** Opens a bounded connection for the host's read-only qualified placement probe. */
    default Connection connectProbe(String url, String username, String password) throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException("JOURNAL_PLACEMENT_PROBE_UNAVAILABLE");
    }

    interface OfflineTargetAddition {
        boolean supportsTarget(String targetProduct);
        String boundedUrl(String endpoint);
        Connection connectReview(String endpoint, String username, String password) throws SQLException;
        void begin(Connection connection, boolean review, long statementMillis) throws SQLException;

        default void prepareSubscriptionStart(Connection connection, String namespace, String table) throws SQLException {
            throw new java.sql.SQLFeatureNotSupportedException("TARGET_ADDITION_JOURNAL_PROFILE_UNSUPPORTED");
        }
    }

    default OfflineTargetAddition offlineTargetAddition() { return null; }

    /** Configures and verifies the journal connection that coordinates approved DDL recovery. */
    interface SchemaRecovery {
        void beginRecovery(Connection connection, RecoveryRole role) throws SQLException;
        boolean recoveryReceiptExists(Connection connection, String schema, String receipt) throws SQLException;
        void requireSafeDdlSession(Connection connection, String operation) throws Exception;
    }

    default SchemaRecovery schemaRecovery() { return null; }

    record CutReceiptScope(String namespace, String receipts, String normalized, String pipeline) {}
    record CutReceipt(String sourceHash, String normalizedSourceHash, String normalizedHash, String normalizedPayload) {}

    /**
     * Reads the source receipt at the cut. The normalized payload is null if reclaimed or above the byte bound.
     * A null normalized source hash identifies a reclaimed transaction. A null receipt means no matching transaction.
     */
    default CutReceipt readCutReceipt(Connection connection, CutReceiptScope scope, long sequence, String transaction,
                                      int maximumBytes) throws SQLException {
        throw new UnsupportedOperationException("CROSS_DATABASE_ROUTE_PROFILE_UNSUPPORTED");
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();
    Observation inspect(Connection connection) throws SQLException;
    void requireCurrentLayout(Connection connection, String namespace) throws SQLException;
}

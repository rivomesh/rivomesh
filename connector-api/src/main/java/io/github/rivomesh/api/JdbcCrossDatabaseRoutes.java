package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

/** Native identity, row scans and prepared transactions for an offline multi-database route move. */
public interface JdbcCrossDatabaseRoutes {
    record Database(String systemId, String objectId) {}
    record RelationEvidence(String objectId, String fileNode, String catalogSha256) {}
    record Participant(String role, String roleId) {}
    record Prepared(String id, String owner, String transactionId) {}
    record ReceiptDocument(String row, String withoutFingerprint) {}
    record IntentReservation(UUID operation, String proof, String state) {}
    enum WitnessObservation { ABSENT, OBSERVED, CONFLICT }

    default JdbcBucketMaintenance buckets() {
        throw new UnsupportedOperationException("JDBC_TARGET_BUCKET_MAINTENANCE_UNSUPPORTED");
    }

    /** Native reservations and destination receipt changes in the caller's transaction. */
    interface CutoverStore {
        record Receipt(long epoch, String transactionId, String transactionHash) {}

        void createNamespace(Connection connection, String schema, boolean ifMissing) throws SQLException;
        List<IntentReservation> activeReservations(Connection connection, Relation registry, String scope, UUID operation)
                throws SQLException;
        int reserve(Connection connection, Relation registry, String scope, UUID operation, String proof) throws SQLException;
        int settle(Connection connection, Relation registry, String scope, UUID operation, String proof, String state)
                throws SQLException;
        Receipt readReceipt(Connection connection, Relation job, String pipeline, String subscription, String generation,
                            long sequence) throws SQLException;
        int retireReceipt(Connection connection, Relation job, String pipeline, String subscription, long epoch,
                          String currentFingerprint, String retiredFingerprint) throws SQLException;
    }

    default CutoverStore cutoverStore() {
        throw new UnsupportedOperationException("JDBC_TARGET_ROUTE_CUTOVER_UNSUPPORTED");
    }

    Connection connect(String endpoint, String username, String password, long loginMillis) throws SQLException;
    boolean managedWriterSettings(Connection connection) throws SQLException;
    void pin(Connection connection, Relation relation, boolean readOnly) throws SQLException;
    Database physicalDatabase(Connection connection, boolean pinnedReadOnly) throws SQLException;
    RelationEvidence observeRelation(Connection connection, Relation relation) throws SQLException;
    void requireUnclaimed(Connection connection, Relation ownership, Relation job) throws SQLException;
    PreparedStatement scan(Connection connection, Relation relation, TableSchema table, int limit) throws SQLException;

    PreparedStatement scanBucket(Connection connection, Relation relation, String key, int limit) throws SQLException;
    void replaceBucketRows(Connection connection, Relation relation, List<String> rows) throws SQLException;

    void configureParticipant(Connection connection) throws SQLException;
    Participant participant(Connection connection) throws SQLException;
    boolean lockCoordinator(Connection connection, long key) throws SQLException;
    List<Prepared> prepared(Connection connection, String prefix) throws SQLException;
    boolean hasPrepareCapacity(Connection connection) throws SQLException;
    String transactionId(Connection connection) throws SQLException;
    void prepare(Connection connection, String id) throws SQLException;
    void resolvePrepared(Connection connection, String id, boolean commit) throws SQLException;

    default boolean prepareCapacityFailure(SQLException failure) { return false; }

    String relationObjectId(Connection connection, String qualifiedName) throws SQLException;
    default boolean relationExists(Connection connection, String qualifiedName) throws SQLException {
        return relationObjectId(connection, qualifiedName) != null;
    }
    default String relationObjectId(Connection connection, Relation relation) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_ROUTE_RELATION_LOOKUP_UNSUPPORTED");
    }

    default boolean relationExists(Connection connection, Relation relation) throws SQLException {
        return relationObjectId(connection, relation) != null;
    }

    boolean namespaceExists(Connection connection, String namespace) throws SQLException;
    String namespaceOwner(Connection connection, String namespace) throws SQLException;
    void createIntentRegistry(Connection connection, Relation registry) throws SQLException;

    ReceiptDocument readReceiptDocument(Connection connection, Relation relation, String pipeline, String subscription,
                                        String tableId, String fingerprint, boolean forUpdate, String ambiguityCode)
            throws SQLException;
    default int insertReceiptDocument(Connection connection, Relation relation, String document) throws SQLException {
        return insertReceiptDocument(connection, relation, document, null);
    }
    int insertReceiptDocument(Connection connection, Relation relation, String document, String fingerprint) throws SQLException;
    void addLegacyGapReceiptFields(Connection connection, Relation relation) throws SQLException;
    int writeCommitWitness(Connection connection, Relation witness, String proof) throws SQLException;
    String readCommitWitness(Connection connection, Relation witness, String ambiguityCode) throws SQLException;

    void beginRecoveryInspection(Connection connection) throws SQLException;
    boolean trustedRecoveryTable(Connection connection, String qualifiedName) throws SQLException;

    default boolean trustedRecoveryTable(Connection connection, Relation relation) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_ROUTE_RELATION_LOOKUP_UNSUPPORTED");
    }
    IntentReservation readIntentReservation(Connection connection, Relation registry, String scope, UUID operation, String state)
            throws SQLException;
    String currentJournalFingerprint(Connection connection, Relation job, String pipeline) throws SQLException;
    WitnessObservation observeRecoveryWitness(Connection connection, Relation witness) throws SQLException;
}

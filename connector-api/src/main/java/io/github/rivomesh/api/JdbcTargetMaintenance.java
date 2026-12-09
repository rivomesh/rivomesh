package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.recovery.UniqueRestoreOperation;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;

/** Native target checks used within a host-controlled maintenance transaction. */
public interface JdbcTargetMaintenance {
    void requireSafeDdlSession(Connection connection, String operation) throws Exception;

    String observeOrdinaryIndex(Connection connection, String schema, TableSchema table, String physicalName,
                                String ordinaryIndex, List<String> columns, String constraint,
                                boolean restored) throws Exception;

    String restoredConstraint(Connection connection, String schema, String table, String constraint,
                              List<String> columns) throws Exception;

    interface UniqueRestorationReceipts {
        UniqueRestoreOperation.Receipt find(Connection connection, UniqueRestoreOperation.Approval approval) throws Exception;
        void insert(Connection connection, UniqueRestoreOperation.Receipt receipt) throws Exception;
    }

    UniqueRestorationReceipts uniqueRestorationReceipts(String metadata);

    void installUniqueConstraint(Connection connection, String schema, String table, String constraint,
                                 List<String> columns) throws SQLException;

    JdbcHashPartitions hashPartitions();

    /** Stable product-qualified approval profile included in the adoption plan digest. */
    default String adoptionPlanProfile() { return null; }

    default JdbcAdoptionReceipts adoptionReceipts() {
        throw new UnsupportedOperationException("JDBC_TARGET_ADOPTION_RECEIPTS_UNSUPPORTED");
    }

    default JdbcAdoptedUnique adoptedUnique() {
        throw new UnsupportedOperationException("JDBC_TARGET_ADOPTED_UNIQUE_UNSUPPORTED");
    }

    default JdbcReaderAdmission readerAdmission() {
        throw new UnsupportedOperationException("JDBC_TARGET_READER_ADMISSION_UNSUPPORTED");
    }

    /** Native CLI arguments for stopped-task plans. The host loads the task and retains the approval fence. */
    interface OfflinePlanArguments {
        record Review(Path candidate, String maintenanceUrl, String operation, String previousOperation, Path plan) {}
        record Apply(Path candidate, String maintenanceUrl, Path plan, String digest, boolean abort) {}

        Review review(String[] arguments);
        Apply apply(String[] arguments);
    }

    default OfflinePlanArguments offlinePlanArguments() { return null; }

    interface ManagedRekeyProfile {
        boolean supports(String sourceProduct, String journalProduct, String journalMode);
        String maintenanceUrl(String targetUrl);

        record ConnectionAuthority(String url, String role) {}

        /** Evaluate whether this product can bind its maintenance connection to the saved task login. */
        default boolean acceptsAuthority(ConnectionAuthority target, ConnectionAuthority journal, String selectedRole) {
            return target.url() != null && target.equals(journal) && selectedRole.equals(target.role());
        }
    }

    default ManagedRekeyProfile managedRekeyProfile() { return null; }

    default JdbcWriterAdministration writers() {
        throw new UnsupportedOperationException("JDBC_TARGET_WRITER_ADMINISTRATION_UNSUPPORTED");
    }

    default JdbcReceiptFingerprints receiptFingerprints() {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_FINGERPRINT_UNSUPPORTED");
    }

    default JdbcReceiptLayout receiptLayout() {
        throw new UnsupportedOperationException("JDBC_TARGET_RECEIPT_LAYOUT_UNSUPPORTED");
    }

    /** Existing target receipts at a cut read within the caller's transaction. */
    interface CutReceipts {
        record Scope(String metadata, String pipeline, String subscription) {}
        record Checkpoint(String fingerprint, String generation, long epoch, long sequence,
                          String transactionId, String transactionHash, String skipOperation, String skipHash) {}
        record Snapshot(int schemaVersion, String schemaHash, String state, String snapshotId, int nextPart, long rows) {}

        /** Returns the existing receipt or null. Lock it until the caller ends the transaction when requested. */
        Checkpoint checkpoint(Connection connection, Scope scope, boolean lock) throws SQLException;
        /** Returns the existing receipt or null. Lock it until the caller ends the transaction when requested. */
        Snapshot snapshot(Connection connection, Scope scope, String tableId, boolean lock) throws SQLException;
    }

    default CutReceipts cutReceipts() {
        throw new UnsupportedOperationException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
    }

    default JdbcCrossDatabaseRoutes crossDatabaseRoutes() {
        throw new UnsupportedOperationException("JDBC_TARGET_CROSS_DATABASE_ROUTES_UNSUPPORTED");
    }

    default JdbcRouteMaintenance routes() { throw new UnsupportedOperationException("JDBC_TARGET_ROUTE_MAINTENANCE_UNSUPPORTED"); }

    record Relation(String schema, String name) {}

    enum RelationLock { ACCESS_SHARE, SHARE, SHARE_ROW_EXCLUSIVE, ACCESS_EXCLUSIVE }

    enum ReferentialAction {
        NO_ACTION, RESTRICT, CASCADE, SET_NULL, SET_DEFAULT, UNKNOWN;

        public boolean allowsIndependentChanges() { return this == NO_ACTION || this == RESTRICT; }

        public static ReferentialAction fromName(String value) {
            if (value == null) return UNKNOWN;
            try { return valueOf(value); }
            catch (IllegalArgumentException unrecognized) { return UNKNOWN; }
        }
    }

    /** The string constructor remains available for provider binaries using legacy action codes. */
    record ForeignKey(String updateAction, String deleteAction, Relation child, Relation parent) {
        public ForeignKey(ReferentialAction update, ReferentialAction delete, Relation child, Relation parent) {
            this(update.name(), delete.name(), child, parent);
        }
    }

    void lockRelation(Connection connection, Relation relation, RelationLock mode) throws SQLException;

    void lockAndVerifyPlainRelation(Connection connection, Relation relation) throws SQLException;

    String verifyPlainRelation(Connection connection, Relation relation) throws SQLException;

    List<List<String>> verifyForeignKeyScope(Connection connection, String relationOid,
                                             Set<String> reviewedRelationOids) throws SQLException;

    List<ForeignKey> foreignKeys(Connection connection, Relation relation) throws SQLException;

    record TruncateProfile(String approvalKey, String restartIdentityKey, String errorPrefix) {
        public IllegalStateException failure(String reason) {
            return new IllegalStateException(errorPrefix + reason);
        }
    }

    default TruncateProfile truncateProfile() {
        throw new IllegalStateException("JDBC_TARGET_TRUNCATE_UNSUPPORTED");
    }

    default void beginTruncateSession(Connection connection) throws Exception {
        throw new IllegalStateException("JDBC_TARGET_TRUNCATE_UNSUPPORTED");
    }

    String truncateProof(Connection connection, String oid, Set<String> reviewedOids, String snapshot,
                         long sequence, String transactionId, String transactionHash,
                         boolean sourceRestartsIdentity) throws SQLException;

    void truncate(Connection connection, List<Relation> relations) throws SQLException;

    record AdoptionSettings(String metadata, String legacyOwnershipTable, String ownershipTable, String pipeline,
                            String subscription, List<String> schemas, long maximumMillis, boolean exclusive) {
        public AdoptionSettings { schemas = List.copyOf(schemas); }
    }

    record AdoptionIndex(String ordinaryName, List<String> columns, String constraint) {
        public AdoptionIndex { columns = List.copyOf(columns); }
    }

    interface AdoptionView {
        boolean pin(List<Relation> relations) throws Exception;
        String blocker(Relation relation, boolean adopted, String verifiedWriterTrigger,
                       String restoredConstraint) throws Exception;
        String catalogEvidence(Relation relation, TableSchema table, String journalNamespace,
                               boolean adopted, AdoptionIndex candidate, boolean restored) throws Exception;
    }

    AdoptionView openAdoptionView(Connection connection, AdoptionSettings settings, Runnable deadline) throws Exception;

    void verifyAdoptedTextIndex(Connection connection, String schema, TableSchema table, String column,
                                String indexName) throws SQLException;

    void requireReleasedWriter(Connection connection, String metadata) throws SQLException;

    String witnessName();
    void installWitness(Connection connection, String metadata, String controlTable, String schema, String table,
                        String pipeline, String subscription) throws SQLException;
    String inspectWitness(Connection connection, String metadata, String schema, String table,
                          String role) throws SQLException;
    void removeWitness(Connection connection, String metadata, String schema, String table) throws SQLException;
}

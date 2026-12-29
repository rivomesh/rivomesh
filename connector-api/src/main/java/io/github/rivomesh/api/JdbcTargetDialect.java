package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native SQL and storage rules used inside the shared transactional target engine. */
public interface JdbcTargetDialect {
    /** Physical target provisioning inside the caller's connection and transaction. */
    interface Bootstrap {
        void createNamespace(Connection connection, String schema) throws SQLException;

        void createCheckpointTables(Connection connection, String schema) throws SQLException;

        /** The shared engine supplies the validated column and primary key declarations. */
        void createTable(Connection connection, Relation relation, String definition) throws SQLException;

        void createIndex(Connection connection, Relation relation, String index, List<String> columns, boolean unique)
                throws SQLException;
    }

    /** A possible race on the initial receipt insert. The engine still locks and verifies identity after rollback. */
    default boolean possibleReceiptConflict(SQLException failure) { return false; }

    /** Opt into connector-owned provisioning. Participating dialects also provide `ensureOwnership`. */
    default Bootstrap bootstrap() { return null; }

    boolean matchesDatabase(Connection connection) throws SQLException;

    boolean matchesSharedDdlServer(Connection connection) throws SQLException;

    String receiptTableName(String role);

    String ownershipTable();

    void checkOwnershipLayout(Connection connection, String schema) throws SQLException;

    void createUnclaimedOwnership(Connection connection, String schema) throws SQLException;

    /** Verifies the ownership catalog and creates the registry if it is absent. */
    default void ensureOwnership(Connection connection, String schema) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_OWNERSHIP_UNSUPPORTED");
    }

    boolean supportsExistingBusinessStructure();

    /**
     * Verify unmanaged dependencies before accepting the target relation. Return false to let the
     * host use the established JDBC checks. The host separately verifies any approved foreign keys.
     */
    default boolean checkBusinessDependencies(Connection connection, Relation relation, boolean approvedForeignKeys,
                                              String verifiedWriterTrigger) throws SQLException {
        return false;
    }

    boolean supportsRecoveryReceipts();

    boolean supportsFailureReview();

    boolean supportsExistingBaseline();

    /** Return a native declaration when this type needs special treatment, or null for the shared default. */
    String nativeColumnType(TableSchema.Column column);

    /** Validate product-specific types, or return null for the shared metadata check. */
    Boolean nativeColumnMatches(TableSchema.Column column, int jdbcType, String typeName, int scale);

    /** Return true when the parameter has been bound using the native representation. */
    boolean bindNative(PreparedStatement statement, int parameter, TableSchema.Column column, String value)
            throws SQLException;

    /** Return the read-back expression for a quoted column, or null for the shared projection. */
    default String comparisonProjection(TableSchema.Column column, String identifier) { return null; }

    /** Return a cell for a native value, or null to use the shared decoder. */
    Cell readNative(ResultSet result, int column, TableSchema.Column definition) throws SQLException;

    boolean allowsKeyOnlyBeforeImage(TableSchema table);

    Map<String, String> checkpointConnectionProperties();

    String databaseTime(Connection connection) throws SQLException;

    void boundRecoveryLocks(Connection connection) throws SQLException;

    void prepareUniqueReview(Connection connection, long maximumMillis, boolean modifying) throws SQLException;

    void verifyUniqueReviewRelation(Connection connection, String schema, String table) throws SQLException;

    JdbcTargetSchemaChanges schemaChanges();

    void prepareBaseline(Connection connection) throws SQLException;

    void checkBaselineTable(Connection connection, String schema, String table) throws SQLException;
}

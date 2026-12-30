package io.github.rivomesh.api;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/** Native SQL and type rules used by the shared transactional JDBC writer. */
public interface JdbcSqlTarget {
    record ReceiptIdentity(String pipelineId, String subscriptionId, String fingerprint, String generation) {}
    record ReceiptNames(String prefix, String owner, boolean current) {
        public String receiptName(String key) { return prefix + key; }
    }
    record Index(List<String> columns, boolean unique, boolean ascending) {}
    record TableCatalog(List<String> primary, Map<String, Index> indexes) {}
    record PlannedIndex(List<String> columns, boolean unique, String action) {}

    boolean matches(Connection connection) throws SQLException;
    boolean schemaExists(Connection connection, String schema) throws SQLException;
    boolean tableExists(Connection connection, String schema, String table) throws SQLException;
    default void checkOwnershipDependencies(Connection connection, String schema, String table) throws SQLException {}
    default void requireOwnershipTable(Connection connection, String schema, String table) throws SQLException {
        checkOwnershipDependencies(connection, schema, table);
    }
    default boolean checkBusinessDependencies(Connection connection, String schema, String table) throws SQLException {
        return false;
    }
    default boolean checkBusinessTriggers(Connection connection, String schema, String table, String writerTrigger)
            throws SQLException { return false; }

    default JdbcWritePermissions writePermissions() { return null; }

    String receiptTableName(String logicalName);
    String ownershipTable();
    String createSql(String sql);
    String updateLock();
    default String lockedTable(String table) { return table; }
    String firstRowQuery(String qualifiedTable);
    boolean qualifyIndexName();

    String columnType(TableSchema.Column column);
    default int nullJdbcType(TableSchema.Column column) { return Types.NULL; }
    default Boolean nativeColumnMatches(Connection connection, String schema, String table, TableSchema.Column column,
                                        ResultSetMetaData metadata, int index, String typeName) throws SQLException {
        return null;
    }
    default void validateNamespaces(String metadata, Collection<String> business) {}
    default void validateMappings(TaskScope.Target scope, String metadata, Collection<String> business) {
        validateNamespaces(metadata, business);
    }
    default boolean requiresPrecreatedNamespaces() { return false; }
    default boolean choosesReceiptLayout() { return false; }
    default boolean supportsTableRouting() { return false; }
    default String structureConstraintsSql() { return null; }

    record StructureQuery(String sql, List<String> fields) {
        public StructureQuery { fields = List.copyOf(fields); }
    }

    default StructureQuery structureForeignKeys() { return null; }
    default StructureQuery structureIndexes() { return null; }
    default boolean networkTimeoutUnsupported(SQLException failure) { return false; }
    default boolean usesConnectedDatabase() { return false; }
    default boolean reservedTableName(String table) { return false; }
    default boolean duplicateKey(SQLException failure) { return false; }
    default boolean updateReceiptBeforeLock() { return false; }
    default String receiptIntegerType() { return "BIGINT"; }
    default String receiptTransactionIdType() { return "VARCHAR(512)"; }

    default ReceiptNames selectReceiptNames(Connection connection, ReceiptIdentity identity) throws SQLException { return null; }
    default void requireReceiptNames(Connection connection, ReceiptIdentity identity, ReceiptNames expected) throws SQLException {}
    default void requireCurrentReceiptNames(Connection connection) throws SQLException {}
    default void requireControlTable(Connection connection, String namespace, String name, List<String> key) throws SQLException {}

    default TableCatalog tableCatalog(Connection connection, String schema, String table) throws SQLException { return null; }
    default boolean hasTableValidation() { return false; }
    default void validateTable(TableSchema table, List<PlannedIndex> indexes) {}
    default void validatePreparedTable(TableSchema table, String targetName, List<String> keys, List<PlannedIndex> indexes) {}
    default boolean bindsNationalText(TableSchema.Column column) { return false; }
    default boolean bindsCharacterStream(TableSchema.Column column) { return false; }
    default void validateValue(TableSchema.Column column, String value) {}

    /** A connector that distinguishes a newly created receipt namespace from its legacy layout. */
    interface FreshReceiptLayout {
        boolean select(Connection connection, String metadata, ReceiptIdentity identity, java.util.Set<String> destinations)
                throws SQLException;
        void checkLegacyLayout(Connection connection, String metadata, Iterable<String> destinations);
        void checkOwnership(Connection connection, String schema, boolean fresh) throws SQLException;
        boolean markerVisible(Connection connection, String schema, String marker) throws SQLException;
        String originColumn();
        List<String> receiptNames();
    }

    default FreshReceiptLayout freshReceiptLayout() { return null; }

    default boolean precreatesBaselineOwnership() { return false; }
    default void requireBaselineEngine(Connection connection) throws SQLException, SyncFailure {}
    default void verifyBaselineControlTable(Connection connection, String schema, String table, String qualified)
            throws SQLException, SyncFailure {}
    default void prepareBaselineConnection(Connection connection) throws SQLException {}
    default void verifyBaselineRelation(Connection connection, String schema, String table) throws SQLException, SyncFailure {}
    default int baselineKeyBatch(int keyColumns) { return 128; }
    default String baselineRowCount() { return "COUNT(*)"; }
    default String baselineKeyPredicate(List<String> quotedKeys, int rows) { return null; }
    default Map<String, Index> indexes(Connection connection, String schema, String table) throws SQLException {
        var catalog = tableCatalog(connection, schema, table);
        return catalog == null ? null : catalog.indexes();
    }

    default boolean supportsLockedBaseline() { return false; }

    /** Setup runs inside the transaction that locks each business relation and writes its receipt. */
    default boolean supportsSessionLockedBaseline() { return false; }
    default void lockBaselineTable(Connection connection, String table, String qualifiedName)
            throws SQLException, SyncFailure {
        throw new UnsupportedOperationException("TARGET_BASELINE_UNSUPPORTED_TABLE");
    }
    default boolean retryCreate(SQLException failure, String query) { return false; }
    default String projectionPreviewKey() { return null; }
    default Map<String, String> projectionPreview(TableSchema table, boolean acknowledgeTextConversions) { return Map.of(); }
    default String timeComparisonSeconds(String identifier) { return "EXTRACT(EPOCH FROM " + identifier + ")"; }

    default boolean readAsLongText(TableSchema.Column column) { return false; }
    default boolean bindNative(PreparedStatement statement, int index, TableSchema.Column column, String value)
            throws SQLException { return false; }

    default boolean bindAsText(TableSchema.Type type) { return false; }

    default void validateTask(TaskScope.Target scope, boolean configuredDatabaseSource) {}
    /** Opt-in for a capture route that starts at a log position with no relational snapshot. */
    default boolean supportsPositionOnlyStart(TaskScope.Target scope, String captureRoute) { return false; }
}

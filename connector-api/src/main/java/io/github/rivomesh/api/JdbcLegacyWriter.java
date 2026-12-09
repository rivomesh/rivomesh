package io.github.rivomesh.api;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.RepairConnectionGuard;
import io.github.rivomesh.cdc.TableSchema;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;

/** Physical SQL and metadata of a historical transactional writer layout. */
public interface JdbcLegacyWriter {
    /** Locks and verifies preexisting rows while the host commits the baseline and its receipt. */
    interface ExistingTables {
        boolean verifiedBaseline(String product, String sourceProduct);
        boolean supportsRecoveryReceipts(String product);
        boolean supportsExistingStructure(String product);
        boolean readsCivilDateLocally(String product);
        boolean lockBaselineRows(String product);
        void boundRecoveryLocks(Connection connection, String product) throws SQLException;
        void requireBaselineServer(Connection connection) throws SQLException;
        void requireBaselineTable(Connection connection, String namespace, String table) throws SQLException;
        long lockAndCount(Connection connection, String table, String key, RepairConnectionGuard guard) throws Exception;
        String baselineRowLock();
    }

    default ExistingTables existingTables() { return null; }

    String family();

    String driver();

    default boolean qualifiedPlacement(String product) { return false; }

    default JdbcWorkspaceProvider.CatalogDialect catalogDialect() { return null; }

    default String catalogReadOnlyTransaction(Connection connection, String product) throws SQLException { return null; }

    default List<String> previewColumnFilters() { return List.of(); }

    default JdbcWorkspaceProvider.RelationSql relationSql() { return null; }

    default boolean catalogNamespace() { return false; }

    default String projectedSchema(String schema) { return schema; }

    String endpointPrefix();

    default Integer defaultPort() { return null; }

    /** Projects a native type into the relational catalog's portable view. */
    default AnalyticalCatalog.Projection portableProjection(String nativeType) { return postgresProjection(nativeType); }

    default AnalyticalCatalog.Projection postgresProjection(String nativeType) { return null; }

    /** Zero leaves routed-target eligibility to the host's other target contracts. */
    default int routedIdentifierBytes(String product) { return 0; }

    default boolean sameServer(String first, String second) { return false; }

    default JdbcTableCatalog catalogTables() { return null; }

    boolean matchesDatabaseProduct(String metadataName);

    /** A native identity query may qualify a wire-compatible server with different JDBC metadata. */
    default boolean qualifiesWithSessionInspection(String product) { return false; }

    default void inspectWriterSession(Connection connection, String product) throws SQLException {}

    default String observeWritableEndpoint(Connection connection, String product) throws SQLException { return null; }

    default boolean requiresRepairVisibility(String product) { return false; }

    default void requireRepairVisibility(Connection connection) throws SQLException {}

    int fetchSize();

    /** Null delegates value decoding to the shared JDBC reader. */
    default Cell read(ResultSet result, int position, TableSchema.Column column) throws SQLException { return null; }

    String quote(String identifier);

    default String quoteOwnedIdentifier(String identifier) { return quote(identifier); }

    default boolean baseTableExists(Connection connection, String namespace, String table) throws SQLException {
        return false;
    }

    default boolean duplicateKey(SQLException failure) { return false; }

    String createNamespace(String identifier);

    String tableStorage(String collation);

    String payloadType();

    String columnType(TableSchema.Column column);

    String clockProjection(String identifier);

    /** Null selects the default JDBC metadata comparison for this column. */
    default Boolean matchesColumn(Connection connection, String namespace, String table, TableSchema.Column column,
                                  int type, String typeName) throws SQLException { return null; }

    /** The caller has already normalized JSON and validated temporal values. */
    default boolean bind(PreparedStatement statement, int position, TableSchema.Column column, String value)
            throws SQLException { return false; }

    void requireTransactionalTable(Connection connection, String namespace, String table, String failure) throws SQLException;

    void requireTransactionalReceipts(Connection connection, String namespace, List<String> tables, String failure)
            throws SQLException;
}

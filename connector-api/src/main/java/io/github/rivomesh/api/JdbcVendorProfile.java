package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.List;

/** Connection admission for an existing JDBC target engine before it reads or writes checkpoints. */
public interface JdbcVendorProfile {
    String product();
    String driver();
    String endpointPrefix();
    Map<String, String> checkWriter(Connection connection) throws SQLException;

    record DiagnosticAddress(String authority, Integer defaultPort, String instance) {}

    @FunctionalInterface
    interface DiagnosticAddressReader {
        DiagnosticAddress read(String authority, String parameters);
    }

    /** Returns observed address components without emitting options or credentials. */
    default DiagnosticAddressReader diagnosticAddressReader() { return null; }

    default boolean authenticationRejected(SQLException failure) { return false; }

    default String targetErrorCode(SQLException failure) { return null; }

    default boolean validEndpoint(String endpoint) { return endpoint != null && endpoint.startsWith(endpointPrefix()); }

    default List<String> physicalIdentity(Connection connection) throws SQLException {
        throw new SQLException("JDBC_PHYSICAL_IDENTITY_UNAVAILABLE");
    }

    default String currentDatabase(Connection connection) throws SQLException { return connection.getCatalog(); }

    default Map<String, String> checkWriter(Connection connection, String database) throws SQLException {
        return checkWriter(connection);
    }

    /** The current receipt layout and admission rules of a transactional PostgreSQL-compatible target. */
    record PgTarget(JdbcReceiptLayout receipts, String permissionRelation, String permissionRefusal,
                    boolean mysqlBaseline, boolean oracleSource, boolean localOracleDate, boolean compatibleBusinessCatalog,
                    boolean baselineLockNoWait) {
        public PgTarget(JdbcReceiptLayout receipts, String permissionRelation, String permissionRefusal,
                        boolean mysqlBaseline, boolean oracleSource, boolean localOracleDate) {
            this(receipts, permissionRelation, permissionRefusal, mysqlBaseline, oracleSource, localOracleDate, false, false);
        }

        public boolean readsCivilDateLocally() { return localOracleDate; }

        public boolean acceptsLegacyBaseline() { return mysqlBaseline; }
    }

    default java.util.Set<String> legacySourceProducts() { return java.util.Set.of(); }

    @FunctionalInterface
    interface SourcePermissions {
        void inspect(java.sql.Connection connection, java.util.List<String> relations, JdbcPermissionReview review);
    }

    default SourcePermissions sourcePermissions() { return null; }

    default JdbcTargetObjectMigration targetObjectMigration() { return null; }

    default JdbcSqlTarget sqlTarget() { return null; }

    default JdbcReceiptMigration receiptMigration() { return null; }

    default PgTarget pgTarget() { return null; }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
}

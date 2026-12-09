package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Map;

/** A JDBC target with native receipt selection and a server-specific baseline session lock. */
public interface JdbcSessionWriter {
    interface BaselineLock extends AutoCloseable {
        void verify() throws SQLException;
        @Override void close() throws SQLException;
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    String product();
    boolean matchesProductName(String observed);
    Map<String, String> openWriter(Connection connection) throws SQLException;
    boolean tableExists(Connection connection, String namespace, String table) throws SQLException;
    boolean databaseExists(Connection connection, String namespace) throws SQLException;
    boolean retryable(Throwable failure);
    void verifySourcePair(Connection connection, String source) throws SQLException;

    JdbcSqlTarget.ReceiptNames selectReceiptNames(Connection connection, String metadata, Iterable<String> destinations,
                                                 JdbcSqlTarget.ReceiptIdentity identity, boolean existingOnly) throws SQLException;
    void verifyOwnership(Connection connection, String namespace, JdbcSqlTarget.ReceiptNames names) throws SQLException;
    String receiptLayoutChanged();

    void requireExistingBaseline(Connection connection) throws Exception;
    BaselineLock lockExistingBaseline(Connection connection, Collection<String> relations) throws SQLException;
    void verifyBaselineControl(Connection connection, String namespace, String table) throws SQLException;
    void verifyBaselineBusiness(Connection connection, String namespace, String table) throws SQLException;

    JdbcWritePermissions writePermissions();
}

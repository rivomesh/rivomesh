package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Properties;

/** Initializes a connection opened by the host with the declared JDBC driver. */
public interface JdbcSessionProvider {
    String driver();
    void initialize(Connection connection) throws SQLException;

    /** A platform default used only when a product has no session provider for this driver. */
    default boolean fallback() { return false; }

    interface EndpointPolicy {
        boolean valid(String endpoint);
        String forStorage(String endpoint);
        String forDriver(String endpoint);
        String invalidEndpointCode(String endpoint);
        boolean tlsRejected(SQLException failure);
    }

    default EndpointPolicy endpointPolicy() { return null; }
    default void configure(Properties properties) {}
    default SQLException connectionFailure(SQLException failure) { return failure; }
    default SQLException loginFailure(Driver driver, String endpoint, Properties properties, SQLException failure) {
        return failure;
    }
    default boolean maskedDatabaseLogin(SQLException failure) { return false; }
    default boolean retryDatabaseLogin(Driver driver, String endpoint, Properties properties) { return false; }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
}

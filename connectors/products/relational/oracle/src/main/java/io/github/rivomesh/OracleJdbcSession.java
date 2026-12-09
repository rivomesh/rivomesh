package io.github.rivomesh;

import io.github.rivomesh.api.JdbcSessionProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

public final class OracleJdbcSession implements JdbcSessionProvider {
    private static final EndpointPolicy ENDPOINT = new EndpointPolicy() {
        @Override public boolean valid(String endpoint) { return OracleJdbcAddress.isValid(endpoint); }
        @Override public String forStorage(String endpoint) { return OracleTcpsAddress.withRequiredIdentity(endpoint); }
        @Override public String forDriver(String endpoint) { return OracleJdbcAddress.forDriver(endpoint); }
        @Override public String invalidEndpointCode(String endpoint) {
            return OracleTcpsAddress.isTcps(endpoint)
                    ? "CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED" : "CONNECTION_ORACLE_SERVICE_REQUIRED";
        }
        @Override public boolean tlsRejected(SQLException failure) { return OracleTcpsAddress.tlsRejected(failure); }
    };

    @Override public String driver() { return "oracle.jdbc.OracleDriver"; }
    @Override public EndpointPolicy endpointPolicy() { return ENDPOINT; }
    @Override public void configure(Properties properties) { properties.putIfAbsent("oracle.net.CONNECT_TIMEOUT", "5000"); }
    @Override public void initialize(Connection connection) {}
}

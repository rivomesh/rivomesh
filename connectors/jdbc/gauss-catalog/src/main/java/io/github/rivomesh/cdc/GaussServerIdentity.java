package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/** Server identity checks shared by products using the Gauss JDBC protocol. */
final class GaussServerIdentity {
    public static final String SERVER_VERSION_SQL = "SELECT pg_catalog.version()";

    private GaussServerIdentity() {}

    static Map<String, String> requireOpenGauss(String version) {
        if (!isOpenGauss(version)) throw new IllegalStateException("OPENGAUSS_TARGET_ENGINE_MISMATCH");
        return Map.of("engine", "OPENGAUSS", "version", version);
    }

    static String serverVersion(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery(SERVER_VERSION_SQL)) {
                if (!rows.next()) throw new SQLException("TARGET_VERSION_UNAVAILABLE");
                String version = rows.getString(1);
                if (version == null) throw new SQLException("TARGET_VERSION_UNAVAILABLE");
                return version;
            }
        }
    }

    static boolean connectedToOpenGauss(Connection connection) throws SQLException {
        return isOpenGauss(serverVersion(connection));
    }

    static boolean isOpenGauss(String version) {
        return version.startsWith("(openGauss ") || version.startsWith("openGauss ");
    }
}

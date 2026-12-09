package io.github.rivomesh.h2;

import io.github.rivomesh.cdc.Codec;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

final class H2Connection {
    static final String PRODUCT = "H2_DATABASE";
    static final String DRIVER = "org.h2.Driver";
    static final String PREFIX = "jdbc:h2:tcp://";
    static final String EXAMPLE = PREFIX + "127.0.0.1:9092/database";
    static final String VERSION = "2.2.224";

    private H2Connection() {}

    static void validate(String endpoint) { address(endpoint); }

    static String destinationKey(String endpoint) {
        var address = address(endpoint);
        int port = address.getPort() < 0 ? 9092 : address.getPort();
        return PREFIX + address.getHost().toLowerCase(Locale.ROOT) + ":" + port + address.getRawPath();
    }

    private static URI address(String endpoint) {
        if (endpoint == null || !endpoint.startsWith(PREFIX))
            throw new IllegalArgumentException("H2_ENDPOINT_INVALID");
        URI address;
        try {
            address = URI.create(endpoint.substring("jdbc:h2:".length()));
        } catch (IllegalArgumentException malformed) {
            throw new IllegalArgumentException("H2_ENDPOINT_INVALID");
        }
        if (address.getHost() == null || address.getRawUserInfo() != null || address.getRawQuery() != null
                || address.getRawFragment() != null || address.getPort() == 0 || address.getPort() > 65535
                || !address.getRawPath().matches("/[a-zA-Z0-9_][a-zA-Z0-9_-]{0,127}"))
            throw new IllegalArgumentException("H2_ENDPOINT_INVALID");
        return address;
    }

    static boolean matches(Connection connection) throws SQLException {
        return "H2".equals(connection.getMetaData().getDatabaseProductName())
                && connection.getMetaData().getDatabaseProductVersion().startsWith(VERSION + " ");
    }

    static boolean provesSeparateSource(Connection connection, String sourceProduct) throws SQLException {
        return "POSTGRESQL".equals(sourceProduct) && matches(connection);
    }

    static String requireEngine(Connection connection) throws SQLException {
        if (!matches(connection)) throw new IllegalArgumentException("H2_PROFILE_UNSUPPORTED");
        return connection.getMetaData().getDatabaseProductVersion();
    }

    static String identity(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery("SELECT DATABASE_PATH()")) {
                if (!rows.next()) throw new SQLException("H2_SOURCE_IDENTITY_UNAVAILABLE");
                String path = rows.getString(1);
                if (path == null || path.isBlank()) throw new SQLException("H2_SOURCE_IDENTITY_UNAVAILABLE");
                return Codec.sha256(path);
            }
        }
    }
}

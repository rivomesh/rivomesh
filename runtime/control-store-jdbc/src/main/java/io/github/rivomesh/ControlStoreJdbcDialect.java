package io.github.rivomesh;

import io.github.rivomesh.api.JdbcControlDialect;
import java.sql.Connection;
import java.sql.SQLException;

/** SQL used by the default shared control-store backend. */
public final class ControlStoreJdbcDialect implements JdbcControlDialect {
    public static final String JDBC_DRIVER = "org.postgresql.Driver";
    private static final int TIMEOUT_SECONDS = 5;

    @Override public String driver() {
        return JDBC_DRIVER;
    }

    @Override public boolean acceptsEndpoint(String url) { return url.startsWith("jdbc:postgresql:"); }

    @Override public String connectionUrl(String url) {
        String separator = url.contains("?") ? "&" : "?";
        return url + separator + "connectTimeout=" + TIMEOUT_SECONDS + "&socketTimeout=" + TIMEOUT_SECONDS;
    }

    @Override public void initializeSession(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.execute("SET lock_timeout='5s'");
        }
    }

    @Override public boolean isDurableTable(Connection connection, String namespace, String table) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT r.relkind='r' AND r.relpersistence='p' AND NOT r.relhasrules
                FROM pg_catalog.pg_class r
                JOIN pg_catalog.pg_namespace n ON r.relnamespace=n.oid
                WHERE n.nspname=? AND r.relname=?
                """)) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, namespace);
            statement.setString(2, table);
            try (var result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1) && !result.next();
            }
        }
    }

    @Override public long nowMillis(Connection connection) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp())*1000 AS BIGINT)")) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            try (var result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    @Override public void lockBootstrap(Connection connection, String namespace) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT pg_advisory_lock(?)")) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            // Preserve the lock key shared with control stores running an older binary.
            statement.setLong(1, namespace.hashCode());
            try (var ignored = statement.executeQuery()) {
                // The lock belongs to the session.
            }
        }
    }
}

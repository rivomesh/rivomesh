package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.cdc.TableSchema;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class PostgresqlTargetProvider implements JdbcTargetProvider {
    public static final String PRODUCT = "POSTGRESQL";

    @Override public Profile profile() {
        return new Profile(PRODUCT, "PostgreSQL", "POSTGRESQL_TRANSACTIONAL_V1",
                Engine.POSTGRESQL, null, List.of());
    }

    @Override public void validateEndpoint(String endpoint) {
        if (endpoint == null || org.postgresql.Driver.parseURL(endpoint, null) == null)
            throw new IllegalArgumentException("JDBC_TARGET_ENDPOINT_INVALID");
    }

    @Override public void validateOptions(Map<String, String> options) {
        if (!options.isEmpty()) throw new IllegalArgumentException("JDBC_TARGET_OPTION_INVALID");
    }

    @Override public String destinationKey(String endpoint) {
        var uri = URI.create(endpoint.substring("jdbc:".length()));
        if (uri.getHost() == null) throw new IllegalArgumentException("JDBC_TARGET_ENDPOINT_INVALID");
        return "postgresql://" + uri.getHost().toLowerCase(Locale.ROOT) + ":"
                + (uri.getPort() < 0 ? 5432 : uri.getPort()) + uri.getPath();
    }

    @Override public Database inspect(Connection connection) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT current_database(), current_setting('server_version'), oid::text
                FROM pg_catalog.pg_database WHERE datname = current_database()
                """)) {
            statement.setQueryTimeout(5);
            try (var row = statement.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("JDBC_TARGET_IDENTITY_UNAVAILABLE");
                return new Database(row.getString(1), row.getString(2), row.getString(3));
            }
        }
    }

    @Override public List<String> schemas(Connection connection, String after, int limit) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT nspname FROM pg_catalog.pg_namespace
                WHERE nspname COLLATE "C" > ? AND has_schema_privilege(oid, 'USAGE')
                  AND left(nspname, 3) <> 'pg_' AND nspname <> 'information_schema'
                ORDER BY nspname COLLATE "C" LIMIT ?
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, after == null ? "" : after);
            query.setInt(2, limit);
            try (var rows = query.executeQuery()) {
                var names = new ArrayList<String>();
                while (rows.next()) names.add(rows.getString(1));
                return names;
            }
        }
    }

    @Override public void checkReceiptLayout(Connection connection, String schema) throws SQLException {
        PostgresqlTargetProtocol.requireCurrentLayout(connection, schema);
    }

    @Override public String columnType(TableSchema.Column column, String engineType, Map<String, String> options) {
        return engineType;
    }
}

package io.github.rivomesh.example.postgrestext;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.cdc.TableSchema;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** A PostgreSQL-compatible destination profile with a configurable representation for bounded strings. */
public final class PostgresTextProvider implements JdbcTargetProvider {
    @Override public Profile profile() {
        return new Profile("RIVOMESH_PG_TEXT", "PostgreSQL Text Profile", "PG17_TEXT_V1",
                Engine.POSTGRESQL, "META-INF/rivomesh/postgres-text/logo.png", List.of(
                new ConnectorProvider.Option("textStorage", "Bounded string storage", "有长度的字符串存储",
                        false, "TEXT", true)));
    }

    private static URI address(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("jdbc:postgresql://"))
            throw new IllegalArgumentException("JDBC_TARGET_ENDPOINT_INVALID");
        try {
            var address = URI.create(endpoint.substring("jdbc:".length()));
            if (address.getHost() != null && address.getRawUserInfo() == null
                    && address.getPort() != 0 && address.getPort() <= 65535
                    && address.getRawFragment() == null && address.getRawPath().matches("/[A-Za-z0-9_-]+")
                    && (address.getRawQuery() == null
                    || Set.of("sslmode=require", "sslmode=verify-full").contains(address.getRawQuery()))) return address;
        } catch (IllegalArgumentException invalid) {
            // Keep connection string details out of validation diagnostics.
        }
        throw new IllegalArgumentException("JDBC_TARGET_ENDPOINT_INVALID");
    }

    @Override public void validateEndpoint(String endpoint) { address(endpoint); }

    @Override public String destinationKey(String endpoint) {
        var address = address(endpoint);
        return "postgresql://" + address.getHost().toLowerCase(Locale.ROOT) + ":"
                + (address.getPort() < 0 ? 5432 : address.getPort()) + address.getPath();
    }

    @Override public void validateOptions(Map<String, String> options) {
        if (!Set.of("VARCHAR", "TEXT").contains(options.getOrDefault("textStorage", "")))
            throw new IllegalArgumentException("JDBC_TARGET_OPTION_INVALID");
    }

    @Override public Database inspect(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT datname, current_setting('server_version'), oid::text,
                       current_setting('server_version_num'), pg_encoding_to_char(encoding), pg_is_in_recovery()
                FROM pg_catalog.pg_database WHERE datname = current_database()
                """)) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("JDBC_TARGET_IDENTITY_UNAVAILABLE");
                int version = rows.getInt(4);
                if (version < 170000 || version >= 180000 || !"UTF8".equals(rows.getString(5)) || rows.getBoolean(6))
                    throw new IllegalStateException("JDBC_TARGET_PROFILE_UNSUPPORTED");
                return new Database(rows.getString(1), rows.getString(2), rows.getString(3));
            }
        }
    }

    @Override public List<String> schemas(Connection connection, String after, int limit) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT schema_name FROM information_schema.schemata
                WHERE schema_name COLLATE "C" > ? AND schema_name !~ '^pg_' AND schema_name <> 'information_schema'
                ORDER BY schema_name COLLATE "C" LIMIT ?
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, after == null ? "" : after);
            query.setInt(2, limit);
            try (var rows = query.executeQuery()) {
                var result = new ArrayList<String>();
                while (rows.next()) result.add(rows.getString(1));
                return result;
            }
        }
    }

    @Override public void checkReceiptLayout(Connection connection, String schema) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = ? AND left(c.relname, 9) = 'rm3_sink_' LIMIT 1
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("JDBC_TARGET_PROFILE_UNSUPPORTED");
            }
        }
    }

    @Override public String columnType(TableSchema.Column column, String engineType, Map<String, String> options) {
        return column.type == TableSchema.Type.STRING && engineType.startsWith("VARCHAR(")
                && "TEXT".equals(options.get("textStorage")) ? "TEXT" : engineType;
    }
}

package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/** JDBC catalog and SQL bound to the database in the saved Oscar endpoint. */
final class OscarCatalog {
    private OscarCatalog() {}

    static String database(String endpoint) {
        try {
            URI address = URI.create(endpoint.substring(5));
            String path = address.getPath();
            if (!"oscar".equals(address.getScheme()) || address.getHost() == null || address.getPort() < 1
                    || address.getPort() > 65535 || address.getUserInfo() != null || address.getFragment() != null
                    || address.getQuery() != null || path == null || !path.matches("/[A-Za-z_][A-Za-z0-9_]{0,127}"))
                throw new IllegalArgumentException();
            return path.substring(1);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_UNSUPPORTED");
        }
    }

    static Connection open(ConnectionRegistry.Definition definition) throws SQLException {
        var connection = JdbcConnections.open("com.oscar.Driver", definition.endpoint(),
                definition.username(), definition.credential());
        try {
            String engine = connection.getMetaData().getDatabaseProductName();
            if (engine == null || !engine.toLowerCase(Locale.ROOT).contains("oscar"))
                throw new TaskService.Conflict("CONNECTION_PROFILE_MISMATCH");
            return connection;
        } catch (SQLException | RuntimeException rejected) {
            try { connection.close(); } catch (SQLException close) { rejected.addSuppressed(close); }
            throw rejected;
        }
    }

    static java.util.List<ConnectionExplorer.Item> browse(ConnectionRegistry.Definition definition,
            ConnectionExplorer.BrowseSelection scope, ConnectionExplorer.Kind kind) {
        String database = database(definition.endpoint());
        if (scope.catalog() != null && !database.equals(scope.catalog()))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        var items = new TreeMap<String, ConnectionExplorer.Item>();
        try (var connection = open(definition)) {
            var metadata = connection.getMetaData();
            switch (kind) {
                case CATALOG -> add(items, database, null, scope.after());
                case SCHEMA -> {
                    try (var rows = metadata.getSchemas()) {
                        while (rows.next()) add(items, rows.getString("TABLE_SCHEM"), null, scope.after());
                    }
                }
                case TABLE -> {
                    try (var rows = metadata.getTables(null, scope.schema(), null, new String[] {"TABLE", "VIEW"})) {
                        while (rows.next()) if (scope.schema().equals(rows.getString("TABLE_SCHEM")))
                            add(items, rows.getString("TABLE_NAME"), rows.getString("TABLE_TYPE"), scope.after());
                    }
                }
                default -> throw new IllegalArgumentException("CONNECTION_EXPLORER_REQUEST_INVALID");
            }
            return items.values().stream().limit(scope.limit() + 1L).toList();
        } catch (SQLException failure) {
            String code = failure instanceof JdbcConnections.DriverFailure ? "CONNECTION_EXPLORER_DRIVER_UNAVAILABLE"
                    : "CONNECTION_EXPLORER_QUERY_FAILED";
            throw new TaskService.Conflict(code);
        }
    }

    private static void add(Map<String, ConnectionExplorer.Item> items, String name, String type, String after) {
        if (name != null && !name.isBlank() && name.length() <= 128 && (after == null || name.compareTo(after) > 0))
            items.putIfAbsent(name, new ConnectionExplorer.Item(name, type, null));
        if (items.size() > 10000) throw new TaskService.Conflict("CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE");
    }
}

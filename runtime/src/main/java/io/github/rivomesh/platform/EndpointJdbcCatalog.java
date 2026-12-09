package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.MessageConnectors;

import java.io.IOException;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/** JDBC metadata for products whose connection is bound to one database in the endpoint. */
final class EndpointJdbcCatalog {
    record Profile(String product, String scheme, String driver, String engineName, String sqlStatus,
                   String sourceNote, String sourceNoteZh) {}

    private static final Map<String, Profile> PROFILES = load();

    private EndpointJdbcCatalog() {}

    static Iterable<Profile> profiles() {
        return PROFILES.values();
    }

    static boolean supports(String product) {
        return product != null && PROFILES.containsKey(product);
    }

    private static Map<String, Profile> load() {
        try (var resource = EndpointJdbcCatalog.class.getResourceAsStream("/META-INF/rivomesh/endpoint-jdbc-v1.json")) {
            if (resource == null) return Map.of();
            var profiles = new LinkedHashMap<String, Profile>();
            for (var profile : Model.JSON.readValue(resource, Profile[].class)) {
                if (!MessageConnectors.productId(profile.product())
                        || profile.scheme() == null || !profile.scheme().matches("[a-z][a-z0-9+.-]*")
                        || profile.driver() == null || !profile.driver().matches("[a-zA-Z_$][a-zA-Z0-9_$.]*")
                        || profile.engineName() == null || profile.engineName().isBlank()
                        || !("AVAILABLE".equals(profile.sqlStatus()) || "VERIFIED".equals(profile.sqlStatus()))
                        || profile.sourceNote() == null || profile.sourceNoteZh() == null
                        || profiles.putIfAbsent(profile.product(), profile) != null)
                    throw new IllegalStateException("ENDPOINT_JDBC_PROFILE_INVALID");
            }
            return Collections.unmodifiableMap(profiles);
        } catch (IOException failure) {
            throw new IllegalStateException("ENDPOINT_JDBC_PROFILE_INVALID", failure);
        }
    }

    static String database(String product, String endpoint) {
        try {
            if (!endpoint.startsWith("jdbc:")) throw new IllegalArgumentException();
            URI address = URI.create(endpoint.substring(5));
            String path = address.getPath();
            if (!PROFILES.get(product).scheme().equals(address.getScheme()) || address.getHost() == null || address.getPort() < 1
                    || address.getPort() > 65535 || address.getUserInfo() != null || address.getFragment() != null
                    || address.getQuery() != null || path == null || !path.matches("/[A-Za-z_][A-Za-z0-9_]{0,127}"))
                throw new IllegalArgumentException();
            return path.substring(1);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_UNSUPPORTED");
        }
    }

    static Connection open(ConnectionRegistry.Definition definition) throws SQLException {
        var profile = PROFILES.get(definition.product());
        var connection = JdbcConnections.open(profile.driver(), definition.endpoint(),
                definition.username(), definition.credential());
        try {
            String engine = connection.getMetaData().getDatabaseProductName();
            if (engine == null || !engine.toLowerCase(Locale.ROOT).contains(profile.engineName().toLowerCase(Locale.ROOT)))
                throw new TaskService.Conflict("CONNECTION_PROFILE_MISMATCH");
            return connection;
        } catch (SQLException | RuntimeException rejected) {
            try { connection.close(); } catch (SQLException close) { rejected.addSuppressed(close); }
            throw rejected;
        }
    }

    static List<ConnectionExplorer.Item> browse(ConnectionRegistry.Definition definition,
            ConnectionExplorer.BrowseSelection scope, ConnectionExplorer.Kind kind) {
        String database = database(definition.product(), definition.endpoint());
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

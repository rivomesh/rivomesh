package io.github.rivomesh.age;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import java.nio.charset.StandardCharsets;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Native Apache AGE connection and catalog identity helpers. */
final class ApacheAgeJdbc {
    public record Graph(String name, String oid) { }
    public record Label(String name, String kind) { }

    private ApacheAgeJdbc() { }

    static final String GRAPH_NAME_PATTERN = "(?!rivo_age_)[a-z][a-z0-9_]{0,30}";

    public static boolean graphName(String graph) {
        return graph != null && graph.matches(GRAPH_NAME_PATTERN);
    }

    static final String DRIVER = "org.postgresql.Driver";

    static Connection open(Login login) throws SQLException {
        var connected = login.jdbc().open(DRIVER, login.endpoint(), login.username(), login.credential(),
                Map.of("connectTimeout", "5", "socketTimeout", "60"));
        try { prepare(connected); return connected; }
        catch (SQLException | RuntimeException failure) {
            try { connected.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    public static String prepare(Connection db) throws SQLException {
        return prepare(db, false);
    }

    static String prepare(Connection db, boolean workspace) throws SQLException {
        boolean canLoad;
        try (var query = db.createStatement();
             var rows = query.executeQuery("SELECT extversion, current_setting('server_version_num'), current_setting('is_superuser') FROM pg_catalog.pg_extension WHERE extname='age'")) {
            if (!rows.next() || !"1.6.0".equals(rows.getString(1)) || !rows.getString(2).matches("16[0-9]{4}"))
                throw new IllegalStateException("AGE_16_160_REQUIRED");
            canLoad = rows.getBoolean(3);
        }
        try (var query = db.createStatement()) {
            // A regular workspace login may query plain tables without loading native code.
            if (!workspace || canLoad) query.execute("LOAD 'age'");
            query.execute("SET search_path = pg_catalog, ag_catalog, public");
        }
        return "1.6.0";
    }

    public static List<Graph> graphs(Connection db) throws SQLException {
        var result = new ArrayList<Graph>();
        try (var query = db.createStatement();
             var rows = query.executeQuery("SELECT name, graphid::text FROM ag_catalog.ag_graph ORDER BY name")) {
            while (rows.next()) {
                String name = rows.getString(1);
                if (graphName(name)) result.add(new Graph(name, rows.getString(2)));
            }
        }
        return List.copyOf(result);
    }

    public static String graphId(Connection db, String name) throws SQLException {
        try (var query = db.prepareStatement("SELECT graphid::text FROM ag_catalog.ag_graph WHERE name=?")) {
            query.setString(1, name);
            try (var rows = query.executeQuery()) { return rows.next() ? rows.getString(1) : null; }
        }
    }

    public static List<Label> labels(Connection db, String graph) throws SQLException {
        var result = new ArrayList<Label>();
        try (var query = db.prepareStatement("""
                SELECT l.name, l.kind
                FROM ag_catalog.ag_label l JOIN ag_catalog.ag_graph g ON g.graphid=l.graph
                WHERE g.name=? ORDER BY l.kind DESC,l.name
                """)) {
            query.setString(1, graph);
            try (var rows = query.executeQuery()) {
                while (rows.next()) result.add(new Label(rows.getString(1), rows.getString(2)));
            }
        }
        return List.copyOf(result);
    }

    public static String databaseIdentity(Connection db) throws SQLException {
        try (var query = db.createStatement();
             var rows = query.executeQuery("""
                     SELECT system_identifier::text, oid::text FROM pg_catalog.pg_control_system()
                     CROSS JOIN pg_catalog.pg_database WHERE datname=pg_catalog.current_database()
                     """)) {
            if (!rows.next()) throw new IllegalStateException("AGE_DATABASE_IDENTITY_REQUIRED");
            return rows.getString(1) + ":" + rows.getString(2);
        }
    }

    public static String qualified(String schema, String table) {
        return quote(schema) + "." + quote(table);
    }

    static String quote(String name) {
        if (name == null || name.isEmpty() || name.indexOf('\0') >= 0
                || name.getBytes(StandardCharsets.UTF_8).length > 63)
            throw new IllegalArgumentException("GaussDB 标识符不能为空或超过 63 字节: " + name);
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }
}

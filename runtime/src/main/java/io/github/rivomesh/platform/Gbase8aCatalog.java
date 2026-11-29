package io.github.rivomesh.platform;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** GBase 8a MPP catalog scoped to the virtual cluster of the saved login. */
final class Gbase8aCatalog {
    private static final String USER_DATABASE = " NOT IN ('gbase','mysql','information_schema','performance_schema','sys')";
    private static final String TABLE = " BINARY TABLE_SCHEMA = BINARY ? AND BINARY TABLE_NAME = BINARY ?";
    private static final String COLUMNS = " FROM information_schema.COLUMNS WHERE" + TABLE
            + " AND FIND_IN_SET('select', LOWER(PRIVILEGES)) > 0";

    private Gbase8aCatalog() {}

    static ConnectionExplorer.Kind kind(ConnectionExplorer.BrowseSelection selection) {
        selection.validate();
        if (selection.schema() != null || selection.table() != null && selection.catalog() == null)
            throw GbaseCatalog.invalid();
        if (selection.table() != null) GbaseCatalog.position(selection.after());
        return selection.catalog() == null ? ConnectionExplorer.Kind.CATALOG :
                selection.table() == null ? ConnectionExplorer.Kind.TABLE : ConnectionExplorer.Kind.COLUMN;
    }

    static void verify(Connection connection) throws SQLException {
        if (!"GBase".equals(connection.getMetaData().getDatabaseProductName()))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        try (var query = GbaseCatalog.query(connection, 1, "SELECT VERSION()"); var row = query.executeQuery()) {
            if (!row.next() || !row.getString(1).matches("9\\.5\\.3\\.28\\.12[0-9a-f]{10}"))
                throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        }
    }

    static List<ConnectionExplorer.Item> browse(Connection connection, ConnectionExplorer.Kind kind, String database,
                                                String table, String after, int limit) throws SQLException {
        var items = new ArrayList<ConnectionExplorer.Item>();
        switch (kind) {
            case CATALOG -> {
                try (var query = GbaseCatalog.query(connection, limit,
                        "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME" + USER_DATABASE
                                + " AND BINARY SCHEMA_NAME > BINARY ? ORDER BY BINARY SCHEMA_NAME LIMIT " + limit,
                        after == null ? "" : after); var rows = query.executeQuery()) {
                    while (rows.next()) items.add(new ConnectionExplorer.Item(rows.getString(1), null, null));
                }
            }
            case TABLE -> {
                try (var query = GbaseCatalog.query(connection, limit,
                        "SELECT TABLE_NAME,TABLE_TYPE FROM information_schema.TABLES WHERE BINARY TABLE_SCHEMA = BINARY ?"
                                + " AND TABLE_SCHEMA" + USER_DATABASE + " AND TABLE_TYPE IN ('BASE TABLE','VIEW')"
                                + " AND BINARY TABLE_NAME > BINARY ? ORDER BY BINARY TABLE_NAME LIMIT " + limit,
                        database, after == null ? "" : after); var rows = query.executeQuery()) {
                    while (rows.next()) items.add(new ConnectionExplorer.Item(rows.getString(1), rows.getString(2), null));
                }
            }
            case COLUMN -> {
                table(connection, database, table);
                try (var query = GbaseCatalog.query(connection, limit, "SELECT COLUMN_NAME,COLUMN_TYPE,ORDINAL_POSITION"
                        + COLUMNS + " AND ORDINAL_POSITION > ? ORDER BY ORDINAL_POSITION LIMIT " + limit,
                        database, table, GbaseCatalog.position(after)); var rows = query.executeQuery()) {
                    while (rows.next()) items.add(new ConnectionExplorer.Item(rows.getString(1), rows.getString(2), rows.getInt(3)));
                }
            }
            default -> throw GbaseCatalog.invalid();
        }
        return List.copyOf(items);
    }

    static ConnectionCatalog.Relation read(Connection connection, String database, String name, ConnectionCatalog.Format format)
            throws SQLException {
        var relation = table(connection, database, name);
        var text = new ConnectionCatalog.TextLimit();
        var unavailable = new ArrayList<>(List.of("primaryKeys", "foreignKeys", "constraints", "generatedExpressions",
                "distributionKeys"));
        var columns = new ArrayList<ConnectionCatalog.Column>();
        try (var query = GbaseCatalog.details(connection, """
                SELECT COLUMN_NAME,COLUMN_TYPE,ORDINAL_POSITION,IS_NULLABLE,COLUMN_COMMENT,COLUMN_DEFAULT,EXTRA
                """ + COLUMNS + " ORDER BY ORDINAL_POSITION", database, name); var rows = query.executeQuery()) {
            while (rows.next()) {
                String type = rows.getString(2);
                GbaseCatalog.add(columns, new ConnectionCatalog.Column(rows.getString(1), text.read(type), rows.getInt(3),
                        "YES".equals(rows.getString(4)), text.read(GbaseCatalog.nonempty(rows.getString(5))),
                        text.read(rows.getString(6)), null, text.read(GbaseCatalog.nonempty(rows.getString(7))),
                        format == ConnectionCatalog.Format.POSTGRESQL ? ConnectionCatalog.project("GBASE_8A", type) : null));
            }
        }
        if (columns.isEmpty()) throw GbaseCatalog.notVisible();
        boolean view = "VIEW".equals(relation.kind());
        String definition = view ? viewDefinition(connection, database, name, text) : null;
        if (view && definition == null) unavailable.add("viewDefinition");
        var indexes = view ? List.<Map<String, Object>>of() : indexes(connection, database, name, text);
        return new ConnectionCatalog.Relation(database, null, format == ConnectionCatalog.Format.POSTGRESQL ? "public" : null,
                name, relation.kind(), format, text.read(relation.comment()), definition, List.copyOf(columns),
                Map.of("primaryKeys", List.of(), "foreignKeys", List.of(), "constraints", List.of(), "indexes", indexes),
                List.copyOf(unavailable), text.truncated);
    }

    private static Table table(Connection connection, String database, String table) throws SQLException {
        try (var query = GbaseCatalog.query(connection, 1, "SELECT TABLE_TYPE,TABLE_COMMENT FROM information_schema.TABLES"
                + " WHERE" + TABLE + " AND TABLE_SCHEMA" + USER_DATABASE + " AND TABLE_TYPE IN ('BASE TABLE','VIEW')",
                database, table); var row = query.executeQuery()) {
            if (row.next()) return new Table(row.getString(1), GbaseCatalog.nonempty(row.getString(2)));
        }
        throw GbaseCatalog.notVisible();
    }

    private static String viewDefinition(Connection connection, String database, String name, ConnectionCatalog.TextLimit text)
            throws SQLException {
        // The dictionary can expose a view definition for a SELECT-only user. SHOW CREATE VIEW checks SHOW VIEW.
        try (var query = GbaseCatalog.query(connection, 1, "SHOW CREATE VIEW " + quote(database) + "." + quote(name));
             var row = query.executeQuery()) {
            return row.next() ? text.readLong(row, 2) : null;
        } catch (SQLException denied) {
            if (GbaseCatalog.forbidden(denied)) return null;
            throw denied;
        }
    }

    private static List<Map<String, Object>> indexes(Connection connection, String database, String table,
                                                      ConnectionCatalog.TextLimit text) throws SQLException {
        var indexes = new ArrayList<Map<String, Object>>();
        try (var query = GbaseCatalog.details(connection, """
                SELECT s.INDEX_NAME,s.COLUMN_NAME,s.SEQ_IN_INDEX,s.INDEX_TYPE,s.NON_UNIQUE,s.SUB_PART
                FROM information_schema.STATISTICS s
                WHERE BINARY s.TABLE_SCHEMA = BINARY ? AND BINARY s.TABLE_NAME = BINARY ?
                  AND EXISTS (SELECT 1 FROM information_schema.COLUMNS c
                    WHERE BINARY c.TABLE_SCHEMA = BINARY s.TABLE_SCHEMA AND BINARY c.TABLE_NAME = BINARY s.TABLE_NAME
                      AND BINARY c.COLUMN_NAME = BINARY s.COLUMN_NAME AND FIND_IN_SET('select', LOWER(c.PRIVILEGES)) > 0)
                ORDER BY BINARY s.INDEX_NAME,s.SEQ_IN_INDEX
                """, database, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                var index = new LinkedHashMap<String, Object>();
                index.put("name", text.read(rows.getString(1)));
                index.put("column", text.read(rows.getString(2)));
                index.put("position", rows.getInt(3));
                index.put("nativeType", text.read(rows.getString(4)));
                index.put("unique", rows.getInt(5) == 0);
                int prefixLength = rows.getInt(6);
                if (!rows.wasNull()) index.put("prefixLength", prefixLength);
                GbaseCatalog.add(indexes, index);
            }
        }
        return List.copyOf(indexes);
    }

    private static String quote(String value) {
        return "`" + value.replace("`", "``") + "`";
    }

    private record Table(String kind, String comment) {}
}

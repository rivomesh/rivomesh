package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import java.sql.PreparedStatement;
import java.sql.SQLTimeoutException;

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

    static AnalyticalCatalog.Kind kind(CatalogSelection selection) {
        if (selection.schema() != null || selection.table() != null && selection.catalog() == null)
            throw invalid();
        if (selection.table() != null) position(selection.after());
        return selection.catalog() == null ? AnalyticalCatalog.Kind.CATALOG :
                selection.table() == null ? AnalyticalCatalog.Kind.TABLE : AnalyticalCatalog.Kind.COLUMN;
    }

    static void verify(Connection connection) throws SQLException {
        if (!"GBase".equals(connection.getMetaData().getDatabaseProductName()))
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        try (var query = query(connection, 1, "SELECT VERSION()"); var row = query.executeQuery()) {
            if (!row.next() || !row.getString(1).matches("9\\.5\\.3\\.28\\.12[0-9a-f]{10}"))
                throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        }
    }

    static List<AnalyticalCatalog.Item> browse(Connection connection, AnalyticalCatalog.Kind kind, String database,
                                                String table, String after, int limit) throws SQLException {
        var items = new ArrayList<AnalyticalCatalog.Item>();
        switch (kind) {
            case CATALOG -> {
                try (var query = query(connection, limit,
                        "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME" + USER_DATABASE
                                + " AND BINARY SCHEMA_NAME > BINARY ? ORDER BY BINARY SCHEMA_NAME LIMIT " + limit,
                        after == null ? "" : after); var rows = query.executeQuery()) {
                    while (rows.next()) items.add(new AnalyticalCatalog.Item(rows.getString(1), null, null));
                }
            }
            case TABLE -> {
                try (var query = query(connection, limit,
                        "SELECT TABLE_NAME,TABLE_TYPE FROM information_schema.TABLES WHERE BINARY TABLE_SCHEMA = BINARY ?"
                                + " AND TABLE_SCHEMA" + USER_DATABASE + " AND TABLE_TYPE IN ('BASE TABLE','VIEW')"
                                + " AND BINARY TABLE_NAME > BINARY ? ORDER BY BINARY TABLE_NAME LIMIT " + limit,
                        database, after == null ? "" : after); var rows = query.executeQuery()) {
                    while (rows.next()) items.add(new AnalyticalCatalog.Item(rows.getString(1), rows.getString(2), null));
                }
            }
            case COLUMN -> {
                table(connection, database, table);
                try (var query = query(connection, limit, "SELECT COLUMN_NAME,COLUMN_TYPE,ORDINAL_POSITION"
                        + COLUMNS + " AND ORDINAL_POSITION > ? ORDER BY ORDINAL_POSITION LIMIT " + limit,
                        database, table, position(after)); var rows = query.executeQuery()) {
                    while (rows.next()) items.add(new AnalyticalCatalog.Item(rows.getString(1), rows.getString(2), rows.getInt(3)));
                }
            }
            default -> throw invalid();
        }
        return List.copyOf(items);
    }

    static AnalyticalCatalog.Relation read(Connection connection, String database, String name, boolean postgres)
            throws SQLException {
        var relation = table(connection, database, name);
        var text = new AnalyticalCatalog.TextLimit();
        var unavailable = new ArrayList<>(List.of("primaryKeys", "foreignKeys", "constraints", "generatedExpressions",
                "distributionKeys"));
        var columns = new ArrayList<AnalyticalCatalog.Column>();
        try (var query = details(connection, """
                SELECT COLUMN_NAME,COLUMN_TYPE,ORDINAL_POSITION,IS_NULLABLE,COLUMN_COMMENT,COLUMN_DEFAULT,EXTRA
                """ + COLUMNS + " ORDER BY ORDINAL_POSITION", database, name); var rows = query.executeQuery()) {
            while (rows.next()) {
                String type = rows.getString(2);
                add(columns, new AnalyticalCatalog.Column(rows.getString(1), text.read(type), rows.getInt(3),
                        "YES".equals(rows.getString(4)), text.read(nonempty(rows.getString(5))),
                        text.read(rows.getString(6)), null, text.read(nonempty(rows.getString(7))),
                        postgres ? AnalyticalCatalog.mysqlProjection(type) : null));
            }
        }
        if (columns.isEmpty()) throw notVisible();
        boolean view = "VIEW".equals(relation.kind());
        String definition = view ? viewDefinition(connection, database, name, text) : null;
        if (view && definition == null) unavailable.add("viewDefinition");
        var indexes = view ? List.<Map<String, Object>>of() : indexes(connection, database, name, text);
        return new AnalyticalCatalog.Relation(database, name, relation.kind(), text.read(relation.comment()), definition, List.copyOf(columns),
                Map.of("primaryKeys", List.of(), "foreignKeys", List.of(), "constraints", List.of(), "indexes", indexes),
                List.copyOf(unavailable), text.truncated());
    }

    private static Table table(Connection connection, String database, String table) throws SQLException {
        try (var query = query(connection, 1, "SELECT TABLE_TYPE,TABLE_COMMENT FROM information_schema.TABLES"
                + " WHERE" + TABLE + " AND TABLE_SCHEMA" + USER_DATABASE + " AND TABLE_TYPE IN ('BASE TABLE','VIEW')",
                database, table); var row = query.executeQuery()) {
            if (row.next()) return new Table(row.getString(1), nonempty(row.getString(2)));
        }
        throw notVisible();
    }

    private static String viewDefinition(Connection connection, String database, String name, AnalyticalCatalog.TextLimit text)
            throws SQLException {
        // The dictionary can expose a view definition for a SELECT-only user. SHOW CREATE VIEW checks SHOW VIEW.
        try (var query = query(connection, 1, "SHOW CREATE VIEW " + quote(database) + "." + quote(name));
             var row = query.executeQuery()) {
            return row.next() ? text.readLong(row, 2) : null;
        } catch (SQLException denied) {
            if (forbidden(denied)) return null;
            throw denied;
        }
    }

    private static List<Map<String, Object>> indexes(Connection connection, String database, String table,
                                                      AnalyticalCatalog.TextLimit text) throws SQLException {
        var indexes = new ArrayList<Map<String, Object>>();
        try (var query = details(connection, """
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
                add(indexes, index);
            }
        }
        return List.copyOf(indexes);
    }

    @FunctionalInterface
    interface Read<T> { T run(Connection connection) throws SQLException; }

    static <T> T open(Login login, Read<T> read) {
        try (var db = Gbase8aJdbc.open(login.endpoint(), login.username(), login.credential(),
                Map.of("connectTimeout", "5000", "socketTimeout", "5000"))) {
            verify(db);
            return read.run(db);
        } catch (SQLException failure) {
            throw new AnalyticalCatalog.Conflict(errorCode(failure));
        }
    }

    private static String errorCode(SQLException failure) {
        String state = failure.getSQLState();
        if ("0A000".equals(state)) return "CONNECTION_EXPLORER_DRIVER_UNAVAILABLE";
        if (failure instanceof SQLTimeoutException || List.of("HYT00", "HYT01", "57014").contains(state == null ? "" : state))
            return "CONNECTION_EXPLORER_TIMEOUT";
        if (failure.getErrorCode() == 1045 || state != null && state.startsWith("28"))
            return "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED";
        if (forbidden(failure)) return "CONNECTION_EXPLORER_FORBIDDEN";
        if (state != null && state.startsWith("08")) return "CONNECTION_EXPLORER_NETWORK_UNAVAILABLE";
        return "CONNECTION_EXPLORER_QUERY_FAILED";
    }

    static boolean forbidden(SQLException failure) {
        return "42501".equals(failure.getSQLState())
                || List.of(1044, 1142, 1143, -272, -551).contains(failure.getErrorCode());
    }

    static PreparedStatement details(Connection connection, String sql, Object... params) throws SQLException {
        return query(connection, AnalyticalCatalog.ROW_LIMIT + 1, sql, params);
    }

    static PreparedStatement query(Connection connection, int limit, String sql, Object... params) throws SQLException {
        var statement = connection.prepareStatement(sql);
        try {
            statement.setQueryTimeout(5);
            statement.setMaxRows(limit);
            for (int index = 0; index < params.length; index++) statement.setObject(index + 1, params[index]);
            return statement;
        } catch (SQLException failure) {
            try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    static int position(String value) {
        if (value == null) return 0;
        try {
            int position = Integer.parseInt(value);
            if (position > 0 && value.equals(Integer.toString(position))) return position;
        } catch (NumberFormatException ignored) {
            // Return the same error for all invalid continuation tokens.
        }
        throw invalid();
    }

    static <T> void add(List<T> values, T item) {
        if (values.size() >= AnalyticalCatalog.ROW_LIMIT)
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
        values.add(item);
    }

    static String nonempty(String value) {
        return value == null || value.isEmpty() ? null : value;
    }

    static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
    }

    static IllegalArgumentException notVisible() {
        return new IllegalArgumentException("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE");
    }
    private static String quote(String value) {
        return "`" + value.replace("`", "``") + "`";
    }

    private record Table(String kind, String comment) {}
}

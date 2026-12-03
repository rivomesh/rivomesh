package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.cdc.Db2Profile;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** SQL workspace access to the database named in an IBM Db2 LUW Type 4 endpoint. */
final class Db2Catalog {
    private Db2Catalog() {}

    static void validateEndpoint(String endpoint) {
        if (!Db2Profile.validAddress(endpoint)) throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
    }

    static Connection open(ConnectionRegistry.Definition connection) throws SQLException {
        return JdbcConnections.open(Db2Profile.DRIVER, connection.endpoint(), connection.username(), connection.credential());
    }

    static void verify(Connection connection) throws SQLException {
        if (!Db2Profile.product(connection))
            throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
    }

    static String currentDatabase(Connection connection) throws SQLException {
        return Db2Profile.currentDatabase(connection);
    }

    static ConnectionCatalog.Relation read(Connection connection, String database, String schema, String table,
                                           String kind, ConnectionCatalog.Format format) throws SQLException {
        if (format != ConnectionCatalog.Format.NATIVE)
            throw new TaskService.Conflict("CONNECTION_CATALOG_RELATION_UNAVAILABLE");
        var bounded = new ConnectionCatalog.TextLimit();
        String remarks = null, definition = null;
        try (var query = ConnectionCatalog.query(connection,
                "SELECT REMARKS FROM SYSCAT.TABLES WHERE TABSCHEMA=? AND TABNAME=?", schema, table);
             var row = query.executeQuery()) {
            if (row.next()) remarks = bounded.read(row.getString(1));
        }
        if ("VIEW".equals(kind)) try (var query = ConnectionCatalog.query(connection,
                "SELECT TEXT FROM SYSCAT.VIEWS WHERE VIEWSCHEMA=? AND VIEWNAME=?", schema, table);
             var row = query.executeQuery()) {
            if (row.next()) definition = bounded.readLong(row, 1);
        }

        var columns = columns(connection, schema, table, bounded);
        if (columns.isEmpty()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
        var metadata = connection.getMetaData();
        var primary = new ArrayList<Map<String, Object>>();
        try (var rows = metadata.getPrimaryKeys(null, schema, table)) {
            while (rows.next()) add(primary, fields(rows, "name", "PK_NAME", "column", "COLUMN_NAME", "position", "KEY_SEQ"));
        }
        var foreign = new ArrayList<Map<String, Object>>();
        try (var rows = metadata.getImportedKeys(null, schema, table)) {
            while (rows.next()) add(foreign, fields(rows, "name", "FK_NAME", "column", "FKCOLUMN_NAME", "position", "KEY_SEQ",
                    "referencedSchema", "PKTABLE_SCHEM", "referencedTable", "PKTABLE_NAME", "referencedColumn", "PKCOLUMN_NAME"));
        }
        var indexes = new ArrayList<Map<String, Object>>();
        try (var rows = metadata.getIndexInfo(null, schema, table, false, true)) {
            while (rows.next()) {
                if (rows.getShort("TYPE") == java.sql.DatabaseMetaData.tableIndexStatistic) continue;
                var index = fields(rows, "name", "INDEX_NAME", "column", "COLUMN_NAME", "position", "ORDINAL_POSITION",
                        "direction", "ASC_OR_DESC");
                index.put("unique", !rows.getBoolean("NON_UNIQUE"));
                add(indexes, index);
            }
        }
        var constraints = new ArrayList<Map<String, Object>>();
        try (var query = ConnectionCatalog.query(connection, """
                SELECT t.CONSTNAME, CASE t.TYPE WHEN 'U' THEN 'UNIQUE' ELSE 'CHECK' END AS KIND, c.TEXT
                FROM SYSCAT.TABCONST t LEFT JOIN SYSCAT.CHECKS c
                  ON c.TABSCHEMA=t.TABSCHEMA AND c.TABNAME=t.TABNAME AND c.CONSTNAME=t.CONSTNAME
                WHERE t.TABSCHEMA=? AND t.TABNAME=? AND t.TYPE IN ('U','K') ORDER BY t.CONSTNAME
                """, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                var constraint = fields(rows, "name", "CONSTNAME", "type", "KIND");
                constraint.put("expression", bounded.readLong(rows, 3));
                add(constraints, constraint);
            }
        }
        return new ConnectionCatalog.Relation(database, schema, schema, table, kind, format, remarks, definition,
                List.copyOf(columns), Map.of("primaryKeys", primary, "foreignKeys", foreign, "indexes", indexes,
                        "constraints", constraints), "VIEW".equals(kind) && definition == null
                        ? List.of("viewDefinition") : List.of(), bounded.truncated);
    }

    private static List<ConnectionCatalog.Column> columns(Connection connection, String schema, String table,
                                                           ConnectionCatalog.TextLimit bounded) throws SQLException {
        var columns = new ArrayList<ConnectionCatalog.Column>();
        try (var query = ConnectionCatalog.query(connection, """
                SELECT COLNAME, TYPENAME, COLNO, NULLS, REMARKS, "DEFAULT", LENGTH, SCALE, IDENTITY, GENERATED
                FROM SYSCAT.COLUMNS WHERE TABSCHEMA=? AND TABNAME=? ORDER BY COLNO
                """, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                String base = rows.getString("TYPENAME");
                int length = rows.getInt("LENGTH"), scale = rows.getInt("SCALE");
                String type = switch (base) {
                    case "CHARACTER", "VARCHAR", "GRAPHIC", "VARGRAPHIC", "BINARY", "VARBINARY", "BLOB", "CLOB", "DBCLOB" ->
                            base + "(" + length + ")";
                    case "DECIMAL" -> base + "(" + length + "," + scale + ")";
                    case "TIMESTAMP" -> base + "(" + scale + ")";
                    default -> base;
                };
                String generated = rows.getString("GENERATED");
                String expression = bounded.readLong(rows, 6);
                boolean computed = generated != null && !generated.isBlank();
                add(columns, new ConnectionCatalog.Column(rows.getString("COLNAME"), type, rows.getInt("COLNO") + 1,
                        "Y".equals(rows.getString("NULLS")), bounded.read(rows.getString("REMARKS")),
                        computed ? null : expression, computed ? expression : null,
                        "Y".equals(rows.getString("IDENTITY")) ? "IDENTITY" : null, null));
            }
        }
        return columns;
    }

    private static Map<String, Object> fields(ResultSet rows, String... names) throws SQLException {
        var result = new LinkedHashMap<String, Object>();
        for (int i = 0; i < names.length; i += 2) result.put(names[i], rows.getObject(names[i + 1]));
        return result;
    }

    private static <T> void add(List<T> items, T item) {
        if (items.size() == ConnectionCatalog.ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
        items.add(item);
    }
}

package io.github.rivomesh;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.AnalyticalCatalog.Column;
import io.github.rivomesh.api.AnalyticalCatalog.TextLimit;
import io.github.rivomesh.api.JdbcCatalogQuery;
import io.github.rivomesh.api.JdbcWorkspaceProvider;


import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** SQL workspace access to the database named in an IBM Db2 LUW Type 4 endpoint. */
public final class Db2Catalog implements JdbcWorkspaceProvider {


    @Override public String product() { return Db2ConnectionProfile.PRODUCT; }
    @Override public String driver() { return Db2ConnectionProfile.DRIVER; }
    @Override public String prepareSql(String sql) { return io.github.rivomesh.api.SqlTokens.removeSingleTrailingTerminator(sql); }
    @Override public SelectLimit selectLimit() { return SelectLimit.FETCH_FIRST; }
    @Override public String databaseListSql() { return null; }
    @Override public String currentDatabaseSql() { return "VALUES CURRENT SERVER"; }
    @Override public BoundRead boundRead() { return new BoundRead(256, true, false); }
    @Override public String normalizeCatalogName(String name) { return name == null ? null : name.stripTrailing(); }
    @Override public String readCurrentCatalog(Connection connection) throws SQLException {
        return Db2ConnectionProfile.INSTANCE.currentDatabase(connection);
    }
    @Override public RoleSql roleSql() {
        return new RoleSql(currentDatabaseSql(), "SELECT 1 FROM SYSCAT.SCHEMATA FETCH FIRST 1 ROW ONLY",
                "SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ? FETCH FIRST 1 ROW ONLY", false);
    }

    @Override public boolean visibleSchema(String name) {
        return !name.startsWith("sys") && !java.util.Set.of("nullid", "sqlj").contains(name);
    }

    // Keep bound names textual in JCC before applying bytewise comparison.
    private static final CatalogDialect DIALECT = new CatalogDialect() {
        @Override public String orderedName(String expression) {
            return ("?".equals(expression) ? "CAST(CAST(? AS VARCHAR(128))" : "CAST(" + expression)
                    + " AS VARCHAR(128) FOR BIT DATA)";
        }
        @Override public boolean canPreview(String relationType) { return false; }
        @Override public String previewValue(String column, String type, int limit) { return "NULL"; }
        @Override public Map<String, String> observationProperties(int timeoutMillis) { return Map.of(); }
    };

    @Override public CatalogDialect catalogDialect() { return DIALECT; }

    private static String match(String expression) {
        return DIALECT.orderedName(expression) + " = " + DIALECT.orderedName("?");
    }

    @Override public CatalogQuery catalogQuery(ObjectKind kind, String schema, String table, boolean preview) {
        return switch (kind) {
            case SCHEMA -> new CatalogQuery("SYSCAT.SCHEMATA", "SCHEMANAME", "NULL", "NULL",
                    List.of("SCHEMANAME NOT LIKE 'SYS%'", "SCHEMANAME NOT IN ('NULLID','SQLJ')"), List.of());
            case TABLE -> new CatalogQuery("SYSCAT.TABLES", "TABNAME",
                    "CASE TYPE WHEN 'V' THEN 'VIEW' WHEN 'S' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END",
                    "NULL", List.of(match("TABSCHEMA"), "TYPE IN ('T','V','S')"), List.of(schema));
            case COLUMN -> new CatalogQuery("SYSCAT.COLUMNS", "COLNAME", "TYPENAME", "COLNO + 1",
                    List.of(match("TABSCHEMA"), match("TABNAME")), List.of(schema, table));
        };
    }

    @Override public RelationReader relationReader() { return Db2Catalog::read; }

    @Override public String inspect(Connection connection) throws SQLException {
        String version = connection.getMetaData().getDatabaseProductVersion();
        if (version == null || !version.startsWith("SQL"))
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        return version;
    }

    static RelationDetail read(Connection connection, String database, String schema, String table,
                                           String kind, boolean postgresProjection) throws SQLException {
        if (postgresProjection)
            throw new AnalyticalCatalog.Conflict("CONNECTION_CATALOG_RELATION_UNAVAILABLE");
        var bounded = new TextLimit();
        String remarks = null, definition = null;
        try (var query = JdbcCatalogQuery.query(connection,
                "SELECT REMARKS FROM SYSCAT.TABLES WHERE TABSCHEMA=? AND TABNAME=?", schema, table);
             var row = query.executeQuery()) {
            if (row.next()) remarks = bounded.read(row.getString(1));
        }
        if ("VIEW".equals(kind)) try (var query = JdbcCatalogQuery.query(connection,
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
        try (var query = JdbcCatalogQuery.query(connection, """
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
        return new RelationDetail(schema, schema, new AnalyticalCatalog.Relation(database, table, kind, remarks, definition,
                List.copyOf(columns), Map.of("primaryKeys", primary, "foreignKeys", foreign, "indexes", indexes,
                        "constraints", constraints), "VIEW".equals(kind) && definition == null
                        ? List.of("viewDefinition") : List.of(), bounded.truncated()));
    }

    private static List<Column> columns(Connection connection, String schema, String table,
                                                           TextLimit bounded) throws SQLException {
        var columns = new ArrayList<Column>();
        try (var query = JdbcCatalogQuery.query(connection, """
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
                add(columns, new Column(rows.getString("COLNAME"), type, rows.getInt("COLNO") + 1,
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
        if (items.size() == AnalyticalCatalog.ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
        items.add(item);
    }
}

package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.DmProfile;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** DM8 native dictionary for saved catalog readers. */
final class DmCatalog {
    private static final String COLUMNS = """
            SELECT t.COLUMN_NAME,t.DATA_TYPE,t.COLUMN_ID,t.NULLABLE,c.COMMENTS,t.DATA_DEFAULT,
                   t.DATA_PRECISION,t.DATA_SCALE,t.CHAR_LENGTH,t.CHAR_USED,t.DATA_LENGTH
            FROM ALL_TAB_COLUMNS t LEFT JOIN ALL_COL_COMMENTS c
              ON c.OWNER=t.OWNER AND c.TABLE_NAME=t.TABLE_NAME AND c.COLUMN_NAME=t.COLUMN_NAME
            WHERE t.OWNER=? AND t.TABLE_NAME=? AND t.COLUMN_ID IS NOT NULL
            ORDER BY t.COLUMN_ID
            """;
    private static final String KEYS = """
            SELECT q.CONSTRAINT_TYPE,q.CONSTRAINT_NAME,c.COLUMN_NAME,c.POSITION,
                   parent_meta.OWNER,parent_meta.TABLE_NAME,referred.COLUMN_NAME
            FROM ALL_CONSTRAINTS q JOIN ALL_CONS_COLUMNS c
              ON c.OWNER=q.OWNER AND c.CONSTRAINT_NAME=q.CONSTRAINT_NAME AND c.TABLE_NAME=q.TABLE_NAME
            LEFT JOIN ALL_CONSTRAINTS parent_meta ON parent_meta.OWNER=q.R_OWNER AND parent_meta.CONSTRAINT_NAME=q.R_CONSTRAINT_NAME
            LEFT JOIN ALL_CONS_COLUMNS referred ON referred.OWNER=parent_meta.OWNER
              AND referred.CONSTRAINT_NAME=parent_meta.CONSTRAINT_NAME AND referred.TABLE_NAME=parent_meta.TABLE_NAME
              AND referred.POSITION=c.POSITION
            WHERE q.OWNER=? AND q.TABLE_NAME=? AND q.CONSTRAINT_TYPE IN ('P','R')
            ORDER BY q.CONSTRAINT_TYPE,q.CONSTRAINT_NAME,c.POSITION
            """;
    private static final String CONSTRAINTS = """
            SELECT CONSTRAINT_NAME,CASE CONSTRAINT_TYPE WHEN 'U' THEN 'UNIQUE' ELSE 'CHECK' END,SEARCH_CONDITION,STATUS
            FROM ALL_CONSTRAINTS WHERE OWNER=? AND TABLE_NAME=? AND CONSTRAINT_TYPE IN ('U','C') ORDER BY CONSTRAINT_NAME
            """;
    private static final String INDEXES = """
            SELECT i.INDEX_NAME,c.COLUMN_NAME,c.COLUMN_POSITION,c.DESCEND,i.UNIQUENESS,i.INDEX_TYPE,i.STATUS
            FROM ALL_INDEXES i JOIN ALL_IND_COLUMNS c ON c.INDEX_OWNER=i.OWNER AND c.INDEX_NAME=i.INDEX_NAME
              AND c.TABLE_OWNER=i.TABLE_OWNER AND c.TABLE_NAME=i.TABLE_NAME
            WHERE i.TABLE_OWNER=? AND i.TABLE_NAME=? ORDER BY i.INDEX_NAME,c.COLUMN_POSITION
            """;

    private DmCatalog() {}

    static void verify(Connection connection) throws SQLException {
        if (!DmProfile.product(connection)) throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery("""
                    SELECT SF_GET_CASE_SENSITIVE_FLAG(), SF_GET_UNICODE_FLAG(),
                           CASE WHEN CAST('' AS VARCHAR(10)) IS NULL THEN 1 ELSE 0 END FROM DUAL
                    """)) {
                if (!row.next() || row.getInt(1) != 1 || row.getInt(2) != 1 || row.getInt(3) != 0)
                    throw new TaskService.Conflict("CONNECTION_EXPLORER_PROFILE_MISMATCH");
            }
        }
    }

    static ConnectionCatalog.Relation read(Connection connection, String catalog, String schema, String table, String kind,
                                           ConnectionCatalog.Format format) throws SQLException {
        var bounded = new ConnectionCatalog.TextLimit();
        String comment = null, definition = null;
        try (var query = ConnectionCatalog.query(connection,
                "SELECT COMMENTS FROM ALL_TAB_COMMENTS WHERE OWNER=? AND TABLE_NAME=?", schema, table);
             var row = query.executeQuery()) {
            if (row.next()) comment = bounded.read(row.getString(1));
        }
        List<String> unavailable = new ArrayList<>(List.of("identityAttributes", "generatedExpressions"));
        if (kind.contains("VIEW")) {
            try (var query = ConnectionCatalog.query(connection, "SELECT TEXT FROM ALL_VIEWS WHERE OWNER=? AND VIEW_NAME=?",
                    schema, table); var row = query.executeQuery()) {
                if (row.next()) definition = bounded.readLong(row, 1);
            }
            if (definition == null) unavailable.add("viewDefinition");
        }
        List<ConnectionCatalog.Column> columns = new ArrayList<>();
        try (var query = ConnectionCatalog.query(connection, COLUMNS, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                String base = rows.getString(2);
                String type = nativeType(rows, base);
                add(columns, new ConnectionCatalog.Column(rows.getString(1), bounded.read(type), rows.getInt(3),
                        "Y".equals(rows.getString(4)), bounded.read(rows.getString(5)), bounded.read(rows.getString(6)),
                        null, null, format == ConnectionCatalog.Format.POSTGRESQL ? project(type, base) : null));
            }
        }
        if (columns.isEmpty()) throw new IllegalArgumentException("STRUCTURE_TABLE_NOT_VISIBLE");
        var keys = keys(connection, schema, table, bounded, unavailable);
        return new ConnectionCatalog.Relation(catalog, schema, schema, table, kind, format, comment, definition,
                List.copyOf(columns), keys, List.copyOf(unavailable), bounded.truncated);
    }

    private static String nativeType(ResultSet rows, String base) throws SQLException {
        String normalized = base.toUpperCase(Locale.ROOT);
        String precision = rows.getString(7), scale = rows.getString(8), length = rows.getString(9);
        return switch (normalized) {
            case "DEC", "DECIMAL", "NUMERIC", "NUMBER" -> precision == null || scale == null ? base
                    : base + "(" + precision + "," + scale + ")";
            case "CHAR", "CHARACTER", "VARCHAR", "VARCHAR2", "NCHAR", "NVARCHAR", "NVARCHAR2" -> length == null ? base
                    : base + "(" + length + ("C".equals(rows.getString(10)) ? " CHAR)" : " BYTE)");
            case "BINARY", "VARBINARY" -> rows.getString(11) == null ? base : base + "(" + rows.getString(11) + ")";
            case "TIME", "TIMESTAMP", "DATETIME" -> scale == null ? base : base + "(" + scale + ")";
            default -> base;
        };
    }

    private static Map<String, Object> keys(Connection connection, String schema, String table,
                                            ConnectionCatalog.TextLimit bounded, List<String> unavailable) throws SQLException {
        List<Map<String, Object>> primary = new ArrayList<>(), foreign = new ArrayList<>(), constraints = new ArrayList<>(),
                indexes = new ArrayList<>();
        boolean hiddenReference = false;
        try (var query = ConnectionCatalog.query(connection, KEYS, schema, table); var rows = query.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                if (++count > ConnectionCatalog.ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
                var key = fields(rows, "name", 2, "column", 3, "position", 4);
                if ("P".equals(rows.getString(1))) add(primary, key);
                else {
                    if (rows.getString(7) == null) hiddenReference = true;
                    else key.putAll(fields(rows, "referencedSchema", 5, "referencedTable", 6, "referencedColumn", 7));
                    add(foreign, key);
                }
            }
        }
        if (hiddenReference) unavailable.add("foreignKeyReferences");
        try (var query = ConnectionCatalog.query(connection, CONSTRAINTS, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                var check = fields(rows, "name", 1, "type", 2, "status", 4);
                String definition = bounded.read(rows.getString(3));
                if (definition != null) check.put("definition", definition);
                add(constraints, check);
            }
        }
        try (var query = ConnectionCatalog.query(connection, INDEXES, schema, table); var rows = query.executeQuery()) {
            while (rows.next()) {
                var index = fields(rows, "name", 1, "column", 2, "position", 3,
                        "direction", 4, "nativeType", 6, "status", 7);
                String unique = rows.getString(5);
                if ("UNIQUE".equals(unique) || "NONUNIQUE".equals(unique))
                    index.put("unique", "UNIQUE".equals(unique));
                add(indexes, index);
            }
        }
        return Map.of("primaryKeys", List.copyOf(primary), "foreignKeys", List.copyOf(foreign),
                "constraints", List.copyOf(constraints), "indexes", List.copyOf(indexes));
    }

    private static Map<String, Object> fields(ResultSet rows, Object... fields) throws SQLException {
        Map<String, Object> item = new LinkedHashMap<>();
        for (int index = 0; index < fields.length; index += 2) {
            String value = rows.getString((int) fields[index + 1]);
            if (value != null) item.put((String) fields[index], value);
        }
        return item;
    }

    private static <T> void add(List<T> items, T item) {
        if (items.size() == ConnectionCatalog.ROW_LIMIT) throw new IllegalArgumentException("STRUCTURE_DETAIL_LIMIT");
        items.add(item);
    }

    private static ConnectionCatalog.Projection project(String type, String base) {
        String nativeBase = base.toUpperCase(Locale.ROOT).split("[ (]", 2)[0];
        return switch (nativeBase) {
            case "BIT", "BOOLEAN" -> mapped("boolean");
            case "TINYINT", "SMALLINT" -> mapped("smallint");
            case "INT", "INTEGER" -> mapped("integer");
            case "BIGINT" -> mapped("bigint");
            case "REAL" -> mapped("real");
            case "DOUBLE" -> mapped("double precision");
            case "DEC", "DECIMAL", "NUMERIC", "NUMBER" -> {
                String numeric = "numeric" + type.substring(base.length());
                yield numeric.matches("numeric(?:\\([0-9]+,[0-9]+\\))?") ? mapped(numeric)
                        : review("numeric", "CHECK_NATIVE_PRECISION");
            }
            case "FLOAT" -> review("double precision", "CHECK_NATIVE_PRECISION");
            case "DATE" -> mapped("date");
            case "TIME" -> review(type.toLowerCase(Locale.ROOT), "CHECK_SOURCE_TIME_ZONE");
            case "DATETIME", "TIMESTAMP" -> review(type.toLowerCase(Locale.ROOT).replace("datetime", "timestamp"),
                    "CHECK_SOURCE_TIME_ZONE");
            case "CHAR", "CHARACTER", "VARCHAR", "VARCHAR2", "NCHAR", "NVARCHAR", "NVARCHAR2", "CLOB", "TEXT" ->
                    review("text", "CHECK_COLLATION");
            case "RAW", "BINARY", "VARBINARY", "BLOB" -> mapped("bytea");
            case "JSON", "JSONB" -> review("jsonb", "CHECK_JSON_REPRESENTATION");
            default -> new ConnectionCatalog.Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static ConnectionCatalog.Projection mapped(String type) {
        return new ConnectionCatalog.Projection(type, "MAPPED", null);
    }

    private static ConnectionCatalog.Projection review(String type, String reason) {
        return new ConnectionCatalog.Projection(type, "REVIEW_REQUIRED", reason);
    }
}

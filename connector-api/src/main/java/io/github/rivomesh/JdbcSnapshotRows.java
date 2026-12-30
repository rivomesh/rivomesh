package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.TreeMap;

/** Table metadata and typed cursor reads within a JDBC snapshot transaction. */
public final class JdbcSnapshotRows {
    private JdbcSnapshotRows() {}

    public static PreparedStatement prepareCatalogQuery(Connection connection, String sql,
                                                         String first, String second, int timeoutSeconds) throws SQLException {
        var query = connection.prepareStatement(sql);
        try {
            query.setString(1, first);
            query.setString(2, second);
            query.setQueryTimeout(timeoutSeconds);
            return query;
        } catch (SQLException failure) {
            try { query.close(); } catch (SQLException closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    @FunctionalInterface
    public interface CatalogTableReader {
        TableSchema read(String name, String nativeId, String identity) throws SQLException;
    }

    /** The catalog query returns the table name, native ID and whether the table can be captured. */
    public static List<TableSchema> catalogTables(Connection db, String sql, SourcePosition baseline, String schema,
                                                   List<String> selected, CatalogTableReader reader) throws SQLException {
        var tables = new ArrayList<TableSchema>();
        try (var statement = db.prepareStatement(sql)) {
            statement.setQueryTimeout(15);
            statement.setString(1, schema);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selected.isEmpty() && !selected.contains(name)) continue;
                    if (!rows.getBoolean(3))
                        throw new IllegalStateException(baseline.getSourceType() + "_SOURCE_TABLE_PROFILE_UNSUPPORTED");
                    String nativeId = rows.getString(2);
                    String identity = Codec.sha256(String.join("\n", baseline.getSourceId(),
                            baseline.getPayload().get("system"), schema, name, nativeId));
                    tables.add(reader.read(name, nativeId, identity));
                }
            }
        }
        if (tables.isEmpty() || !selected.isEmpty() && selected.size() != tables.size())
            throw new IllegalStateException(baseline.getSourceType() + "_SOURCE_TABLE_SCOPE_UNAVAILABLE");
        return tables;
    }

    public static TableSchema describe(Connection db, String source, String schema, String name, String id,
                                       boolean primaryKeyNotNull) throws SQLException {
        return describe(db, source, schema, name, id, primaryKeyNotNull,
                (metadata, index) -> column(metadata, index, source));
    }

    @FunctionalInterface
    public interface ColumnReader {
        TableSchema.Column read(ResultSetMetaData metadata, int index) throws SQLException;
    }

    public static TableSchema describe(Connection db, String source, String schema, String name, String id,
                                       boolean primaryKeyNotNull, ColumnReader reader) throws SQLException {
        var table = new TableSchema();
        table.sourceEngine = source;
        table.database = schema;
        table.name = name;
        table.id = id;
        try (var query = db.createStatement()) {
            query.setQueryTimeout(15);
            try (var result = query.executeQuery("SELECT * FROM " + qualified(table) + " WHERE 1=0")) {
                var metadata = result.getMetaData();
                for (int index = 1; index <= metadata.getColumnCount(); index++)
                    table.columns.add(reader.read(metadata, index));
            }
        }
        var keys = new TreeMap<Integer, String>();
        try (var rows = db.getMetaData().getPrimaryKeys(null, schema, name)) {
            while (rows.next()) keys.put(rows.getInt("KEY_SEQ"), rows.getString("COLUMN_NAME"));
        }
        table.primaryKey.addAll(keys.values());
        if (primaryKeyNotNull) requireNonNullPrimaryKey(table);
        table.validate();
        return table;
    }

    public static void requireNonNullPrimaryKey(TableSchema table) {
        table.columns.stream().filter(column -> table.primaryKey.contains(column.name))
                .forEach(column -> column.nullable = false);
    }

    @FunctionalInterface
    public interface TableLookup {
        List<TableSchema> read(Connection db, String schema, List<String> selected) throws SQLException;
    }

    @FunctionalInterface
    public interface CursorOpener {
        SourceAdapter.Snapshot open(Connection db) throws Exception;
    }

    /** Takes ownership of a dedicated transaction. A successful cursor assumes responsibility for closing it. */
    public static SourceAdapter.Snapshot openVerified(Connection db, TableSchema table, TableLookup catalog,
                                                      CursorOpener cursor) throws Exception {
        try {
            var current = catalog.read(db, table.database, List.of(table.name)).getFirst();
            if (!Codec.encode(table).equals(Codec.encode(current)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            return cursor.open(db);
        } catch (Exception failure) {
            try { db.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    public static SourceAdapter.Snapshot open(Connection db, TableSchema table, SourcePosition baseline) throws SQLException {
        return open(db, table, baseline, null);
    }

    public static SourceAdapter.Snapshot open(Connection db, TableSchema table, SourcePosition baseline, RowDecoder decoder)
            throws SQLException {
        return open(db, table, baseline, false, null, decoder);
    }

    @FunctionalInterface
    public interface RowDecoder {
        Cell read(TableSchema table, int column, ResultSet rows, int resultColumn) throws Exception;
    }

    public static SourceAdapter.Snapshot mysql(Connection db, TableSchema table, SourcePosition baseline)
            throws SQLException {
        return mysql(db, table, baseline, null, null);
    }

    public static SourceAdapter.Snapshot mysql(Connection db, TableSchema table, SourcePosition baseline,
                                                String fields, RowDecoder decoder) throws SQLException {
        return open(db, table, baseline, true, fields, decoder);
    }

    private static SourceAdapter.Snapshot open(Connection db, TableSchema table, SourcePosition baseline,
                                                boolean mysqlDialect, String fields, RowDecoder decoder) throws SQLException {
        var statement = db.createStatement();
        try {
            statement.setQueryTimeout(45);
            statement.setFetchSize(mysqlDialect ? Integer.MIN_VALUE : 128);
            if (fields == null) fields = String.join(",", table.columns.stream()
                    .map(column -> mysqlDialect ? mysqlQuote(column.name) : quote(column.name)).toList());
            String name = mysqlDialect ? mysqlQualified(table) : qualified(table);
            return new Cursor(db, statement, statement.executeQuery("SELECT " + fields + " FROM " + name),
                    table, baseline, mysqlDialect, decoder);
        } catch (SQLException failure) {
            try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    public static TableSchema.Column column(ResultSetMetaData metadata, int index, String source) throws SQLException {
        return column(metadata, index, source, null);
    }

    public static TableSchema.Column column(ResultSetMetaData metadata, int index, String source, TableSchema.Type nativeType)
            throws SQLException {
        var column = new TableSchema.Column();
        column.name = metadata.getColumnName(index);
        column.sourceType = metadata.getColumnTypeName(index);
        column.nullable = metadata.isNullable(index) != ResultSetMetaData.columnNoNulls;
        column.precision = metadata.getPrecision(index);
        column.scale = metadata.getScale(index);
        column.type = nativeType != null ? nativeType : switch (metadata.getColumnType(index)) {
            case Types.BOOLEAN, Types.BIT -> TableSchema.Type.BOOLEAN;
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT -> TableSchema.Type.INT64;
            case Types.NUMERIC, Types.DECIMAL -> TableSchema.Type.DECIMAL;
            case Types.REAL -> TableSchema.Type.FLOAT32;
            case Types.DOUBLE, Types.FLOAT -> TableSchema.Type.FLOAT64;
            case Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR, Types.NCHAR, Types.NVARCHAR,
                 Types.LONGNVARCHAR, Types.CLOB, Types.NCLOB -> TableSchema.Type.STRING;
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> TableSchema.Type.BYTES;
            case Types.DATE -> TableSchema.Type.DATE;
            case Types.TIME -> TableSchema.Type.TIME;
            case Types.TIMESTAMP -> TableSchema.Type.DATETIME;
            default -> throw new IllegalStateException(source + "_SOURCE_COLUMN_TYPE_UNSUPPORTED");
        };
        if ((column.type == TableSchema.Type.DATETIME || column.type == TableSchema.Type.TIMESTAMP || "DM".equals(source) && column.type == TableSchema.Type.TIME)
                && column.scale > 6)
            throw new IllegalStateException(source + "_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED");
        if (column.type == TableSchema.Type.STRING && metadata.getColumnType(index) != Types.CLOB
                && metadata.getColumnType(index) != Types.NCLOB) column.length = column.precision;
        return column;
    }

    private static final class Cursor implements SourceAdapter.Snapshot {
        private final Connection db;
        private final Statement statement;
        private final ResultSet rows;
        private final TableSchema table;
        private final SourcePosition baseline;
        private final boolean mysqlDialect;
        private final RowDecoder decoder;
        private boolean exhausted;

        Cursor(Connection db, Statement statement, ResultSet rows, TableSchema table, SourcePosition baseline,
               boolean mysqlDialect, RowDecoder decoder) {
            this.db = db;
            this.statement = statement;
            this.rows = rows;
            this.table = table;
            this.baseline = baseline;
            this.mysqlDialect = mysqlDialect;
            this.decoder = decoder;
        }

        @Override public SourcePosition baseline() { return baseline; }

        @Override public List<List<Cell>> next(int maximumRows) throws Exception {
            var part = new ArrayList<List<Cell>>();
            while (!exhausted && part.size() < maximumRows) {
                if (!rows.next()) {
                    exhausted = true;
                    break;
                }
                var row = new ArrayList<Cell>(table.columns.size());
                for (int i = 0; i < table.columns.size(); i++) {
                    int index = i + 1;
                    if (decoder != null) {
                        row.add(decoder.read(table, i, rows, index));
                        continue;
                    }
                    row.add(cell(rows, index, table.columns.get(i), table.sourceEngine));
                }
                part.add(row);
            }
            return part;
        }

        @Override public void close() throws SQLException {
            if (mysqlDialect) {
                try (db; statement; rows) { /* Close the streaming result first, then end the session. */ }
            } else {
                try (db; statement; rows) { db.rollback(); }
            }
        }
    }

    public static Cell cell(ResultSet rows, int index, TableSchema.Column column, String sourceType) throws SQLException {
        String value = switch (column.type) {
            case BYTES -> {
                byte[] bytes = rows.getBytes(index);
                yield bytes == null ? null : Base64.getEncoder().encodeToString(bytes);
            }
            case DATETIME -> {
                var time = rows.getTimestamp(index);
                yield time == null ? null : time.toString();
            }
            case TIME -> {
                if ("DM".equals(sourceType)) yield rows.getString(index);
                var time = rows.getTime(index);
                yield time == null ? null : time.toString();
            }
            case BOOLEAN -> {
                boolean flag = rows.getBoolean(index);
                yield rows.wasNull() ? null : Boolean.toString(flag);
            }
            default -> rows.getString(index);
        };
        return Cell.value(value);
    }

    public static String mysqlQualified(TableSchema table) { return mysqlQuote(table.database) + "." + mysqlQuote(table.name); }
    public static String qualified(TableSchema table) {
        if ("GBASE_8S".equals(table.sourceEngine)) return quote(table.name);
        return quote(table.database) + "." + quote(table.name);
    }
    private static String mysqlQuote(String name) { return "`" + name.replace("`", "``") + "`"; }
    static String quote(String name) { return "\"" + name.replace("\"", "\"\"") + "\""; }

}

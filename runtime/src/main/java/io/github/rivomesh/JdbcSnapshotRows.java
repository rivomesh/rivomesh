package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/** Typed reads from a JDBC cursor with an already established snapshot transaction. */
final class JdbcSnapshotRows {
    private JdbcSnapshotRows() {}

    static SourceAdapter.Snapshot open(Connection db, TableSchema table, SourcePosition baseline) throws SQLException {
        return open(db, table, baseline, false, false);
    }

    static SourceAdapter.Snapshot mysql(Connection db, TableSchema table, SourcePosition baseline,
                                        boolean mysqlTypes) throws SQLException {
        return open(db, table, baseline, true, mysqlTypes);
    }

    private static SourceAdapter.Snapshot open(Connection db, TableSchema table, SourcePosition baseline,
                                                boolean mysqlDialect, boolean mysqlTypes) throws SQLException {
        var statement = db.createStatement();
        try {
            statement.setQueryTimeout(45);
            statement.setFetchSize(mysqlDialect ? Integer.MIN_VALUE : 128);
            String fields = mysqlTypes ? MysqlCdcSource.readColumns(table) : String.join(",", table.columns.stream()
                    .map(column -> mysqlDialect ? Sql.mysql(column.name) : quote(column.name)).toList());
            String name = mysqlDialect ? mysqlQualified(table) : qualified(table);
            return new Cursor(db, statement, statement.executeQuery("SELECT " + fields + " FROM " + name),
                    table, baseline, mysqlDialect, mysqlTypes);
        } catch (SQLException failure) {
            try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    static TableSchema.Column column(ResultSetMetaData metadata, int index, String source) throws SQLException {
        var column = new TableSchema.Column();
        column.name = metadata.getColumnName(index);
        column.sourceType = metadata.getColumnTypeName(index);
        column.nullable = metadata.isNullable(index) != ResultSetMetaData.columnNoNulls;
        column.precision = metadata.getPrecision(index);
        column.scale = metadata.getScale(index);
        column.type = switch (metadata.getColumnType(index)) {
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
        if ((column.type == TableSchema.Type.DATETIME || "DM".equals(source) && column.type == TableSchema.Type.TIME)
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
        private final boolean mysqlTypes;
        private boolean exhausted;

        Cursor(Connection db, Statement statement, ResultSet rows, TableSchema table, SourcePosition baseline,
               boolean mysqlDialect, boolean mysqlTypes) {
            this.db = db;
            this.statement = statement;
            this.rows = rows;
            this.table = table;
            this.baseline = baseline;
            this.mysqlDialect = mysqlDialect;
            this.mysqlTypes = mysqlTypes;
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
                    if (mysqlTypes) {
                        row.add(MysqlCdcSource.jdbc(table, i, rows, index));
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

    static Cell cell(ResultSet rows, int index, TableSchema.Column column, String sourceType) throws SQLException {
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

    static String mysqlQualified(TableSchema table) { return Sql.mysql(table.database) + "." + Sql.mysql(table.name); }
    static String qualified(TableSchema table) {
        if ("GBASE_8S".equals(table.sourceEngine)) return quote(table.name);
        return quote(table.database) + "." + quote(table.name);
    }
    private static String quote(String name) { return "\"" + name.replace("\"", "\"\"") + "\""; }

}

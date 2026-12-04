package io.github.rivomesh.cdc;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Base64;
import java.util.HashSet;
import java.util.Locale;
import java.util.stream.Collectors;

/** Converts complete snapshot rows to DuckDB columns for native Parquet export. */
final class ParquetRelationalRows implements AutoCloseable {
    private final Connection engine;
    private final TableSchema table;
    private final PreparedStatement insert;

    ParquetRelationalRows(Connection engine, TableSchema table) throws SQLException {
        this.engine = engine;
        this.table = table;
        String columns = table.columns.stream()
                .map(column -> quote(column.name) + " " + type(column) + (column.nullable ? "" : " NOT NULL"))
                .collect(Collectors.joining(", "));
        String key = table.primaryKey.stream().map(ParquetRelationalRows::quote).collect(Collectors.joining(", "));
        try (var sql = engine.createStatement()) {
            sql.execute("CREATE TEMP TABLE relational_rows (" + columns + ", PRIMARY KEY (" + key + "))");
        }
        String placeholders = table.columns.stream().map(column -> "?").collect(Collectors.joining(", "));
        insert = engine.prepareStatement("INSERT INTO relational_rows VALUES (" + placeholders + ")");
    }

    private static String quote(String identifier) {
        if (identifier == null || identifier.isEmpty() || identifier.indexOf(0) >= 0
                || identifier.getBytes(StandardCharsets.UTF_8).length > 63)
            throw new IllegalArgumentException("PARQUET_TARGET_COLUMN_NAME_INVALID");
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    static void validate(TableSchema table) {
        if (table.primaryKey.isEmpty()) throw new IllegalArgumentException("PARQUET_TARGET_PRIMARY_KEY_REQUIRED");
        if (table.columns.size() > 256) throw new IllegalArgumentException("PARQUET_TARGET_COLUMN_LIMIT");
        var names = new HashSet<String>();
        for (var column : table.columns) {
            if (!names.add(column.name.toLowerCase(Locale.ROOT)))
                throw new IllegalArgumentException("PARQUET_TARGET_COLUMN_NAME_CONFLICT");
            type(column);
        }
    }

    private static String type(TableSchema.Column column) {
        return switch (column.type) {
            case BOOLEAN -> "BOOLEAN";
            case INT64 -> "BIGINT";
            case DECIMAL -> {
                if (column.precision < 1 || column.precision > 38 || column.scale < 0 || column.scale > column.precision)
                    throw new IllegalArgumentException("PARQUET_TARGET_COLUMN_TYPE_UNSUPPORTED");
                yield "DECIMAL(" + column.precision + "," + column.scale + ")";
            }
            case FLOAT32 -> "FLOAT";
            case FLOAT64 -> "DOUBLE";
            case STRING, JSON -> "VARCHAR";
            case BYTES -> "BLOB";
            case DATE -> "DATE";
            case DATETIME -> "TIMESTAMP";
            default -> throw new IllegalArgumentException("PARQUET_TARGET_COLUMN_TYPE_UNSUPPORTED");
        };
    }

    long append(String data) throws Exception {
        var part = Codec.JSON.readTree(data);
        if (!part.isArray()) throw new IllegalStateException("PARQUET_TARGET_PART_INVALID");
        for (var row : part) {
            if (!row.isArray() || row.size() != table.columns.size())
                throw new IllegalStateException("PARQUET_TARGET_PART_INVALID");
            for (int index = 0; index < table.columns.size(); index++) {
                var cell = row.get(index);
                var value = cell.path("value");
                if (!cell.path("present").asBoolean() || !(value.isNull() || value.isTextual()))
                    throw new IllegalStateException("PARQUET_TARGET_PART_INVALID");
                bind(index + 1, table.columns.get(index), value.textValue());
            }
            insert.addBatch();
        }
        insert.executeBatch();
        return part.size();
    }

    private void bind(int position, TableSchema.Column column, String value) throws SQLException {
        if (value == null) {
            insert.setObject(position, null);
            return;
        }
        switch (column.type) {
            case BOOLEAN -> {
                if (!"true".equals(value) && !"false".equals(value))
                    throw new IllegalStateException("PARQUET_TARGET_PART_INVALID");
                insert.setBoolean(position, Boolean.parseBoolean(value));
            }
            case INT64 -> insert.setLong(position, Long.parseLong(value));
            case DECIMAL -> insert.setBigDecimal(position, new BigDecimal(value));
            case FLOAT32 -> insert.setFloat(position, Float.parseFloat(value));
            case FLOAT64 -> insert.setDouble(position, Double.parseDouble(value));
            case STRING, JSON -> insert.setString(position, value);
            case BYTES -> insert.setBytes(position, Base64.getDecoder().decode(value));
            case DATE -> insert.setObject(position, LocalDate.parse(value));
            case DATETIME -> insert.setObject(position, LocalDateTime.parse(value.replace(' ', 'T')));
            default -> throw new IllegalArgumentException("PARQUET_TARGET_COLUMN_TYPE_UNSUPPORTED");
        }
    }

    void export(Path file) throws SQLException {
        String key = table.primaryKey.stream().map(ParquetRelationalRows::quote).collect(Collectors.joining(", "));
        try (var sql = engine.createStatement()) {
            sql.execute("COPY (SELECT * FROM relational_rows ORDER BY " + key + ") TO "
                    + ParquetFiles.literal(file) + " (FORMAT parquet, COMPRESSION zstd)");
        }
    }

    @Override public void close() throws SQLException {
        insert.close();
    }
}

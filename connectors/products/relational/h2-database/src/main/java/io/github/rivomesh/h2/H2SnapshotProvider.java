package io.github.rivomesh.h2;

import io.github.rivomesh.JdbcCatalogSnapshotProvider;
import io.github.rivomesh.JdbcSnapshotRows;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Map;

public final class H2SnapshotProvider extends JdbcCatalogSnapshotProvider {
    private static final DateTimeFormatter UTC_TIMESTAMP = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 6, true)
            .toFormatter();

    @Override public String product() { return H2Connection.PRODUCT; }
    @Override protected String driver() { return H2Connection.DRIVER; }
    @Override protected String endpointPrefix() { return H2Connection.PREFIX; }
    @Override public ObjectScope objectScope() { return new ObjectScope(ObjectLevel.SCHEMA, true, false, endpointPrefix()); }

    @Override public String validate(Settings settings, int maximumRows) {
        super.validate(settings, maximumRows);
        H2Connection.validate(settings.source().endpoint());
        return null;
    }

    @Override protected String tablesSql() {
        return """
                SELECT TABLE_NAME, TABLE_NAME, TRUE FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME
                """;
    }

    @Override protected TableSchema.Column describeColumn(ResultSetMetaData metadata, int index) throws SQLException {
        TableSchema.Type nativeType = switch (metadata.getColumnType(index)) {
            case Types.TIMESTAMP_WITH_TIMEZONE -> TableSchema.Type.TIMESTAMP;
            case Types.OTHER -> "JSON".equals(metadata.getColumnTypeName(index)) ? TableSchema.Type.JSON : null;
            default -> null;
        };
        var column = JdbcSnapshotRows.column(metadata, index, product(), nativeType);
        if (column.type == TableSchema.Type.TIME && column.scale > 6)
            throw new IllegalStateException(product() + "_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED");
        return column;
    }

    @Override protected JdbcSnapshotRows.RowDecoder rowDecoder() {
        return (table, index, rows, resultColumn) -> {
            var column = table.columns.get(index);
            return switch (column.type) {
                case TIME -> Cell.value(rows.getString(resultColumn));
                case TIMESTAMP -> {
                    var value = rows.getObject(resultColumn, OffsetDateTime.class);
                    yield Cell.value(value == null ? null : UTC_TIMESTAMP.format(value.withOffsetSameInstant(ZoneOffset.UTC)));
                }
                default -> JdbcSnapshotRows.cell(rows, resultColumn, column, table.sourceEngine);
            };
        };
    }

    @Override protected boolean matchesDatabase(Connection connection) throws SQLException {
        return H2Connection.matches(connection);
    }

    @Override protected void check(Connection connection, String database) throws SQLException {
        H2Connection.requireEngine(connection);
    }

    @Override protected Map<String, String> positionFields(Connection connection, Settings settings) throws SQLException {
        String catalog = connection.getCatalog();
        String database = settings.database().equalsIgnoreCase(catalog) ? settings.database() : catalog;
        return Map.of("database", database, "system", H2Connection.identity(connection), "mode", "snapshot");
    }
}

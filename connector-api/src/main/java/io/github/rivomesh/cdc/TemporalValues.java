package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresClock;
import io.github.rivomesh.PostgresDate;
import io.github.rivomesh.PostgresTimestamp;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;

/** The temporal rules recorded in persisted column schemas. Replay also works without the source connector. */
final class TemporalValues {
    private TemporalValues() {}

    static boolean isClock(TableSchema.Column column) {
        return PostgresClock.isColumn(column);
    }

    static boolean isMicrosecondTimestamp(TableSchema.Column column) {
        return PostgresTimestamp.isColumn(column);
    }

    static LocalDateTime microsecondTimestamp(String value) {
        return PostgresTimestamp.localTime(value);
    }

    static String time(TableSchema.Column column, String value) {
        return isClock(column) ? PostgresClock.canonical(value) : SignedSqlDuration.canonical(value);
    }

    static String identity(TableSchema.Column column, String value) {
        return switch (column.type) {
            case DATE -> PostgresDate.isColumn(column) ? LocalDate.parse(value).toString()
                    : java.sql.Date.valueOf(value).toString();
            case DATETIME, TIMESTAMP -> {
                if (isMicrosecondTimestamp(column)) yield PostgresTimestamp.nativeLocalTime(value).toString();
                if (CivilDateTime.isLegacySecondPrecision(column)) yield CivilDateTime.localTime(value).toString();
                yield Timestamp.valueOf(value).toLocalDateTime().toString();
            }
            case TIME -> time(column, value);
            default -> throw new IllegalArgumentException("TEMPORAL_COLUMN_REQUIRED");
        };
    }

    static String correctionTimestamp(TableSchema.Column column, String value) {
        String text = value.replace('T', ' ');
        return isMicrosecondTimestamp(column) ? PostgresTimestamp.format(microsecondTimestamp(text)) : text;
    }

    static void bindDate(PreparedStatement statement, int index, TableSchema.Column column, String value)
            throws SQLException {
        if (PostgresDate.isColumn(column)) statement.setObject(index, LocalDate.parse(value));
        else statement.setDate(index, java.sql.Date.valueOf(value));
    }

    static String readDate(ResultSet result, int index, TableSchema.Column column) throws SQLException {
        if (PostgresDate.isColumn(column)) {
            LocalDate date = result.getObject(index, LocalDate.class);
            return date == null ? null : date.toString();
        }
        var date = result.getDate(index);
        return date == null ? null : date.toString();
    }

    static String readTimestamp(ResultSet result, int index, TableSchema.Column column, boolean dateAsCivil)
            throws SQLException {
        if (isMicrosecondTimestamp(column)) {
            LocalDateTime timestamp = result.getObject(index, LocalDateTime.class);
            return timestamp == null ? null : PostgresTimestamp.format(timestamp);
        }
        if (dateAsCivil && CivilDateTime.isLegacySecondPrecision(column)) {
            LocalDateTime timestamp = result.getObject(index, LocalDateTime.class);
            return timestamp == null ? null : timestamp.toString().replace('T', ' ');
        }
        var timestamp = result.getTimestamp(index);
        return timestamp == null ? null : timestamp.toString();
    }
}

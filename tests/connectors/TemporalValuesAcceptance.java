package io.github.rivomesh.cdc;

import java.util.List;

/** Checks the durable temporal bytes independently of the installed connector. */
public final class TemporalValuesAcceptance {
    public static void main(String[] args) {
        var clock = column(TableSchema.Type.TIME, "1083");
        var duration = column(TableSchema.Type.TIME, "time");
        var timestamp = column(TableSchema.Type.TIMESTAMP, "1184");
        var date = column(TableSchema.Type.DATE, "1082");
        require(TemporalValues.time(clock, "24:00:00").equals("24:00:00.000000"), "End of day");
        require(TemporalValues.time(clock, "00:00:00").equals("00:00:00.000000"), "Midnight");
        require(TemporalValues.time(duration, "-25:01:02.003").equals("-25:01:02.003000"), "Duration");
        require(TemporalValues.correctionTimestamp(timestamp, "2025-03-01T03:04:05.000007")
                .equals("2025-03-01 03:04:05.000007"), "Timestamp correction");

        var schema = new TableSchema();
        schema.columns.addAll(List.of(clock, timestamp, date));
        var image = List.of(Cell.value("24:00:00"), Cell.value("2025-03-01 03:04:05.000007"),
                Cell.value("2025-03-01"));
        var persisted = Codec.encode(List.of(Cell.value("24:00:00.000000"),
                Cell.value("2025-03-01T03:04:05.000007"), Cell.value("2025-03-01")));
        require(JdbcNormalization.canonical(schema, image).equals(persisted), "Persisted comparison bytes");
        System.out.println("TEMPORAL_VALUE_COMPATIBILITY_ACCEPTED");
    }

    private static TableSchema.Column column(TableSchema.Type type, String sourceType) {
        var column = new TableSchema.Column();
        column.type = type;
        column.sourceType = sourceType;
        return column;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}

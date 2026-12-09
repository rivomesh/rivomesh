package io.github.rivomesh.cdc;

import java.time.LocalDateTime;

/** Reads the wall-clock date/time representation used by historical table schemas. */
public final class CivilDateTime {
    private CivilDateTime() {}

    public static boolean isLegacySecondPrecision(TableSchema.Column column) {
        return column.type == TableSchema.Type.DATETIME && "DATE".equals(column.sourceType);
    }

    public static LocalDateTime localTime(String value) {
        return LocalDateTime.parse(value.replace(' ', 'T'));
    }
}

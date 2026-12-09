package io.github.rivomesh.cdc;

import java.util.Locale;
import java.util.regex.Pattern;

/** The signed SQL TIME duration exchanged in row images, to microsecond precision. */
public final class SignedSqlDuration {
    public static final long MAX_MICROSECONDS = 3_020_399L * 1_000_000;
    private static final Pattern TEXT =
            Pattern.compile("([+-]?)([0-9]{1,3}):([0-5][0-9]):([0-5][0-9])(?:\\.([0-9]{1,6}))?");

    private SignedSqlDuration() {}

    public static String canonical(String value) {
        if (value == null) return null;
        var parts = TEXT.matcher(value);
        if (!parts.matches()) throw new IllegalArgumentException("MYSQL_DURATION_INVALID");
        long micros = Long.parseLong(parts.group(2)) * 3_600_000_000L
                + Long.parseLong(parts.group(3)) * 60_000_000L
                + Long.parseLong(parts.group(4)) * 1_000_000L;
        String fraction = parts.group(5);
        if (fraction != null) micros += Long.parseLong((fraction + "000000").substring(0, 6));
        return format(parts.group(1).equals("-") ? -micros : micros);
    }

    public static String format(long micros) {
        if (micros < -MAX_MICROSECONDS || micros > MAX_MICROSECONDS)
            throw new IllegalArgumentException("MYSQL_DURATION_RANGE_INVALID");
        long absolute = Math.abs(micros);
        long seconds = absolute / 1_000_000;
        return String.format(Locale.ROOT, "%s%02d:%02d:%02d.%06d", micros < 0 ? "-" : "",
                seconds / 3600, seconds / 60 % 60, seconds % 60, absolute % 1_000_000);
    }
}

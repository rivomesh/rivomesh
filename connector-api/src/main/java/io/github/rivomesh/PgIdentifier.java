package io.github.rivomesh;

import java.nio.charset.StandardCharsets;

/** Quoting and validation for stored PG-compatible identifiers. */
public final class PgIdentifier {
    private PgIdentifier() {}

    public static String quote(String name) {
        if (name == null || name.isEmpty() || name.indexOf('\0') >= 0
                || name.getBytes(StandardCharsets.UTF_8).length > 63) {
            throw new IllegalArgumentException("GaussDB 标识符不能为空或超过 63 字节: " + name);
        }
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }
}

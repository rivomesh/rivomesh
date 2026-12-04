package io.github.rivomesh.api;

import java.util.List;
import java.util.Map;

/** Read-only analytical relation metadata, independent of the console and saved connection model. */
public final class AnalyticalCatalog {
    public static final int ROW_LIMIT = 256;

    private AnalyticalCatalog() {}

    public enum Kind { CATALOG, TABLE, COLUMN }

    public record Item(String name, String type, Integer position) {}

    public record Projection(String type, String status, String reason) {}

    public record Column(String name, String nativeType, int position, boolean nullable, String comment,
                         String defaultExpression, String generatedExpression, String attributes, Projection projection) {}

    public record Relation(String catalog, String table, String type, String comment, String viewDefinition,
                           List<Column> columns, Map<String, Object> constraintsAndIndexes,
                           List<String> unavailable, boolean textTruncated) {}

    public static final class Conflict extends IllegalStateException {
        public Conflict(String code) { super(code); }
    }

    public static final class TextLimit {
        public static final int MAX_CHARACTERS = 8192;
        private boolean truncated;

        public String read(String value) {
            if (value == null || value.length() <= MAX_CHARACTERS) return value;
            truncated = true;
            int end = Character.isHighSurrogate(value.charAt(MAX_CHARACTERS - 1))
                    ? MAX_CHARACTERS - 1 : MAX_CHARACTERS;
            return value.substring(0, end);
        }

        public boolean truncated() { return truncated; }
    }
}

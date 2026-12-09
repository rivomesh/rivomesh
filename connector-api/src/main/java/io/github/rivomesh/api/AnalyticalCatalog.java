package io.github.rivomesh.api;

import java.util.List;
import java.util.Map;

/** Read-only analytical relation metadata, independent of the console and saved connection model. */
public final class AnalyticalCatalog {
    public static final int ROW_LIMIT = 256;

    private AnalyticalCatalog() {}

    public enum Kind { CATALOG, TABLE, COLUMN }

    public record Item(String name, String type, Integer position) {}

    public record Page(List<Item> items, String next) {
        public Page { items = List.copyOf(items); }
    }

    public static Page page(List<Item> items, int limit) {
        if (items.size() <= limit) return new Page(items, null);
        var page = items.subList(0, limit);
        var last = page.getLast();
        return new Page(page, last.position() == null ? last.name() : last.position().toString());
    }

    /** Read-only operations for a product's catalog and opaque continuation tokens. */
    public interface Provider {
        String catalogCapability();
        Page browseCatalog(NativeSnapshotProvider.Login login, NativeSnapshotProvider.CatalogSelection selection) throws Exception;
        Relation describeCatalog(NativeSnapshotProvider.Login login, NativeSnapshotProvider.CatalogSelection selection,
                                 boolean postgresProjection) throws Exception;

        default void validateWorkspaceScope(NativeSnapshotProvider.Login login, String catalog) {}
    }

    public record Projection(String type, String status, String reason) {}

    public static Projection mysqlProjection(String type) {
        if (type == null || type.isBlank()) return new Projection(null, "UNMAPPED", "NATIVE_TYPE_UNAVAILABLE");
        String normalized = type.toLowerCase(java.util.Locale.ROOT);
        String base = normalized.split("[ (]", 2)[0];
        boolean unsigned = normalized.contains(" unsigned");
        return switch (base) {
            case "tinyint" -> mapped("smallint");
            case "smallint" -> mapped(unsigned ? "integer" : "smallint");
            case "mediumint" -> mapped("integer");
            case "int", "integer" -> mapped(unsigned ? "bigint" : "integer");
            case "bigint" -> mapped(unsigned ? "numeric(20,0)" : "bigint");
            case "decimal", "numeric" -> mapped(normalized.replace(" unsigned", "").replace(" zerofill", ""));
            case "float" -> review("real", "CHECK_NATIVE_PRECISION");
            case "double" -> mapped("double precision");
            case "char", "varchar" -> review(normalized, "CHECK_COLLATION");
            case "text", "tinytext", "mediumtext", "longtext" -> review("text", "CHECK_COLLATION");
            case "enum", "set" -> review("text", "CHECK_ALLOWED_VALUES");
            case "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob" -> mapped("bytea");
            case "json" -> review("jsonb", "CHECK_JSON_REPRESENTATION");
            case "date" -> review("date", "CHECK_ZERO_DATE");
            case "datetime" -> review(normalized.replaceFirst("datetime", "timestamp"), "CHECK_ZERO_DATE");
            case "timestamp" -> review(normalized.replaceFirst("timestamp", "timestamptz"), "CHECK_SOURCE_TIME_ZONE");
            case "time" -> review("interval", "MYSQL_TIME_IS_SIGNED_DURATION");
            case "year" -> mapped("smallint");
            default -> new Projection(null, "UNMAPPED", "NO_SAFE_NATIVE_MAPPING");
        };
    }

    private static Projection mapped(String type) { return new Projection(type, "MAPPED", null); }

    private static Projection review(String type, String reason) {
        return new Projection(type, "REVIEW_REQUIRED", reason);
    }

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

        public String readLong(java.sql.ResultSet rows, int column) throws java.sql.SQLException {
            try (var reader = rows.getCharacterStream(column)) {
                if (reader == null) return null;
                char[] buffer = new char[MAX_CHARACTERS + 1];
                int size = 0;
                while (size < buffer.length) {
                    int received = reader.read(buffer, size, buffer.length - size);
                    if (received < 0) break;
                    size += received;
                }
                return read(new String(buffer, 0, size));
            } catch (java.io.IOException failure) {
                throw new java.sql.SQLException("Could not stream relation metadata", failure);
            }
        }

        public boolean truncated() { return truncated; }
    }
}

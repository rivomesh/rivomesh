package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceProvider.CatalogDialect;

import java.util.Map;
import java.util.Set;

/** PG catalog name comparisons, preview text and driver observation settings. */
public enum PgWorkspaceCatalog implements CatalogDialect {
    INSTANCE;

    private static final Set<String> READABLE_TYPES = Set.of("character", "character varying", "text", "boolean",
            "smallint", "integer", "bigint", "numeric", "real", "double precision", "date", "interval",
            "time without time zone", "time with time zone", "timestamp without time zone", "timestamp with time zone",
            "uuid", "json", "jsonb", "xml", "inet", "cidr", "macaddr", "macaddr8", "bit", "bit varying");

    @Override public String orderedName(String expression) {
        return "CAST(" + expression + " AS text) COLLATE \"C\"";
    }

    @Override public boolean canPreview(String relationType) {
        return true;
    }

    @Override public String previewValue(String column, String type, int limit) {
        return type != null && READABLE_TYPES.contains(type)
                ? "LEFT(CAST(" + column + " AS text), " + limit + ")" : "NULL";
    }

    @Override public Map<String, String> observationProperties(int timeoutMillis) {
        String seconds = Long.toString(Math.max(1, (timeoutMillis + 999L) / 1000L));
        return Map.of("loginTimeout", seconds, "connectTimeout", seconds, "socketTimeout", seconds);
    }
}

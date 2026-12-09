package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcWorkspaceProvider.CatalogDialect;

import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Bounded catalog ordering and safe scalar previews for the MySQL wire protocol. */
final class MysqlBrowseDialect implements CatalogDialect {
    static final MysqlBrowseDialect INSTANCE = new MysqlBrowseDialect();

    private static final Set<String> SCALAR_TYPES = Set.of("char", "varchar", "tinytext", "text", "mediumtext",
            "longtext", "enum", "set", "tinyint", "smallint", "mediumint", "int", "bigint", "decimal",
            "float", "double", "date", "datetime", "timestamp", "time", "year", "json");

    private MysqlBrowseDialect() {}

    @Override public String orderedName(String expression) { return "CAST(" + expression + " AS BINARY)"; }

    @Override public boolean canPreview(String relationType) { return true; }

    @Override public String previewValue(String column, String nativeType, int characterLimit) {
        if (nativeType == null || !SCALAR_TYPES.contains(nativeType.toLowerCase(Locale.ROOT))) return "NULL";
        return "LEFT(CAST(" + column + " AS CHAR CHARACTER SET utf8mb4), " + characterLimit + ")";
    }

    @Override public Map<String, String> observationProperties(int timeoutMillis) {
        String millis = Integer.toString(timeoutMillis);
        return Map.of("connectTimeout", millis, "socketTimeout", millis);
    }
}

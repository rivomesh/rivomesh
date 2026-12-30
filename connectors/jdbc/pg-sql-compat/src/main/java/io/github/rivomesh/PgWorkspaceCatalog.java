package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.JdbcWorkspaceProvider.CatalogDialect;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RoleSql;

import java.util.Map;
import java.util.Set;

/** PG catalog name comparisons, preview text and driver observation settings. */
public enum PgWorkspaceCatalog implements CatalogDialect {
    INSTANCE;

    public interface Provider extends JdbcWorkspaceProvider {
        @Override default String currentDatabaseSql() { return PgWorkspaceCatalog.CURRENT_DATABASE_SQL; }
        @Override default String databaseListSql() { return PgWorkspaceCatalog.DATABASE_LIST_SQL; }
        @Override default RoleSql roleSql() { return PgWorkspaceCatalog.ROLE_SQL; }
        @Override default boolean visibleCatalog(String name) { return PgWorkspaceCatalog.visibleCatalog(name); }
        @Override default boolean visibleSchema(String name) { return PgWorkspaceCatalog.visibleSchema(name); }
    }

    public static final String CURRENT_DATABASE_SQL = "SELECT pg_catalog.current_database()";

    public static final String DATABASE_LIST_SQL = """
            SELECT datname FROM pg_catalog.pg_database
            WHERE datallowconn AND (NOT datistemplate OR datname=pg_catalog.current_database())
              AND pg_catalog.has_database_privilege(oid,'CONNECT')
            ORDER BY datname
            """;

    public static final RoleSql ROLE_SQL = new RoleSql(CURRENT_DATABASE_SQL,
            "SELECT 1 FROM pg_catalog.pg_namespace LIMIT 1", """
            SELECT pg_catalog.has_schema_privilege(oid, 'USAGE')
            FROM pg_catalog.pg_namespace WHERE nspname = ? LIMIT 1
            """, true);

    private static final Set<String> TEMPLATE_DATABASES = Set.of("template0", "template1");
    private static final Set<String> SYSTEM_SCHEMAS = Set.of("pg_catalog", "pg_toast", "information_schema");

    public static java.util.List<String> readableDatabases(java.sql.Connection connection) throws java.sql.SQLException {
        var names = new java.util.ArrayList<String>();
        try (var statement = connection.prepareStatement(DATABASE_LIST_SQL)) {
            statement.setQueryTimeout(3);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (visibleCatalog(name) && name.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}")) names.add(name);
                }
            }
        }
        return names;
    }

    public static boolean visibleCatalog(String name) {
        return !TEMPLATE_DATABASES.contains(name);
    }

    public static boolean visibleSchema(String name) {
        return !SYSTEM_SCHEMAS.contains(name) && !name.startsWith("pg_temp_") && !name.startsWith("pg_toast_temp_");
    }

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

package io.github.rivomesh.h2;

import io.github.rivomesh.api.ConnectorCapability.Mode;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

public final class H2WorkspaceProvider implements JdbcWorkspaceProvider {
    @Override public CompletionProfile completionProfile() {
        return new CompletionProfile(1, "\"", List.of("FETCH FIRST", "OFFSET"), List.of("H2VERSION"));
    }
    @Override public String product() { return H2Connection.PRODUCT; }
    @Override public String driver() { return H2Connection.DRIVER; }
    @Override public String currentDatabaseSql() { return "SELECT CURRENT_CATALOG"; }
    @Override public String databaseListSql() { return currentDatabaseSql(); }
    @Override public Status sqlRoleStatus() { return Status.VERIFIED; }
    @Override public String roleIdentityEvidence() { return "H2_ENGINE_OBSERVED"; }
    @Override public List<String> identityQueries() { return List.of("SELECT H2VERSION()"); }
    @Override public BoundRead boundRead() { return new BoundRead(256, true, true); }
    @Override public boolean visibleSchema(String name) { return !"INFORMATION_SCHEMA".equals(name); }
    @Override public String inspect(Connection connection) throws SQLException { return H2Connection.requireEngine(connection); }

    @Override public Map<String, String> catalogConnectionProperties() { return Map.of("QUERY_TIMEOUT", "5000"); }

    @Override public ConnectionProfile jdbcConnectionProfile() {
        return new ConnectionProfile("H2 Database", "https://h2database.com/html/main.html", H2Connection.PREFIX,
                H2Connection.EXAMPLE, H2Connection.EXAMPLE, "2[.]2[.]224(?: .*)?", CatalogProtocol.BOUND, false);
    }

    @Override public CatalogEvidence jdbcCatalogEvidence(Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(Status.VERIFIED,
                    "H2 2.2.224 TCP table snapshots to H2 and PostgreSQL. Scoped member reads verified. Incremental sync requires one primary-key table and a transactional outbox. Unlogged writes are not captured.",
                    "H2 2.2.224 通过 TCP 将普通表全量同步到 H2 和 PostgreSQL。已验证成员受限读取。增量需选择一张有主键的表并在同一事务中维护变更表，未记录的写入不会同步。",
                    List.of(new Profile(H2Connection.VERSION, "TCP", List.of(Mode.SNAPSHOT, Mode.INCREMENTAL))));
            case SINK -> new CatalogEvidence(Status.VERIFIED,
                    "H2 2.2.224 accepts full loads from H2, MySQL and PostgreSQL, with incremental delivery and checkpoint restart for MySQL and PostgreSQL.",
                    "H2 2.2.224 可接收 H2、MySQL 和 PostgreSQL 的全量同步，支持 MySQL 和 PostgreSQL 的增量与断点续传。",
                    List.of(new Profile(H2Connection.VERSION, "TCP", List.of(Mode.SNAPSHOT, Mode.INCREMENTAL))));
            default -> null;
        };
    }

    @Override public Operations operations(Role role) {
        return new Operations(Status.VERIFIED, Status.VERIFIED);
    }

    @Override public RoleSql roleSql() {
        return new RoleSql(currentDatabaseSql(), "SELECT 1 FROM INFORMATION_SCHEMA.SCHEMATA LIMIT 1",
                "SELECT 1 FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME=?", false);
    }

    @Override public CatalogDialect catalogDialect() {
        return new CatalogDialect() {
            @Override public String orderedName(String expression) { return expression; }
            @Override public boolean canPreview(String relationType) {
                return "BASE TABLE".equals(relationType) || "VIEW".equals(relationType);
            }
            @Override public String previewValue(String column, String type, int limit) {
                return "LEFT(CAST(" + column + " AS VARCHAR), " + limit + ")";
            }
            @Override public Map<String, String> observationProperties(int timeoutMillis) {
                return Map.of("QUERY_TIMEOUT", Integer.toString(timeoutMillis));
            }
        };
    }

    @Override public CatalogQuery catalogQuery(ObjectKind kind, String schema, String table, boolean preview) {
        return switch (kind) {
            case SCHEMA -> new CatalogQuery("INFORMATION_SCHEMA.SCHEMATA", "SCHEMA_NAME", "NULL", "NULL",
                    List.of("SCHEMA_NAME <> 'INFORMATION_SCHEMA'"), List.of());
            case TABLE -> new CatalogQuery("INFORMATION_SCHEMA.TABLES", "TABLE_NAME", "TABLE_TYPE", "NULL",
                    List.of("TABLE_SCHEMA=?", "TABLE_TYPE IN ('BASE TABLE','VIEW')"), List.of(schema));
            case COLUMN -> new CatalogQuery("INFORMATION_SCHEMA.COLUMNS", "COLUMN_NAME", "DATA_TYPE", "ORDINAL_POSITION",
                    List.of("TABLE_SCHEMA=?", "TABLE_NAME=?"), List.of(schema, table));
        };
    }

    @Override public RelationSql relationSql() {
        return new RelationSql("""
                SELECT t.REMARKS, v.VIEW_DEFINITION FROM INFORMATION_SCHEMA.TABLES t
                LEFT JOIN INFORMATION_SCHEMA.VIEWS v ON t.TABLE_SCHEMA=v.TABLE_SCHEMA AND t.TABLE_NAME=v.TABLE_NAME
                WHERE t.TABLE_SCHEMA=? AND t.TABLE_NAME=?
                """, """
                SELECT COLUMN_NAME, DATA_TYPE, ORDINAL_POSITION, IS_NULLABLE, REMARKS, COLUMN_DEFAULT,
                       GENERATION_EXPRESSION, NULL
                FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION
                """);
    }
}

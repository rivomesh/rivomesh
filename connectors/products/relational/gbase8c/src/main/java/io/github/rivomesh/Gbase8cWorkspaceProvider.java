package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorCapability.Mode;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.cdc.Gbase8cProfile;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class Gbase8cWorkspaceProvider implements JdbcWorkspaceProvider {
    private static final ConsoleText CONSOLE_TEXT = new ConsoleText(Map.of(
            "GBASE_8C_JOURNAL_DATABASE", List.of("日志 Schema 可见性", "Journal schema visibility",
                    "请核对日志库名与账号的可见权限。新日志库可先由 DBA 创建。",
                    "Check the journal database name and account visibility. The DBA can pre-create a new journal database."),
            "GBASE_8C_JOURNAL_WRITE", List.of("日志表写入和事务锁", "Journal writes and transaction locks",
                    "此项由任务实际打开日志时验证。", "The pipeline verifies this when opening its journal.")
    ), Map.of(), Map.of());

    @Override public ConsoleText jdbcConsoleText() { return CONSOLE_TEXT; }

    @Override public String product() { return Gbase8cSourceProvider.PRODUCT; }
    @Override public String driver() { return Gbase8cSourceProvider.DRIVER; }
    @Override public String currentDatabaseSql() { return "SELECT pg_catalog.current_database()"; }
    @Override public String catalogCapability() { return "LOCAL_GBASE8C"; }
    @Override public Status sqlRoleStatus() { return Status.AVAILABLE; }
    @Override public Operations operations(Role role) {
        return role == Role.SINK ? new Operations(Status.VERIFIED, Status.VERIFIED) : null;
    }
    @Override public boolean fixedRoleProbe() { return true; }
    @Override public String roleIdentityEvidence() { return "GBASE8C_PG_UTF8_OBSERVED"; }

    @Override public List<String> identityQueries() {
        return List.of("SELECT version()", "SHOW sql_compatibility", "SHOW server_encoding");
    }

    @Override public ConnectionProfile jdbcConnectionProfile() {
        return new ConnectionProfile("GBase 8c", "https://www.gbase.cn/", Gbase8cSourceProvider.PREFIX,
                "jdbc:gbase8c://gbase8c.example:5432/database", "jdbc:gbase8c://127.0.0.1:5432/postgres?connectTimeout=10&socketTimeout=30",
                null, CatalogProtocol.COMPATIBLE_PG, false);
    }

    @Override public CatalogEvidence jdbcCatalogEvidence(Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(Status.VERIFIED,
                    "V6_S1.3.0B19 PG/UTF8 native JDBC full loads to PostgreSQL verified.",
                    "V6_S1.3.0B19 PG/UTF8 模式已验证原生 JDBC 按表全量到 PostgreSQL。",
                    List.of(new Profile("V6_S1.3.0B19", "PG_UTF8", List.of(Mode.SNAPSHOT))));
            case SINK -> new CatalogEvidence(Status.AVAILABLE,
                    "V6_S1.3.0B19 PG/UTF8: MySQL, PostgreSQL and Oracle delivery and original-cut restart validated.",
                    "V6_S1.3.0B19 PG/UTF8 已验证来自 MySQL、PostgreSQL 和 Oracle 的投递及原位点重启。原生外部日志已验证重开和旧写入者隔离。",
                    List.of(new Profile("V6_S1.3.0B19", "PG_UTF8", List.of(Mode.SNAPSHOT, Mode.INCREMENTAL))));
            default -> null;
        };
    }

    @Override public String databaseListSql() {
        return """
                SELECT datname FROM pg_catalog.pg_database
                WHERE datallowconn AND (NOT datistemplate OR datname=pg_catalog.current_database())
                  AND pg_catalog.has_database_privilege(oid,'CONNECT')
                ORDER BY datname
                """;
    }

    @Override public RoleSql roleSql() {
        return new RoleSql(currentDatabaseSql(), "SELECT 1 FROM pg_catalog.pg_namespace LIMIT 1", """
                SELECT pg_catalog.has_schema_privilege(oid, 'USAGE')
                FROM pg_catalog.pg_namespace WHERE nspname = ? LIMIT 1
                """, true);
    }

    @Override public boolean visibleCatalog(String name) { return !Set.of("template0", "template1").contains(name); }

    @Override public boolean visibleSchema(String name) {
        return !Set.of("pg_catalog", "pg_toast", "information_schema").contains(name)
                && !name.startsWith("pg_temp_") && !name.startsWith("pg_toast_temp_");
    }

    @Override public String inspect(Connection connection) throws SQLException {
        return Gbase8cProfile.observe(connection).get("version");
    }
}

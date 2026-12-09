package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorCapability.Mode;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.Set;

public final class KingbaseWorkspaceProvider implements JdbcWorkspaceProvider {
    private static final String VERSION = "SELECT pg_catalog.version()";
    private static final String MODE = "SHOW database_mode";
    private static final String ENCODING = "SHOW server_encoding";

    @Override public String product() { return KingbaseSourceProvider.PRODUCT; }
    @Override public String driver() { return KingbaseSourceProvider.DRIVER; }
    @Override public String currentDatabaseSql() { return "SELECT pg_catalog.current_database()"; }
    @Override public String catalogCapability() { return "LOCAL_KINGBASE"; }

    @Override public ConnectionProfile jdbcConnectionProfile() {
        return new ConnectionProfile("Kingbase", "https://www.kingbase.com.cn/", KingbaseSourceProvider.PREFIX,
                "jdbc:kingbase8://kingbase.example:54321/test", "jdbc:kingbase8://127.0.0.1:54321/test?connectTimeout=10&socketTimeout=30",
                null, CatalogProtocol.COMPATIBLE_PG, false);
    }

    @Override public CatalogEvidence jdbcCatalogEvidence(Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(Status.AVAILABLE,
                    "KingbaseES V009R001C001B0025 PG/UTF8. Native JDBC per-table snapshots and restart verified. Snapshot only.",
                    "金仓 V009R001C001B0025 PG/UTF8 已验证原生 JDBC 按表全量及重启恢复。源端仅支持全量。",
                    List.of(new Profile("V009R001C001B0025", "PG_UTF8", List.of(Mode.SNAPSHOT))));
            case SINK -> new CatalogEvidence(Status.AVAILABLE,
                    "V009R001C001B0025, PG/UTF8 with JDBC 9.0.1. Native target commits and reconnect, saved-role SQL workspace and external journal recovery and writer fencing verified on JDK 21. Other modes and clustered deployments need qualification.",
                    "V009R001C001B0025 PG/UTF8（驱动 9.0.1）已在 JDK 21 验证目标事务和重连、SQL 工作区、外部同步日志续传及旧写入者拒绝。其他模式和集群仍待验收。",
                    List.of(new Profile("V009R001C001B0025", "PG_UTF8", List.of(Mode.SNAPSHOT, Mode.INCREMENTAL))));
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
        var name = connection.getMetaData().getDatabaseProductName();
        var version = scalar(connection, VERSION);
        if (!kingbase(name) || !kingbase(version) || !"pg".equalsIgnoreCase(scalar(connection, MODE))
                || !"UTF8".equalsIgnoreCase(scalar(connection, ENCODING)))
            throw mismatch();
        return version;
    }

    private static boolean kingbase(String name) {
        return name != null && name.toLowerCase(Locale.ROOT).contains("kingbase");
    }

    private static String scalar(Connection connection, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(5);
            statement.setMaxRows(1);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw mismatch();
                String value = rows.getString(1);
                return value == null ? null : value.strip();
            }
        }
    }

    private static IllegalStateException mismatch() {
        return new IllegalStateException("CONNECTION_EXPLORER_PROFILE_MISMATCH");
    }
}

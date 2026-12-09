package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.AnalyticalTargetProvider.Login;
import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.Map;
import java.util.List;
import java.sql.Connection;
import java.sql.SQLException;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;

public final class DorisSourceProvider implements CatalogSnapshotProvider, JdbcWorkspaceProvider {

    @Override public int spiVersion() { return io.github.rivomesh.api.ConnectorProtocol.SPI.version(); }

    @Override public CatalogSnapshotProvider.ConnectionProfile connectionProfile() {
        return new CatalogSnapshotProvider.ConnectionProfile(driver(), "jdbc:mysql://", "LOCAL_DORIS", List.of(), true, false);
    }

    @Override public NativeSnapshotProvider.ConsoleBrand consoleBrand() {
        return new NativeSnapshotProvider.ConsoleBrand("Doris", "ANALYTICAL", "https://doris.apache.org/",
                "META-INF/rivomesh/doris/logo.png", false);
    }

    @Override public List<CatalogSection> catalogSections() {
        return List.of(new CatalogSection("dorisKeys", "relationKeyModel", List.of("model", "column", "position")));
    }

    @Override public NativeSnapshotProvider.ConsoleHints consoleHints() {
        return new NativeSnapshotProvider.ConsoleHints("jdbc:mysql://doris.example:9030",
                connectionProfile().endpointPrefixes(), false, null, null, null,
                Map.of("connectionHelp", new NativeSnapshotProvider.LocalizedText(
                        "这里填写 Doris FE 的 SQL 端口，通常为 9030。用作目标时，在任务向导另填 Worker 可达的 BE 或 Stream Load 网关 HTTP 地址。",
                        "Enter the Doris FE SQL port, commonly 9030. Destination tasks also require a worker-accessible BE or Stream Load gateway HTTP origin."),
                        "relationKeyModel", new NativeSnapshotProvider.LocalizedText("Doris 键模型", "Doris key model")),
                Map.of());
    }

    @Override public NativeSnapshotProvider.CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        if (role != ConnectorCapability.Role.SOURCE) return null;
        return new NativeSnapshotProvider.CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "Doris 4.1.3 read-only OLAP full load over FE SQL to PostgreSQL 17.12.",
                "Doris 4.1.3 已验证经 FE SQL 端口读取 OLAP 表的全量同步到 PostgreSQL 17.12。",
                List.of(new ConnectorCapability.Profile("4.1.3", "SINGLE_FE_BE_OLAP", List.of(ConnectorCapability.Mode.SNAPSHOT))));
    }

    @Override public String driver() { return "com.mysql.cj.jdbc.Driver"; }
    @Override public String databaseListSql() { return "SHOW DATABASES"; }

    @Override public RoleSql roleSql() {
        return new RoleSql("SELECT DATABASE()", "SELECT 1 FROM information_schema.SCHEMATA LIMIT 1",
                "SELECT 1 FROM information_schema.SCHEMATA WHERE CAST(SCHEMA_NAME AS BINARY) = CAST(? AS BINARY) LIMIT 1", false);
    }

    @Override public java.util.List<String> identityQueries() { return java.util.List.of("SELECT VERSION()"); }

    @Override public boolean visibleCatalog(String name) {
        return !java.util.Set.of("information_schema", "mysql", "__internal_schema").contains(name);
    }

    @Override
    public List<AnalyticalCatalog.Item> browse(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, AnalyticalCatalog.Kind kind,
            Map<String, String> options) throws Exception {
        if (kind == AnalyticalCatalog.Kind.COLUMN) DorisCatalog.afterPosition(selection.after());
        return DorisCatalog.browse(new Login(login.endpoint(), login.username(), login.credential()),
                kind, selection.catalog(), selection.table(), selection.after(), selection.limit() + 1);
    }

    @Override
    public AnalyticalCatalog.Relation relation(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, boolean postgresProjection) throws Exception {
        return DorisCatalog.describe(new Login(login.endpoint(), login.username(), login.credential()),
                selection.catalog(), selection.table(), postgresProjection);
    }

    @Override public String inspectSource(Connection connection) throws SQLException {
        return DorisSourceProfile.version(connection);
    }

    @Override
    public String product() {
        return "DORIS";
    }

    @Override
    public SourceAdapter open(SourceSettings settings, String journalNamespace) throws Exception {
        return new JdbcOlapSnapshotSource(product(), settings, DorisSourceProfile::version,
                engine -> "Doris".equalsIgnoreCase(engine) || "OLAP".equalsIgnoreCase(engine), false);
    }
}

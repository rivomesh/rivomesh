package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.api.MysqlProtocolOlapWorkspace;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.ConsoleBrand;
import io.github.rivomesh.api.NativeSnapshotProvider.ConsoleHints;
import io.github.rivomesh.api.NativeSnapshotProvider.LocalizedText;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

public final class StarRocksSnapshotProvider implements CatalogSnapshotProvider.Target, MysqlProtocolOlapWorkspace, ReplicationProfile.KeyedTarget {
    @Override public int spiVersion() { return io.github.rivomesh.api.ConnectorProtocol.SPI.version(); }

    @Override public RoleSql roleSql() {
        return new RoleSql(currentDatabaseSql(), "SELECT 1 FROM information_schema.SCHEMATA LIMIT 1",
                "SELECT 1 FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ? LIMIT 1", false);
    }

    @Override public java.util.List<String> identityQueries() {
        return java.util.List.of("SELECT current_version(), @@version_comment");
    }

    @Override
    public String product() {
        return "STARROCKS";
    }

    @Override public CatalogSnapshotProvider.ConnectionProfile connectionProfile() {
        return new CatalogSnapshotProvider.ConnectionProfile(driver(), "jdbc:mysql://", "LOCAL_STARROCKS");
    }

    @Override public ConsoleHints consoleHints() {
        return new ConsoleHints("jdbc:mysql://starrocks.example:9030/warehouse", List.of(connectionProfile().endpointPrefix()),
                false, null, null, null,
                Map.of(
                        "connectionHelp", new LocalizedText(
                                "填写 StarRocks FE 的 MySQL 协议 SQL 地址，通常使用 9030 端口。",
                                "Use the StarRocks FE SQL endpoint over the MySQL protocol, typically port 9030."),
                        "targetHelp", new LocalizedText(
                                "全量完成后通过 StarRocks 业务视图读取。同步日志可选择本地存储或 PostgreSQL。",
                                "StarRocks views expose rows after the full load completes. Use local storage or PostgreSQL for the journal.")),
                Map.of());
    }

    @Override public ConsoleBrand consoleBrand() {
        return new ConsoleBrand("StarRocks", "ANALYTICAL", "https://www.starrocks.io/",
                "META-INF/rivomesh/starrocks/logo.png", false);
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        var snapshot = List.of(ConnectorCapability.Mode.SNAPSHOT);
        return switch (role) {
            case SOURCE -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "StarRocks 3.5.8 FE: verified SQL, full loads from OLAP tables to PostgreSQL and journal recovery.",
                    "StarRocks 3.5.8 已验证 FE SQL、内部 OLAP 表全量到 PostgreSQL 及同步日志恢复。",
                    List.of(new ConnectorCapability.Profile("3.5.8", "SINGLE_FE_BE_OLAP", snapshot)));
            case SINK -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "PostgreSQL 17 full load to StarRocks 3.5.8. Verified staged primary-key tables, sealed read views, duplicate-row retention and recovery after interrupted receipt writes. Use local storage or a PostgreSQL journal. Development support includes sealed INSERT batches and single-row UPDATE or DELETE with stable keys and full images. StarRocks-to-StarRocks APPEND_FEED uses a full before image to select one matching duplicate. Mixed batches and DDL stop delivery.",
                    "已验证 PostgreSQL 17 全量到 StarRocks 3.5.8、完成后通过业务视图读取、保留重复行，以及日志回执写入中断后恢复。同步日志可使用本地存储或 PostgreSQL。开发版支持单表批量新增、稳定主键和完整行镜像下的单行更新或删除。StarRocks 同构 APPEND_FEED 按完整变更前镜像匹配一条重复行。混合批次和 DDL 停止投递。",
                    List.of(new ConnectorCapability.Profile("3.5.8", "SINGLE_FE_BE_OLAP", snapshot)));
            case JOURNAL -> null;
        };
    }

    @Override
    public SourceAdapter open(SourceSettings settings, String journalNamespace) throws Exception {
        return new JdbcOlapSnapshotSource(product(), settings, StarRocksProfile::version,
                StarRocksProfile::olapEngine, settings.namespaces().contains(journalNamespace));
    }

    @Override
    public SinkAdapter openTarget(SinkSettings settings, PublicationStore store, Predicate<SQLException> retryPolicy)
            throws Exception {
        return new StarRocksSnapshotSink(settings, store, retryPolicy);
    }

    @Override
    public String inspectSource(Connection connection) throws SQLException {
        return StarRocksProfile.version(connection);
    }

    @Override
    public String inspectTarget(Connection connection) throws SQLException {
        return StarRocksSnapshotSink.verifyVersion(connection);
    }

    @Override
    public List<AnalyticalCatalog.Item> browse(Login login, CatalogSelection selection,
            AnalyticalCatalog.Kind kind, Map<String, String> options) throws SQLException {
        return StarRocksCatalog.browse(login, selection, kind, options);
    }

    @Override public boolean internalObject(String name) { return name.startsWith("_rm_"); }
    @Override public void validateNamespace(String namespace) { StarRocksSnapshotSink.identifier(namespace); }
    @Override public String businessIdentifier(String name) { return StarRocksSnapshotSink.businessIdentifier(name); }
    @Override public String columnType(TableSchema.Column column) { return StarRocksSnapshotSink.type(column); }

    @Override
    public List<String> tables(Login login, boolean hideInternal, String namespace, String after, int limit) throws Exception {
        return StarRocksTableStructure.tables(login, hideInternal, namespace, after, limit);
    }

    @Override
    public Map<String, Object> describe(Login login, String namespace, String table) throws Exception {
        return StarRocksTableStructure.describe(login, namespace, table);
    }

    @Override
    public String checkTarget(Login login) throws Exception {
        return StarRocksSnapshotSink.check(login);
    }

    @Override public String sinkChangeProtocol(){return "SEALED_APPEND_V1";}

    @Override
    public void validateTask(TaskScope.Target scope) {
        boolean sameProduct = "STARROCKS".equals(scope.sourceProduct())
                && scope.mode() == TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL;
        if ((!sameProduct && !"POSTGRESQL".equals(scope.sourceProduct())) || scope.mode() == TaskScope.Mode.INCREMENTAL_ONLY
                || !scope.downgradeBusinessUnique() || scope.reuseBusinessStructure() || scope.hasCustomRoutes())
            throw new IllegalArgumentException("STARROCKS_SNAPSHOT_PROFILE_UNSUPPORTED");
    }
}

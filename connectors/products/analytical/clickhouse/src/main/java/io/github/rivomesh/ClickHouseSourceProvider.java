package io.github.rivomesh;

import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.AnalyticalTargetProvider.Login;
import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.Map;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.cdc.CatalogSnapshotAdapter;
import io.github.rivomesh.cdc.ClickHouseHttpClient;
import io.github.rivomesh.cdc.ClickHouseCatalog;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.ArrayList;
import java.util.List;

public final class ClickHouseSourceProvider implements CatalogSnapshotProvider {
    private static final String PRODUCT = "CLICKHOUSE";

    @Override public CatalogSnapshotProvider.ConnectionProfile connectionProfile() {
        return new CatalogSnapshotProvider.ConnectionProfile(null, "http://", "LOCAL_CLICKHOUSE", List.of("https://", "jdbc:clickhouse://"), true, true);
    }

    @Override public void validateSourceEndpoint(String endpoint) {
        ClickHouseHttpClient.validateEndpoint(endpoint);
    }

    @Override public WorkspaceSyntax workspaceSyntax() {
        return new WorkspaceSyntax("MYSQL", "MergeTree$", "JSONCOMPACT", "SETTINGS");
    }

    @Override public boolean visibleObject(AnalyticalCatalog.Kind kind, String identifier) {
        return switch (kind) {
            case CATALOG -> !java.util.Set.of("system", "information_schema").contains(identifier);
            case TABLE -> !identifier.startsWith(".inner.");
            case COLUMN -> true;
        };
    }

    @Override public String connectionFailure(Exception failure) {
        return failure instanceof SyncFailure rejected
                && java.util.Set.of("CLICKHOUSE_HTTP_401", "CLICKHOUSE_HTTP_403", "CLICKHOUSE_SERVER_516").contains(rejected.code)
                ? "CONNECTION_AUTHENTICATION_REJECTED" : "CONNECTION_PROBE_FAILED";
    }

    @Override public NativeSnapshotProvider.ConsoleBrand consoleBrand() {
        return new NativeSnapshotProvider.ConsoleBrand("ClickHouse", "ANALYTICAL", "https://clickhouse.com/",
                "META-INF/rivomesh/clickhouse/logo.png", false);
    }

    @Override public NativeSnapshotProvider.ConsoleHints consoleHints() {
        return new NativeSnapshotProvider.ConsoleHints("https://clickhouse.example:8443",
                connectionProfile().endpointPrefixes(), false, null, null, null,
                Map.of("connectionHelp", new NativeSnapshotProvider.LocalizedText(
                        "填写 HTTP(S) 地址或 jdbc:clickhouse://主机:端口,备用主机:端口/数据库。请使用 HTTP(S) 端口。ssl=true 启用 HTTPS，sslmode=none 会关闭证书校验。",
                        "Use HTTP(S) or jdbc:clickhouse://host:port,backup:port/database with HTTP(S) ports. ssl=true enables HTTPS. sslmode=none disables certificate verification.")),
                Map.of());
    }

    @Override public NativeSnapshotProvider.CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        if (role != ConnectorCapability.Role.SOURCE) return null;
        return new NativeSnapshotProvider.CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "ClickHouse 25.8.33.6 MergeTree full load over HTTP to PostgreSQL 17.12.",
                "ClickHouse 25.8.33.6 已验证通过 HTTP 将 MergeTree 表全量同步到 PostgreSQL 17.12。",
                List.of(new ConnectorCapability.Profile("25.8.33.6", "SINGLE_MERGETREE", List.of(ConnectorCapability.Mode.SNAPSHOT))));
    }

    @Override
    public List<AnalyticalCatalog.Item> browse(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, AnalyticalCatalog.Kind kind,
            Map<String, String> options) throws Exception {
        return ClickHouseCatalog.browse(new Login(login.endpoint(), login.username(), login.credential()),
                kind, selection.catalog(), selection.table(), selection.after(), selection.limit() + 1);
    }

    @Override
    public AnalyticalCatalog.Relation relation(NativeSnapshotProvider.Login login,
            NativeSnapshotProvider.CatalogSelection selection, boolean postgresProjection) throws Exception {
        return ClickHouseCatalog.describe(new Login(login.endpoint(), login.username(), login.credential()),
                selection.catalog(), selection.table(), postgresProjection);
    }

    @Override public String inspect(NativeSnapshotProvider.Login login) throws Exception {
        try (var client = ClickHouseCatalog.connect(new Login(login.endpoint(), login.username(), login.credential()))) {
            var rows = client.query("SELECT version()").path("data");
            return rows.size() == 1 ? rows.get(0).path(0).asText() : null;
        }
    }

    @Override
    public String product() {
        return PRODUCT;
    }

    @Override
    public SourceAdapter open(SourceSettings settings, String journalNamespace) throws Exception {
        return new Source(settings);
    }

    private static final class Source extends CatalogSnapshotAdapter {
        private final ClickHouseSnapshotRows rows;

        Source(SourceSettings settings) throws Exception {
            super(PRODUCT, settings);
            var http = new ClickHouseHttpClient.Settings();
            http.url = settings.login().endpoint();
            http.username = settings.login().username();
            http.password = settings.login().credential() == null ? "" : settings.login().credential();
            rows = new ClickHouseSnapshotRows(http, settings.clusterId());
            try {
                baseline = position();
            } catch (Exception failure) {
                rows.close();
                throw failure;
            }
        }

        @Override
        protected String identity() throws Exception {
            return rows.identity();
        }

        @Override
        public List<TableSchema> discover() throws Exception {
            var tables = new ArrayList<TableSchema>();
            for (String namespace : settings.namespaces())
                tables.addAll(rows.tables(namespace, settings.sourceTables().getOrDefault(namespace, List.of())));
            return List.copyOf(tables);
        }

        @Override
        public Snapshot snapshot(TableSchema table) throws Exception {
            return rows.snapshot(table, baseline);
        }

        @Override
        public void requireSeparateDatabase(String driver, String url, String username, String password) {
            // ClickHouse source reads use HTTP and never share a JDBC journal session.
        }

        @Override
        public void close() {
            rows.close();
        }
    }
}

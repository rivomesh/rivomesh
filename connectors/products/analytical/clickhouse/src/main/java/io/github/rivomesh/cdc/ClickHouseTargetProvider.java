package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalBaseline;
import io.github.rivomesh.api.TaskScope;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Reusable ClickHouse HTTP/RowBinary protocol used by the built-in and packaged profiles. */
public final class ClickHouseTargetProvider implements ClickHouseRecoveryProvider {
    private static final Wizard WIZARD = readWizard();

    private static Wizard readWizard() {
        try (var input = ClickHouseTargetProvider.class.getResourceAsStream(
                "/META-INF/rivomesh/clickhouse/target-wizard.json")) {
            if (input == null) throw new IllegalStateException("ANALYTICAL_WIZARD_RESOURCE_MISSING");
            return Codec.JSON.readValue(input, Wizard.class);
        } catch (java.io.IOException invalid) {
            throw new IllegalStateException("ANALYTICAL_WIZARD_RESOURCE_INVALID", invalid);
        }
    }

    @Override public Wizard consoleWizard() { return WIZARD; }

    @Override public io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence catalogEvidence() {
        var modes = List.of(io.github.rivomesh.api.ConnectorCapability.Mode.SNAPSHOT, io.github.rivomesh.api.ConnectorCapability.Mode.INCREMENTAL);
        return new io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence(
                io.github.rivomesh.api.ConnectorCapability.Status.AVAILABLE,
                "25.8.33.6 HTTP/HTTPS RowBinary, Atomic and single-shard Keeper. Native receipts, HTTPS replica failover and majority loss have separate validated profiles.",
                "25.8.33.6 可用 HTTP/HTTPS RowBinary、Atomic 和单分片 Keeper。已有原生回执、HTTPS 副本切换和多数派失联的验收档案。",
                List.of(new io.github.rivomesh.api.ConnectorCapability.Profile("25.8.33.6", "ATOMIC", modes), new io.github.rivomesh.api.ConnectorCapability.Profile("25.8.33.6", "SINGLE_SHARD_KEEPER", modes)));
    }

    @Override public Profile profile() {
        return new Profile("CLICKHOUSE", "ClickHouse", "CLICKHOUSE_VERSIONED_V1", Engine.CLICKHOUSE, null, List.of());
    }

    @Override public V1Configuration legacyConfiguration(com.fasterxml.jackson.databind.JsonNode document) {
        return ClickHouseV1Options.read(document);
    }

    @Override public String legacyIndexPlansKey() { return "clickhouseIndexPlans"; }
    @Override public String legacyProbeLabel() { return "CLICKHOUSE"; }

    @Override public boolean legacyPublicationStart(Map<String, String> options) {
        return !options.containsKey("backupBaseline");
    }

    @Override public void validateLogin(Login login) {
        try (var client = new ClickHouseHttpClient(http(login, Map.of()))) {
            // The HTTP client validates the URL and credential format without opening a connection.
        } catch (IllegalArgumentException error) {
            throw error;
        } catch (Exception error) {
            throw new IllegalArgumentException("ANALYTICAL_TARGET_ENDPOINT_INVALID", error);
        }
    }

    @Override public void validateOptions(Map<String,String> options) {}

    @Override public String columnType(TableSchema.Column column) { return ClickHouseRowBinary.type(column); }

    @Override public com.fasterxml.jackson.databind.JsonNode indexPlan(TableSchema table, Settings settings) {
        var mode = ClickHouseIndexPlan.Mode.valueOf(settings.options().getOrDefault("secondaryIndexes", "DATA_SKIPPING"));
        return Codec.JSON.valueToTree(ClickHouseIndexPlan.plan(table, mode));
    }

    @Override public Map<String,Object> probe(Settings settings) throws Exception {
        return ClickHouseMaterializer.check(http(settings.login(), settings.options()),
                settings.metadataNamespace(), settings.routing() == null
                        ? settings.mappings().values() : settings.routing().namespaces());
    }

    @Override public ConfirmedPublisher open(Settings settings) throws Exception {
        return new ClickHouseMaterializer(nativeSettings(settings));
    }

    public static ClickHouseMaterializer.Settings nativeSettings(Settings settings) {
        var options = settings.options();
        var result = new ClickHouseMaterializer.Settings();
        result.http = http(settings.login(), options);
        result.pipelineId = settings.pipelineId();
        result.subscriptionId = settings.subscriptionId();
        result.generation = settings.generation();
        result.fingerprint = settings.fingerprint();
        result.metadataDatabase = settings.metadataNamespace();
        result.mappings = settings.mappings();
        result.routing = settings.routing();
        result.rowEncoder = settings.rowEncoder();
        result.autoCreate = Boolean.parseBoolean(options.getOrDefault("autoCreate", "true"));
        result.secondaryIndexes = ClickHouseIndexPlan.Mode.valueOf(options.getOrDefault("secondaryIndexes", "DATA_SKIPPING"));
        if (options.containsKey("backupBaseline"))
            result.backupBaseline = Codec.decode(options.get("backupBaseline"), ClickHouseOptions.BackupBaseline.class);
        return result;
    }

    @Override public void verifyPrecedingCommit(Settings settings, PrecedingCommit commit) throws Exception {
        var nativeSettings = nativeSettings(settings);
        nativeSettings.http.connectTimeoutMillis = Math.min(nativeSettings.http.connectTimeoutMillis, 3000);
        nativeSettings.http.requestTimeoutMillis = Math.min(nativeSettings.http.requestTimeoutMillis, 3000);
        try (var materializer = new ClickHouseMaterializer(nativeSettings)) {
            materializer.verifyPrecedingCommit(commit.progress(), commit.nativeIdentitySha256(), commit.eventId());
        }
    }

    public static ClickHouseHttpClient.Settings http(Login login, Map<String,String> options) {
        var result = new ClickHouseHttpClient.Settings();
        result.url = login.endpoint();
        result.username = login.username();
        result.password = login.credential();
        result.connectTimeoutMillis = integer(options, "connectTimeoutMillis", result.connectTimeoutMillis);
        result.requestTimeoutMillis = integer(options, "requestTimeoutMillis", result.requestTimeoutMillis);
        result.maximumRequestBytes = integer(options, "maximumRequestBytes", result.maximumRequestBytes);
        result.maximumResponseBytes = integer(options, "maximumResponseBytes", result.maximumResponseBytes);
        result.keeperReplicas = integer(options, "keeperReplicas", result.keeperReplicas);
        return result;
    }

    private static int integer(Map<String,String> options, String key, int fallback) {
        String value = options.get(key);
        return value == null ? fallback : Integer.parseInt(value);
    }

    public static Settings fromNative(ClickHouseMaterializer.Settings value) {
        var options = new TreeMap<String,String>();
        options.put("connectTimeoutMillis", Integer.toString(value.http.connectTimeoutMillis));
        options.put("requestTimeoutMillis", Integer.toString(value.http.requestTimeoutMillis));
        options.put("maximumRequestBytes", Integer.toString(value.http.maximumRequestBytes));
        options.put("maximumResponseBytes", Integer.toString(value.http.maximumResponseBytes));
        options.put("keeperReplicas", Integer.toString(value.http.keeperReplicas));
        options.put("autoCreate", Boolean.toString(value.autoCreate));
        options.put("secondaryIndexes", value.secondaryIndexes.name());
        if (value.backupBaseline != null) options.put("backupBaseline", Codec.encode(value.backupBaseline));
        return new Settings(new Login(value.http.url, value.http.username, value.http.password), value.pipelineId,
                value.subscriptionId, value.generation, value.fingerprint, value.metadataDatabase,
                value.mappings, value.routing, value.rowEncoder, options);
    }

    @Override public AnalyticalReceiptTable openReceiptTable(Settings settings, boolean legacy) throws Exception {
        return new ClickHouseMaterializer(nativeSettings(settings), legacy);
    }

    @Override public void retainBaseline(Settings settings, Journal journal, PublicationStore store, long epoch,
            AnalyticalBaseline.PriorReceipt receipt, TableSchema table, Journal.SnapshotState snapshot,
            AnalyticalBaseline.Health health) throws Exception {
        try (var materializer = new ClickHouseMaterializer(nativeSettings(settings))) {
            materializer.verifyAndRetainBackupBaseline(journal, store, epoch, receipt, table, snapshot, health);
        }
    }

    @Override
    public void validateV1Options(TaskScope.Target scope, Login login, Map<String, String> options,
                                  int maximumMessageBytes) {
        if (!scope.downgradeBusinessUnique() || !options.containsKey("secondaryIndexes")
                || maximumMessageBytes < 1024 || maximumMessageBytes > 16 * 1024 * 1024)
            throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");
        validateTransport(login, options);
    }

    @Override
    public void validateBaseline(TaskScope.Target scope, Map<String, String> options) {
        if (options.containsKey("backupBaseline")
                && (!"MYSQL".equals(scope.sourceProduct()) || scope.mode() != TaskScope.Mode.INCREMENTAL_ONLY
                || !Boolean.parseBoolean(options.get("autoCreate")) || !standalone(options)
                || !"NONE".equals(options.get("secondaryIndexes")) || !scope.explicitTablesOnly()
                || !Integer.valueOf(1).equals(scope.routeCount())))
            throw new IllegalArgumentException("CLICKHOUSE_BACKUP_BASELINE_PROFILE_UNSUPPORTED");
    }

    @Override
    public boolean allowsIncrementalOnly(TaskScope.Target scope, Map<String, String> options) {
        return "MYSQL".equals(scope.sourceProduct()) && Boolean.parseBoolean(options.get("autoCreate"))
                && standalone(options);
    }

    private static boolean standalone(Map<String, String> options) {
        return "0".equals(options.get("keeperReplicas"));
    }

    @Override
    public Baseline baseline(Map<String, String> options, boolean incrementalOnly) {
        boolean configured = options.containsKey("backupBaseline");
        return new Baseline(configured, incrementalOnly || configured, BaselineDelivery.RETAIN_EXISTING,
                "CLICKHOUSE_BACKUP_BASELINE_");
    }

    @Override public void validateTransport(Login login, Map<String, String> options) {
        try (var client = new ClickHouseHttpClient(http(login, options))) {
            // Construction only validates the transport.
        } catch (Exception invalid) {
            throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID");
        }
    }

    @Override public void validateNamespace(String namespace) { ClickHouseMaterializer.q(namespace); }

    @Override public List<String> tables(Login login, Map<String, String> options, String namespace, String after,
                                         int limit) throws Exception {
        return ClickHouseTableStructure.tables(http(login, options), namespace, after, limit);
    }

    @Override public Map<String, Object> describe(Login login, Map<String, String> options, String namespace,
                                                  String table) throws Exception {
        return ClickHouseTableStructure.describe(http(login, options), namespace, table);
    }

    @Override public com.fasterxml.jackson.databind.JsonNode runStatement(Login login, Map<String, String> options,
            String sql, String database) throws Exception {
        try (var client = new ClickHouseHttpClient(http(workspaceLogin(login), options))) {
            return client.runStatement(sql, database);
        }
    }

    @Override public com.fasterxml.jackson.databind.JsonNode workspaceDatabases(Login login, Map<String, String> options,
            int limit) throws Exception {
        try (var client = new ClickHouseHttpClient(http(workspaceLogin(login), options))) {
            return client.query("""
                    SELECT name, currentDatabase() FROM system.databases
                    WHERE lower(name) NOT IN ('system', 'information_schema') ORDER BY name LIMIT
                    """ + limit);
        }
    }

    private static Login workspaceLogin(Login login) {
        return new Login(login.endpoint(), login.username() == null || login.username().isBlank() ? "default" : login.username(),
                login.credential() == null ? "" : login.credential());
    }

    @Override public java.sql.SQLException workspaceFailure(Exception failure) {
        if (!(failure instanceof io.github.rivomesh.SyncFailure nativeFailure))
            return new java.sql.SQLException("CLICKHOUSE_CONNECTION_FAILED", "08006", failure);
        if (failure.getCause() instanceof java.net.SocketTimeoutException
                || java.util.Set.of("CLICKHOUSE_SERVER_159", "CLICKHOUSE_HTTP_408", "CLICKHOUSE_HTTP_504").contains(nativeFailure.code))
            return new java.sql.SQLTimeoutException(nativeFailure.code, failure);
        var workspaceCode = switch (nativeFailure.code) {
            case "CLICKHOUSE_RESPONSE_LIMIT" -> io.github.rivomesh.api.CatalogSnapshotProvider.WorkspaceFailure.Code.SQL_WORKSPACE_RESPONSE_LIMIT;
            case "CLICKHOUSE_WORKSPACE_FORMAT_UNSUPPORTED" -> io.github.rivomesh.api.CatalogSnapshotProvider.WorkspaceFailure.Code.SQL_WORKSPACE_FORMAT_UNSUPPORTED;
            default -> null;
        };
        if (workspaceCode != null)
            return new io.github.rivomesh.api.CatalogSnapshotProvider.WorkspaceFailure(workspaceCode, failure);
        String state = switch (nativeFailure.code) {
            case "CLICKHOUSE_CONNECTION_RETRY", "CLICKHOUSE_TLS_REJECTED" -> "08006";
            case "CLICKHOUSE_SERVER_516", "CLICKHOUSE_HTTP_401" -> "28000";
            default -> "42000";
        };
        return new java.sql.SQLException(nativeFailure.code, state, failure);
    }

    @Override public Object runMaintenance(String operation, String[] arguments, Context context) throws Exception {
        return new ClickHouseLayoutMaintenance(this).run(operation, arguments, context);
    }

    @Override public long receiptRenameMillis(Settings settings) {
        var http = http(settings.login(), settings.options());
        return http.keeperReplicas > 0 ? (long) http.connectTimeoutMillis + 2L * http.requestTimeoutMillis : 0;
    }

    @Override public DataSession openDataSession(Settings settings, Login observer) throws Exception {
        var configuration = nativeSettings(settings);
        if (observer != null) {
            configuration.http.username = observer.username();
            configuration.http.password = observer.credential();
            configuration.http.closeConnectionAfterRequest = true;
        }
        configuration.http.connectTimeoutMillis = Math.min(configuration.http.connectTimeoutMillis, 2000);
        configuration.http.requestTimeoutMillis = Math.min(configuration.http.requestTimeoutMillis, 3000);
        return new ClickHouseMaterializer(configuration);
    }

    @Override public Object planBackup(BackupRequest request, String database, String table, Path plan,
                                       String operator, String credential) throws Exception {
        return ClickHouseBackupBaselinePreparation.plan(backupSettings(request), database, table, plan, operator, credential);
    }

    @Override public Object prepareBackup(BackupRequest request, Path plan, String approvedDigest,
                                          String operator, String credential) throws Exception {
        return ClickHouseBackupBaselinePreparation.prepare(backupSettings(request), plan, approvedDigest, operator, credential);
    }

    private static ClickHouseBackupBaselinePreparation.Settings backupSettings(BackupRequest request) {
        var settings = request.settings();
        return new ClickHouseBackupBaselinePreparation.Settings(settings.fingerprint(), settings.subscriptionId(),
                http(settings.login(), settings.options()), settings.metadataNamespace(), request.backup(),
                request.targetNamespace(), request.targetTable());
    }
}

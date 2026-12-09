package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalBaseline;
import io.github.rivomesh.api.AnalyticalOperations;
import io.github.rivomesh.api.TaskScope;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class DorisTargetProvider implements AnalyticalOperations {
    private static final Wizard WIZARD = readWizard();

    private static Wizard readWizard() {
        try (var input = DorisTargetProvider.class.getResourceAsStream(
                "/META-INF/rivomesh/doris/target-wizard.json")) {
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
                "4.1.3 native Stream Load, durable receipts, three-BE majority and three-FE election profiles. Production TLS and cross-host capacity need qualification.",
                "4.1.3 可用原生 Stream Load 和持久回执。已验证三 BE 多数派恢复及三 FE 选举档案。生产 TLS 和跨主机容量待验证。",
                List.of(new io.github.rivomesh.api.ConnectorCapability.Profile("4.1.3", "THREE_FE_THREE_BE", modes)));
    }

    @Override public Profile profile() {
        return new Profile("DORIS", "Doris", "DORIS_VERSIONED_V1", Engine.DORIS, null, List.of());
    }

    @Override public V1Configuration legacyConfiguration(com.fasterxml.jackson.databind.JsonNode document) {
        return DorisV1Options.read(document);
    }

    @Override public String legacyIndexPlansKey() { return "dorisIndexPlans"; }
    @Override public String legacyProbeLabel() { return "Doris"; }

    @Override public void validateLegacyRoute(String namespace, String table) {
        validateNamespace(namespace);
        validateTableName(table);
    }

    @Override public void validateLogin(Login login) {
        new DorisSqlClient(login.endpoint(), login.username(), login.credential(), 5000);
    }

    @Override public void validateOptions(Map<String,String> options) {}

    @Override public String columnType(TableSchema.Column column) { return DorisRows.type(column); }

    @Override public com.fasterxml.jackson.databind.JsonNode indexPlan(TableSchema table, Settings settings) {
        var mode = DorisIndexPlan.Mode.valueOf(settings.options().getOrDefault("secondaryIndexes", "INVERTED"));
        return Codec.JSON.valueToTree(DorisIndexPlan.plan(table, mode));
    }

    @Override public Map<String,Object> probe(Settings settings) throws Exception {
        return DorisMaterializer.check(nativeSettings(settings));
    }

    @Override public ConfirmedPublisher open(Settings settings) {
        return new DorisMaterializer(nativeSettings(settings));
    }

    @Override public void verifyPrecedingCommit(Settings settings, PrecedingCommit commit) throws Exception {
        var nativeSettings = nativeSettings(settings);
        nativeSettings.http.connectTimeoutMillis = Math.min(nativeSettings.http.connectTimeoutMillis, 3000);
        nativeSettings.http.requestTimeoutMillis = Math.min(nativeSettings.http.requestTimeoutMillis, 3000);
        try (var materializer = new DorisMaterializer(nativeSettings)) {
            materializer.verifyPrecedingCommit(commit.progress(), commit.nativeIdentitySha256(), commit.eventId());
        }
    }

    public static Settings fromNative(DorisMaterializer.Settings value) {
        var options = new TreeMap<String,String>();
        options.put("loadUrl", value.http.url);
        options.put("redirectOrigins", Codec.encode(value.http.redirectOrigins));
        options.put("connectTimeoutMillis", Integer.toString(value.http.connectTimeoutMillis));
        options.put("requestTimeoutMillis", Integer.toString(value.http.requestTimeoutMillis));
        options.put("maximumRequestBytes", Integer.toString(value.http.maximumRequestBytes));
        options.put("maximumResponseBytes", Integer.toString(value.http.maximumResponseBytes));
        options.put("replicas", Integer.toString(value.replicas));
        options.put("buckets", Integer.toString(value.buckets));
        options.put("autoCreate", Boolean.toString(value.autoCreate));
        options.put("secondaryIndexes", value.secondaryIndexes.name());
        if (value.parquetBaseline != null) options.put("parquetBaseline", Codec.encode(value.parquetBaseline));
        return new Settings(new Login(value.jdbcUrl, value.username, value.password), value.pipelineId,
                value.subscriptionId, value.generation, value.fingerprint, value.metadataDatabase,
                value.mappings, value.routing, value.rowEncoder, options);
    }

    public static DorisMaterializer.Settings nativeSettings(Settings settings) {
        var options = settings.options();
        var result = new DorisMaterializer.Settings();
        result.jdbcUrl = settings.login().endpoint();
        result.username = settings.login().username();
        result.password = settings.login().credential();
        result.pipelineId = settings.pipelineId();
        result.subscriptionId = settings.subscriptionId();
        result.generation = settings.generation();
        result.fingerprint = settings.fingerprint();
        result.metadataDatabase = settings.metadataNamespace();
        result.mappings = settings.mappings();
        result.routing = settings.routing();
        result.rowEncoder = settings.rowEncoder();
        result.http = new DorisHttpClient.Settings();
        result.http.url = options.get("loadUrl");
        result.http.username = result.username;
        result.http.password = result.password == null ? "" : result.password;
        result.http.redirectOrigins = List.of(Codec.decode(options.get("redirectOrigins"), String[].class));
        result.http.connectTimeoutMillis = Integer.parseInt(options.get("connectTimeoutMillis"));
        result.http.requestTimeoutMillis = Integer.parseInt(options.get("requestTimeoutMillis"));
        result.http.maximumRequestBytes = Integer.parseInt(options.get("maximumRequestBytes"));
        result.http.maximumResponseBytes = Integer.parseInt(options.get("maximumResponseBytes"));
        result.replicas = Integer.parseInt(options.get("replicas"));
        result.buckets = Integer.parseInt(options.get("buckets"));
        result.autoCreate = Boolean.parseBoolean(options.get("autoCreate"));
        result.secondaryIndexes = DorisIndexPlan.Mode.valueOf(options.get("secondaryIndexes"));
        if (options.containsKey("parquetBaseline"))
            result.parquetBaseline = Codec.decode(options.get("parquetBaseline"), DorisOptions.ParquetBaseline.class);
        return result;
    }

    @Override public AnalyticalReceiptTable openReceiptTable(Settings settings, boolean legacy) throws Exception {
        return new DorisMaterializer(nativeSettings(settings), legacy);
    }

    @Override public void retainBaseline(Settings settings, Journal journal, PublicationStore store, long epoch,
            AnalyticalBaseline.PriorReceipt receipt, TableSchema table, Journal.SnapshotState snapshot,
            AnalyticalBaseline.Health health) throws Exception {
        try (var materializer = new DorisMaterializer(nativeSettings(settings))) {
            materializer.verifyAndRetainParquetBaseline(journal, store, epoch, receipt, table, snapshot, health);
        }
    }

    @Override
    public void validateV1Options(TaskScope.Target scope, Login login, Map<String, String> options,
                                  int maximumMessageBytes) {
        int replicas = Integer.parseInt(options.getOrDefault("replicas", "0"));
        int buckets = Integer.parseInt(options.getOrDefault("buckets", "0"));
        if (!scope.downgradeBusinessUnique() || !options.containsKey("secondaryIndexes")
                || !options.containsKey("redirectOrigins") || replicas < 1 || replicas > 5
                || buckets < 1 || buckets > 64 || maximumMessageBytes < 1024 || maximumMessageBytes > 16 * 1024 * 1024)
            throw new IllegalArgumentException("DORIS_CONFIG_INVALID");
        validateTransport(login, options);
    }

    @Override
    public void validateBaseline(TaskScope.Target scope, Map<String, String> options) {
        if (options.containsKey("parquetBaseline")
                && (!"MYSQL".equals(scope.sourceProduct()) || scope.mode() != TaskScope.Mode.INCREMENTAL_ONLY
                || !Boolean.parseBoolean(options.get("autoCreate")) || !"1".equals(options.get("replicas"))
                || !"1".equals(options.get("buckets")) || !scope.explicitTablesOnly()
                || !Integer.valueOf(1).equals(scope.routeCount()) || scope.shardedRoute()))
            throw new IllegalArgumentException("DORIS_PARQUET_BASELINE_PROFILE_UNSUPPORTED");
    }

    @Override
    public boolean allowsIncrementalOnly(TaskScope.Target scope, Map<String, String> options) {
        return "MYSQL".equals(scope.sourceProduct()) && options.containsKey("parquetBaseline");
    }

    @Override
    public Baseline baseline(Map<String, String> options, boolean incrementalOnly) {
        return new Baseline(options.containsKey("parquetBaseline"), false, BaselineDelivery.COPY_SNAPSHOT,
                "DORIS_PARQUET_BASELINE_");
    }

    @Override public void validateTransport(Login login, Map<String, String> options) {
        var settings = nativeSettings(new Settings(login, null, null, null, null, null, Map.of(), null, null, options));
        try (var load = new DorisHttpClient(settings.http);
             var sql = new DorisSqlClient(settings.jdbcUrl, settings.username, settings.password,
                     settings.http.requestTimeoutMillis)) {
            // Construction only validates the transport.
        }
    }

    @Override public void validateNamespace(String namespace) { DorisMaterializer.databaseName(namespace); }
    @Override public void validateTableName(String name) { DorisRows.q(name); }

    private static DorisSqlClient catalogClient(Login login, Map<String, String> options) {
        return new DorisSqlClient(login.endpoint(), login.username(), login.credential(),
                Math.min(5000, Integer.parseInt(options.get("requestTimeoutMillis"))));
    }

    @Override public List<String> tables(Login login, Map<String, String> options, String namespace, String after,
                                         int limit) throws Exception {
        return DorisTableStructure.tables(catalogClient(login, options), namespace, after, limit);
    }

    @Override public Map<String, Object> describe(Login login, Map<String, String> options, String namespace,
                                                  String table) throws Exception {
        return DorisTableStructure.describe(catalogClient(login, options), namespace, table);
    }
}

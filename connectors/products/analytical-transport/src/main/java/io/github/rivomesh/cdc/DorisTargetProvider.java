package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalReceiptVerifier;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class DorisTargetProvider implements AnalyticalReceiptVerifier {
    @Override public Profile profile() {
        return new Profile("DORIS", "Doris", "DORIS_VERSIONED_V1", Engine.DORIS, null, List.of());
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

    private static DorisMaterializer.Settings nativeSettings(Settings settings) {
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
            result.parquetBaseline = Codec.decode(options.get("parquetBaseline"), DorisMaterializer.ParquetBaseline.class);
        return result;
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalReceiptVerifier;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Reusable ClickHouse HTTP/RowBinary protocol used by the built-in and packaged profiles. */
public final class ClickHouseTargetProvider implements AnalyticalReceiptVerifier {
    @Override public Profile profile() {
        return new Profile("CLICKHOUSE", "ClickHouse", "CLICKHOUSE_VERSIONED_V1", Engine.CLICKHOUSE, null, List.of());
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

    private static ClickHouseMaterializer.Settings nativeSettings(Settings settings) {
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
            result.backupBaseline = Codec.decode(options.get("backupBaseline"), ClickHouseMaterializer.BackupBaseline.class);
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

    private static ClickHouseHttpClient.Settings http(Login login, Map<String,String> options) {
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
}

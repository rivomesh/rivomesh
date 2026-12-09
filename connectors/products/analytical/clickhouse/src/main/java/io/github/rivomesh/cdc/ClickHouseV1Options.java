package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalOperations.V1Configuration;

import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;

/** V1 task options and persisted identity for ClickHouse. */
public final class ClickHouseV1Options {
    public ClickHouseOptions.Indexes secondaryIndexes = ClickHouseOptions.Indexes.NONE;
    public int keeperReplicas;
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public ClickHouseOptions.BackupBaseline backupBaseline;
    public int connectTimeoutMillis = 5000;
    public int requestTimeoutMillis = 30000;
    public int maximumRequestBytes = 16 * 1024 * 1024;
    public int maximumResponseBytes = 1024 * 1024;
    public int maxMessageBytes = 4 * 1024 * 1024;
    public boolean autoCreate = true;

    static V1Configuration read(JsonNode document) {
        try {
            var config = document == null || document.isNull() ? new ClickHouseV1Options()
                    : Codec.JSON.treeToValue(document, ClickHouseV1Options.class);
            return config.configuration();
        } catch (IOException failure) {
            throw new IllegalArgumentException("CLICKHOUSE_CONFIG_INVALID", failure);
        }
    }

    private V1Configuration configuration() {
        Map<String, String> options = new TreeMap<>();
        options.put("connectTimeoutMillis", Integer.toString(connectTimeoutMillis));
        options.put("requestTimeoutMillis", Integer.toString(requestTimeoutMillis));
        options.put("maximumRequestBytes", Integer.toString(maximumRequestBytes));
        options.put("maximumResponseBytes", Integer.toString(maximumResponseBytes));
        options.put("autoCreate", Boolean.toString(autoCreate));
        options.put("keeperReplicas", Integer.toString(keeperReplicas));
        if (secondaryIndexes != null) options.put("secondaryIndexes", secondaryIndexes.name());
        if (backupBaseline != null) options.put("backupBaseline", Codec.encode(backupBaseline));
        Map<String, Object> identity = new TreeMap<>();
        identity.put("materializationProfile", keeperReplicas == 0 ? "CLICKHOUSE_REPLACING_V1" : "CLICKHOUSE_KEEPER_REPLACING_V1");
        if (keeperReplicas > 0) identity.put("keeperReplicas", keeperReplicas);
        if (secondaryIndexes == ClickHouseOptions.Indexes.DATA_SKIPPING)
            identity.put("secondaryIndexes", "DATA_SKIPPING_V1");
        return new V1Configuration(Codec.JSON.valueToTree(this), Map.copyOf(options), maxMessageBytes, identity);
    }
}

package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalOperations.V1Configuration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** V1 task options and persisted identity for Doris. */
public final class DorisV1Options {
    public String loadUrl;
    public List<String> redirectOrigins = new ArrayList<>();
    public DorisOptions.Indexes secondaryIndexes = DorisOptions.Indexes.INVERTED;
    public int replicas = 3;
    public int buckets = 4;
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public DorisOptions.ParquetBaseline parquetBaseline;
    public int connectTimeoutMillis = 5000;
    public int requestTimeoutMillis = 30000;
    public int maximumRequestBytes = 16 * 1024 * 1024;
    public int maximumResponseBytes = 1024 * 1024;
    public int maxMessageBytes = 4 * 1024 * 1024;
    public boolean autoCreate = true;

    static V1Configuration read(JsonNode document) {
        try {
            var config = document == null || document.isNull() ? new DorisV1Options()
                    : Codec.JSON.treeToValue(document, DorisV1Options.class);
            return config.configuration();
        } catch (IOException failure) {
            throw new IllegalArgumentException("DORIS_CONFIG_INVALID", failure);
        }
    }

    private V1Configuration configuration() {
        Map<String, String> options = new TreeMap<>();
        options.put("connectTimeoutMillis", Integer.toString(connectTimeoutMillis));
        options.put("requestTimeoutMillis", Integer.toString(requestTimeoutMillis));
        options.put("maximumRequestBytes", Integer.toString(maximumRequestBytes));
        options.put("maximumResponseBytes", Integer.toString(maximumResponseBytes));
        options.put("autoCreate", Boolean.toString(autoCreate));
        if (loadUrl != null) options.put("loadUrl", loadUrl);
        if (redirectOrigins != null) options.put("redirectOrigins", Codec.encode(redirectOrigins));
        options.put("replicas", Integer.toString(replicas));
        options.put("buckets", Integer.toString(buckets));
        if (secondaryIndexes != null) options.put("secondaryIndexes", secondaryIndexes.name());
        if (parquetBaseline != null) options.put("parquetBaseline", Codec.encode(parquetBaseline));
        Map<String, Object> identity = new TreeMap<>();
        identity.put("materializationProfile", "DORIS_MOW_SEQUENCE_V1");
        identity.put("secondaryIndexes", secondaryIndexes);
        identity.put("replicas", replicas);
        identity.put("buckets", buckets);
        return new V1Configuration(Codec.JSON.valueToTree(this), Map.copyOf(options), maxMessageBytes, identity);
    }
}

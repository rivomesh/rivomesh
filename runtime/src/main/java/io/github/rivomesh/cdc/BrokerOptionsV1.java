package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.Map;

/** Product declarations for the structured source and target options in V1 task documents. */
public final class BrokerOptionsV1 {
    private static final Map<String, LegacyOptionShape> SOURCES = profiles("broker-source-options-v1.json");
    private static final LegacyOptionShape TARGET = profiles("broker-target-options-v1.json").get("messaging");

    private BrokerOptionsV1() {}

    public static boolean sourceGroup(String group) { return group != null && SOURCES.containsKey(group); }
    public static boolean targetOption(String field) { return TARGET != null && TARGET.defaults().has(field); }

    public static JsonNode readTargetOption(String field, JsonNode value) throws IOException {
        return TARGET.readField(field, value);
    }

    public static JsonNode targetDefault(String field) { return TARGET.defaults().get(field).deepCopy(); }

    public static Map<String, JsonNode> targetDocument(Map<String, JsonNode> settings) {
        var output = new java.util.LinkedHashMap<String, JsonNode>();
        if (TARGET != null) {
            var document = TARGET.defaults().deepCopy();
            settings.forEach(document::set);
            TARGET.document(document).properties().forEach(field -> output.put(field.getKey(),field.getValue()));
        }
        return output;
    }

    public static ObjectNode readSource(String group, JsonNode document) throws IOException {
        return SOURCES.get(group).read(document);
    }

    public static ObjectNode sourceDocument(String group, ObjectNode settings) {
        return SOURCES.get(group).document(settings);
    }

    private static Map<String, LegacyOptionShape> profiles(String resource) {
        try (var input = BrokerOptionsV1.class.getResourceAsStream("/META-INF/rivomesh/" + resource)) {
            if (input == null) return Map.of();
            var groups = Codec.JSON.readValue(input, new TypeReference<Map<String, LegacyOptionShape>>() {});
            for (String group : groups.keySet()) {
                if (!group.matches("[a-z][a-zA-Z0-9]{0,63}"))
                    throw new IllegalStateException("BROKER_OPTIONS_CATALOG_INVALID");
            }
            return Map.copyOf(groups);
        } catch (IOException invalid) {
            throw new IllegalStateException("BROKER_OPTIONS_CATALOG_INVALID", invalid);
        }
    }
}

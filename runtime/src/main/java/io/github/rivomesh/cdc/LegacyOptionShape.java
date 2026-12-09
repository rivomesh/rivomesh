package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Wire shape of a flat V1 configuration group supplied by an installed product's catalog. */
public record LegacyOptionShape(ObjectNode defaults, Set<String> omitDefaults, Set<String> nullableArrays,
                                Set<String> omitNulls, Set<String> longOptions, Map<String, LegacyOptionShape> nested) {
    public LegacyOptionShape {
        omitDefaults = omitDefaults == null ? Set.of() : Set.copyOf(omitDefaults);
        nullableArrays = nullableArrays == null ? Set.of() : Set.copyOf(nullableArrays);
        omitNulls = omitNulls == null ? Set.of() : Set.copyOf(omitNulls);
        longOptions = longOptions == null ? Set.of() : Set.copyOf(longOptions);
        nested = nested == null ? Map.of() : Map.copyOf(nested);
        if (defaults == null || omitDefaults.stream().anyMatch(field -> !defaults.has(field))
                || nullableArrays.stream().anyMatch(field -> !defaults.path(field).isNull())
                || omitNulls.stream().anyMatch(field -> !defaults.has(field))
                || longOptions.stream().anyMatch(field -> !defaults.path(field).isIntegralNumber())
                || nested.keySet().stream().anyMatch(field -> !defaults.path(field).isNull()))
            throw new IllegalArgumentException("CONNECTOR_OPTION_SHAPE_INVALID");
    }

    public ObjectNode read(JsonNode document) throws IOException {
        if (!(document instanceof ObjectNode options)) throw new IllegalArgumentException("SOURCE_OPTION_INVALID");
        var normalized = defaults.deepCopy();
        for (var entry : options.properties())
            normalized.set(entry.getKey(), readField(entry.getKey(), entry.getValue()));
        return normalized;
    }

    public JsonNode readField(String field, JsonNode value) throws IOException {
        var defaultValue = defaults.get(field);
        if (defaultValue == null) throw new IllegalArgumentException("CONNECTOR_OPTION_UNKNOWN");
        if (nested.containsKey(field))
            return value.isNull() ? value : nested.get(field).read(value);
        if (defaultValue.isArray() || nullableArrays.contains(field)) {
            List<String> values = Codec.JSON.readerFor(new TypeReference<List<String>>() {}).readValue(value);
            return Codec.JSON.valueToTree(values);
        }
        Class<?> type = longOptions.contains(field) ? long.class : defaultValue.isIntegralNumber() ? int.class
                : defaultValue.isBoolean() ? boolean.class : String.class;
        return Codec.JSON.valueToTree(Codec.JSON.treeToValue(value, type));
    }

    public ObjectNode document(ObjectNode options) {
        var result = options.deepCopy();
        for (String field : omitDefaults) {
            if (defaults.get(field).equals(result.get(field))) result.remove(field);
        }
        for (String field : omitNulls) {
            if (result.path(field).isNull()) result.remove(field);
        }
        return result;
    }
}

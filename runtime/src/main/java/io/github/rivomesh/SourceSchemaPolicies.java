package io.github.rivomesh;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Top-level V1 policy fields can be decoded before an executable product is available. */
final class SourceSchemaPolicies {
    record Policy(String property, String source, Set<String> values, boolean requiresHistorical,
                  String unsupportedCode) {}

    private static final Map<String, Policy> INSTALLED = load();

    private SourceSchemaPolicies() {}

    static Policy find(String name) { return INSTALLED.get(name); }

    static String normalize(String name, String value) {
        if (!find(name).values().contains(value))
            throw new IllegalArgumentException("SOURCE_SCHEMA_POLICY_INVALID");
        return value;
    }

    private static Map<String, Policy> load() {
        try (var resource = SourceSchemaPolicies.class.getResourceAsStream("/META-INF/rivomesh/source-schema-policies-v1.json")) {
            if (resource == null) return Map.of();
            return Arrays.stream(Model.JSON.readValue(resource, Policy[].class))
                    .collect(Collectors.toUnmodifiableMap(Policy::property, Function.identity()));
        } catch (IOException invalid) {
            throw new IllegalStateException("SOURCE_SCHEMA_POLICIES_INVALID", invalid);
        }
    }
}

package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Stable V1 operation names declared by the products that shipped them. */
public final class LegacyJdbcOperations {
    private record Catalog(Map<String,String> names, Map<String,String> properties,
                           Set<String> publicErrorPrefixes, Set<String> statusFields,
                           Map<String, EventDetail> diagnosticEvents, Map<String, String> targetAdditionGuidance) {}

    public enum EventDetail { NONE, SCHEMA_FAILURE }

    private static final Catalog CATALOG = load();
    private static final Set<Pattern> PUBLIC_ERRORS = CATALOG.publicErrorPrefixes().stream()
            .map(prefix -> Pattern.compile(Pattern.quote(prefix) + "_[A-Z0-9_]+"))
            .collect(java.util.stream.Collectors.toUnmodifiableSet());

    private LegacyJdbcOperations() {}

    private static Catalog load() {
        try (var input = LegacyJdbcOperations.class.getResourceAsStream("/META-INF/rivomesh/jdbc-operations-v1.json")) {
            if (input == null) return new Catalog(Map.of(), Map.of(), Set.of(), Set.of(), Map.of(), Map.of());
            var catalog = Codec.JSON.readValue(input, Catalog.class);
            return new Catalog(Map.copyOf(catalog.names()), Map.copyOf(catalog.properties()),
                    Set.copyOf(catalog.publicErrorPrefixes()), Set.copyOf(catalog.statusFields()),
                    catalog.diagnosticEvents() == null ? Map.of() : Map.copyOf(catalog.diagnosticEvents()),
                    catalog.targetAdditionGuidance() == null ? Map.of() : Map.copyOf(catalog.targetAdditionGuidance()));
        } catch (IOException invalid) {
            throw new IllegalStateException("JDBC_OPERATIONS_V1_CATALOG_INVALID", invalid);
        }
    }

    public static String name(String capability, String fallback) {
        return CATALOG.names().getOrDefault(capability, fallback);
    }

    public static String rekeyCode(String reason) {
        return name("managedRekeyErrorPrefix", "MANAGED_REKEY") + "_" + reason;
    }

    public static String property(String logicalName) {
        return CATALOG.properties().getOrDefault(logicalName, logicalName);
    }

    public static final class PropertyNames extends com.fasterxml.jackson.databind.PropertyNamingStrategies.NamingBase {
        @Override public String translate(String name) { return property(name); }
    }

    public static Set<String> statusFields() { return CATALOG.statusFields(); }

    public static EventDetail diagnosticEvent(String event) { return CATALOG.diagnosticEvents().get(event); }

    public static String targetAdditionGuidance(String code) {
        return CATALOG.targetAdditionGuidance().get(code);
    }

    public static boolean publicError(String code) {
        return code != null && PUBLIC_ERRORS.stream().anyMatch(pattern -> pattern.matcher(code).matches());
    }
}

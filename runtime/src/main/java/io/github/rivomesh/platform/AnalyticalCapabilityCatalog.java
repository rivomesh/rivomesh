package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Preserves existing capability rows for tasks that can outlive a product installation. */
final class AnalyticalCapabilityCatalog {
    private static final Map<String,List<Map<String,String>>> ROWS = load();

    private AnalyticalCapabilityCatalog() {}

    static List<String> products() {
        return ROWS.keySet().stream().sorted().toList();
    }

    static List<Map<String,String>> rows(String product) {
        return ROWS.getOrDefault(product, List.of());
    }

    private static Map<String,List<Map<String,String>>> load() {
        try (var input = AnalyticalCapabilityCatalog.class.getResourceAsStream("/META-INF/rivomesh/analytical-capabilities-v1.json")) {
            List<Map<String,String>> rows = Model.JSON.readValue(input, new TypeReference<>() {});
            return rows.stream().map(Map::copyOf).collect(Collectors.groupingBy(row -> row.get("id")));
        } catch (IOException failure) {
            throw new IllegalStateException("ANALYTICAL_CAPABILITIES_INVALID", failure);
        }
    }
}

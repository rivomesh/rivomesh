package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Data for reading persisted V1 configurations even when their provider is absent. */
public final class NativeSnapshotV1 {
    public record Product(String product, String name, String category, String logoFile, String website,
                          String jdbcWorkspaceDriver, IntegerOption option, boolean sourceOnly) {}
    private record Catalog(String defaultPeerProduct, String sourceAdmissionSuffix, List<Product> products) {}

    public record IntegerOption(String group, String field, String key, String wrongProductCode) {
        public int read(JsonNode node) {
            if (!node.isObject() || node.size() > (node.has(field) ? 1 : 0))
                throw new IllegalArgumentException("NATIVE_SNAPSHOT_OPTION_INVALID");
            if (node.path(field).isMissingNode() || node.path(field).isNull()) return 0;
            try {
                return Model.JSON.treeToValue(node.path(field), int.class);
            } catch (IOException invalid) {
                throw new IllegalArgumentException("NATIVE_SNAPSHOT_OPTION_INVALID", invalid);
            }
        }

        public JsonNode write(int value) { return Model.JSON.createObjectNode().put(field, value); }
    }

    private static final Catalog CATALOG = load();
    private static final Map<String, Product> PRODUCTS = products(CATALOG.products());
    private static final Map<String, IntegerOption> OPTIONS = options(PRODUCTS);

    private NativeSnapshotV1() {}

    public static Product product(String id) { return PRODUCTS.get(id); }

    public static IntegerOption option(String group) { return OPTIONS.get(group); }

    public static List<String> products() { return List.copyOf(PRODUCTS.keySet()); }

    static String defaultPeerProduct() { return CATALOG.defaultPeerProduct(); }

    static String sourceAdmissionSuffix() { return CATALOG.sourceAdmissionSuffix(); }

    private static Catalog load() {
        try (var resource = NativeSnapshotV1.class.getResourceAsStream("/META-INF/rivomesh/native-snapshot-v1.json")) {
            if (resource == null) throw new IllegalStateException("NATIVE_SNAPSHOT_V1_CATALOG_MISSING");
            var catalog = Model.JSON.readValue(resource, Catalog.class);
            if (!MessageConnectors.productId(catalog.defaultPeerProduct()) || catalog.sourceAdmissionSuffix() == null
                    || !catalog.sourceAdmissionSuffix().matches("_[A-Z][A-Z0-9_]{1,63}") || catalog.products() == null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_V1_CATALOG_INVALID");
            return catalog;
        } catch (IOException invalid) {
            throw new IllegalStateException("NATIVE_SNAPSHOT_V1_CATALOG_INVALID", invalid);
        }
    }

    private static Map<String, Product> products(List<Product> entries) {
        var products = new LinkedHashMap<String, Product>();
        for (var product : entries) {
            if (products.putIfAbsent(product.product(), product) != null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_V1_CATALOG_INVALID");
        }
        return Collections.unmodifiableMap(products);
    }

    private static Map<String, IntegerOption> options(Map<String, Product> products) {
        var result = new LinkedHashMap<String, IntegerOption>();
        for (var product : products.values()) {
            var option = product.option();
            if (option != null && result.putIfAbsent(option.group(), option) != null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_V1_CATALOG_INVALID");
        }
        return Map.copyOf(result);
    }
}

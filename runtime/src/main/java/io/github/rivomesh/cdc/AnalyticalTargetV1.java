package io.github.rivomesh.cdc;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Historical V1 names and wire keys used to read independent analytical providers. */
public final class AnalyticalTargetV1 {
    public record Profile(String product, String group, String baselineField, String baselineIdentity,
                          String wrongProductCode, String wrongBaselineCode, boolean defaultsWhenAbsent,
                          String indexPlansKey, String probeLabel, String baselineEnvironment,
                          String configurationError, String receiptErrorPrefix) {
        public String invalidConfigurationCode() {
            return configurationError == null ? product + "_CONFIG_INVALID" : configurationError;
        }
    }

    private record Catalog(Map<String, Profile> products, Map<String, Profile> groups, List<Profile> profiles) {}

    private static final Catalog CATALOG = load();

    private AnalyticalTargetV1() {}

    public static Profile product(String id) { return id == null ? null : CATALOG.products().get(id); }
    public static Profile group(String group) { return CATALOG.groups().get(group); }
    public static List<Profile> profiles() { return CATALOG.profiles(); }

    private static Catalog load() {
        try (var resource = AnalyticalTargetV1.class.getResourceAsStream("/META-INF/rivomesh/analytical-target-v1.json")) {
            if (resource == null) throw new IllegalStateException("ANALYTICAL_V1_CATALOG_MISSING");
            var profiles = List.of(Codec.JSON.readValue(resource, Profile[].class));
            var products = new HashMap<String, Profile>();
            var groups = new HashMap<String, Profile>();
            for (var profile : profiles) {
                if (!MessageConnectors.productId(profile.product())
                        || !profile.group().matches("[a-z][A-Za-z0-9]*")
                        || products.putIfAbsent(profile.product(), profile) != null
                        || groups.putIfAbsent(profile.group(), profile) != null)
                    throw new IllegalStateException("ANALYTICAL_V1_CATALOG_INVALID");
            }
            return new Catalog(Map.copyOf(products), Map.copyOf(groups), profiles);
        } catch (IOException invalid) {
            throw new IllegalStateException("ANALYTICAL_V1_CATALOG_INVALID", invalid);
        }
    }
}

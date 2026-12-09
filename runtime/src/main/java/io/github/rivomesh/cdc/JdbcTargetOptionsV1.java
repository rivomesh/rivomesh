package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.Map;

/** Legacy target options that acknowledge lossy mappings without changing the task identity. */
public final class JdbcTargetOptionsV1 {
    public record Profile(String product, String storageProfile, String wrongProductCode) {}
    public record Options(boolean acknowledgeTextConversions) {}

    private static final Map<String, Profile> GROUPS = load();
    private static final Map<String, String> PRODUCTS = GROUPS.entrySet().stream()
            .collect(java.util.stream.Collectors.toUnmodifiableMap(entry -> entry.getValue().product(), Map.Entry::getKey));

    private JdbcTargetOptionsV1() {}

    public static Profile profile(String group) { return GROUPS.get(group); }

    public static String group(String product) { return product == null ? null : PRODUCTS.get(product); }

    public static Options read(JsonNode value) {
        try {
            return Codec.JSON.readerFor(Options.class).with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .readValue(value);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("TARGET_OPTION_INVALID", invalid);
        }
    }

    public static JsonNode write(Options value) { return Codec.JSON.valueToTree(value); }

    private static Map<String, Profile> load() {
        try (var resource = JdbcTargetOptionsV1.class.getResourceAsStream("/META-INF/rivomesh/jdbc-target-options-v1.json")) {
            if (resource == null) return Map.of();
            var profiles = Codec.JSON.readValue(resource, new TypeReference<Map<String, Profile>>() {});
            for (var entry : profiles.entrySet()) {
                var profile = entry.getValue();
                if (!MessageConnectors.validOptionKey(entry.getKey()) || !JdbcVendorProfiles.legacy(profile.product())
                        || !MessageConnectors.productId(profile.storageProfile())
                        || !MessageConnectors.productId(profile.wrongProductCode()))
                    throw new IllegalStateException("JDBC_TARGET_OPTIONS_PROFILE_INVALID");
            }
            return Map.copyOf(profiles);
        } catch (IOException invalid) {
            throw new IllegalStateException("JDBC_TARGET_OPTIONS_PROFILE_INVALID", invalid);
        }
    }
}

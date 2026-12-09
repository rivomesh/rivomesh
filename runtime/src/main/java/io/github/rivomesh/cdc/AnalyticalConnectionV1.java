package io.github.rivomesh.cdc;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Saved V1 analytical connections retain their endpoint and engine family when a product is absent. */
public final class AnalyticalConnectionV1 {
    public enum Transport {
        SESSION, JDBC, PG_MPP
    }

    public record Profile(String product, Transport transport, String endpointPrefix, String driver,
                          String sqlStatus, String logoPath, String operatorManual, Set<String> hiddenCatalogs, Integer defaultPort) {
        public Profile {
            hiddenCatalogs = hiddenCatalogs == null ? Set.of() : Set.copyOf(hiddenCatalogs);
        }
    }

    private static final Map<String, Profile> PROFILES = load();

    private AnalyticalConnectionV1() {}

    public static Profile find(String product) { return product == null ? null : PROFILES.get(product); }
    public static boolean known(String product) { return find(product) != null; }
    public static Collection<Profile> profiles() { return PROFILES.values(); }

    public static Integer defaultPort(String endpoint) {
        return PROFILES.values().stream()
                .filter(profile -> profile.defaultPort() != null && endpoint.startsWith(profile.endpointPrefix()))
                .max(java.util.Comparator.comparingInt(profile -> profile.endpointPrefix().length()))
                .map(Profile::defaultPort).orElse(null);
    }

    public static boolean legacyAssetPath(String path) {
        return PROFILES.values().stream().anyMatch(profile -> path.equals(profile.logoPath())
                || profile.operatorManual() != null && (path.equals("/operations/en/" + profile.operatorManual() + ".md")
                        || path.equals("/operations/zh-CN/" + profile.operatorManual() + ".md")));
    }

    public static boolean uses(String product, Transport transport) {
        var profile = find(product);
        return profile != null && profile.transport() == transport;
    }

    private static Map<String, Profile> load() {
        try (var input = AnalyticalConnectionV1.class.getResourceAsStream("/META-INF/rivomesh/analytical-connections-v1.json")) {
            return Arrays.stream(Codec.JSON.readValue(input, Profile[].class))
                    .peek(AnalyticalConnectionV1::validateAssets)
                    .collect(Collectors.toUnmodifiableMap(Profile::product, Function.identity()));
        } catch (IOException failure) {
            throw new IllegalStateException("ANALYTICAL_CONNECTIONS_INVALID", failure);
        }
    }
    private static void validateAssets(Profile profile) {
        if (profile.defaultPort() != null && (profile.defaultPort() < 1 || profile.defaultPort() > 65535)
                || profile.logoPath() != null && !profile.logoPath().matches("/brand/connections/[a-z0-9-]{1,64}[.](?:png|svg)")
                || profile.operatorManual() != null && !profile.operatorManual().matches("[a-z0-9-]{1,64}"))
            throw new IllegalStateException("ANALYTICAL_CONNECTIONS_INVALID");
    }

}

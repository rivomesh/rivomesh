package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcEndpointProfile;
import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

public final class JdbcEndpointProfiles {
    private static final Map<String, JdbcEndpointProfile> PROFILES = load();

    private JdbcEndpointProfiles() {}

    private static Map<String, JdbcEndpointProfile> load() {
        var profiles = new HashMap<String, JdbcEndpointProfile>();
        for (var profile : ServiceLoader.load(JdbcEndpointProfile.class)) {
            ConnectorProtocol.SPI.requireSupported(profile.spiVersion());
            String product = profile.product();
            if (!MessageConnectors.productId(product))
                throw new IllegalStateException("JDBC_ENDPOINT_PRODUCT_INVALID");
            if (profiles.putIfAbsent(product, profile) != null)
                throw new IllegalStateException("JDBC_ENDPOINT_PROFILE_DUPLICATED " + product);
        }
        return Map.copyOf(profiles);
    }

    public static JdbcEndpointProfile find(String product) {
        return product == null ? null : PROFILES.get(product);
    }

    public static JdbcEndpointProfile require(String product) {
        var profile = find(product);
        if (profile == null) throw new IllegalStateException("JDBC_ENDPOINT_PROFILE_NOT_INSTALLED");
        return profile;
    }

    public static boolean blocksSnapshotStart(String code) {
        return code != null && PROFILES.values().stream().anyMatch(profile -> profile.blocksSnapshotStart(code));
    }

    public static JdbcEndpointProfile target(TargetProduct engine, String product) {
        return engine != null && engine.requiresEndpointProfile() ? require(product) : find(product);
    }
}

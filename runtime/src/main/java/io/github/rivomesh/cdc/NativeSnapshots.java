package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;

/** Resolves native snapshot implementations while retaining recognition of persisted product IDs. */
public final class NativeSnapshots {
    private static final Set<String> LEGACY = Set.of("OPENSEARCH", "QDRANT", "APACHE_AGE");
    private static final Map<String, NativeSnapshotProvider> PROVIDERS = discover(ServiceLoader.load(NativeSnapshotProvider.class));

    private NativeSnapshots() {}

    public static boolean legacy(String product) { return product != null && LEGACY.contains(product); }

    public static boolean supports(String product) { return legacy(product) || find(product) != null; }

    public static NativeSnapshotProvider find(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static Collection<NativeSnapshotProvider> entries() { return PROVIDERS.values(); }

    public static NativeSnapshotProvider require(String product) {
        var provider = find(product);
        if (provider == null) throw new IllegalArgumentException("NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    public static NativeSnapshotProvider.Login login(String endpoint, String username, String credential) {
        return new NativeSnapshotProvider.Login(endpoint, username, credential, JdbcConnections::open);
    }

    static Map<String, NativeSnapshotProvider> discover(Iterable<NativeSnapshotProvider> providers) {
        var result = new TreeMap<String, NativeSnapshotProvider>();
        for (var provider : providers) {
            var profile = provider.profile();
            String product = profile.product();
            if (!MessageConnectors.productId(product)
                    || profile.id() == null || !profile.id().matches("[A-Za-z][A-Za-z0-9_-]{0,63}")
                    || profile.errorPrefix() == null || !profile.errorPrefix().matches("[A-Z][A-Z0-9_]{0,31}")
                    || profile.objectKind() == null || !profile.objectKind().matches("[A-Z][A-Z0-9 _-]{0,63}")
                    || profile.workspace() == null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_DESCRIPTOR_INVALID");
            if ((!legacy(product) && reserved(product)) || MessageConnectors.find(product) != null
                    || MessageSources.contains(product) || JdbcTargets.find(product) != null
                    || AnalyticalTargets.find(product) != null || SnapshotFiles.find(product) != null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_PRODUCT_RESERVED " + product);
            if (result.putIfAbsent(product, provider) != null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_DUPLICATE_PRODUCT " + product);
        }
        return Collections.unmodifiableMap(result);
    }

    private static boolean reserved(String product) {
        if ("RABBITMQ_QUEUE".equals(product)) return true;
        try {
            TargetProduct.fromName(product);
            return true;
        } catch (IllegalArgumentException unknown) {
            return false;
        }
    }
}

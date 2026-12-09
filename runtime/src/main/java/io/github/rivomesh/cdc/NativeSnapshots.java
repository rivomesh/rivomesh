package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Resolves native snapshot implementations while retaining recognition of persisted product IDs. */
public final class NativeSnapshots {
    private static final Map<String, NativeSnapshotProvider> PROVIDERS = discover(ServiceLoader.load(NativeSnapshotProvider.class));

    private static final class Logos {
        private static final Map<String, MessageConnectors.Logo> BY_PRODUCT = load();

        private static Map<String, MessageConnectors.Logo> load() {
            var logos = new TreeMap<String, MessageConnectors.Logo>();
            for (var provider : entries()) {
                if (!ConnectorProtocol.SPI.supports(provider.spiVersion())) continue;
                var brand = provider.consoleBrand();
                if (brand == null) continue;
                var logo = MessageConnectors.loadLogo(provider, brand.logoResource());
                if (logo != null) logos.put(provider.profile().product(), logo);
            }
            return Collections.unmodifiableMap(logos);
        }
    }

    private NativeSnapshots() {}

    public static String logoUrl(String product) {
        return MessageConnectors.logoUrl(product, Logos.BY_PRODUCT.get(product));
    }

    public static MessageConnectors.Logo logoAt(String product, String path) {
        return path.equals(logoUrl(product)) ? Logos.BY_PRODUCT.get(product) : null;
    }

    public static MessageConnectors.Logo legacyLogoAt(String path) {
        for (var product : legacyProducts()) {
            var file = NativeSnapshotV1.product(product).logoFile();
            if (file != null && path.equals("/brand/connections/" + file)) return Logos.BY_PRODUCT.get(product);
        }
        return null;
    }

    public static List<String> legacyProducts() { return NativeSnapshotV1.products(); }

    public static boolean legacy(String product) { return NativeSnapshotV1.product(product) != null; }

    public static boolean supports(String product) { return legacy(product) || find(product) != null; }

    public static NativeSnapshotProvider find(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static Collection<NativeSnapshotProvider> entries() { return PROVIDERS.values(); }

    public static String peerProduct(String product, Role role) {
        if (role != Role.SOURCE && role != Role.SINK) return null;
        var provider = find(product);
        var legacy = NativeSnapshotV1.product(product);
        if (role == Role.SINK && (provider != null ? !provider.supportsSink() : legacy != null && legacy.sourceOnly()))
            return null;
        return provider != null || legacy != null ? peerProduct(provider, role) : null;
    }

    static String peerProduct(NativeSnapshotProvider provider, Role role) {
        String peer = provider == null || !ConnectorProtocol.SPI.supports(provider.spiVersion())
                ? null : provider.peerProduct(role);
        if (peer == null) return NativeSnapshotV1.defaultPeerProduct();
        if (!MessageConnectors.productId(peer)) throw new IllegalStateException("NATIVE_SNAPSHOT_DESCRIPTOR_INVALID");
        return peer;
    }

    public static String sourceAdmissionSuffix(String peer) {
        return NativeSnapshotV1.defaultPeerProduct().equals(peer)
                ? NativeSnapshotV1.sourceAdmissionSuffix() : "_SOURCE_SNAPSHOT_PEER_FULL_REQUIRED";
    }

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
            if (reserved(product) || MessageConnectors.find(product) != null
                    || MessageSources.contains(product) || JdbcTargets.find(product) != null
                    || AnalyticalTargets.find(product) != null || SnapshotFiles.find(product) != null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_PRODUCT_RESERVED " + product);
            if (result.putIfAbsent(product, provider) != null)
                throw new IllegalStateException("NATIVE_SNAPSHOT_DUPLICATE_PRODUCT " + product);
        }
        return Collections.unmodifiableMap(result);
    }

    private static boolean reserved(String product) {
        if (BrokerMessageBindings.known(product)) return true;
        try {
            TargetProduct.fromName(product);
            return true;
        } catch (IllegalArgumentException unknown) {
            return false;
        }
    }
}

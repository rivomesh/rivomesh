package io.github.rivomesh.cdc;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.api.SnapshotFileProvider.Role;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Startup-discovered mounted file snapshot profiles. */
public final class SnapshotFiles {
    private record LegacyProduct(String product, String explorerCapability, String endpointPrefix, String logoPath, String projectionType) {}

    private record LegacyDescriptor(List<String> sourcePeers, List<String> sinkPeers, List<LegacyProduct> products) {}

    private record LegacyCatalog(Map<Role, List<String>> peers, Map<String, LegacyProduct> products) {}

    private static final LegacyCatalog LEGACY = loadLegacy();
    private static final Map<String, Entry> PROVIDERS = discover(ServiceLoader.load(SnapshotFileProvider.class));

    public record Entry(SnapshotFileProvider provider, SnapshotFileProvider.Profile profile,
                        MessageConnectors.Logo logo, String problem, Map<Role, List<String>> peerOverrides) {
        public String logoUrl() { return MessageConnectors.logoUrl(profile.product(), logo); }

        public List<String> peers(Role role) { return peerOverrides.getOrDefault(role, LEGACY.peers().get(role)); }

        public boolean declaresPeers(Role role) { return peerOverrides.containsKey(role); }
    }

    private SnapshotFiles() {}

    public static Collection<Entry> entries() { return PROVIDERS.values(); }

    public static Entry find(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static boolean legacy(String product) { return product != null && LEGACY.products().containsKey(product); }

    public static List<String> legacyProducts() { return List.copyOf(LEGACY.products().keySet()); }

    public static String explorerCapability(String product) {
        return legacy(product) ? LEGACY.products().get(product).explorerCapability() : "LOCAL_MOUNTED_FILES";
    }

    static String projectionType(String product) {
        return legacy(product) ? LEGACY.products().get(product).projectionType() : "FILE_VALUE";
    }

    public static boolean legacyEndpoint(String product, String endpoint) {
        return legacy(product)
                && endpoint.matches(Pattern.quote(LEGACY.products().get(product).endpointPrefix()) + "[^\\s]+");
    }

    public static boolean legacyLogoPath(String path) {
        return LEGACY.products().values().stream().anyMatch(product -> product.logoPath().equals(path));
    }

    private static LegacyCatalog loadLegacy() {
        try (var resource = SnapshotFiles.class.getResourceAsStream("/META-INF/rivomesh/snapshot-file-v1.json")) {
            if (resource == null) throw new IllegalStateException("SNAPSHOT_FILE_V1_CATALOG_MISSING");
            var products = new TreeMap<String, LegacyProduct>();
            var catalog = Model.JSON.readValue(resource, LegacyDescriptor.class);
            for (var product : catalog.products()) {
                if (!MessageConnectors.productId(product.product())
                        || !matches(product.logoPath(), "/brand/connections/[a-z0-9-]{1,64}[.]png")
                        || products.putIfAbsent(product.product(), product) != null)
                    throw new IllegalStateException("SNAPSHOT_FILE_V1_CATALOG_INVALID");
            }
            var peers = Map.of(
                    Role.SOURCE, peerList(catalog.sourcePeers(), "SNAPSHOT_FILE_V1_CATALOG_INVALID"),
                    Role.SINK, peerList(catalog.sinkPeers(), "SNAPSHOT_FILE_V1_CATALOG_INVALID"));
            return new LegacyCatalog(peers, Collections.unmodifiableMap(products));
        } catch (IOException invalid) {
            throw new IllegalStateException("SNAPSHOT_FILE_V1_CATALOG_INVALID", invalid);
        }
    }

    public static boolean supports(String product) { return legacy(product) || find(product) != null; }

    public static Entry require(String product) {
        var entry = find(product);
        if (entry == null) throw new IllegalArgumentException("SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED");
        if (entry.problem() != null) throw new IllegalArgumentException(entry.problem());
        return entry;
    }

    public static Map<String, Object> describe(Entry entry) {
        var profile = entry.profile();
        return Map.of("name", profile.name(), "profile", profile.id(), "namespace", profile.namespace(),
                "endpointExample", profile.endpointExample(), "logo", Objects.toString(entry.logoUrl(), ""),
                "external", !legacy(profile.product()), "available", entry.problem() == null,
                "sourcePeers", entry.peers(Role.SOURCE), "sinkPeers", entry.peers(Role.SINK));
    }

    static Map<String, Entry> discover(Iterable<SnapshotFileProvider> providers) {
        var entries = new TreeMap<String, Entry>();
        for (var provider : providers) {
            var profile = provider.profile();
            if (!MessageConnectors.productId(profile.product())
                    || !matches(profile.id(), "[A-Z][A-Z0-9_]{0,63}")
                    || !matches(profile.namespace(), "[a-z][a-z0-9_]{0,30}")
                    || !matches(profile.environment(), "RIVOMESH_[A-Z][A-Z0-9_]{0,23}_ROOT")
                    || !label(profile.name()) || !label(profile.endpointExample()))
                throw new IllegalStateException("SNAPSHOT_FILE_DESCRIPTOR_INVALID");
            String id = profile.product();
            if (!legacy(id) && (TargetProduct.legacyJdbcAlias(id) || Arrays.stream(TargetProduct.values()).anyMatch(product -> product.name().equals(TargetProduct.canonicalName(id)) || product.wireId().equals(id)))
                    || BrokerMessageBindings.known(id) || MessageConnectors.find(id) != null || MessageSources.contains(id)
                    || JdbcTargets.find(id) != null || AnalyticalTargets.find(id) != null)
                throw new IllegalStateException("SNAPSHOT_FILE_PRODUCT_RESERVED " + id);
            String problem = ConnectorProtocol.SPI.supports(provider.spiVersion())
                    ? null : "CONNECTOR_SPI_VERSION_UNSUPPORTED";
            var peers = new EnumMap<Role, List<String>>(Role.class);
            if (!legacy(id) && problem == null) {
                for (var role : Role.values()) {
                    var declared = provider.snapshotPeers(role);
                    if (declared != null) peers.put(role, peerList(declared, "SNAPSHOT_FILE_DESCRIPTOR_INVALID"));
                }
            }
            var entry = new Entry(provider, profile, MessageConnectors.loadLogo(provider, profile.logoResource()),
                    problem, Map.copyOf(peers));
            if (entries.putIfAbsent(profile.product(), entry) != null)
                throw new IllegalStateException("SNAPSHOT_FILE_DUPLICATE_PRODUCT " + profile.product());
        }
        return Collections.unmodifiableMap(entries);
    }

    private static List<String> peerList(Collection<String> products, String invalidCode) {
        if (products == null || products.stream().anyMatch(product -> !MessageConnectors.productId(product)))
            throw new IllegalStateException(invalidCode);
        return products.stream().distinct().sorted().toList();
    }

    private static boolean matches(String value, String pattern) {
        return value != null && value.matches(pattern);
    }

    private static boolean label(String value) {
        return value != null && !value.isBlank() && value.length() <= 128
                && value.chars().noneMatch(Character::isISOControl);
    }
}

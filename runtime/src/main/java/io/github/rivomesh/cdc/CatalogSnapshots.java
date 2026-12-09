package io.github.rivomesh.cdc;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.CatalogSnapshotProvider;
import io.github.rivomesh.api.CatalogSnapshotProvider.ConnectionProfile;
import io.github.rivomesh.api.ConnectorProtocol;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Startup-discovered catalog snapshot roles, shared by execution and the console. */
public final class CatalogSnapshots {
    private CatalogSnapshots() {}

    private static final Map<String, CatalogSnapshotProvider> PROVIDERS = ServiceLoader.load(CatalogSnapshotProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(CatalogSnapshotProvider::product, provider -> provider));

    private record LegacyProduct(String product, String name, String category, String website, String logoPath,
                                 ConnectionProfile connection, boolean snapshotTarget,
                                 String operatorManual) {}

    private static final Map<String, LegacyProduct> LEGACY = loadLegacy();
    private static final Map<String, MessageConnectors.Logo> LOGOS = PROVIDERS.values().stream()
            .filter(provider -> provider.consoleBrand() != null)
            .map(provider -> Map.entry(provider.product(), java.util.Optional.ofNullable(
                    MessageConnectors.loadLogo(provider, provider.consoleBrand().logoResource()))))
            .filter(entry -> entry.getValue().isPresent())
            .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> entry.getValue().orElseThrow()));

    public static List<String> catalogProducts() {
        return Stream.concat(LEGACY.keySet().stream(), PROVIDERS.keySet().stream().filter(CatalogSnapshots::hasCatalogProfile))
                .distinct().sorted().toList();
    }

    public static boolean hasCatalogProfile(String product) { return connectionProfile(product) != null; }

    public static boolean external(String product) {
        return product != null && !LEGACY.containsKey(product) && hasCatalogProfile(product);
    }

    public static boolean hasCatalogTargetProfile(String product) {
        if (product == null) return false;
        var legacy = LEGACY.get(product);
        return legacy != null && legacy.snapshotTarget()
                || find(product) instanceof CatalogSnapshotProvider.Target && hasCatalogProfile(product);
    }

    public static CatalogSnapshotProvider find(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static ConnectionProfile connectionProfile(String product) {
        var provider = find(product);
        var profile = provider == null ? null : provider.connectionProfile();
        if (profile != null || product == null) return profile;
        var legacy = LEGACY.get(product);
        return legacy == null ? null : legacy.connection();
    }

    public static ConnectionProfile requireConnectionProfile(String product) {
        require(product);
        var profile = connectionProfile(product);
        if (profile == null) throw new IllegalStateException("CATALOG_SNAPSHOT_CONNECTION_PROFILE_UNAVAILABLE");
        return profile;
    }

    public static void validateEndpoint(String product, String endpoint) {
        var profile = requireConnectionProfile(product);
        if (!profile.matchesEndpoint(endpoint))
            throw new IllegalArgumentException("TARGET_URL_INVALID");
    }

    public static void validateSourceEndpoint(String product, String endpoint) {
        var provider = require(product);
        if (provider.connectionProfile() == null) requireConnectionProfile(product).validateSourceEndpoint(endpoint);
        else provider.validateSourceEndpoint(endpoint);
    }

    public static boolean jdbcWorkspaceProfile(String product) {
        var profile = connectionProfile(product);
        return profile != null && profile.jdbcDriver() != null;
    }

    public static boolean httpWorkspaceProfile(String product) {
        var profile = connectionProfile(product);
        return profile != null && profile.httpWorkspace();
    }

    public static boolean relationMetadata(String product) {
        var profile = connectionProfile(product);
        return profile != null && profile.relationMetadata();
    }

    public static CatalogSnapshotProvider.WorkspaceSyntax workspaceSyntax(String product) {
        var provider = find(product);
        return provider == null ? null : provider.workspaceSyntax();
    }

    public static Map<String, String> brand(String product) {
        var legacy = LEGACY.get(product);
        var provider = find(product);
        var installed = provider == null ? null : provider.consoleBrand();
        if (installed == null && legacy == null) return Map.of();
        var brand = new LinkedHashMap<String, String>();
        brand.put("name", installed == null ? legacy.name() : installed.name());
        brand.put("category", installed == null ? legacy.category() : installed.category());
        brand.put("website", installed == null ? legacy.website() : installed.website());
        var logo = MessageConnectors.logoUrl(product, LOGOS.get(product));
        if (logo != null) brand.put("logo", logo);
        if (legacy != null && legacy.operatorManual() != null) brand.put("operatorManual", legacy.operatorManual());
        return Map.copyOf(brand);
    }

    public static MessageConnectors.Logo logoAt(String product, String path) {
        var logo = LOGOS.get(product);
        return logo != null && path.equals(MessageConnectors.logoUrl(product, logo)) ? logo : null;
    }

    public static MessageConnectors.Logo legacyLogoAt(String path) {
        for (var product : LEGACY.values()) {
            if (path.equals(product.logoPath())) return LOGOS.get(product.product());
        }
        return null;
    }

    public static boolean legacyOperatorManualPath(String path) {
        return LEGACY.values().stream().map(LegacyProduct::operatorManual).filter(java.util.Objects::nonNull)
                .anyMatch(manual -> path.equals("/operations/en/" + manual + ".md")
                        || path.equals("/operations/zh-CN/" + manual + ".md"));
    }

    private static Map<String, LegacyProduct> loadLegacy() {
        try (var resource = CatalogSnapshots.class.getResourceAsStream("/META-INF/rivomesh/catalog-snapshot-v1.json")) {
            if (resource == null) throw new IllegalStateException("CATALOG_SNAPSHOT_V1_CATALOG_MISSING");
            var profiles = new LinkedHashMap<String, LegacyProduct>();
            for (var profile : Model.JSON.readValue(resource, LegacyProduct[].class)) {
                if (!MessageConnectors.productId(profile.product()) || profile.name() == null || profile.category() == null
                        || profile.website() == null || !profile.website().startsWith("https://")
                        || profile.logoPath() == null || !profile.logoPath().matches("/brand/connections/[a-z0-9-]{1,64}[.](?:png|svg)")
                        || profile.connection() == null || profile.connection().endpointPrefix() == null
                        || profile.connection().endpointPrefixes().stream().anyMatch(prefix ->
                                !prefix.startsWith("jdbc:") && !prefix.equals("http://") && !prefix.equals("https://"))
                        || profile.connection().jdbcDriver() == null && !profile.connection().httpWorkspace()
                        || profile.connection().browseProfile() == null
                        || profile.operatorManual() != null && !profile.operatorManual().matches("[a-z0-9-]{1,64}")
                        || profiles.putIfAbsent(profile.product(), profile) != null)
                    throw new IllegalStateException("CATALOG_SNAPSHOT_V1_CATALOG_INVALID");
            }
            return Map.copyOf(profiles);
        } catch (IOException failure) {
            throw new IllegalStateException("CATALOG_SNAPSHOT_V1_CATALOG_INVALID", failure);
        }
    }

    public static CatalogSnapshotProvider.Target target(String product) {
        if (!(require(product) instanceof CatalogSnapshotProvider.Target provider))
            throw new IllegalStateException("CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED");
        return provider;
    }

    public static CatalogSnapshotProvider require(String product) {
        var provider = find(product);
        if (provider == null) throw new IllegalStateException("CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }
}

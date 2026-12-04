package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SnapshotFileProvider;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Startup-discovered mounted file snapshot profiles. */
public final class SnapshotFiles {
    private static final Map<String, Entry> PROVIDERS = discover(ServiceLoader.load(SnapshotFileProvider.class));

    public record Entry(SnapshotFileProvider provider, SnapshotFileProvider.Profile profile,
                        MessageConnectors.Logo logo, String problem) {
        public String logoUrl() { return MessageConnectors.logoUrl(profile.product(), logo); }
    }

    private SnapshotFiles() {}

    public static Collection<Entry> entries() { return PROVIDERS.values(); }

    public static Entry find(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static boolean legacy(String product) { return "PARQUET".equals(product); }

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
                "external", !legacy(profile.product()), "available", entry.problem() == null);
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
            if (!legacy(id) && Arrays.stream(TargetProduct.values()).anyMatch(product -> product.name().equals(TargetProduct.canonicalName(id)))
                    || "RABBITMQ_QUEUE".equals(id) || MessageConnectors.find(id) != null || MessageSources.contains(id)
                    || JdbcTargets.find(id) != null || AnalyticalTargets.find(id) != null)
                throw new IllegalStateException("SNAPSHOT_FILE_PRODUCT_RESERVED " + id);
            String problem = ConnectorProtocol.SPI.supports(provider.spiVersion())
                    ? null : "CONNECTOR_SPI_VERSION_UNSUPPORTED";
            var entry = new Entry(provider, profile, MessageConnectors.loadLogo(provider, profile.logoResource()), problem);
            if (entries.putIfAbsent(profile.product(), entry) != null)
                throw new IllegalStateException("SNAPSHOT_FILE_DUPLICATE_PRODUCT " + profile.product());
        }
        return Collections.unmodifiableMap(entries);
    }

    private static boolean matches(String value, String pattern) {
        return value != null && value.matches(pattern);
    }

    private static boolean label(String value) {
        return value != null && !value.isBlank() && value.length() <= 128
                && value.chars().noneMatch(Character::isISOControl);
    }
}

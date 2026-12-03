package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcTargetProvider;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

public final class JdbcTargets {
    public record Entry(JdbcTargetProvider provider, JdbcTargetProvider.Profile profile,
                        MessageConnectors.Logo logo, String problem) {
        public String logoUrl() { return MessageConnectors.logoUrl(profile.product(), logo); }

        public TargetProduct engine() {
            return switch (profile.engine()) {
                case POSTGRESQL -> TargetProduct.POSTGRESQL;
            };
        }
    }

    public record Policy(Entry entry, Map<String, String> options) {
        public Policy { options = Map.copyOf(options); }

        public String type(TableSchema.Column column, String engineType) {
            return entry.provider().columnType(column, engineType, options);
        }
    }

    private static final Map<String, Entry> PROVIDERS = discover(ServiceLoader.load(JdbcTargetProvider.class));

    private JdbcTargets() {}

    public static Collection<Entry> entries() { return PROVIDERS.values(); }
    public static Entry find(String product) { return product == null ? null : PROVIDERS.get(product); }
    public static boolean external(String product) { return find(product) != null && !"POSTGRESQL".equals(product); }

    public static Entry require(String product) {
        var entry = find(product);
        if (entry == null) throw new IllegalArgumentException("JDBC_TARGET_PROVIDER_NOT_INSTALLED");
        if (entry.problem() != null) throw new IllegalArgumentException(entry.problem());
        return entry;
    }

    private static Map<String, Entry> discover(Iterable<JdbcTargetProvider> providers) {
        var entries = new TreeMap<String, Entry>();
        for (var provider : providers) {
            var profile = provider.profile();
            String product = profile.product();
            if (!MessageConnectors.productId(product) || "PROVIDED_MESSAGE".equals(product)
                    || MessageConnectors.find(product) != null)
                throw new IllegalStateException("JDBC_TARGET_PRODUCT_RESERVED " + product);
            if (!"POSTGRESQL".equals(product)) {
                for (var existing : TargetProduct.values()) {
                    if (existing.name().equals(product))
                        throw new IllegalStateException("JDBC_TARGET_PRODUCT_RESERVED " + product);
                }
            }
            var options = new HashSet<String>();
            for (var option : profile.options()) {
                if (!MessageConnectors.validOptionKey(option.key()) || !options.add(option.key()))
                    throw new IllegalStateException("JDBC_TARGET_DESCRIPTOR_INVALID");
            }
            String problem = ConnectorProtocol.SPI.supports(provider.spiVersion())
                    ? null : "CONNECTOR_SPI_VERSION_UNSUPPORTED";
            var entry = new Entry(provider, profile, MessageConnectors.loadLogo(provider, profile.logoResource()), problem);
            var previous = entries.putIfAbsent(product, entry);
            if (previous != null)
                throw new IllegalStateException("JDBC_TARGET_DUPLICATE_PRODUCT " + product + " "
                        + previous.provider().getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(entries);
    }

    public static Map<String, Object> describe(Entry entry) {
        return Map.of("name", entry.profile().name(), "profile", entry.profile().id(),
                "logo", java.util.Objects.toString(entry.logoUrl(), ""), "options", entry.profile().options(),
                "external", external(entry.profile().product()), "available", entry.problem() == null);
    }
}

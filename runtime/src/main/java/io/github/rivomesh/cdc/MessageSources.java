package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.MessageSourceProvider;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Source and destination roles may share a product, but each has its own capture or apply contract. */
public final class MessageSources {
    private record Entry(MessageSourceProvider provider, MessageSourceProvider.Profile profile, MessageConnectors.Logo logo) {}
    private static final Map<String, Entry> PROVIDERS = discover(ServiceLoader.load(MessageSourceProvider.class));

    private MessageSources() {}

    public static void initialize() {}

    static boolean contains(String product) { return PROVIDERS.containsKey(product); }

    private static Entry entry(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static MessageSourceProvider find(String product) {
        var entry = entry(product);
        return entry == null ? null : entry.provider();
    }

    public static boolean external(String product) {
        var entry = entry(product);
        return entry != null && entry.profile() != null && MessageConnectorV1.source(product) == null
                && !BrokerMessageBindings.source(product);
    }

    /** External capture roles that can be configured using the generic source contract. */
    public static List<String> entries() {
        return PROVIDERS.keySet().stream().filter(MessageSources::external).sorted().toList();
    }

    public static Map<String, Object> describe(String product) {
        if (!external(product)) return Map.of();
        var entry = entry(product);
        var profile = entry.profile();
        return Map.of("name", profile.name(), "profile", profile.id(), "namespace", profile.namespace(),
                "logo", Objects.toString(MessageConnectors.logoUrl(product, entry.logo()), ""),
                "options", profile.options(), "external", true,
                "available", ConnectorProtocol.SPI.supports(entry.provider().spiVersion()));
    }

    public static MessageConnectors.Logo logoAt(String product, String path) {
        var entry = entry(product);
        if (entry == null || entry.logo() == null || !MessageConnectors.logoUrl(product, entry.logo()).equals(path)) return null;
        return entry.logo();
    }

    public static MessageSourceProvider require(String product) {
        var provider = find(product);
        if (provider == null) throw new IllegalArgumentException("MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED");
        if (!ConnectorProtocol.SPI.supports(provider.spiVersion()))
            throw new IllegalArgumentException("CONNECTOR_SPI_VERSION_UNSUPPORTED");
        return provider;
    }

    static MessageSourceProvider.Profile requireProfile(String product) {
        require(product);
        var entry = entry(product);
        if (!external(product))
            throw new IllegalArgumentException("MESSAGE_SOURCE_PROFILE_UNSUPPORTED");
        return entry.profile();
    }

    private static Map<String, Entry> discover(Iterable<MessageSourceProvider> providers) {
        var entries = new TreeMap<String, Entry>();
        for (var provider : providers) {
            String product = provider.product();
            var profile = provider.profile();
            if (!MessageConnectors.productId(product))
                throw new IllegalStateException("MESSAGE_SOURCE_DESCRIPTOR_INVALID");
            if (profile != null && MessageConnectorV1.source(product) == null && !BrokerMessageBindings.source(product)) {
                if (TargetProduct.legacyJdbcAlias(product) || java.util.Arrays.stream(TargetProduct.values())
                        .anyMatch(known -> product.equals(known.name()) || product.equals(known.wireId())))
                    throw new IllegalStateException("MESSAGE_SOURCE_PRODUCT_RESERVED " + product);
                validateProfile(profile);
            }
            var logo = profile == null ? null : MessageConnectors.loadLogo(provider, profile.logoResource());
            var prior = entries.putIfAbsent(product, new Entry(provider, profile, logo));
            if (prior != null)
                throw new IllegalStateException("MESSAGE_SOURCE_DUPLICATE_PRODUCT " + product + " "
                        + prior.provider().getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(entries);
    }

    private static void validateProfile(MessageSourceProvider.Profile profile) {
        if (profile.name() == null || profile.name().isBlank() || profile.name().length() > 128
                || profile.id() == null || !profile.id().matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
                || profile.namespace() == null || !profile.namespace().matches("[A-Za-z][A-Za-z0-9_]{0,62}"))
            throw new IllegalStateException("MESSAGE_SOURCE_DESCRIPTOR_INVALID");
        var keys = new HashSet<String>();
        for (var option : profile.options()) {
            if (!MessageConnectors.validOptionKey(option.key()) || !keys.add(option.key()))
                throw new IllegalStateException("MESSAGE_SOURCE_DESCRIPTOR_INVALID");
        }
    }
}

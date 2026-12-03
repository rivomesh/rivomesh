package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.MessageSourceProvider;

import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Source and destination roles may share a product, but each has its own capture or apply contract. */
public final class MessageSources {
    private static final Map<String, MessageSourceProvider> PROVIDERS = discover(ServiceLoader.load(MessageSourceProvider.class));

    private MessageSources() {}

    public static void initialize() {}

    static boolean contains(String product) { return PROVIDERS.containsKey(product); }

    public static MessageSourceProvider require(String product) {
        var provider = PROVIDERS.get(product);
        if (provider == null) throw new IllegalArgumentException("MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED");
        if (!ConnectorProtocol.SPI.supports(provider.spiVersion()))
            throw new IllegalArgumentException("CONNECTOR_SPI_VERSION_UNSUPPORTED");
        return provider;
    }

    private static Map<String, MessageSourceProvider> discover(Iterable<MessageSourceProvider> providers) {
        var entries = new TreeMap<String, MessageSourceProvider>();
        for (var provider : providers) {
            String product = provider.product();
            if (!MessageConnectors.productId(product))
                throw new IllegalStateException("MESSAGE_SOURCE_DESCRIPTOR_INVALID");
            var prior = entries.putIfAbsent(product, provider);
            if (prior != null)
                throw new IllegalStateException("MESSAGE_SOURCE_DUPLICATE_PRODUCT " + product + " "
                        + prior.getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(entries);
    }
}

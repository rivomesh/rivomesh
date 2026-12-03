package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JournalStoreProvider;

import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Journal profiles are independent of the same database's target and source roles. */
public final class JournalStores {
    private JournalStores() {}

    private static final class Installed {
        private static final Map<String, JournalStoreProvider> providers = load();
    }

    private static Map<String, JournalStoreProvider> load() {
        var providers = new TreeMap<String, JournalStoreProvider>();
        for (var provider : ServiceLoader.load(JournalStoreProvider.class)) {
            var profile = provider.profile();
            ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
            var previous = providers.putIfAbsent(profile.product(), provider);
            if (previous != null)
                throw new IllegalStateException("DUPLICATE_JOURNAL_STORE_PROVIDER " + profile.product() + " "
                        + previous.getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(providers);
    }

    public static Map<String, JournalStoreProvider> entries() { return Installed.providers; }

    public static JournalStoreProvider require(String product) {
        var provider = entries().get(product);
        if (provider == null) throw new IllegalArgumentException("JOURNAL_STORE_PROVIDER_NOT_INSTALLED");
        return provider;
    }
}

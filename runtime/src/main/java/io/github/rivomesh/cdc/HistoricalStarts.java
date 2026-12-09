package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.HistoricalStartProvider;

import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Historical source profiles are selected independently of ordinary capture. */
public final class HistoricalStarts {
    private static final Map<String, HistoricalStartProvider> PROVIDERS =
            discover(ServiceLoader.load(HistoricalStartProvider.class));
    private static final Map<String, HistoricalStartProvider.FlatOption> FLAT_OPTIONS = discoverFlatOptions();

    private HistoricalStarts() {}

    public static void initialize() {}

    private static Map<String, HistoricalStartProvider.FlatOption> discoverFlatOptions() {
        var entries = new TreeMap<String, HistoricalStartProvider.FlatOption>();
        var sourceTypes = new java.util.HashSet<String>();
        for (var option : ServiceLoader.load(HistoricalStartProvider.FlatOption.class)) {
            ConnectorProtocol.SPI.requireSupported(option.spiVersion());
            String key = option.property();
            if (!MessageConnectors.productId(option.sourceType()) || key == null
                    || !key.matches("[a-z][A-Za-z0-9]{1,63}"))
                throw new IllegalStateException("HISTORICAL_START_OPTION_INVALID");
            if (entries.putIfAbsent(key, option) != null || !sourceTypes.add(option.sourceType()))
                throw new IllegalStateException("HISTORICAL_START_DUPLICATE_OPTION " + key);
        }
        return Map.copyOf(entries);
    }

    public static HistoricalStartProvider.FlatOption flatOption(String property) {
        return FLAT_OPTIONS.get(property);
    }

    public static String observedVersion(String sourceType, String serverVersion,
                                         java.util.function.Predicate<String> configured) {
        for (var option : FLAT_OPTIONS.values())
            if (option.sourceType().equals(sourceType) && configured.test(option.property()))
                return option.expectedVersionFromObservation(serverVersion);
        return null;
    }

    public static HistoricalStartProvider require(String sourceType) {
        var provider = PROVIDERS.get(sourceType);
        if (provider == null) throw new IllegalArgumentException("HISTORICAL_START_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    private static Map<String, HistoricalStartProvider> discover(Iterable<HistoricalStartProvider> providers) {
        var entries = new TreeMap<String, HistoricalStartProvider>();
        for (var provider : providers) {
            String sourceType = provider.sourceType();
            if (!MessageConnectors.productId(sourceType))
                throw new IllegalStateException("HISTORICAL_START_DESCRIPTOR_INVALID");
            var previous = entries.putIfAbsent(sourceType, provider);
            if (previous != null)
                throw new IllegalStateException("HISTORICAL_START_DUPLICATE_SOURCE " + sourceType + " "
                        + previous.getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(entries);
    }
}

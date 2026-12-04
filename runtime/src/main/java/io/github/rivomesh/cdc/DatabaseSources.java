package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.DatabaseSourceProvider;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

public final class DatabaseSources {
    private static final Map<String, DatabaseSourceProvider<?>> PROVIDERS = load();

    private DatabaseSources() {}

    private static Map<String, DatabaseSourceProvider<?>> load() {
        var providers = new HashMap<String, DatabaseSourceProvider<?>>();
        for (DatabaseSourceProvider<?> provider : ServiceLoader.load(DatabaseSourceProvider.class)) {
            if (providers.putIfAbsent(provider.product(), provider) != null)
                throw new IllegalStateException("DATABASE_SOURCE_PROVIDER_DUPLICATE " + provider.product());
        }
        return Map.copyOf(providers);
    }

    private static DatabaseSourceProvider<?> require(String product) {
        var provider = PROVIDERS.get(product);
        if (provider == null) throw new IllegalStateException("DATABASE_SOURCE_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    public static String validate(String product, Object settings, int maximumRows) {
        return validate(require(product), settings, maximumRows);
    }

    private static <S> String validate(DatabaseSourceProvider<S> provider, Object settings, int maximumRows) {
        return provider.validate(provider.settingsType().cast(settings), maximumRows);
    }

    public static SourceAdapter open(String product, Object settings, DatabaseSourceProvider.Context context) throws Exception {
        var source = open(require(product), settings, context);
        if (source == null || !product.equals(source.type())) {
            try (source) { throw new IllegalStateException("DATABASE_SOURCE_ADAPTER_INVALID"); }
        }
        return source;
    }

    private static <S> SourceAdapter open(DatabaseSourceProvider<S> provider, Object settings,
                                          DatabaseSourceProvider.Context context) throws Exception {
        return provider.open(provider.settingsType().cast(settings), context);
    }
}

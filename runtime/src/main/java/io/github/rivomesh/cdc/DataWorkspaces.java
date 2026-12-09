package io.github.rivomesh.cdc;

import io.github.rivomesh.api.DataWorkspaceProvider;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Collectors;

public final class DataWorkspaces {
    private static final Map<String, DataWorkspaceProvider> PROVIDERS = ServiceLoader.load(DataWorkspaceProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(DataWorkspaceProvider::product, provider -> provider));

    private static final Map<String, MessageConnectors.Logo> LOGOS = loadLogos();

    private DataWorkspaces() {}

    private static Map<String, MessageConnectors.Logo> loadLogos() {
        var logos = new HashMap<String, MessageConnectors.Logo>();
        for (var provider : PROVIDERS.values()) {
            var profile = provider.consoleProfile();
            if (profile == null) continue;
            var logo = MessageConnectors.loadLogo(provider, profile.logoResource());
            if (logo != null) logos.put(provider.product(), logo);
        }
        return Map.copyOf(logos);
    }

    public static DataWorkspaceProvider find(String product) { return product == null ? null : PROVIDERS.get(product); }

    public static MessageConnectors.Logo logo(String product) {
        return product == null ? null : LOGOS.get(product);
    }

    public static String logoUrl(String product) {
        return MessageConnectors.logoUrl(product, logo(product));
    }

    public static MessageConnectors.Logo logoAt(String product, String path) {
        var logo = logo(product);
        return logo != null && path.equals(MessageConnectors.logoUrl(product, logo)) ? logo : null;
    }

    public static DataWorkspaceProvider require(String product) {
        var provider = find(product);
        if (provider == null) throw new IllegalStateException("DATA_WORKSPACE_PROVIDER_NOT_INSTALLED");
        return provider;
    }
}

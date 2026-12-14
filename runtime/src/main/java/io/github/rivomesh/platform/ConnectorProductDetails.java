package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.ConnectorResources;

import java.io.IOException;
import java.net.URI;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

record ConnectorProductDetails(String name, String category, String website, String description, String descriptionZh,
                               String commercialSupport, String commercialSupportZh, String supportWebsite) {
    private static final ConcurrentHashMap<Key, Optional<ConnectorProductDetails>> DETAILS = new ConcurrentHashMap<>();

    private record Key(Class<?> provider, String product) {}

    static ConnectorProductDetails read(Object provider, String product) {
        return DETAILS.computeIfAbsent(new Key(provider.getClass(), product),
                key -> Optional.ofNullable(load(provider, key.product()))).orElse(null);
    }

    private static ConnectorProductDetails load(Object provider, String product) {
        byte[] bytes = ConnectorResources.read(provider, "META-INF/rivomesh/product-details/" + product + ".json", 16_384);
        if (bytes == null) return null;
        try {
            var details = Model.JSON.readValue(bytes, ConnectorProductDetails.class);
            if (details != null && validWebsite(details.website()) && validWebsite(details.supportWebsite())) return details;
        } catch (IOException | IllegalArgumentException ignored) {
            // Optional product copy must not prevent the provider from appearing.
        }
        return null;
    }

    private static boolean validWebsite(String website) {
        if (website == null) return true;
        var uri = URI.create(website);
        return "https".equals(uri.getScheme()) && uri.getHost() != null && uri.getUserInfo() == null;
    }
}

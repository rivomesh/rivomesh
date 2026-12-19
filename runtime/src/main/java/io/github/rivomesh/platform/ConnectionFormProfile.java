package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.ConnectorResources;

import java.io.IOException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Presentation hints only. Providers remain responsible for validating saved connections. */
record ConnectionFormProfile(Authentication authentication, Set<ConnectionRegistry.Role> authenticationRoles) {
    enum Authentication { NONE, TOKEN, API_KEY, PASSWORD, PASSWORD_REQUIRED, PASSWORD_OR_TOKEN,
        ACCESS_KEY_PAIR, SASL, OPTIONAL_USER }

    static final ConnectionFormProfile DEFAULT = new ConnectionFormProfile(Authentication.PASSWORD, Set.of());
    private record Key(Class<?> provider, String product) {}
    private static final ConcurrentHashMap<Key, Optional<ConnectionFormProfile>> CACHE = new ConcurrentHashMap<>();

    ConnectionFormProfile {
        if (authentication == null) throw new IllegalArgumentException("Missing authentication mode");
        authenticationRoles = authenticationRoles == null ? Set.of() : Set.copyOf(authenticationRoles);
    }

    static ConnectionFormProfile read(Object provider, String product) {
        return CACHE.computeIfAbsent(new Key(provider.getClass(), product), key -> {
            byte[] bytes = ConnectorResources.read(provider, "META-INF/rivomesh/connection-forms/" + product + ".json", 4096);
            if (bytes == null) return Optional.empty();
            try {
                return Optional.ofNullable(Model.JSON.readValue(bytes, ConnectionFormProfile.class));
            } catch (IOException invalid) {
                System.getLogger(ConnectionFormProfile.class.getName()).log(System.Logger.Level.WARNING,
                        "Ignoring invalid connection form for {0}", product);
                return Optional.empty();
            }
        }).orElse(null);
    }
}

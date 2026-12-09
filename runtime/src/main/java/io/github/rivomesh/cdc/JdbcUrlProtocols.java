package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcUrlProtocol;

import java.util.Comparator;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Resolves endpoint rules independently of a saved connection's product or role. */
public final class JdbcUrlProtocols {
    private static final Map<String, JdbcUrlProtocol> PROTOCOLS = ServiceLoader.load(JdbcUrlProtocol.class)
            .stream().map(ServiceLoader.Provider::get)
            .peek(profile -> ConnectorProtocol.SPI.requireSupported(profile.spiVersion()))
            .collect(Collectors.toUnmodifiableMap(JdbcUrlProtocol::prefix, Function.identity()));

    private JdbcUrlProtocols() {}

    public static JdbcUrlProtocol legacyDefault() {
        var protocol = PROTOCOLS.get(LegacyJdbcOperations.name("legacyJdbcUrlPrefix", ""));
        if (protocol == null) throw new IllegalStateException("LEGACY_JDBC_URL_PROTOCOL_NOT_INSTALLED");
        return protocol;
    }

    public static JdbcUrlProtocol find(String endpoint) {
        return endpoint == null ? null : PROTOCOLS.values().stream()
                .filter(profile -> endpoint.startsWith(profile.prefix()))
                .max(Comparator.comparingInt(profile -> profile.prefix().length()))
                .orElse(null);
    }

    public static Integer defaultPort(String endpoint) {
        var profile = find(endpoint);
        return profile == null ? null : profile.defaultPort();
    }
}

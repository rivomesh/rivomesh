package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;

import java.net.URI;
import java.util.List;
import java.util.Set;

public final class JetStreamProvider implements ConnectorProvider {
    private static final Profile PROFILE = new Profile("NATS_JETSTREAM", "NATS JetStream", "NATS_STREAM_V1",
            "META-INF/rivomesh/nats/logo.png", List.of());

    @Override public Profile profile() { return PROFILE; }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        var address = URI.create(endpoint);
        if (address.getScheme() == null || !Set.of("nats","tls").contains(address.getScheme())
                || address.getHost() == null || address.getRawUserInfo() != null)
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
    }

    @Override public void validate(Settings settings) {
        // Legacy task admission owns the existing V1 NATS options and topology rules.
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint() + "\0" + settings.options().get("stream");
    }

    @Override public void probe(Settings settings) throws Exception {
        try (var target = new JetStreamPublisher(settings, null)) {
            target.management.getAccountStatistics();
        }
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new JetStreamPublisher(settings, binding);
    }
}

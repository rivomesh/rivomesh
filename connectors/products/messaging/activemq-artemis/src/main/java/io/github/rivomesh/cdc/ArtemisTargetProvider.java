package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.transport.artemis.ArtemisTransport;

import java.util.List;

public final class ArtemisTargetProvider implements ConnectorProvider {
    @Override public Profile profile() {
        return new Profile("ACTIVEMQ_ARTEMIS", "ActiveMQ Artemis", "ARTEMIS_CORE_V1", null, List.of());
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        if (username == null || username.isEmpty() || credential == null)
            throw new IllegalArgumentException("ARTEMIS_CONFIG_INVALID");
    }

    @Override public void validate(Settings settings) {
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        String prefix = settings.options().get("queuePrefix");
        String broker = settings.options().get("brokerName");
        String address = settings.options().get("multicastAddress");
        if (address != null && !address.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,254}"))
            throw new IllegalArgumentException("ARTEMIS_MULTICAST_CONFIG_INVALID");
        if (prefix == null || !prefix.matches("[A-Za-z][A-Za-z0-9_-]{0,47}")
                || broker != null && (broker.length() > 128 || broker.chars().anyMatch(ch -> ch < 32)))
            throw new IllegalArgumentException("ARTEMIS_CONFIG_INVALID");
        if (!"1".equals(settings.options().getOrDefault("replicas", "1")) || !settings.fallbackEndpoints().isEmpty() || settings.token() != null && !settings.token().isEmpty())
            throw new IllegalArgumentException("ARTEMIS_PROFILE_REQUIRES_PLAN");
    }

    @Override public String destinationKey(Settings settings) {
        String address = settings.options().get("multicastAddress");
        return address == null ? settings.endpoint() + "\0" + settings.options().get("queuePrefix")
                : settings.endpoint() + "\0multicast\0" + address;
    }

    @Override public String physicalDestination(String configuredName, String binding) {
        return ArtemisTransport.physicalQueue(configuredName, binding);
    }

    @Override public void probe(Settings settings) throws Exception {
        ArtemisMessagePublisher.check(profile(settings));
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new ArtemisMessagePublisher(profile(settings), settings.autoCreate(), binding);
    }

    private static ArtemisTransport.Settings profile(Settings settings) {
        var profile = new ArtemisTransport.Settings();
        profile.url = settings.endpoint();
        profile.ca = settings.options().get("tlsTrustCertsFilePath");
        profile.username = settings.username();
        profile.password = settings.credential();
        profile.queuePrefix = settings.options().get("queuePrefix");
        profile.brokerName = settings.options().get("brokerName");
        profile.multicastAddress = settings.options().get("multicastAddress");
        profile.maxMessageBytes = Integer.parseInt(settings.options().getOrDefault("maxMessageBytes", "1048576"));
        profile.connectTimeoutMillis = settings.connectTimeoutMillis();
        profile.requestTimeoutMillis = settings.requestTimeoutMillis();
        return profile;
    }
}

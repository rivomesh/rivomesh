package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.transport.classic.ClassicTransport;

import java.util.List;

public final class ClassicTargetProvider implements ConnectorProvider {
    @Override public Profile profile() {
        return new Profile("ACTIVEMQ_CLASSIC", "ActiveMQ Classic", "CLASSIC_LOCAL_TX_V1", null, List.of());
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        if (username == null || username.isEmpty() || credential == null)
            throw new IllegalArgumentException("CLASSIC_PROFILE_REQUIRES_PLAN");
    }

    @Override public void validate(Settings settings) {
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        String prefix = settings.options().get("queuePrefix");
        String broker = settings.options().get("brokerName");
        if (prefix == null || !prefix.matches("[A-Za-z][A-Za-z0-9_-]{0,47}") || broker == null
                || !broker.matches("[A-Za-z0-9_-]{1,128}") || !"1".equals(settings.options().getOrDefault("replicas", "1")) || !settings.fallbackEndpoints().isEmpty()
                || settings.token() != null && !settings.token().isEmpty())
            throw new IllegalArgumentException("CLASSIC_PROFILE_REQUIRES_PLAN");
        try {
            management(settings);
            if (settings.endpoint().startsWith("activemqs:") && !settings.options().get("adminUrl").startsWith("https:"))
                throw new IllegalArgumentException("CLASSIC_ADMIN_CONFIG_INVALID");
        } catch (Exception invalid) {
            throw new IllegalArgumentException("CLASSIC_ADMIN_CONFIG_INVALID");
        }
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint() + "\0" + settings.options().get("queuePrefix");
    }

    @Override public String physicalDestination(String configuredName, String binding) {
        return ClassicTransport.physicalQueue(configuredName, binding);
    }

    @Override public String probeFailureCode(Throwable failure) {
        if (!(failure instanceof ClassicTransport.Failure rejected)) return null;
        return switch (rejected.code) {
            case "CLASSIC_AUTHORIZATION_REJECTED" -> "CONNECTION_AUTHENTICATION_FAILED";
            default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROFILE_MISMATCH";
        };
    }

    @Override public void probe(Settings settings) throws Exception {
        var profile = profile(settings);
        if (!settings.options().containsKey("adminUrl")) ClassicTransport.checkConnection(profile);
        else ClassicMessagePublisher.check(profile, management(settings));
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new ClassicMessagePublisher(profile(settings), management(settings), settings.autoCreate(), binding);
    }

    private static ClassicTransport.Settings profile(Settings settings) {
        var profile = new ClassicTransport.Settings();
        profile.url = settings.endpoint();
        profile.username = settings.username();
        profile.password = settings.credential();
        profile.queuePrefix = settings.options().get("queuePrefix");
        profile.maxMessageBytes = Integer.parseInt(settings.options().getOrDefault("maxMessageBytes", "1048576"));
        profile.connectTimeoutMillis = settings.connectTimeoutMillis();
        profile.requestTimeoutMillis = settings.requestTimeoutMillis();
        return profile;
    }

    private static ClassicAdminClient management(Settings settings) throws Exception {
        return new ClassicAdminClient(settings.options().get("adminUrl"), settings.username(), settings.credential(),
                settings.options().get("brokerName"), settings.connectTimeoutMillis(), settings.requestTimeoutMillis());
    }
}

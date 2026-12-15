package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.transport.pulsar.PulsarTransport;

import io.github.rivomesh.api.BrokerCa;
import java.util.List;

public final class PulsarTargetProvider implements ConnectorProvider {
    @Override public Profile profile() {
        return new Profile("PULSAR", "Pulsar", "PULSAR_PERSISTENT_V1", null, List.of());
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        if (username != null && !username.isEmpty() || credential != null && !credential.isEmpty())
            throw new IllegalArgumentException("PULSAR_TOKEN_AUTH_REQUIRED");
    }

    @Override public void validateLegacyTask(Settings settings) {
        var options = settings.options();
        String trustFile = options.get("tlsTrustCertsFilePath");
        if (trustFile != null) {
            try {
                if (!settings.endpoint().startsWith("pulsar+ssl:") || !BrokerCa.valid(trustFile))
                    throw new IllegalArgumentException();
            } catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("PULSAR_TLS_TRUST_CONFIG_INVALID");
            }
        }
        String listener = options.get("listenerName");
        if (listener != null && !PulsarTransport.validListenerName(listener))
            throw new IllegalArgumentException("PULSAR_LISTENER_NAME_INVALID");
        if (Boolean.parseBoolean(options.get("dedicatedTopic")) && (!"1".equals(options.get("replicas"))
                || !settings.autoCreate() || !Boolean.parseBoolean(options.get("incrementalOnly"))))
            throw new IllegalArgumentException("PULSAR_DEDICATED_TOPIC_PROFILE_REQUIRED");
        validate(settings);
    }

    @Override public void validate(Settings settings) {
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        var profile = profile(settings);
        if (!PulsarTransport.Settings.validPartitionCount(profile.partitions)
                || profile.partitions == 0 && Boolean.parseBoolean(settings.options().get("routeByKey")))
            throw new IllegalArgumentException("PULSAR_PARTITION_COUNT_INVALID");
        if (profile.partitions != 0 && (profile.dedicatedTopic || Boolean.parseBoolean(settings.options().get("gapNotice"))))
            throw new IllegalArgumentException("PULSAR_PARTITION_PROFILE_INCOMPATIBLE");
        if (!PulsarTransport.Settings.configuredTopic(profile.topic) || profile.cluster == null
                || !profile.cluster.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,127}"))
            throw new IllegalArgumentException("PULSAR_TOPIC_AND_CLUSTER_REQUIRED");
        if (!settings.fallbackEndpoints().isEmpty())
            throw new IllegalArgumentException("PULSAR_SERVICE_ENDPOINT_REQUIRED");
        try {
            var address = java.net.URI.create(profile.adminUrl);
            if (!List.of("http", "https").contains(address.getScheme()) || address.getHost() == null
                    || address.getUserInfo() != null || address.getQuery() != null || address.getFragment() != null
                    || !List.of("", "/").contains(address.getPath())
                    || settings.endpoint().startsWith("pulsar+ssl:") != "https".equals(address.getScheme()))
                throw new IllegalArgumentException();
        } catch (IllegalArgumentException | NullPointerException invalid) {
            throw new IllegalArgumentException("PULSAR_ADMIN_ENDPOINT_INVALID");
        }
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint() + "\0" + settings.options().get("topic");
    }

    @Override public String physicalDestination(String configuredName, String binding) {
        return PulsarTransport.Settings.dedicatedTopic(configuredName, binding);
    }

    @Override public String probeFailureCode(Throwable failure) {
        if (!(failure instanceof PulsarTransport.Failure rejected)) return null;
        return switch (rejected.code) {
            case "BROKER_AUTHENTICATION_REJECTED" -> "CONNECTION_AUTHENTICATION_FAILED";
            case "BROKER_TLS_REJECTED" -> "CONNECTION_TLS_REJECTED";
            default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROFILE_MISMATCH";
        };
    }

    @Override public boolean validConnectionOption(String key, String value) {
        return "listenerName".equals(key) && PulsarTransport.validListenerName(value);
    }

    @Override public void probe(Settings settings) throws Exception {
        var profile = profile(settings);
        if (!settings.options().containsKey("topic")) PulsarTransport.checkConnection(profile);
        else PulsarMessagePublisher.check(profile);
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new PulsarMessagePublisher(profile(settings), settings.autoCreate(), binding, Boolean.parseBoolean(settings.options().get("routeByKey")));
    }

    private static PulsarTransport.Settings profile(Settings settings) {
        var options = settings.options();
        var profile = new PulsarTransport.Settings();
        profile.serviceUrl = settings.endpoint();
        profile.adminUrl = options.get("adminUrl");
        profile.cluster = options.get("cluster");
        profile.topic = options.get("topic");
        profile.token = settings.token();
        profile.tlsTrustCertsFilePath = options.get("tlsTrustCertsFilePath");
        profile.listenerName = options.get("listenerName");
        profile.replicas = Integer.parseInt(options.getOrDefault("replicas", "1"));
        profile.connectTimeoutMillis = settings.connectTimeoutMillis();
        profile.requestTimeoutMillis = settings.requestTimeoutMillis();
        profile.dedicatedTopic = Boolean.parseBoolean(options.get("dedicatedTopic"));
        profile.partitions = Integer.parseInt(options.getOrDefault("partitions", "0"));
        return profile;
    }
}

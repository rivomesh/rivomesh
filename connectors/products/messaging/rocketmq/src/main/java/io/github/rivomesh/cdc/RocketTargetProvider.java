package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.transport.rocketmq.RocketIngressTransport;
import io.github.rivomesh.transport.rocketmq.RocketTransport;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

public final class RocketTargetProvider implements ConnectorProvider {
    @Override public Profile profile() {
        return new Profile("ROCKETMQ", "RocketMQ", "ROCKETMQ_CONFIRM_V1", null, List.of());
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        if (username != null && !username.isEmpty() || credential != null && !credential.isEmpty())
            throw new IllegalArgumentException("ROCKETMQ_PROFILE_REQUIRES_PLAN");
    }

    @Override public void validate(Settings settings) {
        var options = settings.options();
        String topic = options.get("topicPrefix");
        String cluster = options.get("cluster");
        String broker = options.get("broker");
        if (topic == null || !topic.matches("[A-Za-z][A-Za-z0-9_-]{0,47}")
                || cluster == null || !cluster.matches("[A-Za-z0-9_-]{1,127}")
                || broker == null || !broker.matches("[A-Za-z0-9_-]{1,127}")
                || Integer.parseInt(options.getOrDefault("minimumRetentionHours", "0")) < 1)
            throw new IllegalArgumentException("ROCKETMQ_TOPIC_CLUSTER_BROKER_REQUIRED");
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        String controllers = options.get("controllerEndpoints");
        int queues = Integer.parseInt(options.getOrDefault("queues", "0"));
        if (queues == 0 && Boolean.parseBoolean(options.get("routeByKey")) || queues < 0 || queues == 1 || queues > 24 || queues > 1 && (controllers != null || Boolean.parseBoolean(options.get("gapNotice"))))
            throw new IllegalArgumentException("ROCKETMQ_QUEUE_PROFILE_INVALID");
        String requiredReplicas = controllers == null ? "1" : "2";
        if (!requiredReplicas.equals(options.getOrDefault("replicas", "1"))
                || settings.token() != null && !settings.token().isEmpty())
            throw new IllegalArgumentException("ROCKETMQ_PROFILE_REQUIRES_PLAN");
        if (controllers != null) controllerAddresses(controllers);
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint() + "\0" + settings.options().get("topicPrefix");
    }

    @Override public String physicalDestination(String configuredName, String binding) {
        return RocketTransport.physicalTopic(configuredName, binding);
    }

    @Override public String probeFailureCode(Throwable failure) {
        if (!(failure instanceof RocketTransport.Failure rejected)) return null;
        return switch (rejected.code) {
            case "BROKER_AUTHENTICATION_REJECTED" -> "CONNECTION_AUTHENTICATION_FAILED";
            case "BROKER_TLS_REJECTED" -> "CONNECTION_TLS_REJECTED";
            default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROFILE_MISMATCH";
        };
    }

    @Override public String controlEndpointAddress(String endpoint) {
        return controllerAddress(endpoint);
    }

    @Override public void probe(Settings settings) throws Exception {
        if (!settings.options().containsKey("topicPrefix")) {
            validateConnection(settings.endpoint(), settings.username(), settings.credential());
            RocketIngressTransport.checkNameserver(nameserver(settings.endpoint()));
        } else RocketMessagePublisher.check(profile(settings));
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new RocketMessagePublisher(profile(settings), settings.autoCreate(), binding, Boolean.parseBoolean(settings.options().get("routeByKey")));
    }

    private static RocketTransport.Settings profile(Settings settings) {
        var options = settings.options();
        var profile = new RocketTransport.Settings();
        var endpoints = new ArrayList<String>();
        endpoints.add(settings.endpoint());
        endpoints.addAll(settings.fallbackEndpoints());
        profile.queues = Math.max(1, Integer.parseInt(options.getOrDefault("queues", "0")));
        profile.nameservers = String.join(";", endpoints.stream().map(RocketTargetProvider::nameserver).toList());
        String controllers = options.get("controllerEndpoints");
        if (controllers != null)
            profile.controllerEndpoints = controllerAddresses(controllers);
        profile.cluster = options.get("cluster");
        profile.broker = options.get("broker");
        profile.topicPrefix = options.get("topicPrefix");
        profile.minimumRetentionHours = Integer.parseInt(options.getOrDefault("minimumRetentionHours", "0"));
        profile.maxMessageBytes = Integer.parseInt(options.getOrDefault("maxMessageBytes", "1048576"));
        profile.connectTimeoutMillis = settings.connectTimeoutMillis();
        profile.requestTimeoutMillis = settings.requestTimeoutMillis();
        return profile;
    }

    private static String nameserver(String endpoint) {
        URI uri = URI.create(endpoint);
        return bracketedHost(uri) + ":" + (uri.getPort() < 0 ? 9876 : uri.getPort());
    }

    private static String bracketedHost(URI uri) {
        String host = uri.getHost();
        return host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host;
    }

    private static List<String> controllerAddresses(String controllers) {
        String[] endpoints = Codec.decode(controllers, String[].class);
        if (endpoints == null || endpoints.length == 0 || endpoints.length > 5)
            throw new IllegalArgumentException("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID");
        var addresses = new ArrayList<String>();
        var unique = new HashSet<String>();
        for (String endpoint : endpoints) {
            String address = controllerAddress(endpoint);
            if (!unique.add(address)) throw new IllegalArgumentException("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID");
            addresses.add(address);
        }
        return List.copyOf(addresses);
    }

    private static String controllerAddress(String endpoint) {
        try {
            if (endpoint == null || endpoint.length() > 384) throw new IllegalArgumentException();
            URI uri = URI.create(endpoint);
            if (!"rocketmq".equals(uri.getScheme()) || uri.getHost() == null || uri.getRawUserInfo() != null
                    || !uri.getRawPath().isEmpty() || uri.getRawQuery() != null || uri.getRawFragment() != null
                    || uri.getPort() < 1 || uri.getPort() > 65535) throw new IllegalArgumentException();
            return bracketedHost(uri) + ":" + uri.getPort();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID");
        }
    }
}

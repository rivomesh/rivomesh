package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.PreparedMessageTarget;

import java.net.URI;
import java.util.Set;

/** V1 rules for activating a prepared AMQP vhost. */
final class RabbitPreparedAdmission implements PreparedMessageTarget.Admission {
    static final RabbitPreparedAdmission INSTANCE = new RabbitPreparedAdmission();

    private RabbitPreparedAdmission() {}

    @Override public void validateDestination(ConnectorProvider.Settings target) {
        validateExchange(target);
        String queue = target.options().get("queueType");
        if (!("quorum".equals(queue) || "classic".equals(queue))
                || target.username() == null || target.username().isEmpty())
            throw new IllegalArgumentException("RABBIT_CONFIG_INVALID");
    }

    @Override public void validate(PreparedMessageTarget.Configuration configuration) {
        var target = configuration.target();
        var options = target.options();
        boolean receipts = Boolean.parseBoolean(options.get("retainReceipts"));
        String adminUrl = options.get("adminUrl");
        String origin = options.get("offlineOrigin");
        validateExchange(target);
        if (receipts && !options.containsKey("exchange")) validateManagement(target, adminUrl);
        if (origin != null && (!receipts || target.autoCreate() || !"1".equals(options.get("replicas"))
                || !target.fallbackEndpoints().isEmpty() || !"classic".equals(options.get("queueType"))
                || !configuration.incremental() || !origin.matches("[a-f0-9]{64}")
                || !literalLoopback(target.endpoint()) || !literalLoopback(adminUrl)))
            throw new IllegalArgumentException("RABBIT_OFFLINE_PREPARED_PROFILE_REQUIRED");
        if (configuration.ownerNode() != null && (origin == null
                || !configuration.ownerNode().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                || reservedVhost(target.endpoint()) == null))
            throw new IllegalArgumentException("RABBIT_OFFLINE_RATIS_OWNER_REQUIRED");
    }

    @Override public String ownerReservation(PreparedMessageTarget.Configuration configuration) {
        var target = configuration.target();
        String vhost = reservedVhost(target.endpoint());
        boolean prepared = target.options().containsKey("offlineOrigin");
        if (target.fallbackEndpoints().stream().anyMatch(endpoint -> reservedVhost(endpoint) != null)
                || (vhost != null) != prepared || prepared && configuration.ownerNode() == null)
            throw new IllegalArgumentException("RABBIT_OFFLINE_RATIS_VHOST_RESERVED");
        return vhost == null ? null : "rabbit-offline-vhost\n" + vhost;
    }

    @Override public String initialProgress(PreparedMessageTarget.Origin origin) {
        return "RABBIT_V1:0:" + Codec.sha256(origin.body());
    }

    static void validateExchange(ConnectorProvider.Settings target) {
        var options = target.options();
        String exchange = options.get("exchange");
        if (exchange == null) return;
        if (!exchange.matches("[a-zA-Z0-9][a-zA-Z0-9._-]{0,254}") || exchange.startsWith("amq.")
                || !Boolean.parseBoolean(options.get("retainReceipts")) || options.containsKey("offlineOrigin"))
            throw new IllegalArgumentException("RABBIT_EXCHANGE_CONFIG_INVALID");
        validateManagement(target, options.get("adminUrl"));
    }

    private static void validateManagement(ConnectorProvider.Settings target, String adminUrl) {
        try {
            URI admin = URI.create(adminUrl);
            if (target.credential() == null || target.username().contains(":")
                    || !("https".equals(admin.getScheme()) || "http".equals(admin.getScheme()))
                    || admin.getHost() == null || admin.getRawUserInfo() != null || admin.getRawFragment() != null
                    || admin.getRawQuery() != null || !Set.of("", "/").contains(admin.getRawPath())
                    || target.endpoint().startsWith("amqps:") && !"https".equals(admin.getScheme()))
                throw new IllegalArgumentException();
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("RABBIT_RECEIPT_MANAGEMENT_CONFIG_INVALID");
        }
    }

    private static String reservedVhost(String endpoint) {
        try {
            // The AMQP client considers percent-encoded aliases of the same vhost equivalent.
            var path = URI.create(endpoint).getPath();
            return path != null && path.matches("/rivo\\.offline\\.[a-f0-9]{32}") ? path.substring(1) : null;
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    private static boolean literalLoopback(String url) {
        try {
            return Set.of("127.0.0.1", "[::1]", "::1").contains(URI.create(url).getHost());
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }
}

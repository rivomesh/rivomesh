package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConnectorProvider;

import java.util.HashSet;
import java.util.Map;
import java.util.TreeMap;

/** Applies provider-defined reservation keys using the existing host claim and recovery protocol. */
public final class MessageDestinationReservations {
    private MessageDestinationReservations() {}

    private static MessageConnectors.Entry provider(PipelineConfig.Target target) {
        if (MessageConnectorV1.destinationReview(target.productId()) == null && target.product != TargetProduct.PROVIDED_MESSAGE)
            return null;
        return MessageConnectors.require(target.productId());
    }

    public static boolean reservedDestination(String product, String destination) {
        return MessageConnectors.require(product).provider().reservedDestination(destination);
    }

    public static ConnectorProvider.Reservation reservation(String product, String destination,
                                                            java.util.Set<String> namespaces) {
        return MessageConnectors.require(product).provider().reservation(destination, namespaces);
    }

    public static Map<String, ConnectorProvider.Reservation> scopes(PipelineConfig config) {
        var result = new TreeMap<String, ConnectorProvider.Reservation>();
        for (var target : config.targets) {
            var entry = provider(target);
            if (entry == null) continue;
            var reservation = entry.provider().reservation(target.messaging == null ? null : target.messaging.stream,
                    new HashSet<>(target.mappings.values()));
            if (reservation != null) result.put(target.id, reservation);
        }
        return result;
    }

    public static void validate(PipelineConfig config) {
        var claims = new HashSet<String>();
        for (var reservation : scopes(config).values()) {
            if (!claims.add(reservation.destinationClaim()) || !reservation.namespaceClaims().stream().allMatch(claims::add))
                throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
        }
    }

    public static boolean additionProfile(PipelineConfig.Target target) {
        var entry = provider(target);
        if (entry == null || !entry.provider().reservedDestination(target.messaging == null ? null : target.messaging.stream))
            return false;
        return entry.provider().supportsReservedAddition(MessagePublishers.settings(target, entry));
    }

    public static String commandRequirement(PipelineConfig config) {
        var reserved = scopes(config);
        return config.targets.stream().filter(target -> reserved.containsKey(target.id))
                .map(target -> {
                    var profile = MessageConnectorV1.destinationReview(target.productId());
                    return profile == null ? "MESSAGE_RESERVED_ROUTE_RATIS_COMMANDS_REQUIRED" : profile.requireCommandsCode();
                }).findFirst().orElse(null);
    }

    public static String routeChange(PipelineConfig before, PipelineConfig after) {
        var prior = scopes(before);
        var next = scopes(after);
        if (prior.equals(next)) return null;
        return java.util.stream.Stream.concat(before.targets.stream(), after.targets.stream())
                .filter(target -> !java.util.Objects.equals(prior.get(target.id), next.get(target.id)))
                .map(target -> {
                    var profile = MessageConnectorV1.destinationReview(target.productId());
                    return profile == null ? "MESSAGE_RESERVED_ROUTE_CREATE_OR_APPEND_ONLY" : profile.changeRouteCode();
                }).findFirst().orElseThrow();
    }

    static String nativeVacancy(PipelineConfig.Target target, long deadlineNanos) {
        String product = target.productId();
        try {
            var entry = provider(target);
            if (entry == null) return code(product, "BROKER_UNVERIFIED");
            return switch (entry.provider().inspectReservedVacancy(MessagePublishers.settings(target, entry), deadlineNanos)) {
                case VACANT -> null;
                case DESTINATION_EXISTS -> code(product, "BROKER_STREAM_EXISTS");
                case NAMESPACE_EXISTS -> code(product, "BROKER_SUBJECT_EXISTS");
                case UNVERIFIED -> code(product, "BROKER_UNVERIFIED");
            };
        } catch (RuntimeException unavailable) {
            return code(product, "BROKER_UNVERIFIED");
        }
    }

    public static String code(String product, String suffix) {
        var profile = MessageConnectorV1.destinationReview(product);
        return profile == null ? "TARGET_ADDITION_MESSAGE_" + suffix : profile.code(suffix);
    }

    public static String action(String product, String code) {
        var profile = MessageConnectorV1.destinationReview(product);
        String action = profile == null ? null : profile.action(code);
        return action != null ? action : "Verify access to the destination and its namespace on the broker.";
    }
}

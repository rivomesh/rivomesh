package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.nats.client.JetStreamApiException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Exact stream and first subject tokens outside the earlier task naming grammar. */
public final class JetStreamReservedRoutes {
    private static final Pattern NAME = Pattern.compile("_rmjs_[A-Za-z0-9][A-Za-z0-9_-]{0,56}");
    private static final String NAMES_API = "$JS.API.STREAM.NAMES";
    private static final String NAMES_RESPONSE = "io.nats.jetstream.api.v1.stream_names_response";
    private static final int MAX_NAMESPACES = 8;

    public static final String STREAM_OWNED = "TARGET_ADDITION_JETSTREAM_STREAM_OWNED";
    public static final String SUBJECT_OWNED = "TARGET_ADDITION_JETSTREAM_SUBJECT_OWNED";
    public static final String CLAIMS_UNAVAILABLE = "TARGET_ADDITION_JETSTREAM_CLAIMS_UNAVAILABLE";
    public static final String BROKER_UNAVAILABLE = "TARGET_ADDITION_JETSTREAM_BROKER_UNVERIFIED";
    public static final String BROKER_STREAM = "TARGET_ADDITION_JETSTREAM_BROKER_STREAM_EXISTS";
    public static final String BROKER_SUBJECT = "TARGET_ADDITION_JETSTREAM_BROKER_SUBJECT_EXISTS";

    private JetStreamReservedRoutes() {}

    public static boolean name(String value) { return value != null && NAME.matcher(value).matches(); }

    public record Route(String stream, Set<String> namespaces) {
        public Route {
            if (!name(stream) || namespaces == null || namespaces.isEmpty() || namespaces.size() > MAX_NAMESPACES
                    || !namespaces.stream().allMatch(JetStreamReservedRoutes::name))
                throw new IllegalArgumentException("JETSTREAM_RESERVED_ROUTE_INVALID");
            namespaces = java.util.Collections.unmodifiableSet(new TreeSet<>(namespaces));
        }

        public String streamClaim() { return "jetstream-reserved-stream\n" + stream; }

        public List<String> subjectClaims() {
            return namespaces.stream().map(namespace -> "jetstream-reserved-subject\n" + namespace).toList();
        }
    }

    public static Route scope(PipelineConfig.Target target) {
        if (target.product != TargetProduct.NATS_JETSTREAM || !name(target.messaging.stream)) return null;
        return new Route(target.messaging.stream, new TreeSet<>(target.mappings.values()));
    }

    public static Map<String, Route> scopes(PipelineConfig config) {
        var result = new TreeMap<String, Route>();
        for (var target : config.targets) {
            Route scope = scope(target);
            if (scope != null) result.put(target.id, scope);
        }
        return result;
    }

    public static void validate(PipelineConfig config) {
        var claims = new java.util.HashSet<String>();
        for (Route scope : scopes(config).values()) {
            var resources = new ArrayList<>(scope.subjectClaims());
            resources.add(scope.streamClaim());
            if (!resources.stream().allMatch(claims::add)) throw new IllegalArgumentException("TARGET_MAPPING_COLLISION");
        }
    }

    public static boolean additionProfile(PipelineConfig.Target target) {
        return scope(target) != null && target.messaging.replicas == 1 && target.messaging.endpoints.isEmpty();
    }

    /** One page per exact subject filter is sufficient: any positive total blocks the new claim. */
    static String nativeVacancy(PipelineConfig.Target target, long deadlineNanos) {
        Route route = scope(target);
        if (route == null || !additionProfile(target)) return BROKER_UNAVAILABLE;
        long budget = Math.min(1000, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
        int step = (int) (budget / (route.namespaces.size() + 2));
        if (step < 50) return BROKER_UNAVAILABLE;
        var bounded = Codec.decode(Codec.encode(target), PipelineConfig.Target.class);
        bounded.messaging.connectTimeoutMillis = Math.min(step, target.messaging.connectTimeoutMillis);
        bounded.messaging.requestTimeoutMillis = Math.min(step, target.messaging.requestTimeoutMillis);
        try (var nativeTarget = new JetStreamPublisher(MessagePublishers.jetStreamSettings(bounded, bounded.messaging), null)) {
            try {
                nativeTarget.management.getStreamInfo(route.stream);
                return BROKER_STREAM;
            } catch (JetStreamApiException missing) {
                if (missing.getApiErrorCode() != 10059) return BROKER_UNAVAILABLE;
            }
            for (String namespace : route.namespaces) {
                if (System.nanoTime() >= deadlineNanos) return BROKER_UNAVAILABLE;
                var response = nativeTarget.connection.request(NAMES_API,
                        Codec.JSON.writeValueAsBytes(Map.of("offset", 0, "subject", namespace + ".*")), Duration.ofMillis(step));
                if (response == null || response.getData() == null || response.getData().length > 65_536) return BROKER_UNAVAILABLE;
                var result = Codec.JSON.readTree(response.getData());
                if (result == null || !NAMES_RESPONSE.equals(result.path("type").asText()) || result.hasNonNull("error")
                        || !result.path("total").isIntegralNumber() || !result.path("total").canConvertToLong()
                        || result.path("total").longValue() < 0) return BROKER_UNAVAILABLE;
                if (result.path("total").longValue() > 0) return BROKER_SUBJECT;
                if (result.path("streams").isArray() && !result.path("streams").isEmpty()) return BROKER_UNAVAILABLE;
            }
            return System.nanoTime() < deadlineNanos ? null : BROKER_UNAVAILABLE;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return BROKER_UNAVAILABLE;
        } catch (Exception unavailable) {
            return BROKER_UNAVAILABLE;
        }
    }

    public static String action(String code) {
        return switch (code) {
            case STREAM_OWNED, BROKER_STREAM -> "Choose an unused reserved stream name and rerun the review.";
            case SUBJECT_OWNED, BROKER_SUBJECT -> "Choose an unused reserved subject namespace and rerun the review.";
            case CLAIMS_UNAVAILABLE -> "Restore access to the Ratis majority and rerun the review.";
            default -> "Verify access to stream information and subject lookup on the configured JetStream endpoint.";
        };
    }
}

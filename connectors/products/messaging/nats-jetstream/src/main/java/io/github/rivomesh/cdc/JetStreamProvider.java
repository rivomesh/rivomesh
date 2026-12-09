package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;

import io.github.rivomesh.api.ConnectorProvider;
import io.nats.client.AuthenticationException;
import io.nats.client.JetStreamApiException;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

public final class JetStreamProvider implements ConnectorProvider {
    private static final Pattern RESERVED_NAME = Pattern.compile("_rmjs_[A-Za-z0-9][A-Za-z0-9_-]{0,56}");
    private static final int MAX_RESERVED_NAMESPACES = 8;
    private static final Profile PROFILE = new Profile("NATS_JETSTREAM", "NATS JetStream", "NATS_STREAM_V1",
            "META-INF/rivomesh/nats/logo.png", List.of());

    @Override public CatalogEvidence catalogEvidence() {
        var profile = new ConnectorCapability.Profile("2.11.8", "THREE_FILE_STREAM_REPLICAS",
                List.of(ConnectorCapability.Mode.INCREMENTAL));
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "2.11.8: three file-stream replicas, confirmed sequence recovery and durable consumer ACK.",
                "2.11.8 已验证三副本文件流、确认序号恢复和持久消费者确认。", List.of(profile));
    }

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

    @Override
    public void validateLegacyDestination(String endpoint, String destination, List<String> fallbackEndpoints) {
        if (!reservedDestination(destination) && (destination == null || !destination.matches("[A-Za-z][A-Za-z0-9_-]{0,127}")))
            throw new IllegalArgumentException("JETSTREAM_NAME_REQUIRED");
        boolean encrypted = endpoint.startsWith("tls:");
        if (fallbackEndpoints.stream().anyMatch(address -> address.startsWith("tls:") != encrypted))
            throw new IllegalArgumentException("JETSTREAM_ENDPOINT_TLS_MISMATCH");
    }

    @Override
    public boolean legacyNamespaceValid(String destination, String namespace) {
        return reservedDestination(destination) ? reservedDestination(namespace)
                : ConnectorProvider.super.legacyNamespaceValid(destination, namespace);
    }

    @Override
    public boolean reservedDestination(String destination) {
        return destination != null && RESERVED_NAME.matcher(destination).matches();
    }

    @Override
    public Reservation reservation(String destination, Set<String> namespaces) {
        if (!reservedDestination(destination)) return null;
        if (namespaces == null || namespaces.isEmpty() || namespaces.size() > MAX_RESERVED_NAMESPACES
                || !namespaces.stream().allMatch(this::reservedDestination))
            throw new IllegalArgumentException("JETSTREAM_RESERVED_ROUTE_INVALID");
        var subjects = namespaces.stream().sorted().map(namespace -> "jetstream-reserved-subject\n" + namespace).toList();
        return new Reservation("jetstream-reserved-stream\n" + destination, subjects);
    }

    @Override
    public boolean supportsReservedAddition(Settings settings) {
        return reservation(settings.options().get("stream"), settings.namespaces()) != null
                && "1".equals(settings.options().get("replicas")) && settings.fallbackEndpoints().isEmpty();
    }

    @Override
    public DestinationVacancy inspectReservedVacancy(Settings settings, long deadlineNanos) {
        if (!supportsReservedAddition(settings)) return DestinationVacancy.UNVERIFIED;
        long budget = Math.min(1000, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
        int step = (int) (budget / (settings.namespaces().size() + 2));
        if (step < 50) return DestinationVacancy.UNVERIFIED;
        var bounded = new Settings(settings.endpoint(), settings.username(), settings.credential(), settings.token(),
                settings.fallbackEndpoints(), settings.namespaces(), settings.options(),
                Math.min(step, settings.connectTimeoutMillis()), Math.min(step, settings.requestTimeoutMillis()),
                settings.autoCreate());
        return inspectVacancy(bounded, deadlineNanos);
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint() + "\0" + settings.options().get("stream");
    }

    @Override public void probe(Settings settings) throws Exception {
        try (var target = new JetStreamPublisher(settings, null)) {
            target.management.getAccountStatistics();
        }
    }

    @Override public String probeFailureCode(Throwable failure) {
        if (failure instanceof AuthenticationException) return "CONNECTION_AUTHENTICATION_FAILED";
        if (failure instanceof JetStreamApiException rejected
                && (rejected.getErrorCode() == 401 || rejected.getErrorCode() == 403))
            return "CONNECTION_AUTHORIZATION_FAILED";
        return null;
    }

    private static final String NAMES_API = "$JS.API.STREAM.NAMES";
    private static final String NAMES_RESPONSE = "io.nats.jetstream.api.v1.stream_names_response";

    @Override
    public DestinationVacancy inspectVacancy(Settings settings, long deadlineNanos) {
        try (var nativeTarget = new JetStreamPublisher(settings, null)) {
            try {
                nativeTarget.management.getStreamInfo(settings.options().get("stream"));
                return DestinationVacancy.DESTINATION_EXISTS;
            } catch (JetStreamApiException missing) {
                if (missing.getApiErrorCode() != 10059) return DestinationVacancy.UNVERIFIED;
            }
            for (String namespace : new TreeSet<>(settings.namespaces())) {
                if (System.nanoTime() >= deadlineNanos) return DestinationVacancy.UNVERIFIED;
                var response = nativeTarget.connection.request(NAMES_API,
                        Codec.JSON.writeValueAsBytes(Map.of("offset", 0, "subject", namespace + ".*")), Duration.ofMillis(settings.requestTimeoutMillis()));
                if (response == null || response.getData() == null || response.getData().length > 65_536) return DestinationVacancy.UNVERIFIED;
                var result = Codec.JSON.readTree(response.getData());
                if (result == null || !NAMES_RESPONSE.equals(result.path("type").asText()) || result.hasNonNull("error")
                        || !result.path("total").isIntegralNumber() || !result.path("total").canConvertToLong()
                        || result.path("total").longValue() < 0) return DestinationVacancy.UNVERIFIED;
                if (result.path("total").longValue() > 0) return DestinationVacancy.NAMESPACE_EXISTS;
                if (result.path("streams").isArray() && !result.path("streams").isEmpty()) return DestinationVacancy.UNVERIFIED;
            }
            return System.nanoTime() < deadlineNanos ? DestinationVacancy.VACANT : DestinationVacancy.UNVERIFIED;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return DestinationVacancy.UNVERIFIED;
        } catch (Exception unavailable) {
            return DestinationVacancy.UNVERIFIED;
        }
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new JetStreamPublisher(settings, binding);
    }
}

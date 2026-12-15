package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.NativeMessageRelay;
import io.github.rivomesh.api.FixedMessageDestination;
import io.github.rivomesh.api.MessagePublicationReview;
import io.github.rivomesh.api.MessageNoticeTransport;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;

import io.github.rivomesh.api.BrokerCa;
import java.util.function.Supplier;
import java.util.Set;
import java.util.List;

public final class KafkaTargetProvider implements ConnectorProvider, NativeMessageRelay, FixedMessageDestination, MessagePublicationReview, MessageNoticeTransport {
    @Override public Profile profile() {
        return new Profile("KAFKA", "Kafka", "KAFKA_CONFIRM_V1", null, List.of());
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        KafkaCdcSource.bootstrapAddress(endpoint);
    }

    @Override public void validate(Settings settings) {
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        var profile = profile(settings);
        validateTopic(profile.topic());
        validateSecurity(profile);
    }

    @Override public void validateLegacyTask(Settings settings) {
        var options = settings.options();
        String protocol = options.get("securityProtocol");
        String trustFile = options.get("tlsTrustCertsFilePath");
        if (trustFile != null) {
            try {
                if (!"SSL".equals(protocol) && !"SASL_SSL".equals(protocol) || !BrokerCa.valid(trustFile))
                    throw new IllegalArgumentException();
            } catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("KAFKA_TLS_TRUST_CONFIG_INVALID");
            }
        }
        validateTopic(options.get("topic"));
        if (protocol == null || !options.containsKey("saslMechanism"))
            throw new IllegalArgumentException("KAFKA_SECURITY_INVALID");
        var profile = profile(settings);
        if (profile.partitions() > 1 && (profile.physicalTopic() != null || profile.fixedAppend()
                || options.containsKey("recoveryNotice") || Boolean.parseBoolean(options.get("gapNotice"))
                || Boolean.parseBoolean(options.get("retainPublicationAttempts"))))
            throw new IllegalArgumentException("KAFKA_PARTITION_PROFILE_INCOMPATIBLE");
        validateSecurity(profile);
    }

    private static void validateTopic(String topic) {
        if (topic == null || !topic.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,248}"))
            throw new IllegalArgumentException("KAFKA_TOPIC_REQUIRED");
    }

    private static void validateSecurity(KafkaMessagePublisher.Settings profile) {
        if (!Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL").contains(profile.securityProtocol())
                || !Set.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512").contains(profile.saslMechanism()))
            throw new IllegalArgumentException("KAFKA_SECURITY_INVALID");
        if (profile.securityProtocol().startsWith("SASL_")
                && (profile.username() == null || profile.username().isEmpty() || profile.password() == null))
            throw new IllegalArgumentException("KAFKA_CREDENTIALS_REQUIRED");
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint() + "\0" + settings.options().get("topic");
    }

    @Override public String probeFailureCode(Throwable failure) {
        if (failure instanceof SslAuthenticationException) return "CONNECTION_TLS_REJECTED";
        if (failure instanceof AuthenticationException) return "CONNECTION_AUTHENTICATION_FAILED";
        if (failure instanceof AuthorizationException) return "CONNECTION_AUTHORIZATION_FAILED";
        if (failure instanceof TimeoutException) return "CONNECTION_TIMEOUT";
        return null;
    }

    @Override public void probe(Settings settings) throws Exception {
        KafkaMessagePublisher.check(profile(settings));
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new KafkaMessagePublisher(profile(settings), binding);
    }

    @Override public void probeRelay(MessageSourceProvider.Settings source, Settings target) throws Exception {
        KafkaRawSink.check(KafkaSourceProvider.profile(source.login(), source.sourceId(), source.options()), profile(target));
    }

    @Override public SinkAdapter openRelay(MessageSourceProvider.Settings source, Settings target,
                                           PublicationStore store, Supplier<? extends RuntimeException> leaseLost) throws Exception {
        return new KafkaRawSink(KafkaSourceProvider.profile(source.login(), source.sourceId(), source.options()),
                profile(target), store, leaseLost);
    }

    @Override public Observation inspectEmpty(Settings target, String brokerIdentity, String destinationIdentity,
                                              long deadlineNanos) throws InterruptedException {
        return KafkaFixedTopicProbe.inspect(profile(target), brokerIdentity, destinationIdentity, deadlineNanos);
    }

    @Override public Proof reviewPublication(Settings settings, String pipeline, Cut cut) throws Exception {
        return KafkaPublicationProbe.nativeProof(profile(settings), settings.namespaces(), pipeline, cut);
    }

    @Override public Destination matchingDestination(Settings settings, String identity) throws Exception {
        return KafkaPublicationProbe.matchingPhysicalTopic(profile(settings), identity);
    }

    @Override public String inspectDestinationIdentity(Settings settings, long deadlineNanos) throws Exception {
        return KafkaPublicationProbe.inspectTopicIdentity(profile(settings), deadlineNanos);
    }

    @Override public WriterReview inspectNoticeWriter(Settings target, WriterScope scope, Writer writer)
            throws InterruptedException {
        return KafkaNoticeWriterProbe.inspect(profile(target), scope, writer);
    }

    @Override public Publication publication(Settings target, Writer writer) {
        var broker = noticeBroker(target, writer);
        return (ledger, plan, approvedHash, authority) ->
                new KafkaNoticePublication(ledger, broker).publish(plan, approvedHash, authority);
    }

    @Override public KafkaNoticeProtocol.Broker noticeBroker(Settings target, Writer writer) {
        return new KafkaNoticeControlClient(profile(target), writer);
    }

    static KafkaMessagePublisher.Settings profile(Settings settings) {
        var options = settings.options();
        String physicalTopic = options.get("physicalTopic");
        int partitions = Integer.parseInt(options.getOrDefault("partitions", "0"));
        if (partitions == 0 && Boolean.parseBoolean(options.get("routeByKey")))
            throw new IllegalArgumentException("KAFKA_PARTITION_COUNT_INVALID");
        if (partitions != 0 && (partitions < 2 || partitions > 32))
            throw new IllegalArgumentException("KAFKA_PARTITION_COUNT_INVALID");
        return new KafkaMessagePublisher.Settings(options.getOrDefault("targetId", "connection-probe"),
                settings.endpoint(), settings.username(), settings.credential(), settings.fallbackEndpoints(), options.get("topic"),
                Integer.parseInt(options.getOrDefault("replicas", "1")),
                Integer.parseInt(options.getOrDefault("maxMessageBytes", "1048576")),
                settings.connectTimeoutMillis(), settings.requestTimeoutMillis(),
                options.getOrDefault("securityProtocol", "PLAINTEXT"), options.getOrDefault("saslMechanism", "PLAIN"),
                options.get("tlsTrustCertsFilePath"), settings.autoCreate(), Boolean.parseBoolean(options.get("fixedAppend")),
                physicalTopic == null ? null : Codec.decode(physicalTopic, KafkaPhysicalReceipt.Topic.class),
                Math.max(1, partitions), Boolean.parseBoolean(options.get("routeByKey")));
    }
}

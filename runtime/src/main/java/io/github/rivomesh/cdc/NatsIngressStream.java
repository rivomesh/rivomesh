package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.nats.client.Connection;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.JetStreamOptions;
import io.nats.client.JetStreamSubscription;
import io.nats.client.PullSubscribeOptions;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.DeliverPolicy;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.StorageType;

import java.io.IOException;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

final class NatsIngressStream implements AutoCloseable {
    private static final String GENERATION = "rivomesh.generation";
    private static final Duration TIMEOUT = Duration.ofSeconds(4);
    private final Connection connection;
    private final JetStreamManagement management;
    private final io.nats.client.JetStream client;
    private final String stream, durable, generation;

    record Stream(String instance, long first, long last) {}

    NatsIngressStream(Config.Source source, String durable, String generation) throws Exception {
        var target = new PipelineConfig.Target();
        target.url = source.natsJetStream.url;
        target.username = source.username;
        target.password = source.password;
        var options = new PipelineConfig.Messaging();
        options.endpoints.addAll(source.natsJetStream.endpoints);
        options.connectTimeoutMillis = 3_000;
        if (source.username == null || source.username.isEmpty()) options.token = source.password;
        stream = source.natsJetStream.stream;
        this.durable = durable;
        this.generation = generation;
        connection = JetStreamPublisher.connect(MessagePublishers.jetStreamSettings(target, options));
        try {
            var js = JetStreamOptions.builder().requestTimeout(TIMEOUT).build();
            management = connection.jetStreamManagement(js);
            client = connection.jetStream(js);
        } catch (Exception failure) {
            connection.close();
            throw failure;
        }
    }

    Stream stream() throws Exception {
        var info = management.getStreamInfo(stream);
        var config = info.getConfiguration();
        if (!stream.equals(config.getName()) || info.getCreateTime() == null || config.getStorageType() != StorageType.File
                || config.getRetentionPolicy() != RetentionPolicy.Limits || config.getMirror() != null
                || config.getSources() != null && !config.getSources().isEmpty())
            throw new IllegalStateException("NATS_SOURCE_FILE_STREAM_REQUIRED");
        var state = info.getStreamState();
        long first = Math.max(1, state.getFirstSequence()), last = state.getLastSequence();
        if (last < 0 || first - 1 > last) throw new IllegalStateException("NATS_SOURCE_SEQUENCE_INVALID");
        return new Stream(info.getCreateTime().toInstant().toString(), first, last);
    }

    ConsumerInfo consumer() throws Exception {
        try {
            return management.getConsumerInfo(stream, durable);
        } catch (JetStreamApiException missing) {
            if (missing.getApiErrorCode() == 10014) return null;
            throw missing;
        }
    }

    void checkAccount() throws Exception { management.getAccountStatistics(); }

    List<String> streamNames() throws Exception { return management.getStreamNames(); }

    void validateConsumer(NatsSourcePosition start, ConsumerInfo broker) {
        if (broker == null) {
            if (start.last() > start.origin()) throw new IllegalStateException("NATS_SOURCE_CONSUMER_MISSING");
            return;
        }
        var config = broker.getConsumerConfiguration();
        if (!generation.equals(config.getMetadata().get(GENERATION)) || !durable.equals(config.getDurable())
                || config.getDeliverPolicy() != DeliverPolicy.ByStartSequence || config.getStartSequence() != start.origin() + 1
                || config.getAckPolicy() != AckPolicy.Explicit || config.getMaxAckPending() != 1 || config.getMaxDeliver() != -1
                || config.getDeliverSubject() != null && !config.getDeliverSubject().isEmpty()
                || config.getFilterSubjects() != null && !config.getFilterSubjects().isEmpty())
            throw new IllegalStateException("NATS_SOURCE_CONSUMER_IDENTITY_CHANGED");
        if (broker.getAckFloor().getStreamSequence() > start.last())
            throw new IllegalStateException("NATS_SOURCE_CONSUMER_SEQUENCE_AHEAD");
    }

    void validateRetained(NatsSourcePosition durable, Stream actual) throws Exception {
        if (!durable.instance().equals(actual.instance())) throw new IllegalStateException("NATS_SOURCE_STREAM_CHANGED");
        if (durable.last() < actual.first() - 1 || durable.last() > actual.last())
            throw new IllegalStateException("NATS_SOURCE_RETENTION_GAP");
        if (durable.last() != durable.origin() && durable.last() >= actual.first()) {
            var retained = management.getMessage(stream, durable.last());
            if (retained.getSeq() != durable.last() || !durable.hash().equals(digest(retained.getSubject(), retained.getData())))
                throw new IllegalStateException("NATS_SOURCE_RETAINED_CONTENT_CHANGED");
        }
    }

    JetStreamSubscription open(NatsSourcePosition position) throws Exception {
        var broker = consumer();
        validateConsumer(position, broker);
        if (broker == null) {
            var requested = ConsumerConfiguration.builder().durable(durable).deliverPolicy(DeliverPolicy.ByStartSequence)
                    .startSequence(Math.addExact(position.origin(), 1)).ackPolicy(AckPolicy.Explicit).maxAckPending(1)
                    .ackWait(Duration.ofSeconds(30)).maxDeliver(-1).metadata(Map.of(GENERATION, generation)).build();
            validateConsumer(position, management.createConsumer(stream, requested));
        }
        return client.subscribe(null, PullSubscribeOptions.bind(stream, durable));
    }

    static String digest(String subject, byte[] value) {
        return Codec.sha256(Codec.encode(List.of(subject, Base64.getEncoder().encodeToString(value))));
    }

    static Exception failure(Exception error) {
        if (error instanceof JetStreamApiException broker) {
            boolean retry = broker.getErrorCode() >= 500;
            String code = retry ? "NATS_SOURCE_METADATA_UNAVAILABLE" : "NATS_SOURCE_REQUEST_REJECTED";
            if (broker.getApiErrorCode() == 10059) code = "NATS_SOURCE_STREAM_MISSING";
            if (broker.getApiErrorCode() == 10037) code = "NATS_SOURCE_RETAINED_MESSAGE_MISSING";
            return new SyncFailure(code, "NATS_CAPTURE", retry, "JetStream rejected a source operation", error, null, 0, null);
        }
        if (error instanceof TimeoutException || error instanceof IOException)
            return new SyncFailure("NATS_SOURCE_TRANSPORT_UNCONFIRMED", "NATS_CAPTURE", true,
                    "The JetStream operation was not confirmed", error, null, 0, null);
        return error;
    }

    @Override public void close() throws Exception { connection.close(); }
}

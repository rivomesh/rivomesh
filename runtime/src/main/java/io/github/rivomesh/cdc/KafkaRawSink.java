package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public final class KafkaRawSink implements SinkAdapter {
    private static final String STAGE = "KAFKA_RAW_PUBLICATION";
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);

    private final PipelineConfig.Target target;
    private final PublicationStore store;
    private final Admin sourceAdmin, destinationAdmin;
    private final KafkaProducer<byte[], byte[]> producer;
    private final KafkaIngressTransport.Topic sourceTopic, destinationTopic;

    public KafkaRawSink(PipelineConfig config, PipelineConfig.Target target, PublicationStore store) throws Exception {
        this.target = target;
        this.store = store;
        var properties = KafkaMessagePublisher.properties(target);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        sourceAdmin = Admin.create(KafkaCdcSource.connection(config.source));
        try {
            destinationAdmin = Admin.create(properties);
        } catch (Exception failure) {
            sourceAdmin.close(CLOSE_TIMEOUT);
            throw failure;
        }
        try {
            sourceTopic = KafkaIngressTransport.inspect(sourceAdmin, config.source.kafka.topic);
            destinationTopic = KafkaIngressTransport.inspect(destinationAdmin, target.messaging.topic);
            requireDistinctTopics(sourceTopic, destinationTopic);
            producer = new KafkaProducer<>(properties);
        } catch (Exception failure) {
            try {
                destinationAdmin.close(CLOSE_TIMEOUT);
            } finally {
                sourceAdmin.close(CLOSE_TIMEOUT);
            }
            throw KafkaIngressTransport.failure(STAGE, failure);
        }
    }

    static void validate(PipelineConfig.Target target) {
        var messaging = target.messaging;
        if (messaging == null || messaging.autoCreate || messaging.physicalTopic != null || messaging.kafkaAppend
                || messaging.recoveryNotice != null || messaging.retainPublicationAttempts || messaging.gapNotice)
            throw new IllegalArgumentException("KAFKA_RAW_TARGET_PROFILE_UNAVAILABLE");
    }

    public static void check(PipelineConfig config, PipelineConfig.Target target) throws Exception {
        try (var source = Admin.create(KafkaCdcSource.connection(config.source));
                var destination = Admin.create(KafkaMessagePublisher.connectionProperties(target))) {
            requireDistinctTopics(KafkaIngressTransport.inspect(source, config.source.kafka.topic),
                    KafkaIngressTransport.inspect(destination, target.messaging.topic));
        } catch (Exception error) {
            throw KafkaIngressTransport.failure(STAGE, error);
        }
    }

    private static void requireDistinctTopics(KafkaIngressTransport.Topic source, KafkaIngressTransport.Topic target) {
        if (source.samePhysicalTopic(target)) throw new IllegalStateException("KAFKA_RAW_TOPIC_FEEDBACK");
        if (!source.partitions().equals(target.partitions()))
            throw new IllegalStateException("KAFKA_RAW_TARGET_PARTITIONS_MISMATCH");
    }

    private void requireIdentity() throws Exception {
        var currentSource = KafkaIngressTransport.inspect(sourceAdmin, sourceTopic.name());
        var currentDestination = KafkaIngressTransport.inspect(destinationAdmin, destinationTopic.name());
        if (!sourceTopic.equals(currentSource) || !destinationTopic.equals(currentDestination))
            throw new IllegalStateException("KAFKA_RAW_PHYSICAL_TOPIC_CHANGED");
    }

    @Override public String id() { return target.id; }

    @Override public Consistency consistency() { return Consistency.AT_LEAST_ONCE_EVENTS; }

    @Override public Checkpoint activate(long epoch) throws Exception {
        try {
            var status = store.activate(epoch);
            bindIdentity(epoch);
            return status;
        } catch (Exception failure) {
            throw KafkaIngressTransport.failure(STAGE, failure);
        }
    }

    private void bindIdentity(long epoch) throws Exception {
        requireIdentity();
        store.identity(epoch, destinationTopic.identity());
    }

    @Override public Checkpoint checkpoint() throws Exception { return store.checkpoint(); }

    @Override public void prepare(long epoch, TableSchema table) throws Exception {
        if (!KafkaIngressRecord.table().id.equals(table.id))
            throw new IllegalArgumentException("KAFKA_RAW_RECORD_REQUIRED");
        if (!store.schemaPrepared(table)) store.schemaPrepared(epoch, table);
    }

    @Override public void apply(long epoch, long sequence, SourceTransaction transaction) throws Exception {
        var checkpoint = store.checkpoint();
        if (checkpoint.epoch != epoch) throw new JdbcJournal.Fenced();
        if (checkpoint.sequence == sequence) {
            checkpoint.requireTransaction(sequence, transaction);
            return;
        }
        if (sequence != Math.addExact(checkpoint.sequence, 1))
            throw new IllegalStateException("KAFKA_RAW_PUBLICATION_SEQUENCE_CHANGED");
        var record = KafkaIngressRecord.from(transaction);
        if (!sourceTopic.cluster().equals(record.cluster()) || !sourceTopic.id().equals(record.topicId())
                || !sourceTopic.name().equals(record.topic()) || !sourceTopic.partitions().contains(record.partition()))
            throw new IllegalStateException("KAFKA_RAW_SOURCE_IDENTITY_MISMATCH");
        try {
            store.check(epoch);
            requireIdentity();
            var outgoing = new ProducerRecord<byte[], byte[]>(destinationTopic.name(), record.partition(),
                    record.timestamp(), record.key(), record.value(), record.headers());
            var acknowledged = producer.send(outgoing).get(target.messaging.requestTimeoutMillis, TimeUnit.MILLISECONDS);
            if (!acknowledged.hasOffset() || !destinationTopic.name().equals(acknowledged.topic())
                    || acknowledged.partition() != record.partition())
                throw new IllegalStateException("KAFKA_RAW_ACKNOWLEDGMENT_INVALID");
            requireIdentity();
            store.committed(epoch, sequence, transaction.id, Codec.sha256(Codec.encode(transaction)));
        } catch (Exception failure) {
            throw KafkaIngressTransport.failure(STAGE, failure);
        }
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot) {
        throw snapshotUnsupported();
    }

    @Override public void snapshotPart(long epoch, TableSchema table, String snapshotId, Journal.SnapshotPart part) {
        throw snapshotUnsupported();
    }

    @Override public void finishSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot) {
        throw snapshotUnsupported();
    }

    private static UnsupportedOperationException snapshotUnsupported() {
        return new UnsupportedOperationException("KAFKA_RAW_SNAPSHOT_UNSUPPORTED");
    }

    @Override public Map<String, Object> diagnostics() throws Exception {
        return Map.of("consistency", consistency().name(), "topic", destinationTopic.name(),
                "partitions", destinationTopic.partitions().size(), "sequence", checkpoint().sequence);
    }

    @Override public void close() {
        try {
            producer.close(CLOSE_TIMEOUT);
        } finally {
            try {
                destinationAdmin.close(CLOSE_TIMEOUT);
            } finally {
                sourceAdmin.close(CLOSE_TIMEOUT);
            }
        }
    }
}

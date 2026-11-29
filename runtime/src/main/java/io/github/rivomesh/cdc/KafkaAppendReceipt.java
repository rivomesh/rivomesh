package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.kafka.notice.TopicIdBusinessPublisher;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Records the first native message and verifies the last confirmed offset before resuming. */
final class KafkaAppendReceipt implements AutoCloseable {
    private static final String FORMAT = "KAFKA_APPEND_OFFSET_V1";
    private static final String START = "PUBLICATION_START";
    private static final String BINDING = "rivomesh_append_binding";

    record Progress(String format, String topicId, long offset, String sha256) {}
    private record Start(String kind, String binding) {}

    private final PipelineConfig.Target target;
    private final Admin admin;
    private final String binding;
    private final TopicPartition partition;
    private KafkaConsumer<String, byte[]> reader;
    private Progress confirmed;

    KafkaAppendReceipt(PipelineConfig.Target target, Admin admin, String binding) throws SyncFailure {
        if (binding == null || !binding.matches("rivomesh:[a-f0-9]{64}")) throw invalid();
        this.target = target;
        this.admin = admin;
        this.binding = binding;
        partition = new TopicPartition(target.messaging.topic, 0);
    }

    String progress() {
        return confirmed == null ? null : Codec.encode(confirmed);
    }

    void restore(String progress) throws Exception {
        if (progress == null) return;
        Progress restored = Codec.decode(progress, Progress.class);
        if (restored == null || !FORMAT.equals(restored.format) || !topicId().equals(restored.topicId)
                || restored.offset < 0 || restored.sha256 == null || !restored.sha256.matches("[a-f0-9]{64}")) throw invalid();
        confirmed = restored;
    }

    void prepare(TopicIdBusinessPublisher publisher) throws Exception {
        if (confirmed != null) {
            verify();
            return;
        }
        long deadline = deadline();
        long first = offset(OffsetSpec.earliest(), deadline);
        long last = offset(OffsetSpec.latest(), deadline);
        if (first != 0 || last < 0 || last > 1) throw used();
        var headers = Map.of("rivomesh_kind", START, BINDING, binding);
        byte[] body = Codec.encode(new Start(START, binding)).getBytes(StandardCharsets.UTF_8);
        if (last == 0) {
            var sent = publisher.publish(List.of(new TopicIdBusinessPublisher.Wire(binding, body, headers)),
                    target.messaging.requestTimeoutMillis);
            if (sent.size() != 1 || sent.getFirst().offset() != 0) throw used();
            deadline = deadline();
        }
        String digest = digest(binding, body, START, binding, null, null);
        if (!digest.equals(digest(read(0, deadline))) || offset(OffsetSpec.latest(),deadline) != 1) throw used();
        confirmed = new Progress(FORMAT, topicId(), 0, digest);
    }

    void verify() throws Exception {
        if (confirmed == null) throw invalid();
        long deadline = deadline();
        if (offset(OffsetSpec.earliest(), deadline) > confirmed.offset
                || offset(OffsetSpec.latest(), deadline) <= confirmed.offset
                || !confirmed.sha256.equals(digest(read(confirmed.offset, deadline)))) throw invalid();
    }

    void confirmed(long offset, ConfirmedPublisher.Message message) throws SyncFailure {
        if (confirmed == null || offset <= confirmed.offset) throw invalid();
        confirmed = new Progress(FORMAT, topicId(), offset,
                digest(message.key, message.body, message.headers.get("rivomesh_kind"), null,
                        message.headers.get("rivomesh_event_id"), message.destination));
    }

    private long offset(OffsetSpec which, long deadline) throws Exception {
        var pending = admin.listOffsets(Map.of(partition, which)).partitionResult(partition);
        return pending.get(remainingMillis(deadline), TimeUnit.MILLISECONDS).offset();
    }

    private ConsumerRecord<String, byte[]> read(long offset, long deadline) throws Exception {
        if (reader == null) {
            var settings = KafkaMessagePublisher.connectionProperties(target);
            settings.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
            settings.setProperty("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
            settings.setProperty("enable.auto.commit", "false");
            settings.setProperty("allow.auto.create.topics", "false");
            settings.setProperty("auto.offset.reset", "none");
            settings.setProperty("max.poll.records", "4");
            String fetchLimit = Integer.toString(target.messaging.maxMessageBytes + 4096);
            settings.setProperty("fetch.max.bytes", fetchLimit);
            settings.setProperty("max.partition.fetch.bytes", fetchLimit);
            reader = new KafkaConsumer<>(settings);
            reader.assign(List.of(partition));
        }
        reader.seek(partition, offset);
        for (;;) {
            var records = reader.poll(Duration.ofMillis(Math.min(150, remainingMillis(deadline))));
            for (var record : records.records(partition)) {
                if (record.offset() != offset) throw invalid();
                return record;
            }
        }
    }

    private static String digest(ConsumerRecord<String, byte[]> record) throws SyncFailure {
        Headers headers = record.headers();
        return digest(record.key(), record.value(), header(headers, "rivomesh_kind"), header(headers, BINDING),
                header(headers, "rivomesh_event_id"), header(headers, "rivomesh_channel"));
    }

    private static String digest(String key, byte[] body, String kind, String binding, String event, String channel) throws SyncFailure {
        if (body == null) throw invalid();
        return Codec.sha256(Codec.encode(java.util.Arrays.asList(key, Codec.sha256(body), kind, binding, event, channel)));
    }

    private static String header(Headers headers, String name) {
        var header = headers.lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private long deadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(target.messaging.requestTimeoutMillis);
    }

    private static long remainingMillis(long deadline) throws java.util.concurrent.TimeoutException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) throw new java.util.concurrent.TimeoutException("KAFKA_APPEND_RECEIPT_READ_PENDING");
        return Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining));
    }

    private String topicId() {
        return target.messaging.physicalTopic.topicId();
    }

    private static SyncFailure used() {
        return new SyncFailure("KAFKA_FIXED_TOPIC_NONEMPTY", "MESSAGE_PUBLICATION", false,
                "The partition already contains records outside this subscription start.");
    }

    private static SyncFailure invalid() {
        return new SyncFailure("KAFKA_APPEND_RECEIPT_CHANGED", "MESSAGE_PUBLICATION", false,
                "The saved Kafka append receipt is missing or changed.");
    }

    @Override public void close() {
        if (reader != null) reader.close(Duration.ofMillis(200));
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.kafka.notice.TopicIdBusinessPublisher;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Binds the topic owner and exact last confirmed record of each physical partition. */
final class KafkaPartitionReceipt implements AutoCloseable {
    private static final String FORMAT = "KAFKA_PARTITION_CUT_V1";
    private static final String START = "PUBLICATION_START";
    private static final String BINDING = "rivomesh_append_binding";
    private static final int DIGEST_BYTES = 32;
    private static final int ENTRY_BYTES = Long.BYTES + DIGEST_BYTES;

    private record Witness(long offset, String digest) {}
    private record Progress(String format, String topicId, String vector) {}
    private record Start(String kind, String binding) {}

    private final KafkaMessagePublisher.Settings target;
    private final Admin admin;
    private final String binding;
    private final byte[] marker;
    private final String markerDigest;
    private KafkaReceiptReader reader;
    private String topicId;
    private Witness[] cut;

    KafkaPartitionReceipt(KafkaMessagePublisher.Settings target, Admin admin, String binding) throws SyncFailure {
        if (binding == null || !binding.matches("rivomesh:[a-f0-9]{64}")) throw changed();
        this.target = target;
        this.admin = admin;
        this.binding = binding;
        marker = Codec.encode(new Start(START, binding)).getBytes(StandardCharsets.UTF_8);
        markerDigest = KafkaAppendReceipt.digest(binding, marker, START, binding, null, null);
    }

    void bind(String currentTopicId) throws SyncFailure {
        if (topicId != null && !topicId.equals(currentTopicId)) throw changed();
        topicId = currentTopicId;
    }

    String progress() {
        if (cut == null) return null;
        ByteBuffer vector = ByteBuffer.allocate(cut.length * ENTRY_BYTES);
        for (var record : cut) {
            vector.putLong(record == null ? -1 : record.offset);
            vector.put(record == null ? new byte[DIGEST_BYTES] : HexFormat.of().parseHex(record.digest));
        }
        return Codec.encode(new Progress(FORMAT, topicId, Base64.getUrlEncoder().withoutPadding().encodeToString(vector.array())));
    }

    void restore(String token) throws Exception {
        if (token == null) return;
        try {
            Progress receipt = Codec.decode(token, Progress.class);
            if (receipt == null || !FORMAT.equals(receipt.format) || !receipt.topicId.matches("[A-Za-z0-9_-]{22}"))
                throw changed();
            var encoded = Base64.getUrlDecoder().decode(receipt.vector);
            if (encoded.length != target.partitions() * ENTRY_BYTES) throw changed();
            var vector = ByteBuffer.wrap(encoded);
            var restored = new Witness[target.partitions()];
            for (int partition = 0; partition < restored.length; partition++) {
                long offset = vector.getLong();
                byte[] digest = new byte[DIGEST_BYTES];
                vector.get(digest);
                if (offset >= 0) restored[partition] = new Witness(offset, HexFormat.of().formatHex(digest));
                else if (offset != -1 || !java.util.Arrays.equals(digest, new byte[DIGEST_BYTES])) throw changed();
            }
            if (restored[0] == null) throw changed();
            bind(receipt.topicId);
            cut = restored;
        } catch (IllegalArgumentException | NullPointerException invalid) {
            throw changed();
        }
    }

    void prepare(TopicIdBusinessPublisher publisher) throws Exception {
        if (cut != null) {
            verify();
            return;
        }
        long deadline = deadline();
        var last = offsets(OffsetSpec.latest(), deadline);
        var first = offsets(OffsetSpec.earliest(), deadline);
        if (first.values().stream().anyMatch(offset -> offset != 0)
                || last.entrySet().stream().anyMatch(entry -> entry.getValue() > (entry.getKey().partition() == 0 ? 1 : 0)))
            throw used();
        if (last.get(partition(0)) == 0) {
            var sent = publisher.publish(List.of(new TopicIdBusinessPublisher.Wire(binding, marker,
                    Map.of("rivomesh_kind", START, BINDING, binding))), target.requestTimeoutMillis());
            if (sent.getFirst().offset() != 0) throw used();
        }
        verifyMarker(deadline());
        last = offsets(OffsetSpec.latest(), deadline());
        if (last.get(partition(0)) != 1 || last.entrySet().stream()
                .anyMatch(entry -> entry.getKey().partition() != 0 && entry.getValue() != 0)) throw used();
        cut = new Witness[target.partitions()];
        cut[0] = new Witness(0, markerDigest);
    }

    private void verifyMarker(long deadline) throws Exception {
        var record = read(Map.of(partition(0), 0L), deadline).get(partition(0));
        if (record == null || !markerDigest.equals(KafkaAppendReceipt.digest(record))) throw changed();
    }

    void verify() throws Exception {
        if (cut == null) throw changed();
        long deadline = deadline();
        var first = offsets(OffsetSpec.earliest(), deadline);
        var last = offsets(OffsetSpec.latest(), deadline);
        if (first.get(partition(0)) != 0) throw changed();
        var positions = new HashMap<TopicPartition, Long>();
        for (int index = 0; index < cut.length; index++) {
            var witness = cut[index];
            if (witness == null) continue;
            var physical = partition(index);
            if (first.get(physical) > witness.offset || last.get(physical) <= witness.offset) throw changed();
            positions.put(physical, witness.offset);
        }
        var records = read(positions, deadline);
        for (var physical : positions.keySet()) {
            var record = records.get(physical);
            if (record == null || !cut[physical.partition()].digest.equals(KafkaAppendReceipt.digest(record))) throw changed();
        }
        if (cut[0].offset != 0) verifyMarker(deadline);
    }

    void confirmed(List<TopicIdBusinessPublisher.Offset> offsets, List<TopicIdBusinessPublisher.Wire> batch) throws Exception {
        var next = cut.clone();
        for (int index = 0; index < offsets.size(); index++) {
            var nativePosition = offsets.get(index);
            int partition = nativePosition.partition();
            var wire = batch.get(index);
            Witness previous = next[partition];
            if (nativePosition.offset() < 0 || previous != null && nativePosition.offset() <= previous.offset) throw changed();
            var headers = wire.headers();
            next[partition] = new Witness(nativePosition.offset(), KafkaAppendReceipt.digest(wire.key(), wire.body(),
                    headers.get("rivomesh_kind"), null, headers.get("rivomesh_event_id"), headers.get("rivomesh_channel")));
        }
        cut = next;
    }

    private Map<TopicPartition, Long> offsets(OffsetSpec spec, long deadline) throws Exception {
        var request = new HashMap<TopicPartition, OffsetSpec>();
        for (int index = 0; index < target.partitions(); index++) request.put(partition(index), spec);
        var results = admin.listOffsets(request).all().get(KafkaReceiptReader.remainingMillis(deadline), TimeUnit.MILLISECONDS);
        var positions = new HashMap<TopicPartition, Long>();
        for (var entry : results.entrySet()) {
            long offset = entry.getValue().offset();
            if (offset < 0) throw changed();
            positions.put(entry.getKey(), offset);
        }
        return positions;
    }

    private Map<TopicPartition, org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]>> read(
            Map<TopicPartition, Long> offsets, long deadline) throws Exception {
        if (reader == null) reader = new KafkaReceiptReader(target);
        try {
            return reader.read(offsets, deadline);
        } catch (OffsetOutOfRangeException invalid) {
            throw changed();
        }
    }

    private long deadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(target.requestTimeoutMillis());
    }

    private TopicPartition partition(int index) {
        return new TopicPartition(target.topic(), index);
    }

    private static SyncFailure used() {
        return new SyncFailure("KAFKA_PARTITION_TOPIC_NONEMPTY", "MESSAGE_PUBLICATION", false,
                "The dedicated topic contains records outside this subscription start.");
    }

    private static SyncFailure changed() {
        return new SyncFailure("KAFKA_PARTITION_RECEIPT_CHANGED", "MESSAGE_PUBLICATION", false,
                "The saved Kafka partition receipt is missing or changed.");
    }

    @Override public void close() { if (reader != null) reader.close(); }
}

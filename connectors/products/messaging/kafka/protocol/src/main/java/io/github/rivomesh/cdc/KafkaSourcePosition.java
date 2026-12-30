package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.SourcePosition;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.IntStream;

record KafkaSourcePosition(String sourceId, String group, KafkaIngressTransport.Topic topic,
                           Map<Integer, Long> origin, Map<Integer, Long> next) implements MessageCaptureSource.Position<KafkaSourcePosition> {
    KafkaSourcePosition {
        origin = Collections.unmodifiableMap(new TreeMap<>(origin));
        next = Collections.unmodifiableMap(new TreeMap<>(next));
    }

    @Override public SourcePosition encode() {
        Map<String, String> payload = new TreeMap<>();
        payload.put("cluster", topic.cluster());
        payload.put("topicId", topic.id());
        payload.put("topic", topic.name());
        payload.put("group", group);
        payload.put("partitionCount", String.valueOf(topic.partitions().size()));
        for (int partition : topic.partitions()) {
            payload.put("origin." + partition, String.valueOf(origin.get(partition)));
            payload.put("next." + partition, String.valueOf(next.get(partition)));
        }
        return new SourcePosition(1, "KAFKA", sourceId, payload);
    }

    static KafkaSourcePosition decode(SourcePosition position, String sourceId, String name, String group) {
        if (position == null || !"KAFKA".equals(position.getSourceType()) || !sourceId.equals(position.getSourceId()))
            throw new IllegalArgumentException("KAFKA_SOURCE_POSITION_IDENTITY_MISMATCH");
        position.requireSupportedFormat();
        Map<String, String> payload = position.getPayload();
        if (!group.equals(payload.get("group")) || !name.equals(payload.get("topic"))
                || !nativeId(payload.get("cluster"), "[A-Za-z0-9_-]{1,128}")
                || !nativeId(payload.get("topicId"), "[A-Za-z0-9_-]{22}"))
            throw new IllegalArgumentException("KAFKA_SOURCE_POSITION_IDENTITY_MISMATCH");
        long count = offset(payload.get("partitionCount"));
        if (count < 1 || count > KafkaIngressTransport.MAX_PARTITIONS || payload.size() != 5 + 2 * count)
            throw invalid();
        List<Integer> partitions = IntStream.range(0, (int) count).boxed().toList();
        Map<Integer, Long> origin = new TreeMap<>(), next = new TreeMap<>();
        for (int partition : partitions) {
            long initial = offset(payload.get("origin." + partition));
            long current = offset(payload.get("next." + partition));
            if (current < initial) throw invalid();
            origin.put(partition, initial);
            next.put(partition, current);
        }
        return new KafkaSourcePosition(sourceId, group,
                new KafkaIngressTransport.Topic(payload.get("cluster"), payload.get("topicId"), name, partitions),
                origin, next);
    }

    private static boolean nativeId(String value, String pattern) {
        return value != null && value.matches(pattern);
    }

    private static long offset(String value) {
        return MessageSourceProvider.parseSequence(value, KafkaSourcePosition::invalid);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("KAFKA_SOURCE_POSITION_INVALID");
    }

    @Override public KafkaSourcePosition initial() {
        return new KafkaSourcePosition(sourceId, group, topic, origin, origin);
    }

    KafkaSourcePosition following(int partition, long offset) {
        Long expected = next.get(partition);
        if (expected == null || offset < expected) throw new IllegalStateException("KAFKA_SOURCE_RECORD_BEFORE_CURSOR");
        Map<Integer, Long> advanced = new TreeMap<>(next);
        advanced.put(partition, Math.addExact(offset, 1));
        return new KafkaSourcePosition(sourceId, group, topic, origin, advanced);
    }

    String transactionId(int partition, long offset) {
        return "kafka:" + topic.id() + ":" + partition + ":" + offset;
    }

    @Override public boolean includes(String id) {
        if (id == null) return false;
        String[] fields = id.split(":", -1);
        if (fields.length != 4 || !"kafka".equals(fields[0]) || !topic.id().equals(fields[1])) return false;
        long partition = offset(fields[2]);
        long record = offset(fields[3]);
        Long following = partition > Integer.MAX_VALUE ? null : next.get((int) partition);
        return following != null && record < following;
    }

    @Override public boolean covers(KafkaSourcePosition required) {
        return topic.equals(required.topic) && origin.equals(required.origin)
                && topic.partitions().stream().allMatch(p -> next.get(p) >= required.next.get(p));
    }
}

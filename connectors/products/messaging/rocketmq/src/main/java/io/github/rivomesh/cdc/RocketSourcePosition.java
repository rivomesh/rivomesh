package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.rocketmq.RocketIngressTransport.Record;

import java.util.Map;

record RocketSourcePosition(String sourceId, String topic, String broker, String group, long origin, long next,
                            long anchorOffset, long anchorPhysical, String anchorHash, long lastPhysical, String lastHash) implements MessageCaptureSource.Position<RocketSourcePosition> {
    @Override public SourcePosition encode() {
        return new SourcePosition(1, "ROCKETMQ", sourceId, Map.of("topic", topic, "broker", broker, "group", group,
                "origin", Long.toString(origin), "next", Long.toString(next), "anchorOffset", Long.toString(anchorOffset),
                "anchorPhysical", Long.toString(anchorPhysical), "anchorHash", anchorHash,
                "lastPhysical", Long.toString(lastPhysical), "lastHash", lastHash));
    }

    static RocketSourcePosition decode(SourcePosition position, String sourceId, String topic, String broker, String group) {
        if (position == null || !"ROCKETMQ".equals(position.getSourceType()) || !sourceId.equals(position.getSourceId()))
            throw invalid();
        position.requireSupportedFormat();
        var payload = position.getPayload();
        String anchorHash = payload.get("anchorHash"), lastHash = payload.get("lastHash");
        if (payload.size() != 10 || !topic.equals(payload.get("topic")) || !broker.equals(payload.get("broker"))
                || !group.equals(payload.get("group")) || !hash(anchorHash) || lastHash == null)
            throw invalid();
        long origin = number(payload.get("origin")), next = number(payload.get("next"));
        long first = number(payload.get("anchorOffset")), physical = number(payload.get("anchorPhysical"));
        String lastPhysical = payload.get("lastPhysical");
        if (origin < first || next < origin || (origin == next
                ? !lastHash.isEmpty() || !"-1".equals(lastPhysical) : !hash(lastHash)))
            throw invalid();
        return new RocketSourcePosition(sourceId, topic, broker, group, origin, next, first, physical, anchorHash,
                origin == next ? -1 : number(lastPhysical), lastHash);
    }

    static String digest(Record stored) {
        return Codec.sha256(Codec.encode(stored));
    }

    @Override public RocketSourcePosition initial() {
        return new RocketSourcePosition(sourceId, topic, broker, group, origin, origin, anchorOffset,
                anchorPhysical, anchorHash, -1, "");
    }

    RocketSourcePosition following(Record message) {
        if (message.offset() != next) throw new IllegalStateException("ROCKETMQ_SOURCE_OFFSET_GAP");
        return new RocketSourcePosition(sourceId, topic, broker, group, origin, Math.addExact(next, 1), anchorOffset,
                anchorPhysical, anchorHash, message.physicalOffset(), digest(message));
    }

    String transactionId(long offset) { return prefix() + offset; }

    @Override public boolean includes(String token) { return token != null && token.startsWith(prefix()) && number(token.substring(prefix().length())) < next; }

    private String prefix() {
        return "rocketmq:" + Codec.sha256(broker + "\u0000" + topic + "\u0000" + anchorHash) + ":";
    }

    @Override public boolean covers(RocketSourcePosition required) { return initial().equals(required.initial()) && next >= required.next; }

    void requireAnchor(Record stored) {
        if (stored.offset() != anchorOffset || stored.physicalOffset() != anchorPhysical || !anchorHash.equals(digest(stored)))
            throw new IllegalStateException("ROCKETMQ_SOURCE_ANCHOR_CHANGED");
    }

    void requireLast(Record stored) {
        if (stored.offset() != next - 1 || stored.physicalOffset() != lastPhysical || !lastHash.equals(digest(stored)))
            throw new IllegalStateException("ROCKETMQ_SOURCE_CONFIRMED_HISTORY_CHANGED");
    }

    private static long number(String value) {
        return MessageSourceProvider.parseSequence(value, RocketSourcePosition::invalid);
    }

    private static boolean hash(String value) { return value != null && value.matches("[a-f0-9]{64}"); }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("ROCKETMQ_SOURCE_POSITION_INVALID"); }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;

import java.util.Map;

record RedisStreamPosition(String sourceId, String stream, String group, String anchor, long deleted,
                           Id origin, Id last) implements MessageCaptureSource.Position<RedisStreamPosition> {
    private static final String TYPE = "REDIS_STREAMS";

    record Id(long time, long sequence) implements Comparable<Id> {
        static final Id ZERO = new Id(0, 0);

        static Id parse(String value) {
            if (value != null && value.matches("(0|[1-9][0-9]{0,19})-(0|[1-9][0-9]{0,19})")) {
                int separator = value.indexOf('-');
                try {
                    return new Id(Long.parseUnsignedLong(value.substring(0, separator)),
                            Long.parseUnsignedLong(value.substring(separator + 1)));
                } catch (NumberFormatException outsideRange) {
                    throw invalid();
                }
            }
            throw invalid();
        }

        @Override public String toString() {
            return Long.toUnsignedString(time) + "-" + Long.toUnsignedString(sequence);
        }

        @Override public int compareTo(Id other) {
            int timeOrder = Long.compareUnsigned(time, other.time);
            return timeOrder == 0 ? Long.compareUnsigned(sequence, other.sequence) : timeOrder;
        }
    }

    @Override public SourcePosition encode() {
        return new SourcePosition(1, TYPE, sourceId, Map.of("stream", stream, "group", group, "anchor", anchor,
                "deleted", Long.toString(deleted), "origin", origin.toString(), "last", last.toString()));
    }

    static RedisStreamPosition decode(SourcePosition source, String sourceId, String stream, String group) {
        if (source == null || !TYPE.equals(source.getSourceType()) || !sourceId.equals(source.getSourceId()))
            throw invalid();
        source.requireSupportedFormat();
        var payload = source.getPayload();
        String anchor = payload.get("anchor"), count = payload.get("deleted");
        if (payload.size() != 6 || !stream.equals(payload.get("stream")) || !group.equals(payload.get("group"))
                || anchor == null || !anchor.matches("[a-f0-9]{64}")
                || count == null || !count.matches("0|[1-9][0-9]{0,18}"))
            throw invalid();
        Id start = Id.parse(payload.get("origin")), last = Id.parse(payload.get("last"));
        if (last.compareTo(start) < 0) throw invalid();
        try {
            return new RedisStreamPosition(sourceId, stream, group, anchor, Long.parseLong(count), start, last);
        } catch (NumberFormatException outsideRange) {
            throw invalid();
        }
    }

    @Override public RedisStreamPosition initial() {
        return new RedisStreamPosition(sourceId, stream, group, anchor, deleted, origin, origin);
    }

    RedisStreamPosition following(Id id) {
        if (id.compareTo(last) <= 0) throw invalid();
        return new RedisStreamPosition(sourceId, stream, group, anchor, deleted, origin, id);
    }

    String transactionId(Id id) {
        return "redis:" + anchor + ":" + id;
    }

    @Override public boolean includes(String token) {
        String prefix = "redis:" + anchor + ":";
        return token != null && token.startsWith(prefix)
                && Id.parse(token.substring(prefix.length())).compareTo(last) <= 0;
    }

    @Override public boolean covers(RedisStreamPosition required) {
        return initial().equals(required.initial()) && last.compareTo(required.last) >= 0;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("REDIS_SOURCE_POSITION_INVALID");
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;

import java.util.Map;

record RabbitStreamPosition(String sourceId, String stream, String consumer, long first, long last, String bodyHash) implements MessageCaptureSource.Position<RabbitStreamPosition> {
    private static final String TYPE = "RABBITMQ_STREAM";

    RabbitStreamPosition {
        if (first < 0 || first == Long.MAX_VALUE || last < first - 1 || last == Long.MAX_VALUE
                || bodyHash == null || (last < first ? !bodyHash.isEmpty() : !bodyHash.matches("[a-f0-9]{64}")))
            throw invalid();
    }

    @Override public SourcePosition encode() {
        return new SourcePosition(1, TYPE, sourceId, Map.of("stream", stream, "consumer", consumer,
                "first", Long.toString(first), "last", Long.toString(last), "bodyHash", bodyHash));
    }

    static RabbitStreamPosition decode(SourcePosition value, String sourceId, String stream, String consumer) {
        if (value == null || !TYPE.equals(value.getSourceType()) || !sourceId.equals(value.getSourceId())) throw invalid();
        value.requireSupportedFormat();
        var payload = value.getPayload();
        if (payload.size() != 5 || !stream.equals(payload.get("stream")) || !consumer.equals(payload.get("consumer"))) throw invalid();
        return new RabbitStreamPosition(sourceId, stream, consumer, number(payload.get("first")), number(payload.get("last")),
                payload.get("bodyHash"));
    }

    @Override public RabbitStreamPosition initial() {
        return new RabbitStreamPosition(sourceId, stream, consumer, first, first - 1, "");
    }

    RabbitStreamPosition following(long offset, String hash) {
        if (offset <= last) throw invalid();
        return new RabbitStreamPosition(sourceId, stream, consumer, first, offset, hash);
    }

    String transactionId(long offset) { return "rabbitstream:" + consumer + ":" + offset; }

    @Override public boolean includes(String transaction) {
        String prefix = "rabbitstream:" + consumer + ":";
        if (transaction == null || !transaction.startsWith(prefix)) return false;
        long offset = number(transaction.substring(prefix.length()));
        return offset >= first && offset <= last;
    }

    @Override public boolean covers(RabbitStreamPosition previous) {
        return initial().equals(previous.initial()) && last >= previous.last
                && (last > previous.last || bodyHash.equals(previous.bodyHash));
    }

    private static long number(String text) {
        if (text == null || !text.matches("-1|0|[1-9][0-9]{0,18}")) throw invalid();
        try { return Long.parseLong(text); }
        catch (NumberFormatException invalid) { throw invalid(); }
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("RABBIT_STREAM_SOURCE_POSITION_INVALID"); }
}

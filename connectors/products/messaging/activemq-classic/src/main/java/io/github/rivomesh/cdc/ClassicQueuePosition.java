package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.SourcePosition;

import java.util.Map;

record ClassicQueuePosition(String sourceId, String queue, String marker, long last, String digest) implements MessageCaptureSource.Position<ClassicQueuePosition> {
    private static final String TYPE = "ACTIVEMQ_CLASSIC";

    ClassicQueuePosition {
        if (marker == null || !marker.matches("[a-f0-9]{64}") || last < 0 || last == Long.MAX_VALUE
                || digest == null || (last == 0 ? !digest.isEmpty() : !digest.matches("[a-f0-9]{64}")))
            throw invalid();
    }

    @Override public SourcePosition encode() {
        return new SourcePosition(1, TYPE, sourceId, Map.of("queue", queue, "marker", marker,
                "last", Long.toString(last), "digest", digest));
    }

    static ClassicQueuePosition decode(SourcePosition position, String sourceId, String queue) {
        if (position == null || !TYPE.equals(position.getSourceType()) || !sourceId.equals(position.getSourceId())) throw invalid();
        position.requireSupportedFormat();
        var payload = position.getPayload();
        if (payload.size() != 4 || !queue.equals(payload.get("queue"))) throw invalid();
        return new ClassicQueuePosition(sourceId, queue, payload.get("marker"), number(payload.get("last")), payload.get("digest"));
    }

    @Override public ClassicQueuePosition initial() { return new ClassicQueuePosition(sourceId, queue, marker, 0, ""); }

    ClassicQueuePosition following(long sequence, String witness) {
        if (sequence != last + 1) throw new IllegalStateException("CLASSIC_SOURCE_SEQUENCE_GAP");
        return new ClassicQueuePosition(sourceId, queue, marker, sequence, witness);
    }

    String transactionId() { return prefix() + last; }

    @Override public boolean includes(String transaction) {
        String prefix = prefix();
        if (transaction == null || !transaction.startsWith(prefix)) return false;
        long sequence = number(transaction.substring(prefix.length()));
        return sequence > 0 && sequence <= last;
    }

    private String prefix() { return "classic-ingress:" + marker + ":"; }

    @Override public boolean covers(ClassicQueuePosition previous) {
        return initial().equals(previous.initial()) && last >= previous.last
                && (last > previous.last || digest.equals(previous.digest));
    }

    private static long number(String value) {
        return MessageSourceProvider.parseSequence(value, ClassicQueuePosition::invalid);
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("CLASSIC_SOURCE_POSITION_INVALID"); }
}

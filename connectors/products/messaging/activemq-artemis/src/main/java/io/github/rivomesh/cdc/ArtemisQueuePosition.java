package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.SourcePosition;

import java.util.Map;

record ArtemisQueuePosition(String sourceId, String queue, String identity, long last, String digest) implements MessageCaptureSource.Position<ArtemisQueuePosition> {
    private static final String TYPE = "ACTIVEMQ_ARTEMIS";

    ArtemisQueuePosition {
        if (identity == null || !identity.matches("[A-Za-z0-9_.-]{1,128}:[1-9][0-9]{0,18}")
                || last < 0 || digest == null || (last == 0 ? !digest.isEmpty() : !digest.matches("[a-f0-9]{64}")))
            throw invalid();
    }

    @Override public SourcePosition encode() {
        return new SourcePosition(1, TYPE, sourceId, Map.of("queue", queue, "identity", identity,
                "last", Long.toString(last), "digest", digest));
    }

    static ArtemisQueuePosition decode(SourcePosition position, String sourceId, String queue) {
        if (position == null || !TYPE.equals(position.getSourceType()) || !sourceId.equals(position.getSourceId())) throw invalid();
        position.requireSupportedFormat();
        var payload = position.getPayload();
        if (payload.size() != 4 || !queue.equals(payload.get("queue"))) throw invalid();
        return new ArtemisQueuePosition(sourceId, queue, payload.get("identity"), number(payload.get("last")), payload.get("digest"));
    }

    @Override public ArtemisQueuePosition initial() { return new ArtemisQueuePosition(sourceId, queue, identity, 0, ""); }

    ArtemisQueuePosition following(long id, String bodyHash) {
        if (id <= last) throw invalid();
        return new ArtemisQueuePosition(sourceId, queue, identity, id, bodyHash);
    }

    String transactionId() { return prefix() + last; }

    @Override public boolean includes(String transaction) {
        String prefix = prefix();
        return transaction != null && transaction.startsWith(prefix) && number(transaction.substring(prefix.length())) <= last;
    }

    private String prefix() { return "artemis-ingress:" + identity + ":"; }

    @Override public boolean covers(ArtemisQueuePosition previous) {
        return initial().equals(previous.initial()) && last >= previous.last
                && (last > previous.last || digest.equals(previous.digest));
    }

    private static long number(String value) {
        return MessageSourceProvider.parseSequence(value, ArtemisQueuePosition::invalid);
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("ARTEMIS_SOURCE_POSITION_INVALID"); }
}

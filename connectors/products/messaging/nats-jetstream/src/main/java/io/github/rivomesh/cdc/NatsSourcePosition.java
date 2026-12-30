package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.SourcePosition;

import java.time.Instant;
import java.util.Map;

record NatsSourcePosition(String sourceId, String stream, String consumer, String instance,
                          long origin, long last, String hash) implements MessageCaptureSource.Position<NatsSourcePosition> {
    @Override public SourcePosition encode() {
        return new SourcePosition(1, "NATS_JETSTREAM", sourceId, Map.of("stream", stream, "consumer", consumer,
                "instance", instance, "origin", Long.toString(origin), "last", Long.toString(last), "hash", hash));
    }

    static NatsSourcePosition decode(SourcePosition value, String sourceId, String stream, String consumer) {
        if (value == null || !"NATS_JETSTREAM".equals(value.getSourceType()) || !sourceId.equals(value.getSourceId()))
            throw invalid();
        value.requireSupportedFormat();
        var payload = value.getPayload();
        String instance = payload.get("instance"), hash = payload.get("hash");
        if (payload.size() != 6 || !stream.equals(payload.get("stream")) || !consumer.equals(payload.get("consumer"))
                || instance == null || instance.length() > 40 || hash == null)
            throw invalid();
        try {
            if (!Instant.parse(instance).toString().equals(instance)) throw invalid();
        } catch (java.time.DateTimeException invalid) {
            throw invalid();
        }
        long origin = number(payload.get("origin")), last = number(payload.get("last"));
        if (last < origin || (last == origin ? !hash.isEmpty() : !hash.matches("[a-f0-9]{64}"))) throw invalid();
        return new NatsSourcePosition(sourceId, stream, consumer, instance, origin, last, hash);
    }

    @Override public NatsSourcePosition initial() { return new NatsSourcePosition(sourceId, stream, consumer, instance, origin, origin, ""); }

    NatsSourcePosition following(long sequence, String payloadHash) {
        if (sequence != Math.addExact(last, 1)) throw new IllegalStateException("NATS_SOURCE_SEQUENCE_GAP");
        return new NatsSourcePosition(sourceId, stream, consumer, instance, origin, sequence, payloadHash);
    }

    String transactionId(long sequence) {
        return prefix() + sequence;
    }

    @Override public boolean includes(String token) {
        String prefix = prefix();
        return token != null && token.startsWith(prefix) && number(token.substring(prefix.length())) <= last;
    }

    private String prefix() {
        return "jetstream:" + Codec.sha256(stream + "\u0000" + instance) + ":";
    }

    @Override public boolean covers(NatsSourcePosition required) { return initial().equals(required.initial()) && last >= required.last; }

    private static long number(String value) {
        return MessageSourceProvider.parseSequence(value, NatsSourcePosition::invalid);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("NATS_SOURCE_POSITION_INVALID");
    }
}

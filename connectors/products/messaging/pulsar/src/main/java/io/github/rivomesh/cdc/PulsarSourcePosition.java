package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.pulsar.PulsarIngressTransport.Id;

import java.util.Map;

record PulsarSourcePosition(String sourceId, String topic, String subscription, String instance, Id last, String hash) implements MessageCaptureSource.Position<PulsarSourcePosition> {
    @Override public SourcePosition encode() {
        return new SourcePosition(1, "PULSAR", sourceId, Map.of("topic", topic, "subscription", subscription,
                "instance", instance, "last", last.toString(), "hash", hash));
    }

    static PulsarSourcePosition decode(SourcePosition value, String sourceId, String topic, String subscription) {
        if (value == null || !"PULSAR".equals(value.getSourceType()) || !sourceId.equals(value.getSourceId()))
            throw invalid();
        value.requireSupportedFormat();
        var payload = value.getPayload();
        String instance = payload.get("instance"), hash = payload.get("hash");
        if (payload.size() != 5 || !topic.equals(payload.get("topic")) || !subscription.equals(payload.get("subscription"))
                || instance == null || !instance.matches("[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}") || hash == null)
            throw invalid();
        Id last = Id.parse(payload.get("last"));
        if (last.equals(Id.EARLIEST) ? !hash.isEmpty() : last.ledger() < 0 || last.entry() < 0 || !hash.matches("[a-f0-9]{64}"))
            throw invalid();
        return new PulsarSourcePosition(sourceId, topic, subscription, instance, last, hash);
    }

    @Override public PulsarSourcePosition initial() {
        return new PulsarSourcePosition(sourceId, topic, subscription, instance, Id.EARLIEST, "");
    }

    PulsarSourcePosition following(Id id, String messageHash) {
        if (id.compareTo(last) <= 0) throw invalid();
        return new PulsarSourcePosition(sourceId, topic, subscription, instance, id, messageHash);
    }

    String transactionId(Id id) {
        return "pulsar:" + instance + ":" + id;
    }

    @Override public boolean includes(String token) {
        String prefix = "pulsar:" + instance + ":";
        return token != null && token.startsWith(prefix)
                && Id.parse(token.substring(prefix.length())).compareTo(last) <= 0;
    }

    @Override public boolean covers(PulsarSourcePosition required) {
        return initial().equals(required.initial()) && last.compareTo(required.last) >= 0;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("PULSAR_SOURCE_POSITION_INVALID");
    }
}

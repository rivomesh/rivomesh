package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;

import java.util.Map;

record RabbitQueuePosition(String sourceId, String queue, String instance, String messageId) implements MessageCaptureSource.Position<RabbitQueuePosition> {
    @Override public SourcePosition encode() {
        return new SourcePosition(1, "RABBITMQ_QUEUE", sourceId, Map.of("queue", queue, "instance", instance, "messageId", messageId));
    }

    static RabbitQueuePosition decode(SourcePosition position, String sourceId, String queue) {
        if (position == null || !"RABBITMQ_QUEUE".equals(position.getSourceType()) || !sourceId.equals(position.getSourceId()))
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_POSITION_INVALID");
        position.requireSupportedFormat();
        var fields = position.getPayload();
        String instance = fields.get("instance"), last = fields.get("messageId");
        if (fields.size() != 3 || !queue.equals(fields.get("queue")) || !validInstance(instance)
                || last == null || !last.isEmpty() && !validMessageId(last))
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_POSITION_INVALID");
        return new RabbitQueuePosition(sourceId, queue, instance, last);
    }

    static boolean validInstance(String instance) {
        return instance != null && instance.matches("[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}");
    }

    static boolean validMessageId(String id) {
        return id != null && id.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,254}");
    }

    @Override public RabbitQueuePosition initial() { return new RabbitQueuePosition(sourceId, queue, instance, ""); }

    RabbitQueuePosition message(String id) {
        if (!validMessageId(id)) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_MESSAGE_ID_REQUIRED");
        return new RabbitQueuePosition(sourceId, queue, instance, id);
    }

    String transactionId() { return "rabbit-queue:" + instance + ":" + Codec.sha256(messageId); }

    @Override public boolean includes(String token) { return !messageId.isEmpty() && transactionId().equals(token); }

    @Override public boolean covers(RabbitQueuePosition required) {
        return initial().equals(required.initial()) && (required.messageId.isEmpty() || messageId.equals(required.messageId));
    }
}

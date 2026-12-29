package io.github.rivomesh.transport.rabbitstream;

import com.rabbitmq.stream.Producer;
import com.rabbitmq.stream.Resource;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Native publication on a dedicated stream. Recovery is managed by the task, never by an SDK resend. */
public final class RabbitStreamPublication implements AutoCloseable {
    public record Retained(byte[] body, String owner) {}

    private final RabbitStreamIngress stream;
    private final Producer producer;
    private final String binding;
    private final Duration timeout;
    private final AtomicBoolean disconnected = new AtomicBoolean();

    public RabbitStreamPublication(RabbitStreamIngress.Settings settings, String binding, int timeoutMillis)
            throws Exception {
        this.binding = Objects.requireNonNull(binding);
        timeout = Duration.ofMillis(timeoutMillis);
        stream = new RabbitStreamIngress(settings);
        try {
            stream.extent();
            producer = stream.environment().producerBuilder().stream(settings.stream()).name(binding)
                    .retryOnRecovery(false).subEntrySize(1).batchSize(1).dynamicBatch(false).maxUnconfirmedMessages(1)
                    .confirmTimeout(timeout).enqueueTimeout(timeout)
                    .listeners(event -> {
                        if (event.currentState() == Resource.State.RECOVERING || event.currentState() == Resource.State.CLOSED)
                            disconnected.set(true);
                    }).build();
        } catch (Exception failure) {
            try { stream.close(); } catch (RuntimeException closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    public Retained origin() throws Exception {
        connected();
        // RabbitMQ 4.1 may expose the first offset without a committed record offset.
        // Verify the actual first frame before accepting the producer cursor.
        var extent = stream.statistics();
        if (extent.first() == -1) return null;
        if (extent.first() != 0) throw new IllegalStateException("RABBIT_STREAM_TARGET_ORIGIN_EXPIRED");
        return retained(0);
    }

    public Retained retained(long offset) throws Exception {
        connected();
        var frame = stream.retained(offset);
        connected();
        return new Retained(frame.body(), frame.publicationBinding());
    }

    public long lastPublishingId() throws Exception {
        connected();
        long id = producer.getLastPublishingId();
        connected();
        return id;
    }

    public void send(long publishingId, String id, String route, String key, Map<String, String> headers, byte[] body)
            throws Exception {
        connected();
        var message = producer.messageBuilder().publishingId(publishingId)
                .properties().messageId(id).subject(route).contentType("application/json").messageBuilder();
        var properties = message.applicationProperties();
        headers.forEach(properties::entry);
        properties.entry(RabbitStreamIngress.PUBLICATION_BINDING, binding);
        if (key != null) properties.entry("rivomesh_key", key);
        var confirmed = new CompletableFuture<Boolean>();
        producer.send(message.addData(body).build(), status -> confirmed.complete(status.isConfirmed()));
        if (!confirmed.get(timeout.toMillis(), TimeUnit.MILLISECONDS))
            throw new TimeoutException("RABBIT_STREAM_TARGET_CONFIRMATION_UNAVAILABLE");
        connected();
    }

    private void connected() throws java.io.IOException {
        if (disconnected.get()) throw new java.io.IOException("RABBIT_STREAM_TARGET_RECONNECT_REQUIRED");
    }

    @Override public void close() {
        try { producer.close(); } finally { stream.close(); }
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamPublication;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/** Publishes envelopes to one pre-provisioned RabbitMQ Stream with a journaled native producer cursor. */
public final class RabbitStreamMessagePublisher implements ConfirmedPublisher {
    private static final String PROFILE = "RABBIT_STREAM_NATIVE_V1";
    private final String binding;
    private final RabbitStreamPublication wire;
    private long publisherSequence;
    private String anchor, tail, progress;
    private boolean attached;

    RabbitStreamMessagePublisher(PipelineConfig.Target target, String binding) throws Exception {
        this(settings(target.url, target.username, target.password, target.messaging.stream,
                target.messaging.maxMessageBytes), binding, target.messaging.requestTimeoutMillis);
    }

    RabbitStreamMessagePublisher(RabbitStreamIngress.Settings settings, String binding, int timeoutMillis) throws Exception {
        this.binding = binding;
        try {
            wire = new RabbitStreamPublication(settings, binding, timeoutMillis);
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    public static RabbitStreamIngress.Settings settings(String endpoint, String username, String password,
                                                        String stream, int maximumBytes) {
        try {
            if (username == null || username.isBlank() || password == null || password.isEmpty())
                throw new IllegalArgumentException();
            return new RabbitStreamIngress.Settings(RabbitStreamIngress.Endpoint.parseAll(endpoint), username, password,
                    stream, maximumBytes);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("RABBIT_STREAM_TARGET_ENDPOINT_INVALID");
        }
    }

    @Override public void resumeProgress(String recorded) {
        if (recorded == null) return;
        String[] parts = recorded.split(":", -1);
        if (parts.length != 4 || !PROFILE.equals(parts[0]) || !parts[1].matches("[1-9][0-9]{0,18}")
                || !parts[2].matches("[0-9a-f]{64}") || !parts[3].matches("[0-9a-f]{64}"))
            throw invalid("RABBIT_STREAM_TARGET_RECEIPT_INVALID");
        try {
            publisherSequence = Long.parseLong(parts[1]);
        } catch (NumberFormatException invalid) {
            throw invalid("RABBIT_STREAM_TARGET_RECEIPT_INVALID");
        }
        anchor = parts[2];
        tail = parts[3];
        progress = recorded;
    }

    @Override public boolean requiresProgress() { return true; }
    @Override public String confirmedProgress() { return progress; }
    @Override public void prepare(Set<String> destinations) throws Exception { attach(); }
    @Override public void require(Set<String> destinations) throws Exception { attach(); }

    private String verifyOrigin() throws Exception {
        var origin = wire.origin();
        if (origin == null) {
            if (anchor != null) throw invalid("RABBIT_STREAM_TARGET_ORIGIN_MISSING");
            return null;
        }
        if (!binding.equals(origin.owner())) throw invalid("RABBIT_STREAM_TARGET_ALREADY_OWNED");
        String digest = Codec.sha256(origin.body());
        if (anchor != null && !anchor.equals(digest)) throw invalid("RABBIT_STREAM_TARGET_ORIGIN_CHANGED");
        return digest;
    }

    private void attach() throws Exception {
        if (attached) return;
        try {
            String origin = verifyOrigin();
            long observed = wire.lastPublishingId();
            if (observed < publisherSequence || (origin == null) != (observed == 0))
                throw invalid("RABBIT_STREAM_TARGET_POSITION_CHANGED");
            if (tail != null) verifyRetained(publisherSequence, tail);
            // A lost journal write can leave the broker ahead. Allocate new publishing IDs for replay
            // so broker deduplication cannot silently discard a different envelope. Event IDs stay stable.
            publisherSequence = observed;
            anchor = origin;
            attached = true;
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    private void verifyRetained(long publication, String expected) throws Exception {
        // The dedicated stream starts empty and carries one envelope per publishing ID.
        // An SDK deduplication acknowledgement alone does not prove the bytes were stored.
        var retained = wire.retained(publication - 1);
        if (!binding.equals(retained.owner()) || !expected.equals(Codec.sha256(retained.body())))
            throw invalid("RABBIT_STREAM_TARGET_ENVELOPE_CHANGED");
    }

    @Override public void publish(List<Message> messages) throws Exception {
        if (messages.isEmpty()) return;
        attach();
        try {
            verifyOrigin();
            if (wire.lastPublishingId() != publisherSequence)
                throw invalid("RABBIT_STREAM_TARGET_POSITION_CHANGED");
            long next = publisherSequence;
            for (Message message : messages) {
                next = Math.incrementExact(next);
                wire.send(next, message.id, message.destination, message.key, message.headers, message.body);
                tail = Codec.sha256(message.body);
                verifyRetained(next, tail);
            }
            if (wire.lastPublishingId() != next)
                throw new TimeoutException("RABBIT_STREAM_TARGET_CONFIRMATION_UNAVAILABLE");
            String observed = verifyOrigin();
            if (observed == null) throw new TimeoutException("RABBIT_STREAM_TARGET_CONFIRMATION_UNAVAILABLE");
            anchor = observed;
            publisherSequence = next;
            progress = PROFILE + ":" + next + ":" + anchor + ":" + tail;
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    static Exception translated(Exception failure) {
        if (failure instanceof RabbitStreamIngress.Failure wire) {
            if ("RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED".equals(wire.code))
                return invalid("RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED");
            if ("RABBIT_STREAM_SOURCE_STREAM_NOT_FOUND".equals(wire.code))
                return invalid("RABBIT_STREAM_TARGET_STREAM_MISSING");
            if ("RABBIT_STREAM_SOURCE_RETAINED_OFFSET_UNAVAILABLE".equals(wire.code))
                return invalid("RABBIT_STREAM_TARGET_RETAINED_OFFSET_UNAVAILABLE");
            String code = "RABBIT_STREAM_SOURCE_TLS_REJECTED".equals(wire.code)
                    ? "RABBIT_STREAM_TARGET_TLS_REJECTED" : "RABBIT_STREAM_TARGET_CONNECTION_FAILED";
            return new SyncFailure(code, "MESSAGE_PUBLICATION",
                    wire.retryable, "RabbitMQ Stream could not verify the publication", wire, null, 0, null);
        }
        if (failure instanceof TimeoutException || failure instanceof IOException
                || failure instanceof java.util.concurrent.ExecutionException)
            return new SyncFailure("RABBIT_STREAM_TARGET_CONFIRMATION_UNAVAILABLE", "MESSAGE_PUBLICATION",
                    true, "RabbitMQ Stream did not confirm the publication", failure, null, 0, null);
        return failure;
    }

    private static IllegalStateException invalid(String code) { return new IllegalStateException(code); }
    @Override public void close() { wire.close(); }
}

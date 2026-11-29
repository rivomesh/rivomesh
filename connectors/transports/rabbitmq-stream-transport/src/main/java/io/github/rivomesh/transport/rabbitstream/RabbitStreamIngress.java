package io.github.rivomesh.transport.rabbitstream;

import com.rabbitmq.stream.Consumer;
import com.rabbitmq.stream.ConsumerFlowStrategy;
import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.Message;
import com.rabbitmq.stream.MessageHandler;
import com.rabbitmq.stream.NoOffsetException;
import com.rabbitmq.stream.OffsetSpecification;
import com.rabbitmq.stream.Resource;
import com.rabbitmq.stream.StreamDoesNotExistException;

import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/** Native RabbitMQ Stream SDK boundary for a pre-created stream on one advertised endpoint. */
public final class RabbitStreamIngress implements AutoCloseable {
    public record Settings(String host, int port, String vhost, String username, String password,
                           String stream, int maxMessageBytes) {}

    public record Extent(long first, long last) {}

    public static final class Failure extends Exception {
        public final String code;
        public final boolean retryable;

        private Failure(String code, boolean retryable, Throwable cause) {
            super(code, cause);
            this.code = code;
            this.retryable = retryable;
        }
    }

    private final Settings settings;
    private final Environment environment;

    public RabbitStreamIngress(Settings settings) throws Failure {
        this.settings = settings;
        try {
            environment = Environment.builder().host(settings.host()).port(settings.port())
                    .virtualHost(settings.vhost()).username(settings.username()).password(settings.password())
                    .rpcTimeout(Duration.ofSeconds(4)).requestedHeartbeat(Duration.ofSeconds(5))
                    .maxUncompressedSizePerChunk(4 * 1024 * 1024)
                    .addressResolver(advertised -> {
                        if (!settings.host().equalsIgnoreCase(advertised.host()) || settings.port() != advertised.port())
                            throw new IllegalStateException("RABBIT_STREAM_SOURCE_ADVERTISED_ENDPOINT_CHANGED");
                        return advertised;
                    }).build();
        } catch (RuntimeException failure) {
            throw translate(failure);
        }
    }

    public Extent extent() throws Failure {
        try {
            if (!environment.streamExists(settings.stream())) throw failure("STREAM_NOT_FOUND", false);
            var stats = environment.queryStreamStats(settings.stream());
            try {
                return new Extent(stats.firstOffset(), stats.committedOffset());
            } catch (NoOffsetException empty) {
                return new Extent(-1, -1);
            }
        } catch (RuntimeException failure) {
            throw translate(failure);
        }
    }

    public Frame retained(long offset) throws Exception {
        try (var reader = open(null, () -> offset)) {
            var frame = reader.poll(4000);
            if (frame == null || frame.offset() != offset) throw failure("RETAINED_OFFSET_UNAVAILABLE", false);
            return frame;
        }
    }

    public Reader open(String name, LongSupplier nextOffset) throws Failure {
        try {
            return new Reader(name, nextOffset);
        } catch (RuntimeException failure) {
            throw translate(failure);
        }
    }

    public static final class Frame {
        private final MessageHandler.Context context;
        private final byte[] body;

        private Frame(MessageHandler.Context context, byte[] body) {
            this.context = context;
            this.body = body;
        }

        public long offset() { return context.offset(); }

        public long timestampMillis() { return context.timestamp(); }

        public byte[] body() { return body.clone(); }

        /** Call after the caller's own journal has durably committed the frame. */
        public void storeOffset() { context.storeOffset(); }

        public void releaseCredit() { context.processed(); }
    }

    public final class Reader implements AutoCloseable {
        private final ArrayBlockingQueue<Frame> received = new ArrayBlockingQueue<>(4096);
        private final AtomicReference<Failure> problem = new AtomicReference<>();
        private final Consumer consumer;

        private Reader(String name, LongSupplier nextOffset) {
            var builder = environment.consumerBuilder().stream(settings.stream())
                    .offset(OffsetSpecification.offset(nextOffset.getAsLong()))
                    .subscriptionListener(context -> context.offsetSpecification(OffsetSpecification.offset(nextOffset.getAsLong())))
                    .listeners(context -> {
                        if (context.currentState() == Resource.State.RECOVERING)
                            problem.compareAndSet(null, failure("RECONNECT_REQUIRED", true));
                    })
                    .flow().strategy(ConsumerFlowStrategy.creditOnProcessedMessageCount(1, 1.0)).builder()
                    .messageHandler(this::accept);
            if (name != null) builder.name(name).manualTrackingStrategy().builder();
            consumer = builder.build();
        }

        private void accept(MessageHandler.Context context, Message message) {
            if (problem.get() != null) return;
            byte[] body;
            try {
                body = message.getBodyAsBinary();
            } catch (RuntimeException unsupported) {
                problem.compareAndSet(null, failure("MESSAGE_BODY_UNSUPPORTED", false));
                return;
            }
            if (body == null || body.length > settings.maxMessageBytes()) {
                problem.compareAndSet(null, failure("MESSAGE_SIZE_UNSUPPORTED", false));
            } else if (!received.offer(new Frame(context, body.clone()))) {
                problem.compareAndSet(null, failure("CLIENT_BUFFER_FULL", false));
            }
        }

        public Frame poll(long millis) throws Failure, InterruptedException {
            check();
            var frame = received.poll(millis, TimeUnit.MILLISECONDS);
            check();
            return frame;
        }

        public long storedOffset() throws Failure {
            try {
                return consumer.storedOffset();
            } catch (NoOffsetException unset) {
                return -1;
            } catch (RuntimeException failure) {
                throw translate(failure);
            }
        }

        private void check() throws Failure {
            Failure failed = problem.get();
            if (failed != null) throw failed;
        }

        @Override public void close() { consumer.close(); }
    }

    private static Failure failure(String suffix, boolean retryable) {
        return new Failure("RABBIT_STREAM_SOURCE_" + suffix, retryable, null);
    }

    private static Failure translate(RuntimeException error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof StreamDoesNotExistException) return failure("STREAM_NOT_FOUND", false);
            if (cause instanceof NoOffsetException) return failure("RETAINED_OFFSET_UNAVAILABLE", false);
            if ("RABBIT_STREAM_SOURCE_ADVERTISED_ENDPOINT_CHANGED".equals(cause.getMessage()))
                return failure("ADVERTISED_ENDPOINT_CHANGED", false);
        }
        return new Failure("RABBIT_STREAM_SOURCE_CONNECTION_FAILED", true, error);
    }

    @Override public void close() { environment.close(); }
}

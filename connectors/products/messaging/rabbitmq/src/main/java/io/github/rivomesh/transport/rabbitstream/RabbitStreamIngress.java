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
import com.rabbitmq.stream.impl.Client;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;

import javax.net.ssl.SSLException;
import java.io.File;
import java.net.URI;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/** Native RabbitMQ Stream SDK boundary for a pre-created stream on approved broker endpoints. */
public final class RabbitStreamIngress implements AutoCloseable {
    public static final String CA_PEM_ENV = "RIVOMESH_RABBIT_STREAM_CA_PEM";
    static final String PUBLICATION_BINDING = "rivomesh_publication_binding";
    public record Endpoint(String host, int port, String vhost, boolean tls) {
        public static Endpoint parse(String value) {
            var uri = URI.create(value);
            String scheme = uri.getScheme(), host = uri.getHost(), path = uri.getRawPath();
            boolean tls = "rabbitmq-stream+tls".equals(scheme);
            int port = uri.getPort();
            if ((!tls && !"rabbitmq-stream".equals(scheme)) || host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,253}")
                    || port == 0 || port > 65535 || uri.getRawUserInfo() != null || uri.getRawQuery() != null
                    || uri.getRawFragment() != null || path == null || !(path.isEmpty() || path.matches("/[^/]*")))
                throw new IllegalArgumentException("RABBIT_STREAM_ENDPOINT_INVALID");
            String vhost = path.isEmpty() || "/".equals(path) ? "/" : uri.getPath().substring(1);
            if (vhost.isBlank() || vhost.length() > 128 || vhost.chars().anyMatch(Character::isISOControl))
                throw new IllegalArgumentException("RABBIT_STREAM_ENDPOINT_INVALID");
            return new Endpoint(host, port < 0 ? (tls ? 5551 : 5552) : port, vhost, tls);
        }
        public static List<Endpoint> parseAll(String addresses) {
            String[] entries = addresses.split(",", -1);
            if (entries.length > 16) throw new IllegalArgumentException("RABBIT_STREAM_ENDPOINT_INVALID");
            return checked(java.util.Arrays.stream(entries).map(Endpoint::parse).toList());
        }

        static List<Endpoint> checked(List<Endpoint> entries) {
            var first = entries.getFirst();
            var brokers = new HashSet<String>();
            for (var endpoint : entries) {
                if (endpoint.tls() != first.tls() || !endpoint.vhost().equals(first.vhost())
                        || !brokers.add(endpoint.host().toLowerCase(Locale.ROOT) + ":" + endpoint.port()))
                    throw new IllegalArgumentException("RABBIT_STREAM_ENDPOINT_INVALID");
            }
            return List.copyOf(entries);
        }

        public String uri() {
            return locatorUri() + "/" + java.net.URLEncoder.encode(vhost, java.nio.charset.StandardCharsets.UTF_8)
                    .replace("+", "%20");
        }

        String locatorUri() {
            return (tls ? "rabbitmq-stream+tls" : "rabbitmq-stream") + "://" + host + ":" + port;
        }
    }

    public record Settings(List<Endpoint> endpoints, String username, String password,
                           String stream, int maxMessageBytes, String ca) {
        public Settings {
            endpoints = Endpoint.checked(endpoints);
        }

        public Settings(String host, int port, String vhost, String username, String password,
                        String stream, int maxMessageBytes, boolean tls, List<String> extraEndpoints, String ca) {
            this(fromSource(host, port, vhost, tls, extraEndpoints), username, password, stream, maxMessageBytes, ca);
        }

        public Settings forStream(String name) {
            return new Settings(endpoints, username, password, name, maxMessageBytes, ca);
        }

        private static List<Endpoint> fromSource(String host, int port, String vhost, boolean tls, List<String> extra) {
            if (extra == null || extra.size() > 15) throw new IllegalArgumentException("RABBIT_STREAM_ENDPOINT_INVALID");
            var endpoints = new ArrayList<Endpoint>();
            endpoints.add(new Endpoint(host, port, vhost, tls));
            extra.stream().map(Endpoint::parse).forEach(endpoints::add);
            return endpoints;
        }
    }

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
            var first = settings.endpoints().getFirst();
            var builder = Environment.builder()
                    .uris(settings.endpoints().stream().map(Endpoint::locatorUri).toList())
                    .virtualHost(first.vhost()).username(settings.username()).password(settings.password())
                    .rpcTimeout(Duration.ofSeconds(4)).requestedHeartbeat(Duration.ofSeconds(5))
                    .maxUncompressedSizePerChunk(4 * 1024 * 1024)
                    .addressResolver(advertised -> {
                        if (settings.endpoints().stream().noneMatch(endpoint ->
                                endpoint.host().equalsIgnoreCase(advertised.host()) && endpoint.port() == advertised.port()))
                            throw new IllegalStateException("RABBIT_STREAM_SOURCE_ADVERTISED_ENDPOINT_CHANGED");
                        return advertised;
                    });
            if (first.tls()) builder.tls().sslContext(tlsContext(settings.ca()));
            environment = builder.build();
        } catch (SSLException invalid) {
            throw new Failure("RABBIT_STREAM_SOURCE_TLS_REJECTED", false, invalid);
        } catch (RuntimeException failure) {
            throw translate(failure);
        }
    }

    private static SslContext tlsContext(String ca) throws SSLException {
        var context = SslContextBuilder.forClient().sslProvider(SslProvider.JDK)
                .endpointIdentificationAlgorithm("HTTPS");
        String authority = ca == null ? System.getenv(CA_PEM_ENV) : io.github.rivomesh.api.BrokerCa.resolve(ca);
        if (authority != null && !authority.isBlank()) context.trustManager(new File(authority));
        return context.build();
    }

    /** Fixed partition names prevent a broker topology change from moving a transaction to a new stream. */
    public static List<String> partitionNames(String stream, int count) {
        if (count < 2 || count > 8 || stream == null || stream.length() > 126)
            throw new IllegalArgumentException("RABBIT_SUPER_STREAM_PARTITION_CONFIG_INVALID");
        return java.util.stream.IntStream.range(0, count).mapToObj(index -> stream + "-" + index).toList();
    }

    public static void verifyPartitions(Settings settings, List<String> expected) throws Failure {
        Failure unavailable = null;
        for (Endpoint endpoint : settings.endpoints()) {
            try {
                var parameters = new Client.ClientParameters().host(endpoint.host()).port(endpoint.port())
                        .virtualHost(endpoint.vhost()).username(settings.username()).password(settings.password())
                        .rpcTimeout(Duration.ofSeconds(4)).requestedHeartbeat(Duration.ofSeconds(5));
                if (endpoint.tls()) parameters.sslContext(tlsContext(settings.ca()));
                try (var client = new Client(parameters)) {
                    var actual = client.partitions(settings.stream());
                    if (actual.size() != expected.size() || !new HashSet<>(actual).equals(new HashSet<>(expected)))
                        throw failure("SUPER_STREAM_PARTITIONS_CHANGED", false);
                    return;
                }
            } catch (SSLException invalid) {
                throw new Failure("RABBIT_STREAM_SOURCE_TLS_REJECTED", false, invalid);
            } catch (RuntimeException error) {
                var failure = translate(error);
                if (!failure.retryable) throw failure;
                unavailable = failure;
            }
        }
        if (unavailable != null) throw unavailable;
        throw failure("CONNECTION_FAILED", true);
    }

    public record Statistics(long first, long committed, long committedChunk) {}

    // Some brokers report a committed chunk without a committed record offset.
    public Statistics statistics() throws Failure {
        try {
            if (!environment.streamExists(settings.stream())) throw failure("STREAM_NOT_FOUND", false);
            var stats = environment.queryStreamStats(settings.stream());
            return new Statistics(optionalOffset(stats::firstOffset), optionalOffset(stats::committedOffset),
                    optionalOffset(stats::committedChunkId));
        } catch (RuntimeException failure) {
            throw translate(failure);
        }
    }

    private static long optionalOffset(java.util.function.LongSupplier offset) {
        try { return offset.getAsLong(); }
        catch (NoOffsetException missing) { return -1; }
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

    Environment environment() { return environment; }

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
        private final String publicationBinding;

        private Frame(MessageHandler.Context context, byte[] body, String publicationBinding) {
            this.context = context;
            this.body = body;
            this.publicationBinding = publicationBinding;
        }

        public long offset() { return context.offset(); }

        public long timestampMillis() { return context.timestamp(); }

        public byte[] body() { return body.clone(); }
        String publicationBinding() { return publicationBinding; }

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
            } else if (!received.offer(new Frame(context, body.clone(), publicationBinding(message)))) {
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

    private static String publicationBinding(Message message) {
        var properties = message.getApplicationProperties();
        return properties != null && properties.get(PUBLICATION_BINDING) instanceof String binding ? binding : null;
    }

    private static Failure failure(String suffix, boolean retryable) {
        return new Failure("RABBIT_STREAM_SOURCE_" + suffix, retryable, null);
    }

    private static Failure translate(RuntimeException error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof SSLException) return new Failure("RABBIT_STREAM_SOURCE_TLS_REJECTED", false, error);
            if (cause instanceof StreamDoesNotExistException) return failure("STREAM_NOT_FOUND", false);
            if (cause instanceof NoOffsetException) return failure("RETAINED_OFFSET_UNAVAILABLE", false);
            if ("RABBIT_STREAM_SOURCE_ADVERTISED_ENDPOINT_CHANGED".equals(cause.getMessage()))
                return failure("ADVERTISED_ENDPOINT_CHANGED", false);
        }
        return new Failure("RABBIT_STREAM_SOURCE_CONNECTION_FAILED", true, error);
    }

    @Override public void close() { environment.close(); }
}

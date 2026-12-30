package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.classic.ClassicTransport;

import java.net.URI;
import java.util.Base64;
import java.util.List;

import static io.github.rivomesh.cdc.TableSchema.Column.messageField;

/** Captures a provisioned KahaDB queue with a persistent identity marker and ordered publisher sequence. */
public final class ClassicCdcSource extends MessageCaptureSource.OrderedQueue<ClassicQueuePosition> {
    private static final String DATABASE = "classic";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");

    public record Settings(String sourceId, String username, String password,
                           String url, String adminUrl, String queue, String brokerName, int maxMessageBytes, String ca) {}

    private final Settings settings;
    private final ClassicTransport.Ingress transport;
    private final String generation;

    public ClassicCdcSource(Settings settings, String generation) throws Exception {
        super(TABLE_ID, "CLASSIC_SOURCE_");
        this.generation = generation;
        this.settings = settings;
        var profile = transportSettings(settings);
        try {
            transport = new ClassicTransport.Ingress(profile, management(settings, profile), settings.queue);
        } catch (Exception failure) { throw translated(failure); }
    }

    private static ClassicTransport.Settings transportSettings(Settings settings) {
        var profile = new ClassicTransport.Settings();
        profile.url = settings.url;
        profile.ca = settings.ca;
        profile.username = settings.username;
        profile.password = settings.password;
        profile.maxMessageBytes = settings.maxMessageBytes;
        profile.connectTimeoutMillis = 3000;
        profile.requestTimeoutMillis = 4000;
        return profile;
    }

    private static ClassicAdminClient management(Settings settings, ClassicTransport.Settings profile) throws Exception {
        return new ClassicAdminClient(settings.adminUrl, settings.username, settings.password, settings.brokerName,
                profile.connectTimeoutMillis, profile.requestTimeoutMillis, settings.ca);
    }

    public static void validateConnection(Settings settings) {
        if (settings == null || settings.brokerName == null || !settings.brokerName.matches("[A-Za-z0-9_-]{1,128}")
                || settings.username == null || settings.username.isBlank() || settings.username.contains(":")
                || settings.password == null || settings.password.isEmpty())
            throw new IllegalArgumentException("CLASSIC_SOURCE_CONNECTION_INVALID");
        boolean tls = settings.url != null && settings.url.startsWith("activemqs://");
        endpoint(settings.url, tls ? "activemqs" : "activemq", List.of(""));
        endpoint(settings.adminUrl, tls ? "https" : "http", List.of("/api/jolokia", "/api/jolokia/"));
    }

    public static void probeConnection(Settings settings) throws Exception {
        validateConnection(settings);
        var profile = transportSettings(settings);
        try (var ignored = new ClassicTransport(profile, management(settings, profile), null)) {
            // The OpenWire handshake and the read-only management check must identify the same KahaDB broker.
        }
    }

    private static void endpoint(String value, String scheme, List<String> paths) {
        try {
            URI endpoint = URI.create(value);
            if (scheme.equals(endpoint.getScheme()) && endpoint.getHost() != null && endpoint.getPort() != 0
                    && endpoint.getPort() <= 65535 && endpoint.getRawUserInfo() == null && endpoint.getRawQuery() == null
                    && endpoint.getRawFragment() == null && paths.contains(endpoint.getRawPath())) return;
        } catch (IllegalArgumentException | NullPointerException invalid) {
            // Endpoint text can contain private data.
        }
        throw new IllegalArgumentException("CLASSIC_SOURCE_ENDPOINT_INVALID");
    }

    @Override public String type() { return "ACTIVEMQ_CLASSIC"; }

    @Override protected TableSchema table() {
        return TableSchema.messageTable(TABLE_ID, DATABASE, "ACTIVEMQ_CLASSIC",
                List.of("source_id", "queue_marker", "queue_sequence"), List.of(
                    messageField("source_id", TableSchema.Type.STRING, false),
                    messageField("queue_name", TableSchema.Type.STRING, false),
                    messageField("queue_marker", TableSchema.Type.STRING, false),
                    messageField("queue_sequence", TableSchema.Type.INT64, false),
                    messageField("native_message_id", TableSchema.Type.STRING, false),
                    messageField("message_value", TableSchema.Type.BYTES, false)));
    }

    @Override protected String readIdentity() throws Exception { return transport.identity(); }

    @Override public SourcePosition position() throws Exception {
        return new ClassicQueuePosition(settings.sourceId, settings.queue, identity(), 0, "").encode();
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        String current = identity();
        try { transport.verifyConsumer(); }
        catch (Exception failure) { throw translated(failure); }
        checkQueueIdentity(current, captured, dependencies, ClassicQueuePosition::marker);
    }

    @Override protected ClassicQueuePosition decode(SourcePosition position) {
        return ClassicQueuePosition.decode(position, settings.sourceId, settings.queue);
    }

    @Override protected Reader reader(ClassicQueuePosition durable, Receiver receiver) {
        return new Capture(durable, receiver);
    }

    @Override public void close() throws Exception {
        try { super.close(); }
        finally { transport.close(); }
    }

    private SourceTransaction transaction(ClassicQueuePosition position, ClassicTransport.Received message) {
        return singleInsert(position.transactionId(), generation, position.encode(),
                List.of(Cell.value(settings.sourceId), Cell.value(settings.queue), Cell.value(position.marker()),
                Cell.value(Long.toString(position.last())), Cell.value(message.jmsId()),
                Cell.value(Base64.getEncoder().encodeToString(message.body()))));
    }

    private static IllegalStateException invalid(String suffix) { return new IllegalStateException("CLASSIC_SOURCE_" + suffix); }

    @Override protected Exception translated(Exception error) {
        if (error instanceof ClassicTransport.Failure failure)
            return new SyncFailure(failure.code, "CLASSIC_CAPTURE", failure.retryable, "The Classic OpenWire operation was not confirmed",
                    failure, null, 0, null);
        return error;
    }

    private final class Capture extends OrderedQueueCapture<ClassicQueuePosition, ClassicTransport.Received> {
        private Capture(ClassicQueuePosition initial, Receiver receiver) {
            super(initial, receiver, "rivomesh-classic-capture", "CLASSIC_SOURCE_CLOSE_TIMEOUT");
        }

        @Override protected void subscribe(ClassicQueuePosition position) throws Exception {
            transport.subscribe(position.marker());
        }

        @Override protected ClassicTransport.Received receive() throws Exception {
            return transport.receive();
        }

        @Override protected PendingDelivery<ClassicQueuePosition> prepare(ClassicQueuePosition durable,
                ClassicTransport.Received message) {
            String digest = Codec.sha256(message.jmsId() + "\n" + Codec.sha256(message.body()));
            long sequence = message.sequence();
            if (sequence < durable.last()) throw invalid("SEQUENCE_MOVED_BACKWARD");
            if (sequence == durable.last()) {
                if (!digest.equals(durable.digest())) throw invalid("REDELIVERY_CONTENT_CHANGED");
                return null;
            }
            var advanced = durable.following(sequence, digest);
            return new PendingDelivery<>(advanced, transaction(advanced, message));
        }

        @Override protected void acknowledge(ClassicTransport.Received message) throws Exception {
            transport.acknowledge();
        }

        @Override protected Exception translateFailure(Exception error) {
            return translated(error);
        }
    }
}

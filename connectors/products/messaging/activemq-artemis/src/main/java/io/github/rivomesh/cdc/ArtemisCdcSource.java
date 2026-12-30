package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.artemis.ArtemisTransport;

import java.net.URI;
import java.util.Base64;
import java.util.List;

import static io.github.rivomesh.cdc.TableSchema.Column.messageField;

/** Captures a pre-provisioned, durable, exclusive Artemis ANYCAST queue using CORE. */
public final class ArtemisCdcSource extends MessageCaptureSource.OrderedQueue<ArtemisQueuePosition> {
    private static final String DATABASE = "artemis";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");

    public record Settings(String sourceId, String username, String password,
                           String url, String queue, String brokerName, int maxMessageBytes, String ca) {}

    private final Settings settings;
    private final ArtemisTransport.Ingress transport;
    private final String generation;

    public ArtemisCdcSource(Settings settings, String generation) throws Exception {
        super(TABLE_ID, "ARTEMIS_SOURCE_");
        this.generation = generation;
        this.settings = settings;
        var profile = transportSettings(settings);
        try { transport = new ArtemisTransport.Ingress(profile, settings.queue); }
        catch (Exception failure) { throw translated(failure); }
    }

    static ArtemisTransport.Settings transportSettings(Settings settings) {
        var profile = new ArtemisTransport.Settings();
        profile.url = settings.url;
        profile.ca = settings.ca;
        profile.username = settings.username;
        profile.password = settings.password;
        profile.brokerName = settings.brokerName;
        profile.maxMessageBytes = settings.maxMessageBytes;
        profile.connectTimeoutMillis = 3000;
        profile.requestTimeoutMillis = 4000;
        return profile;
    }

    public static void validateConnection(Settings settings) {
        if (settings == null || settings.brokerName != null && !settings.brokerName.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
                || settings.username == null || settings.username.isBlank() || settings.password == null || settings.password.isEmpty())
            throw new IllegalArgumentException("ARTEMIS_SOURCE_CONNECTION_INVALID");
        validateEndpoint(settings.url);
    }

    public static void probeConnection(Settings settings) throws Exception {
        validateConnection(settings);
        var profile = transportSettings(settings);
        profile.queuePrefix = "rivomesh";
        ArtemisTransport.check(profile);
    }

    static void validateEndpoint(String url) {
        try {
            URI endpoint = URI.create(url);
            if (("artemis".equals(endpoint.getScheme()) || "artemiss".equals(endpoint.getScheme())) && endpoint.getHost() != null && endpoint.getPort() != 0
                    && endpoint.getPort() <= 65535 && endpoint.getRawUserInfo() == null && endpoint.getRawQuery() == null
                    && endpoint.getRawFragment() == null && endpoint.getRawPath().isEmpty()) return;
        } catch (IllegalArgumentException | NullPointerException invalid) {
            // Endpoint text can contain private data.
        }
        throw new IllegalArgumentException("ARTEMIS_SOURCE_ENDPOINT_INVALID");
    }

    @Override public String type() { return "ACTIVEMQ_ARTEMIS"; }

    @Override protected TableSchema table() {
        return TableSchema.messageTable(TABLE_ID, DATABASE, "ACTIVEMQ_ARTEMIS",
                List.of("source_id", "queue_identity", "native_id"), List.of(
                    messageField("source_id", TableSchema.Type.STRING, false),
                    messageField("queue_name", TableSchema.Type.STRING, false),
                    messageField("queue_identity", TableSchema.Type.STRING, false),
                    messageField("native_id", TableSchema.Type.INT64, false),
                    messageField("message_value", TableSchema.Type.BYTES, false)));
    }

    @Override protected String readIdentity() throws Exception { return transport.identity(); }

    @Override public SourcePosition position() throws Exception {
        return new ArtemisQueuePosition(settings.sourceId, settings.queue, identity(), 0, "").encode();
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        String current = identity();
        checkQueueIdentity(current, captured, dependencies, ArtemisQueuePosition::identity);
    }

    @Override protected ArtemisQueuePosition decode(SourcePosition position) {
        return ArtemisQueuePosition.decode(position, settings.sourceId, settings.queue);
    }

    @Override protected Reader reader(ArtemisQueuePosition durable, Receiver receiver) {
        return new Capture(durable, receiver);
    }

    @Override public void close() throws Exception {
        try { super.close(); }
        finally { transport.close(); }
    }

    private SourceTransaction transaction(ArtemisQueuePosition position, byte[] body) {
        return singleInsert(position.transactionId(), generation, position.encode(),
                List.of(Cell.value(settings.sourceId), Cell.value(settings.queue), Cell.value(position.identity()),
                Cell.value(Long.toString(position.last())), Cell.value(Base64.getEncoder().encodeToString(body))));
    }

    private static IllegalStateException invalid(String suffix) { return new IllegalStateException("ARTEMIS_SOURCE_" + suffix); }

    @Override protected Exception translated(Exception error) {
        if (error instanceof ArtemisTransport.Failure failure)
            return new SyncFailure(failure.code, "ARTEMIS_CAPTURE", failure.retryable, "The Artemis CORE operation was not confirmed",
                    failure, null, 0, null);
        return error;
    }

    private final class Capture extends OrderedQueueCapture<ArtemisQueuePosition, ArtemisTransport.Received> {
        private Capture(ArtemisQueuePosition initial, Receiver receiver) {
            super(initial, receiver, "rivomesh-artemis-capture", "ARTEMIS_SOURCE_CLOSE_TIMEOUT");
        }

        @Override protected void subscribe(ArtemisQueuePosition position) throws Exception {
            transport.subscribe(position.identity());
        }

        @Override protected ArtemisTransport.Received receive() throws Exception {
            return transport.receive();
        }

        @Override protected PendingDelivery<ArtemisQueuePosition> prepare(ArtemisQueuePosition durable,
                ArtemisTransport.Received message) {
            byte[] body = message.body();
            String digest = Codec.sha256(body);
            long sequence = message.nativeId();
            if (sequence < durable.last()) throw invalid("NATIVE_ID_MOVED_BACKWARD");
            if (sequence == durable.last()) {
                if (!digest.equals(durable.digest())) throw invalid("REDELIVERY_CONTENT_CHANGED");
                return null;
            }
            var advanced = durable.following(sequence, digest);
            return new PendingDelivery<>(advanced, transaction(advanced, body));
        }

        @Override protected void acknowledge(ArtemisTransport.Received message) throws Exception {
            transport.acknowledge(message);
        }

        @Override protected Exception translateFailure(Exception error) {
            return translated(error);
        }
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.classic.ClassicTransport;

import java.net.URI;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/** Captures a provisioned KahaDB queue with a persistent identity marker and ordered publisher sequence. */
public final class ClassicCdcSource implements SourceAdapter {
    private static final String DATABASE = "classic";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");

    public record Settings(String sourceId, String username, String password,
                           String url, String adminUrl, String queue, String brokerName, int maxMessageBytes) {}

    private final Settings settings;
    private final ClassicTransport.Ingress transport;
    private final String generation;
    private ClassicQueuePosition origin;
    private volatile Capture capture;

    public ClassicCdcSource(Settings settings, String generation) throws Exception {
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
        profile.username = settings.username;
        profile.password = settings.password;
        profile.maxMessageBytes = settings.maxMessageBytes;
        profile.connectTimeoutMillis = 3000;
        profile.requestTimeoutMillis = 4000;
        return profile;
    }

    private static ClassicAdminClient management(Settings settings, ClassicTransport.Settings profile) throws Exception {
        return new ClassicAdminClient(settings.adminUrl, settings.username, settings.password, settings.brokerName,
                profile.connectTimeoutMillis, profile.requestTimeoutMillis);
    }

    public static void validateConnection(Settings settings) {
        if (settings == null || settings.brokerName == null || !settings.brokerName.matches("[A-Za-z0-9_-]{1,128}")
                || settings.username == null || settings.username.isBlank() || settings.username.contains(":")
                || settings.password == null || settings.password.isEmpty())
            throw new IllegalArgumentException("CLASSIC_SOURCE_CONNECTION_INVALID");
        endpoint(settings.url, "activemq", List.of(""));
        endpoint(settings.adminUrl, "http", List.of("/api/jolokia", "/api/jolokia/"));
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

    @Override public boolean hasRelationalSnapshot() { return false; }

    private static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = "ACTIVEMQ_CLASSIC";
        table.columns = List.of(column("source_id", TableSchema.Type.STRING), column("queue_name", TableSchema.Type.STRING),
                column("queue_marker", TableSchema.Type.STRING), column("queue_sequence", TableSchema.Type.INT64),
                column("native_message_id", TableSchema.Type.STRING), column("message_value", TableSchema.Type.BYTES));
        table.primaryKey = List.of("source_id", "queue_marker", "queue_sequence");
        table.identityKey = table.primaryKey;
        table.validate();
        return table;
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = type.name();
        column.nullable = false;
        return column;
    }

    @Override public List<TableSchema> discover() throws Exception {
        identity();
        return List.of(table());
    }

    private String identity() throws Exception {
        try { return transport.identity(); }
        catch (Exception failure) { throw translated(failure); }
    }

    @Override public SourcePosition position() throws Exception {
        return new ClassicQueuePosition(settings.sourceId, settings.queue, identity(), 0, "").encode();
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        checkTopology(captured, dependencies);
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        String current = identity();
        try { transport.verifyConsumer(); }
        catch (Exception failure) { throw translated(failure); }
        if (captured == null) {
            if (!dependencies.isEmpty()) throw invalid("SCOPE_WITHOUT_JOURNAL");
            return;
        }
        var durable = decode(captured);
        if (!durable.marker().equals(current)) throw invalid("QUEUE_CHANGED");
        for (SourcePosition dependency : dependencies)
            if (!durable.covers(decode(dependency))) throw invalid("DEPENDENCY_CHANGED");
    }

    private ClassicQueuePosition decode(SourcePosition position) {
        return ClassicQueuePosition.decode(position, settings.sourceId, settings.queue);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        return position != null && decode(position).includes(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema table) {
        if (origin == null || !TABLE_ID.equals(table.id)) throw invalid("BASELINE_REQUIRED");
        SourcePosition baseline = origin.encode();
        return new Snapshot() {
            @Override public SourcePosition baseline() { return baseline; }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        var initial = decode(captured);
        origin = initial.initial();
        var result = new Capture(initial, receiver);
        capture = result;
        result.thread.start();
        return result;
    }

    @Override public void close() throws Exception {
        try { if (capture != null) capture.close(); }
        finally { transport.close(); }
    }

    private SourceTransaction transaction(ClassicQueuePosition position, ClassicTransport.Received message) {
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId();
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var change = new Change();
        change.eventId = transaction.id + "/0";
        change.tableId = TABLE_ID;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(settings.sourceId), Cell.value(settings.queue), Cell.value(position.marker()),
                Cell.value(Long.toString(position.last())), Cell.value(message.jmsId()),
                Cell.value(Base64.getEncoder().encodeToString(message.body())));
        transaction.changes.add(change);
        return transaction;
    }

    private static IllegalStateException invalid(String suffix) { return new IllegalStateException("CLASSIC_SOURCE_" + suffix); }

    private static Exception translated(Exception error) {
        if (error instanceof ClassicTransport.Failure failure)
            return new SyncFailure(failure.code, "CLASSIC_CAPTURE", failure.retryable, "The Classic OpenWire operation was not confirmed",
                    failure, null, 0, null);
        return error;
    }

    private final class Capture implements Stream {
        final Receiver receiver;
        final Thread thread;
        final AtomicBoolean closed = new AtomicBoolean();
        volatile Exception failure;
        ClassicQueuePosition durable;

        Capture(ClassicQueuePosition durable, Receiver receiver) {
            this.receiver = receiver;
            this.durable = durable;
            thread = Thread.ofPlatform().name("rivomesh-classic-capture").daemon().unstarted(this::run);
        }

        void run() {
            try {
                transport.subscribe(durable.marker());
                while (!closed.get()) {
                    var message = transport.receive();
                    if (message == null || closed.get()) continue;
                    long sequence = message.sequence();
                    String digest = Codec.sha256(message.jmsId() + "\n" + Codec.sha256(message.body()));
                    if (sequence < durable.last()) throw invalid("SEQUENCE_MOVED_BACKWARD");
                    if (sequence == durable.last() && !digest.equals(durable.digest())) throw invalid("REDELIVERY_CONTENT_CHANGED");
                    if (sequence > durable.last()) {
                        var advanced = durable.following(sequence, digest);
                        receiver.committed(transaction(advanced, message));
                        durable = advanced;
                    }
                    if (!closed.get()) transport.acknowledge();
                }
            } catch (Exception error) {
                if (!closed.get()) failure = translated(error);
            }
        }

        @Override public void check() throws Exception { if (failure != null) throw failure; }

        @Override public void close() throws InterruptedException {
            if (closed.compareAndSet(false, true)) receiver.cancelled();
            thread.join(10_000);
            if (thread.isAlive()) throw invalid("CLOSE_TIMEOUT");
        }
    }
}

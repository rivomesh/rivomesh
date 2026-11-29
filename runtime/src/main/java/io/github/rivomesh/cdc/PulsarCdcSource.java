package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.pulsar.PulsarIngressTransport;
import io.github.rivomesh.transport.pulsar.PulsarIngressTransport.Id;
import io.github.rivomesh.transport.pulsar.PulsarTransport;

import java.net.URI;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public final class PulsarCdcSource implements SourceAdapter {
    private static final String DATABASE = "pulsar";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");
    private final Config.Source source;
    private final Config.PulsarSource settings;
    private final String generation, subscription;
    private final PulsarIngressTransport transport;
    private PulsarSourcePosition origin;
    private volatile Capture capture;

    public PulsarCdcSource(PipelineConfig config, String generation) throws Exception {
        source = config.source;
        settings = source.pulsar;
        this.generation = generation;
        String owner = Codec.sha256(config.pipelineId + "\u0000" + generation);
        subscription = settings.subscription + "." + owner;
        try {
            transport = new PulsarIngressTransport(profile(source), subscription, owner);
        } catch (Exception error) {
            throw translated(error);
        }
    }

    public static void validate(PipelineConfig config) {
        var source = config.source;
        var settings = source.pulsar;
        if (settings == null || !PulsarTransport.configuredTopic(settings.topic)
                || settings.subscription == null || !settings.subscription.matches("[A-Za-z][A-Za-z0-9_.-]{0,62}")
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || config.maxTransactionRows < 1
                || source.healthCheckMillis < 100 || !config.databases.equals(List.of(DATABASE)))
            throw new IllegalArgumentException("PULSAR_SOURCE_CONFIG_INVALID");
        validateConnection(source);
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || target.product != TargetProduct.POSTGRESQL
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.postgresExistingForeignKeys || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.explicitTablesOnly)
                throw new IllegalArgumentException("PULSAR_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    public static void validateConnection(Config.Source source) {
        var settings = source.pulsar;
        if (settings == null || settings.cluster == null || !settings.cluster.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
                || source.username != null && !source.username.isBlank())
            throw new IllegalArgumentException("PULSAR_SOURCE_CONNECTION_PROFILE_INVALID");
        boolean secureBroker = endpoint(settings.url, "pulsar", "pulsar+ssl", false);
        if (secureBroker != endpoint(settings.adminUrl, "http", "https", true)
                || settings.listenerName != null && !PulsarTransport.validListenerName(settings.listenerName)
                || settings.tlsTrustCertsFilePath != null && (!secureBroker || !Path.of(settings.tlsTrustCertsFilePath).isAbsolute()))
            throw new IllegalArgumentException("PULSAR_SOURCE_CONNECTION_PROFILE_INVALID");
    }

    private static PulsarTransport.Settings profile(Config.Source source) {
        var settings = source.pulsar;
        var profile = new PulsarTransport.Settings();
        profile.serviceUrl = settings.url;
        profile.adminUrl = settings.adminUrl;
        profile.cluster = settings.cluster;
        profile.topic = settings.topic;
        profile.listenerName = settings.listenerName;
        profile.tlsTrustCertsFilePath = settings.tlsTrustCertsFilePath;
        profile.token = source.password;
        profile.connectTimeoutMillis = 3_000;
        profile.requestTimeoutMillis = 6_000;
        return profile;
    }

    public static void probeConnection(Config.Source source) throws Exception {
        validateConnection(source);
        PulsarIngressTransport.probeBroker(profile(source));
    }

    private static boolean endpoint(String value, String plain, String secure, boolean http) {
        try {
            if (value != null) {
                URI uri = URI.create(value);
                int port = uri.getPort();
                boolean tls = secure.equals(uri.getScheme());
                if ((tls || plain.equals(uri.getScheme())) && uri.getHost() != null && port != 0 && port <= 65535
                        && uri.getRawUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null
                        && (uri.getRawPath().isEmpty() || http && "/".equals(uri.getRawPath())))
                    return tls;
            }
        } catch (IllegalArgumentException invalid) {
            // The endpoint may include private data. Return a fixed validation code.
        }
        throw new IllegalArgumentException("PULSAR_SOURCE_ENDPOINT_INVALID");
    }

    @Override public String type() { return "PULSAR"; }

    @Override public boolean hasRelationalSnapshot() { return false; }

    private static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = "PULSAR";
        table.columns = List.of(column("source_id", TableSchema.Type.STRING, false),
                column("topic_name", TableSchema.Type.STRING, false),
                column("topic_instance", TableSchema.Type.STRING, false),
                column("ledger_id", TableSchema.Type.INT64, false),
                column("entry_id", TableSchema.Type.INT64, false),
                column("publish_time_ms", TableSchema.Type.INT64, false),
                column("event_time_ms", TableSchema.Type.INT64, true),
                column("message_key", TableSchema.Type.BYTES, true),
                column("message_value", TableSchema.Type.BYTES, false),
                column("message_properties", TableSchema.Type.JSON, false));
        table.primaryKey = List.of("source_id", "topic_instance", "ledger_id", "entry_id");
        table.identityKey = table.primaryKey;
        table.validate();
        return table;
    }

    private static TableSchema.Column column(String name, TableSchema.Type type, boolean nullable) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = type.name();
        column.nullable = nullable;
        return column;
    }

    @Override public List<TableSchema> discover() throws Exception {
        try {
            transport.checkTopic();
            return List.of(table());
        } catch (Exception error) {
            throw translated(error);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try {
            return new PulsarSourcePosition(source.clusterId, settings.topic, subscription, transport.checkTopic(),
                    Id.EARLIEST, "").encode();
        } catch (Exception error) {
            throw translated(error);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try {
            String current = transport.checkTopic();
            Id broker = transport.subscriptionCursor();
            if (captured == null) {
                if (broker != null || !dependencies.isEmpty())
                    throw new IllegalStateException("PULSAR_SOURCE_SUBSCRIPTION_WITHOUT_JOURNAL");
            } else {
                var durable = decode(captured);
                validateIdentity(durable, current, dependencies);
                validateCursor(durable, broker);
                if (!durable.last().equals(Id.EARLIEST)) verifyRetained(durable);
            }
        } catch (Exception error) {
            throw translated(error);
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try {
            String current = transport.checkTopic();
            if (captured != null) validateIdentity(decode(captured), current, dependencies);
        } catch (Exception error) {
            throw translated(error);
        }
    }

    private void validateIdentity(PulsarSourcePosition durable, String current, List<SourcePosition> dependencies) {
        if (!durable.instance().equals(current)) throw new IllegalStateException("PULSAR_SOURCE_TOPIC_CHANGED");
        for (SourcePosition dependency : dependencies) {
            if (!durable.covers(decode(dependency)))
                throw new IllegalStateException("PULSAR_SOURCE_DEPENDENCY_CHANGED");
        }
    }

    private void verifyRetained(PulsarSourcePosition position) throws Exception {
        var retained = transport.retained(position.last());
        if (!position.hash().equals(hash(retained)))
            throw new IllegalStateException("PULSAR_SOURCE_RETAINED_CONTENT_CHANGED");
    }

    private static void validateCursor(PulsarSourcePosition durable, Id broker) {
        if (broker == null && !durable.last().equals(Id.EARLIEST)
                || broker != null && broker.entry() >= 0 && broker.compareTo(durable.last()) > 0)
            throw new IllegalStateException("PULSAR_SOURCE_SUBSCRIPTION_POSITION_CHANGED");
    }

    private static String hash(PulsarIngressTransport.Entry message) {
        // Admin and consumer APIs expose different metadata for the same precise ledger entry.
        return Codec.sha256(message.body());
    }

    private PulsarSourcePosition decode(SourcePosition position) {
        return PulsarSourcePosition.decode(position, source.clusterId, settings.topic, subscription);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        return position != null && decode(position).includes(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema schema) {
        if (origin == null || !TABLE_ID.equals(schema.id)) throw new IllegalStateException("PULSAR_SOURCE_BASELINE_REQUIRED");
        SourcePosition baseline = origin.encode();
        return new Snapshot() {
            @Override public SourcePosition baseline() { return baseline; }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        var durable = decode(captured);
        origin = durable.initial();
        var result = new Capture(durable, receiver);
        capture = result;
        result.thread.start();
        return result;
    }

    @Override public void close() throws Exception {
        try {
            var current = capture;
            if (current != null) current.close();
        } finally {
            transport.close();
        }
    }

    private SourceTransaction transaction(PulsarSourcePosition position, PulsarIngressTransport.Entry message) {
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId(message.id());
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var change = new Change();
        change.eventId = transaction.id + "/0";
        change.tableId = TABLE_ID;
        change.operation = Change.Operation.INSERT;
        var encoder = Base64.getEncoder();
        change.after = List.of(Cell.value(position.sourceId()), Cell.value(position.topic()), Cell.value(position.instance()),
                Cell.value(Long.toString(message.id().ledger())), Cell.value(Long.toString(message.id().entry())),
                Cell.value(Long.toString(message.publishTime())),
                Cell.value(message.eventTime() <= 0 ? null : Long.toString(message.eventTime())),
                Cell.value(message.key() == null ? null : encoder.encodeToString(message.key())),
                Cell.value(encoder.encodeToString(message.body())), Cell.value(Codec.encode(message.properties())));
        transaction.changes.add(change);
        return transaction;
    }

    private static Exception translated(Exception error) {
        if (error instanceof PulsarTransport.Failure failure)
            return new SyncFailure(failure.code, "PULSAR_CAPTURE", failure.retryable,
                    "The Pulsar source operation was not confirmed", failure, null, 0, null);
        return error;
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private final AtomicBoolean closed = new AtomicBoolean();
        private PulsarSourcePosition durable;
        private volatile Exception failure;

        private Capture(PulsarSourcePosition durable, Receiver receiver) {
            this.receiver = receiver;
            this.durable = durable;
            thread = new Thread(this::run, "rivomesh-pulsar-capture");
            thread.setDaemon(true);
        }

        private void run() {
            try (var read = transport.open(durable.instance(), durable.last().equals(Id.EARLIEST))) {
                while (!closed.get()) {
                    var entry = read.receive();
                    if (entry == null || closed.get()) continue;
                    validateIdentity(durable, transport.topicIdentity(), List.of());
                    validateCursor(durable, transport.subscriptionCursor());
                    String digest = hash(entry);
                    int order = entry.id().compareTo(durable.last());
                    if (order == 0 && !digest.equals(durable.hash()))
                        throw new IllegalStateException("PULSAR_SOURCE_REPLAY_CONTENT_CHANGED");
                    if (order > 0) {
                        var advanced = durable.following(entry.id(), digest);
                        receiver.committed(transaction(advanced, entry));
                        durable = advanced;
                    }
                    if (!closed.get()) read.acknowledge(entry);
                }
            } catch (Exception error) {
                if (!closed.get()) failure = translated(error);
            }
        }

        @Override public void check() throws Exception {
            Exception error = failure;
            if (error != null) throw error;
        }

        @Override public void close() throws InterruptedException {
            if (closed.compareAndSet(false, true)) {
                receiver.cancelled();
                thread.interrupt();
            }
            thread.join(15_000);
            if (thread.isAlive()) throw new IllegalStateException("PULSAR_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

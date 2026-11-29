package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.net.URI;
import java.time.Duration;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

public final class NatsJetStreamCdcSource implements SourceAdapter {
    private static final String DATABASE = "jetstream";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");
    private final Config.Source source;
    private final Config.NatsJetStreamSource settings;
    private final String generation, consumer, owner;
    private NatsSourcePosition origin;
    private volatile Capture capture;

    public NatsJetStreamCdcSource(PipelineConfig config, String generation) {
        source = config.source;
        settings = source.natsJetStream;
        this.generation = generation;
        owner = Codec.sha256(config.pipelineId + "\u0000" + generation);
        consumer = settings.durable + "_" + owner;
    }

    public static void validate(PipelineConfig config) {
        var source = config.source;
        var settings = source.natsJetStream;
        if (settings == null || settings.stream == null || !settings.stream.matches("[A-Za-z][A-Za-z0-9_-]{0,62}")
                || settings.durable == null || !settings.durable.matches("[A-Za-z][A-Za-z0-9_-]{0,62}")
                || settings.start == null || !Set.of("EARLIEST", "LATEST").contains(settings.start)
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.healthCheckMillis < 100 || config.maxTransactionRows < 1 || !config.databases.equals(List.of(DATABASE)))
            throw new IllegalArgumentException("NATS_SOURCE_CONFIG_INVALID");
        validateConnection(source);
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || (target.product != TargetProduct.POSTGRESQL && target.product != TargetProduct.KAFKA)
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.postgresExistingForeignKeys || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.explicitTablesOnly)
                throw new IllegalArgumentException("NATS_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    public static void validateConnection(Config.Source source) {
        var settings = source.natsJetStream;
        if (settings == null || settings.endpoints == null || settings.endpoints.size() > 19)
            throw new IllegalArgumentException("NATS_SOURCE_CONFIG_INVALID");
        if (source.username != null && !source.username.isEmpty() && (source.username.isBlank() || source.password == null))
            throw new IllegalArgumentException("NATS_SOURCE_CREDENTIAL_REQUIRED");
        String scheme = endpoint(settings.url);
        var addresses = new HashSet<String>();
        addresses.add(settings.url);
        for (String address : settings.endpoints) {
            if (!scheme.equals(endpoint(address)) || !addresses.add(address))
                throw new IllegalArgumentException("NATS_SOURCE_ENDPOINT_INVALID");
        }
    }

    public static void probeConnection(Config.Source source) throws Exception {
        validateConnection(source);
        try (var transport = new NatsIngressStream(source, null, null)) {
            transport.checkAccount();
        }
    }

    public static List<String> listStreams(Config.Source source) throws Exception {
        validateConnection(source);
        try (var transport = new NatsIngressStream(source, null, null)) {
            return transport.streamNames();
        }
    }

    private static String endpoint(String value) {
        try {
            if (value != null) {
                URI uri = URI.create(value);
                String scheme = uri.getScheme();
                int port = uri.getPort();
                if (("nats".equals(scheme) || "tls".equals(scheme)) && uri.getHost() != null && port != 0 && port <= 65535
                        && uri.getRawUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null
                        && uri.getRawPath().isEmpty())
                    return scheme;
            }
        } catch (IllegalArgumentException invalid) {
            // Return a stable diagnostic without echoing connection strings.
        }
        throw new IllegalArgumentException("NATS_SOURCE_ENDPOINT_INVALID");
    }

    @Override public String type() { return "NATS_JETSTREAM"; }

    @Override public boolean hasRelationalSnapshot() { return false; }

    private NatsIngressStream open() throws Exception { return new NatsIngressStream(source, consumer, owner); }

    private static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = "NATS_JETSTREAM";
        table.columns = List.of(column("source_id", TableSchema.Type.STRING), column("stream_name", TableSchema.Type.STRING),
                column("stream_instance", TableSchema.Type.STRING), column("stream_sequence", TableSchema.Type.INT64),
                column("message_subject", TableSchema.Type.STRING), column("message_timestamp_ms", TableSchema.Type.INT64),
                column("message_value", TableSchema.Type.BYTES), column("message_headers", TableSchema.Type.JSON));
        table.primaryKey = List.of("source_id", "stream_name", "stream_instance", "stream_sequence");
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
        try (var transport = open()) {
            transport.stream();
            return List.of(table());
        } catch (Exception failure) {
            throw NatsIngressStream.failure(failure);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (var transport = open()) {
            var stream = transport.stream();
            long start = "LATEST".equals(settings.start) ? stream.last() : stream.first() - 1;
            return new NatsSourcePosition(source.clusterId, settings.stream, consumer, stream.instance(), start, start, "").encode();
        } catch (Exception failure) {
            throw NatsIngressStream.failure(failure);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var transport = open()) {
            var observed = transport.stream();
            var broker = transport.consumer();
            if (captured == null) {
                if (broker != null || !dependencies.isEmpty())
                    throw new IllegalStateException("NATS_SOURCE_CONSUMER_WITHOUT_JOURNAL");
            } else {
                var position = decode(captured);
                verifyDependencies(position, dependencies);
                transport.validateRetained(position, observed);
                transport.validateConsumer(position, broker);
            }
        } catch (Exception failure) {
            throw NatsIngressStream.failure(failure);
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var transport = open()) {
            var observed = transport.stream();
            if (captured != null) {
                var position = decode(captured);
                verifyDependencies(position, dependencies);
                transport.validateRetained(position, observed);
            }
        } catch (Exception failure) {
            throw NatsIngressStream.failure(failure);
        }
    }

    private void verifyDependencies(NatsSourcePosition durable, List<SourcePosition> dependencies) {
        for (SourcePosition dependency : dependencies) {
            if (!durable.covers(decode(dependency))) throw new IllegalStateException("NATS_SOURCE_DEPENDENCY_CHANGED");
        }
    }

    private NatsSourcePosition decode(SourcePosition position) {
        return NatsSourcePosition.decode(position, source.clusterId, settings.stream, consumer);
    }

    @Override public boolean includes(SourcePosition captured, String transactionId) {
        return captured != null && decode(captured).includes(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema schema) {
        if (origin == null || !TABLE_ID.equals(schema.id)) throw new IllegalStateException("NATS_SOURCE_BASELINE_REQUIRED");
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
        var current = capture;
        if (current != null) current.close();
    }

    private SourceTransaction transaction(NatsSourcePosition position, io.nats.client.Message record) {
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId(record.metaData().streamSequence());
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var change = new Change();
        change.eventId = transaction.id + "/0";
        change.tableId = TABLE_ID;
        change.operation = Change.Operation.INSERT;
        var headers = new TreeMap<String, List<String>>();
        if (record.hasHeaders()) record.getHeaders().keySet().forEach(key -> headers.put(key, record.getHeaders().get(key)));
        change.after = List.of(Cell.value(position.sourceId()), Cell.value(position.stream()), Cell.value(position.instance()),
                Cell.value(Long.toString(record.metaData().streamSequence())), Cell.value(record.getSubject()),
                Cell.value(Long.toString(record.metaData().timestamp().toInstant().toEpochMilli())),
                Cell.value(Base64.getEncoder().encodeToString(record.getData())), Cell.value(Codec.encode(headers)));
        transaction.changes.add(change);
        return transaction;
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private final AtomicBoolean closed = new AtomicBoolean();
        private NatsSourcePosition durable;
        private volatile Exception failure;

        private Capture(NatsSourcePosition durable, Receiver receiver) {
            this.receiver = receiver;
            this.durable = durable;
            thread = new Thread(this::run, "rivomesh-nats-jetstream-capture");
            thread.setDaemon(true);
        }

        private void run() {
            try (var transport = open()) {
                transport.validateRetained(durable, transport.stream());
                var subscription = transport.open(durable);
                while (!closed.get()) {
                    var fetched = subscription.fetch(1, Duration.ofMillis(500));
                    for (var message : fetched) {
                        if (closed.get()) return;
                        var nativeMetadata = message.metaData();
                        if (!settings.stream.equals(nativeMetadata.getStream()) || !consumer.equals(nativeMetadata.getConsumer()))
                            throw new IllegalStateException("NATS_SOURCE_RECORD_IDENTITY_CHANGED");
                        transport.validateRetained(durable, transport.stream());
                        transport.validateConsumer(durable, transport.consumer());
                        long sequence = nativeMetadata.streamSequence();
                        String payloadHash = NatsIngressStream.digest(message.getSubject(), message.getData());
                        if (sequence == durable.last() && !durable.hash().isEmpty() && !payloadHash.equals(durable.hash()))
                            throw new IllegalStateException("NATS_SOURCE_REPLAY_CONTENT_CHANGED");
                        if (sequence > durable.last()) {
                            var advanced = durable.following(sequence, payloadHash);
                            receiver.committed(transaction(advanced, message));
                            durable = advanced;
                        }
                        if (!closed.get()) message.ackSync(Duration.ofSeconds(4));
                    }
                }
            } catch (Exception error) {
                if (!closed.get()) failure = NatsIngressStream.failure(error);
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
            thread.join(10_000);
            if (thread.isAlive()) throw new IllegalStateException("NATS_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

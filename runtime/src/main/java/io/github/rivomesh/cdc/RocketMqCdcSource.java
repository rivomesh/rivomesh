package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.rocketmq.RocketIngressTransport;
import io.github.rivomesh.transport.rocketmq.RocketIngressTransport.Record;
import io.github.rivomesh.transport.rocketmq.RocketTransport;

import java.net.URI;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

public final class RocketMqCdcSource implements SourceAdapter {
    private static final String DATABASE = "rocketmq";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");
    private final Config.Source source;
    private final Config.RocketMqSource settings;
    private final String generation, group, nameservers;
    private RocketSourcePosition origin;
    private volatile Capture capture;

    public RocketMqCdcSource(PipelineConfig config, String generation) {
        source = config.source;
        settings = source.rocketmq;
        this.generation = generation;
        group = settings.groupId + "_" + Codec.sha256(config.pipelineId + "\u0000" + generation);
        nameservers = String.join(";", addresses(settings));
    }

    public static void validate(PipelineConfig config) {
        var source = config.source;
        var settings = source.rocketmq;
        if (settings == null || !name(settings.topic, 127) || !name(settings.groupId, 62)
                || settings.start == null || !Set.of("EARLIEST", "LATEST").contains(settings.start)
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.healthCheckMillis < 100 || config.maxTransactionRows < 1 || !config.databases.equals(List.of(DATABASE)))
            throw new IllegalArgumentException("ROCKETMQ_SOURCE_CONFIG_INVALID");
        validateConnection(source);
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || (target.product != TargetProduct.POSTGRESQL && target.product != TargetProduct.KAFKA
                    && target.product != TargetProduct.RABBITMQ_STREAM)
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.postgresExistingForeignKeys || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.explicitTablesOnly)
                throw new IllegalArgumentException("ROCKETMQ_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    public static void validateConnection(Config.Source source) {
        var settings = source.rocketmq;
        if (settings == null || !name(settings.cluster, 127) || !name(settings.broker, 127))
            throw new IllegalArgumentException("ROCKETMQ_SOURCE_BROKER_CONFIG_REQUIRED");
        boolean accessKey = source.username != null && !source.username.isEmpty();
        boolean secretKey = source.password != null && !source.password.isEmpty();
        if (accessKey != secretKey || accessKey && !source.username.matches("[A-Za-z0-9_.-]{1,128}"))
            throw new IllegalArgumentException("ROCKETMQ_SOURCE_CREDENTIAL_PAIR_REQUIRED");
        addresses(settings);
    }

    public static void probeConnection(Config.Source source) throws Exception {
        validateConnection(source);
        var configured = source.rocketmq;
        try (var rocket = new RocketIngressTransport(String.join(";", addresses(configured)), configured.cluster,
                configured.broker, null, "rivomesh_connection_probe", source.username, source.password)) {
            rocket.checkBroker();
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    private static boolean name(String value, int maximum) {
        return value != null && value.length() <= maximum && value.matches("[A-Za-z0-9][A-Za-z0-9_-]*");
    }

    private static List<String> addresses(Config.RocketMqSource options) {
        if (options.endpoints == null || options.endpoints.size() > 9)
            throw new IllegalArgumentException("ROCKETMQ_SOURCE_NAMESERVER_INVALID");
        List<String> addresses = new ArrayList<>();
        addresses.add(address(options.url));
        options.endpoints.forEach(endpoint -> addresses.add(address(endpoint)));
        if (new HashSet<>(addresses).size() != addresses.size()) throw new IllegalArgumentException("ROCKETMQ_SOURCE_NAMESERVER_INVALID");
        return addresses;
    }

    private static String address(String value) {
        try {
            if (value != null) {
                URI uri = URI.create(value);
                int port = uri.getPort();
                if ("rocketmq".equals(uri.getScheme()) && uri.getHost() != null && port >= 1 && port <= 65_535
                        && uri.getRawUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null
                        && uri.getRawPath().isEmpty()) return uri.getHost() + ":" + port;
            }
        } catch (IllegalArgumentException invalid) {
            // Report a fixed validation code in case the rejected URI contains credentials.
        }
        throw new IllegalArgumentException("ROCKETMQ_SOURCE_NAMESERVER_INVALID");
    }

    private RocketIngressTransport open() throws Exception {
        return new RocketIngressTransport(nameservers, settings.cluster, settings.broker, settings.topic, group,
                source.username, source.password);
    }

    @Override public String type() { return "ROCKETMQ"; }

    @Override public boolean hasRelationalSnapshot() { return false; }

    private static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = "ROCKETMQ";
        table.columns = List.of(column("source_id", TableSchema.Type.STRING, false), column("broker_name", TableSchema.Type.STRING, false),
                column("topic_name", TableSchema.Type.STRING, false), column("anchor_hash", TableSchema.Type.STRING, false),
                column("queue_offset", TableSchema.Type.INT64, false), column("commitlog_offset", TableSchema.Type.INT64, false),
                column("message_id", TableSchema.Type.STRING, false), column("born_time_ms", TableSchema.Type.INT64, false),
                column("store_time_ms", TableSchema.Type.INT64, false), column("message_keys", TableSchema.Type.STRING, true),
                column("message_tags", TableSchema.Type.STRING, true), column("message_value", TableSchema.Type.BYTES, false),
                column("message_properties", TableSchema.Type.JSON, false));
        table.primaryKey = List.of("source_id", "broker_name", "topic_name", "anchor_hash", "queue_offset");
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
        try (var rocket = open()) {
            requireNonempty(rocket.queue());
            return List.of(table());
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (var rocket = open()) {
            var queue = rocket.queue();
            requireNonempty(queue);
            if (rocket.confirmed() >= 0) throw new IllegalStateException("ROCKETMQ_SOURCE_GROUP_WITHOUT_JOURNAL");
            rocket.prepareGroup();
            var anchor = rocket.retained(queue.first());
            long start = "LATEST".equals(settings.start) ? queue.next() : queue.first();
            return new RocketSourcePosition(source.clusterId, settings.topic, settings.broker, group, start, start,
                    anchor.offset(), anchor.physicalOffset(), RocketSourcePosition.digest(anchor), -1, "").encode();
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    private static void requireNonempty(RocketIngressTransport.Queue queue) {
        if (queue.first() == queue.next()) throw new IllegalStateException("ROCKETMQ_SOURCE_RETAINED_ANCHOR_REQUIRED");
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var rocket = open()) {
            var queue = rocket.queue();
            long confirmed = rocket.confirmed();
            if (captured == null) {
                if (confirmed >= 0 || !dependencies.isEmpty()) throw new IllegalStateException("ROCKETMQ_SOURCE_GROUP_WITHOUT_JOURNAL");
            } else {
                var durable = decode(captured);
                requireRetained(durable, rocket, queue);
                requireAcknowledgement(durable, confirmed);
                verifyDependencies(durable, dependencies);
            }
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var rocket = open()) {
            var queue = rocket.queue();
            if (captured != null) {
                var durable = decode(captured);
                requireRetained(durable, rocket, queue);
                verifyDependencies(durable, dependencies);
            }
        } catch (Exception failure) {
            throw translated(failure);
        }
    }

    private static void requireRetained(RocketSourcePosition durable, RocketIngressTransport rocket,
                                        RocketIngressTransport.Queue queue) throws Exception {
        if (queue.first() != durable.anchorOffset() || durable.next() < queue.first() || durable.next() > queue.next())
            throw new IllegalStateException("ROCKETMQ_SOURCE_RETENTION_GAP");
        durable.requireAnchor(rocket.retained(durable.anchorOffset()));
        if (durable.next() != durable.origin()) durable.requireLast(rocket.retained(durable.next() - 1));
    }

    private static void requireAcknowledgement(RocketSourcePosition durable, long confirmed) {
        if (confirmed >= 0 && (confirmed < durable.origin() || confirmed > durable.next()))
            throw new IllegalStateException("ROCKETMQ_SOURCE_BROKER_OFFSET_CHANGED");
    }

    private void verifyDependencies(RocketSourcePosition durable, List<SourcePosition> dependencies) {
        for (SourcePosition dependency : dependencies) {
            if (!durable.covers(decode(dependency))) throw new IllegalStateException("ROCKETMQ_SOURCE_DEPENDENCY_CHANGED");
        }
    }

    private RocketSourcePosition decode(SourcePosition position) {
        return RocketSourcePosition.decode(position, source.clusterId, settings.topic, settings.broker, group);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        return position != null && decode(position).includes(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema table) {
        if (origin == null || !TABLE_ID.equals(table.id)) throw new IllegalStateException("ROCKETMQ_SOURCE_BASELINE_REQUIRED");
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

    private SourceTransaction transaction(RocketSourcePosition position, Record message) {
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId(message.offset());
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var row = new Change();
        row.tableId = TABLE_ID;
        row.eventId = transaction.id + "/0";
        row.operation = Change.Operation.INSERT;
        row.after = List.of(Cell.value(position.sourceId()), Cell.value(position.broker()), Cell.value(position.topic()),
                Cell.value(position.anchorHash()), Cell.value(Long.toString(message.offset())),
                Cell.value(Long.toString(message.physicalOffset())), Cell.value(message.id()),
                Cell.value(Long.toString(message.bornTime())), Cell.value(Long.toString(message.storeTime())),
                Cell.value(message.keys()), Cell.value(message.tags()),
                Cell.value(Base64.getEncoder().encodeToString(message.body())), Cell.value(Codec.encode(message.properties())));
        transaction.changes.add(row);
        return transaction;
    }

    private static Exception translated(Exception failure) {
        if (failure instanceof RocketTransport.Failure rejected)
            return new SyncFailure(rejected.code, "ROCKETMQ_CAPTURE", rejected.retryable,
                    "RocketMQ could not confirm a source operation", rejected, null, 0, null);
        return failure;
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private final AtomicBoolean closed = new AtomicBoolean();
        private RocketSourcePosition durable;
        private volatile Exception failure;

        private Capture(RocketSourcePosition durable, Receiver receiver) {
            this.receiver = receiver;
            this.durable = durable;
            thread = new Thread(this::run, "rivomesh-rocketmq-capture");
            thread.setDaemon(true);
        }

        private void run() {
            try (var rocket = open()) {
                requireRetained(durable, rocket, rocket.queue());
                long confirmed = rocket.confirmed();
                requireAcknowledgement(durable, confirmed);
                if (confirmed < durable.next()) rocket.confirm(durable.next());
                while (!closed.get()) {
                    var messages = rocket.pull(durable.next(), 32);
                    if (messages.isEmpty()) {
                        Thread.sleep(250);
                        continue;
                    }
                    requireRetained(durable, rocket, rocket.queue());
                    requireAcknowledgement(durable, rocket.confirmed());
                    for (Record message : messages) {
                        if (closed.get()) return;
                        var advanced = durable.following(message);
                        receiver.committed(transaction(advanced, message));
                        durable = advanced;
                    }
                    if (!closed.get()) rocket.confirm(durable.next());
                }
            } catch (Exception rejected) {
                if (!closed.get()) failure = translated(rejected);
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
            thread.join(12_000);
            if (thread.isAlive()) throw new IllegalStateException("ROCKETMQ_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

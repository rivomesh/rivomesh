package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.ibmmq.IbmMqAddress;
import io.github.rivomesh.transport.ibmmq.IbmMqTransport;

import java.util.Base64;
import java.util.List;
import java.util.Map;

/** Exclusive persistent local queue capture, with native MQCMIT after durable journaling. */
public final class IbmMqCdcSource implements SourceAdapter {
    public static final String TYPE = "IBM_MQ";
    private static final String DATABASE = "ibmmq";
    private static final String TABLE = TableSchema.identity(DATABASE, "", "messages");

    private final Config.Source source;
    private final Config.IbmMqSource settings;
    private final String generation;
    private IbmMqTransport transport;
    private String queueIdentity;
    private Capture capture;

    public IbmMqCdcSource(PipelineConfig config, String generation) {
        source = config.source;
        settings = source.ibmMq;
        this.generation = generation;
    }

    public static void validate(PipelineConfig config) {
        Config.Source source = config.source;
        var settings = source.ibmMq;
        if (settings == null || !List.of(DATABASE).equals(config.databases)
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || settings.maxMessageBytes < 1024 || settings.maxMessageBytes > 1024 * 1024)
            throw new IllegalArgumentException("IBM_MQ_SOURCE_CONFIG_INVALID");
        IbmMqAddress.validateLogin(settings.url, source.username, source.password);
        IbmMqAddress.validateQueue(settings.queue);
        for (var target : config.targets) {
            if (target == null || target.product != TargetProduct.POSTGRESQL || target.postgresExistingForeignKeys
                    || target.reuseBusinessStructure() || target.explicitTablesOnly
                    || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY)
                throw new IllegalArgumentException("IBM_MQ_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    @Override public String type() { return TYPE; }
    @Override public boolean hasRelationalSnapshot() { return false; }

    @Override public List<TableSchema> discover() throws Exception {
        if (transport == null) {
            try {
                requireDriver();
                IbmMqTransport.probe(settings.url, source.username, source.password);
            } catch (IbmMqTransport.Failure failure) {
                throw translated(failure, "SOURCE_CONNECT");
            }
        }
        var table = new TableSchema();
        table.id = TABLE;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = TYPE;
        table.columns = List.of(column("source_id", TableSchema.Type.STRING), column("queue_name", TableSchema.Type.STRING),
                column("queue_identity", TableSchema.Type.STRING), column("message_id", TableSchema.Type.STRING),
                column("message_format", TableSchema.Type.STRING), column("message_ccsid", TableSchema.Type.INT64),
                column("message_value", TableSchema.Type.BYTES));
        table.primaryKey = List.of("source_id", "queue_identity", "message_id");
        table.identityKey = table.primaryKey;
        table.validate();
        return List.of(table);
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = type.name();
        column.nullable = false;
        return column;
    }

    static void requireDriver() throws SyncFailure {
        try {
            Class.forName("com.ibm.mq.MQQueueManager", false, IbmMqCdcSource.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError unavailable) {
            throw new SyncFailure("IBM_MQ_SDK_UNAVAILABLE", "SOURCE_CONNECT", false,
                    "Install the IBM MQ Java client on the executor", unavailable, null, 0, null);
        }
    }

    private void open() throws Exception {
        if (transport != null) return;
        requireDriver();
        try {
            transport = new IbmMqTransport(settings.url, source.username, source.password, settings.queue, true,
                    settings.maxMessageBytes);
            queueIdentity = Codec.sha256(Codec.encode(transport.identity()));
        } catch (IbmMqTransport.Failure failure) {
            throw translated(failure, "SOURCE_CONNECT");
        }
    }

    @Override public SourcePosition position() throws Exception {
        open();
        return new Position(queueIdentity, "").encode();
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        if (captured == null) return;
        open();
        checkTopology(captured, dependencies);
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        if (!decode(captured).identity.equals(queueIdentity)) throw new IllegalStateException("IBM_MQ_SOURCE_QUEUE_CHANGED");
        if (dependencies.stream().anyMatch(required -> !covers(captured, required)))
            throw new IllegalStateException("IBM_MQ_SOURCE_DEPENDENCY_CHANGED");
        if (capture != null) capture.check();
    }

    @Override public Snapshot snapshot(TableSchema table) {
        if (!TABLE.equals(table.id) || queueIdentity == null) throw new IllegalStateException("IBM_MQ_SOURCE_POSITION_INVALID");
        SourcePosition baseline = new Position(queueIdentity, "").encode();
        return new Snapshot() {
            @Override public SourcePosition baseline() { return baseline; }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) throws Exception {
        validateFailover(captured, List.of());
        capture = new Capture(receiver);
        capture.thread.start();
        return capture;
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public boolean includes(SourcePosition position, String transactionId) {
        if (position == null) return false;
        var last = decode(position);
        return !last.messageId.isEmpty() && last.transactionId().equals(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        if (captured == null || required == null) return false;
        var current = decode(captured);
        var earlier = decode(required);
        return current.identity.equals(earlier.identity) && (earlier.messageId.isEmpty() || current.messageId.equals(earlier.messageId));
    }

    @Override public void close() throws Exception {
        if (capture != null) capture.close();
        if (transport != null) {
            try { transport.close(); }
            catch (IbmMqTransport.Failure failure) { throw translated(failure, "SOURCE_CONNECT"); }
        }
    }

    private SourceTransaction transaction(IbmMqTransport.Delivery delivery) {
        var position = new Position(queueIdentity, delivery.id());
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId();
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var change = new Change();
        change.tableId = TABLE;
        change.eventId = transaction.id + "/0";
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(source.clusterId), Cell.value(settings.queue), Cell.value(queueIdentity),
                Cell.value(delivery.id()), Cell.value(delivery.format()), Cell.value(Integer.toString(delivery.ccsid())),
                Cell.value(Base64.getEncoder().encodeToString(delivery.value())));
        transaction.changes.add(change);
        return transaction;
    }

    private Position decode(SourcePosition position) {
        if (position == null || !TYPE.equals(position.getSourceType()) || !source.clusterId.equals(position.getSourceId()))
            throw new IllegalStateException("IBM_MQ_SOURCE_POSITION_INVALID");
        position.requireSupportedFormat();
        var fields = position.getPayload();
        String identity = fields.get("queueIdentity"), last = fields.get("messageId");
        if (fields.size() != 3 || !settings.queue.equals(fields.get("queue")) || identity == null
                || !identity.matches("[0-9a-f]{64}") || last == null || !last.isEmpty() && !last.matches("[0-9a-f]{48}"))
            throw new IllegalStateException("IBM_MQ_SOURCE_POSITION_INVALID");
        return new Position(identity, last);
    }

    private final class Position {
        final String identity, messageId;

        Position(String identity, String messageId) {
            this.identity = identity;
            this.messageId = messageId;
        }

        String transactionId() { return "ibmmq:" + identity + ":" + messageId; }

        SourcePosition encode() {
            return new SourcePosition(1, TYPE, source.clusterId,
                    Map.of("queue", settings.queue, "queueIdentity", identity, "messageId", messageId));
        }
    }

    static SyncFailure translated(IbmMqTransport.Failure failure, String stage) {
        return new SyncFailure(failure.code, stage, failure.retryable,
                "IBM MQ did not confirm the native operation", failure, null, 0, null);
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private volatile boolean closed;
        private volatile Exception problem;

        Capture(Receiver receiver) {
            this.receiver = receiver;
            thread = Thread.ofPlatform().name("rivomesh-ibm-mq-capture").daemon().unstarted(this::run);
        }

        private void run() {
            try {
                while (!closed) {
                    var delivery = transport.receive();
                    if (delivery == null || closed) continue;
                    receiver.committed(transaction(delivery));
                    if (!closed) transport.acknowledge();
                }
            } catch (Exception failure) {
                if (!closed) problem = failure instanceof IbmMqTransport.Failure nativeFailure
                        ? translated(nativeFailure, "SOURCE_READ") : failure;
            }
        }

        @Override public void check() throws Exception {
            if (problem != null) throw problem;
        }

        @Override public void close() throws InterruptedException {
            if (!closed) {
                closed = true;
                receiver.cancelled();
            }
            thread.join(6000);
            if (thread.isAlive()) throw new IllegalStateException("IBM_MQ_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

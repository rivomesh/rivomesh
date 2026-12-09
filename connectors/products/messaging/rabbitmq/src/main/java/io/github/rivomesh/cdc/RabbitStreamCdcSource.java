package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress;

import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/** Captures one pre-provisioned RabbitMQ stream with an exact retained-message witness. */
public final class RabbitStreamCdcSource implements SourceAdapter {
    private static final String DATABASE = "rabbitmq";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");

    public record Settings(RabbitStreamIngress.Settings connection, String sourceId,
                           String consumer, int superStreamPartitions) {}

    private final String sourceId;
    private final String generation, consumer, stream;
    private final RabbitStreamIngress transport;
    private RabbitStreamPosition origin;
    private volatile Capture capture;

    public RabbitStreamCdcSource(Settings settings, String pipelineId, String generation) throws Exception {
        this(settings, pipelineId, generation, settings.connection().stream());
    }

    RabbitStreamCdcSource(Settings settings, String pipelineId, String generation, String stream) throws Exception {
        sourceId = settings.sourceId();
        this.stream = stream;
        this.generation = generation;
        String salt = settings.superStreamPartitions() == 0 ? "" : "\u0000" + stream;
        consumer = settings.consumer() + "." + Codec.sha256(pipelineId + "\u0000" + generation + salt);
        try {
            transport = new RabbitStreamIngress(settings.connection().forStream(stream));
        } catch (RabbitStreamIngress.Failure failure) { throw translated(failure); }
    }

    @Override public String type() { return "RABBITMQ_STREAM"; }

    @Override public boolean hasRelationalSnapshot() { return false; }

    static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = "RABBITMQ_STREAM";
        table.columns = List.of(column("source_id", TableSchema.Type.STRING), column("stream_name", TableSchema.Type.STRING),
                column("native_offset", TableSchema.Type.INT64), column("chunk_time_ms", TableSchema.Type.INT64),
                column("message_value", TableSchema.Type.BYTES));
        table.primaryKey = List.of("source_id", "stream_name", "native_offset");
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
        extent();
        return List.of(table());
    }

    @Override public SourcePosition position() throws Exception {
        long first = Math.max(0, extent().first());
        return new RabbitStreamPosition(sourceId, stream, consumer, first, first - 1, "").encode();
    }

    private RabbitStreamIngress.Extent extent() throws Exception {
        try { return transport.extent(); }
        catch (RabbitStreamIngress.Failure failure) { throw translated(failure); }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        checkTopology(captured, dependencies);
        if (captured != null) verifyRetained(decode(captured));
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        var observed = extent();
        if (captured == null) {
            if (!dependencies.isEmpty()) throw invalid("SCOPE_WITHOUT_JOURNAL");
            return;
        }
        var durable = decode(captured);
        long oldestRequired = durable.last() < durable.first() ? durable.first() : durable.last();
        if (observed.first() > oldestRequired || durable.last() >= durable.first() && observed.last() < durable.last())
            throw invalid("RETAINED_OFFSET_UNAVAILABLE");
        for (SourcePosition dependency : dependencies)
            if (!durable.covers(decode(dependency))) throw invalid("DEPENDENCY_CHANGED");
    }

    private void verifyRetained(RabbitStreamPosition durable) throws Exception {
        if (durable.last() < durable.first()) return;
        try {
            var retained = transport.retained(durable.last());
            if (!durable.bodyHash().equals(witness(retained, retained.body())))
                throw invalid("RETAINED_MESSAGE_CHANGED");
        } catch (RabbitStreamIngress.Failure failure) { throw translated(failure); }
    }

    private RabbitStreamPosition decode(SourcePosition position) {
        return RabbitStreamPosition.decode(position, sourceId, stream, consumer);
    }

    SourcePosition initialPosition(SourcePosition position) {
        return decode(position).initial().encode();
    }

    private static String witness(RabbitStreamIngress.Frame frame, byte[] body) {
        return Codec.sha256(frame.timestampMillis() + "\n" + Codec.sha256(body));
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

    private SourceTransaction transaction(RabbitStreamPosition position, RabbitStreamIngress.Frame frame, byte[] body) {
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId(frame.offset());
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var change = new Change();
        change.eventId = transaction.id + "/0";
        change.tableId = TABLE_ID;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(sourceId), Cell.value(stream), Cell.value(Long.toString(frame.offset())),
                Cell.value(Long.toString(frame.timestampMillis())), Cell.value(Base64.getEncoder().encodeToString(body)));
        transaction.changes.add(change);
        return transaction;
    }

    private static IllegalStateException invalid(String suffix) { return new IllegalStateException("RABBIT_STREAM_SOURCE_" + suffix); }

    static Exception translated(RabbitStreamIngress.Failure failure) {
        return new SyncFailure(failure.code, "RABBITMQ_CAPTURE", failure.retryable, "The RabbitMQ Stream operation was not confirmed",
                failure, null, 0, null);
    }

    private final class Capture implements Stream {
        final Receiver receiver;
        final Thread thread;
        final AtomicBoolean closed = new AtomicBoolean();
        volatile Exception failure;
        volatile RabbitStreamPosition durable;

        Capture(RabbitStreamPosition durable, Receiver receiver) {
            this.receiver = receiver;
            this.durable = durable;
            thread = Thread.ofPlatform().name("rivomesh-rabbit-stream-capture").daemon().unstarted(this::run);
        }

        void run() {
            try {
                verifyRetained(durable);
                try (var reader = transport.open(consumer, () -> durable.last() + 1)) {
                    if (reader.storedOffset() > durable.last()) throw invalid("NATIVE_OFFSET_AHEAD_OF_JOURNAL");
                    while (!closed.get()) {
                        var frame = reader.poll(250);
                        if (frame == null || closed.get()) continue;
                        byte[] body = frame.body();
                        String hash = witness(frame, body);
                        if (frame.offset() == durable.last() && !hash.equals(durable.bodyHash()))
                            throw invalid("RETAINED_MESSAGE_CHANGED");
                        if (frame.offset() > durable.last()) {
                            if (frame.offset() > durable.last() + 1 && extent().first() > durable.last() + 1)
                                throw invalid("RETAINED_OFFSET_UNAVAILABLE");
                            var advanced = durable.following(frame.offset(), hash);
                            receiver.committed(transaction(advanced, frame, body));
                            durable = advanced;
                            if (!closed.get()) frame.storeOffset();
                        }
                        frame.releaseCredit();
                    }
                }
            } catch (Exception error) {
                if (!closed.get()) failure = error instanceof RabbitStreamIngress.Failure refused ? translated(refused) : error;
            }
        }

        @Override public void check() throws Exception { if (failure != null) throw failure; }

        @Override public void close() throws InterruptedException {
            if (closed.compareAndSet(false, true)) {
                receiver.cancelled();
            }
            thread.join(10_000);
            if (thread.isAlive()) throw invalid("CLOSE_TIMEOUT");
        }
    }
}

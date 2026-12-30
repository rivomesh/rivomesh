package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/** Single-table message sources with a position-only snapshot. Brokers own decoding and delivery. */
public abstract class MessageCaptureSource<P extends MessageCaptureSource.Position<P>> implements SourceAdapter {
    public interface Position<P> {
        SourcePosition encode();
        P initial();
        boolean includes(String transactionId);
        boolean covers(P required);
    }

    public interface Reader extends Stream {
        void start();
    }

    /** Brokers own the poll loop and decide whether cancellation may interrupt it. */
    protected abstract static class ThreadReader implements Reader {
        protected final Receiver receiver;
        protected final Thread thread;
        protected final AtomicBoolean closed = new AtomicBoolean();
        protected volatile Exception failure;

        protected ThreadReader(Receiver receiver, String name) {
            this.receiver = receiver;
            thread = Thread.ofPlatform().name(name).daemon().unstarted(this::run);
        }

        protected abstract void run();
        @Override public final void start() { thread.start(); }
        @Override public final void check() throws Exception {
            Exception error = failure;
            if (error != null) throw error;
        }
    }

    /** Discovery of an ordered queue first verifies the broker's persistent queue identity. */
    public abstract static class OrderedQueue<P extends Position<P>> extends MessageCaptureSource<P> {
        protected OrderedQueue(String tableId, String errorPrefix) { super(() -> tableId, errorPrefix); }

        protected abstract String readIdentity() throws Exception;
        protected abstract Exception translated(Exception failure);

        protected final String identity() throws Exception {
            try { return readIdentity(); }
            catch (Exception failure) { throw translated(failure); }
        }

        protected abstract TableSchema table();

        protected final void checkQueueIdentity(String current, SourcePosition captured,
                                                List<SourcePosition> dependencies, Function<P, String> identity) {
            if (captured == null) {
                if (!dependencies.isEmpty()) throw new IllegalStateException(errorPrefix + "SCOPE_WITHOUT_JOURNAL");
                return;
            }
            P durable = decode(captured);
            if (!identity.apply(durable).equals(current)) throw new IllegalStateException(errorPrefix + "QUEUE_CHANGED");
            for (SourcePosition dependency : dependencies)
                if (!durable.covers(decode(dependency))) throw new IllegalStateException(errorPrefix + "DEPENDENCY_CHANGED");
        }

        @Override public final List<TableSchema> discover() throws Exception {
            identity();
            return List.of(table());
        }

        @Override public final void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
            checkTopology(captured, dependencies);
        }
    }

    private final Supplier<String> tableId;
    protected final String errorPrefix;
    private volatile Reader active;
    private P origin;

    protected MessageCaptureSource(Supplier<String> tableId, String errorPrefix) {
        this.tableId = tableId;
        this.errorPrefix = errorPrefix;
    }

    protected final P origin() { return origin; }
    protected abstract P decode(SourcePosition position);
    protected abstract Reader reader(P durable, Receiver receiver);

    @Override public final boolean hasRelationalSnapshot() { return false; }

    @Override public final boolean includes(SourcePosition position, String transactionId) {
        return position != null && decode(position).includes(transactionId);
    }

    @Override public final boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public final void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public final Snapshot snapshot(TableSchema table) {
        if (origin == null || !tableId.get().equals(table.id))
            throw new IllegalStateException(errorPrefix + "BASELINE_REQUIRED");
        return Snapshot.positionOnly(origin.encode());
    }

    @Override public final Stream stream(SourcePosition captured, Receiver receiver) {
        P durable = decode(captured);
        origin = durable.initial();
        Reader next = reader(durable, receiver);
        active = next;
        next.start();
        return next;
    }

    @Override public void close() throws Exception {
        Reader current = active;
        if (current != null) current.close();
    }

    protected final SourceTransaction singleInsert(String id, String generation, SourcePosition position, List<Cell> row) {
        var transaction = new SourceTransaction();
        transaction.id = id;
        transaction.streamGeneration = generation;
        transaction.position = position;
        var change = new Change();
        change.eventId = id + "/0";
        change.tableId = tableId.get();
        change.operation = Change.Operation.INSERT;
        change.after = row;
        transaction.changes.add(change);
        return transaction;
    }
}

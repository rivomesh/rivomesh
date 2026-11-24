package io.github.rivomesh.cdc;

import java.util.Map;

public final class Gbase8aSink implements SinkAdapter {
    private final MessageSink delegate;

    public Gbase8aSink(Gbase8aMaterializer.Settings settings, PublicationStore store) throws Exception {
        delegate = new MessageSink(settings.subscription(), settings.mappings(), store,
                () -> new Gbase8aMaterializer(settings), Gbase8aMaterializer.MAX_MESSAGE_BYTES);
    }

    @Override public String id() { return delegate.id(); }
    @Override public boolean includes(TableSchema table) { return delegate.includes(table); }
    @Override public Consistency consistency() { return Consistency.VERSIONED_MATERIALIZATION; }
    @Override public void prepare(long epoch, TableSchema table) throws Exception { delegate.prepare(epoch, table); }
    @Override public Checkpoint activate(long epoch) throws Exception { return delegate.activate(epoch); }
    @Override public Checkpoint checkpoint() throws Exception { return delegate.checkpoint(); }
    @Override public void apply(long epoch, long sequence, SourceTransaction tx) throws Exception {
        delegate.apply(epoch, sequence, tx);
    }
    @Override public SnapshotCheckpoint beginSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot) throws Exception {
        return delegate.beginSnapshot(epoch, table, snapshot);
    }
    @Override public void snapshotPart(long epoch, TableSchema table, String id, Journal.SnapshotPart part) throws Exception {
        delegate.snapshotPart(epoch, table, id, part);
    }
    @Override public void finishSnapshot(long epoch, TableSchema table, Journal.SnapshotState snapshot) throws Exception {
        delegate.finishSnapshot(epoch, table, snapshot);
    }
    @Override public Map<String,Object> diagnostics() throws Exception {
        Map<String,Object> status = delegate.diagnostics();
        status.put("consistency", consistency().name());
        return status;
    }
    @Override public void close() { delegate.close(); }
}

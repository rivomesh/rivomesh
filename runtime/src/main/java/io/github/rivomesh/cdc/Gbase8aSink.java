package io.github.rivomesh.cdc;

import java.util.Map;
import java.util.Collection;

public final class Gbase8aSink implements SinkAdapter {
    private final MessageSink delegate;
    private final Gbase8aMaterializer.Settings settings;
    private final PublicationStore store;

    public Gbase8aSink(Gbase8aMaterializer.Settings settings, PublicationStore store) throws Exception {
        this.settings=settings;
        this.store=store;
        delegate = new MessageSink(settings.subscription(), settings.mappings(), store,
                () -> new Gbase8aMaterializer(settings), Gbase8aMaterializer.MAX_MESSAGE_BYTES, null, false, settings.routing());
    }

    public boolean hasExportBaseline(){return settings.exportBaseline()!=null;}

    public void prepareVerifiedBaseline(JdbcJournal journal,Journal.Lease lease,Collection<TableSchema> schemas,
                                        Map<String,Journal.SnapshotState> snapshots,SnapshotDispatcher.Health health,
                                        SubscriberFailure diagnostic)throws Exception{
        if(!hasExportBaseline()||!(store instanceof JdbcPublicationStore jdbc))throw Gbase8aExistingExport.fail("CONFIG_INVALID");
        var included=schemas.stream().filter(this::includes).toList();
        if(included.size()!=1)throw Gbase8aExistingExport.fail("SINGLE_TABLE_REQUIRED");
        var table=included.getFirst();
        var snapshot=SnapshotDispatcher.snapshot(snapshots,table);
        health.check();
        activate(lease.epoch);
        try(var materializer=new Gbase8aMaterializer(settings)){
            materializer.verifyAndRetainExport(journal,jdbc,lease,table,snapshot,health);
        }
        SnapshotDispatcher.prepare(journal,lease,this,schemas,snapshots,health,diagnostic);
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

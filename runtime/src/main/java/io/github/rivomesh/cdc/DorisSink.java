package io.github.rivomesh.cdc;

import java.util.*;

/** Versioned analytical materialization; source transactions may become visible in separate table batches. */
public final class DorisSink implements SinkAdapter {
    private final MessageSink delegate;
    private final DorisMaterializer.Settings settings;
    private final PublicationStore store;
    public DorisSink(DorisMaterializer.Settings settings,PublicationStore store,int maximumMessageBytes)throws Exception{
        this.settings=settings;
        this.store=store;
        delegate=new MessageSink(settings.subscriptionId,settings.mappings,store,
                ()->AnalyticalTargets.open("DORIS",DorisTargetProvider.fromNative(settings)),
                maximumMessageBytes,null,false,settings.routing);
    }
    public boolean hasParquetBaseline(){return settings.parquetBaseline!=null;}
    public void prepareVerifiedBaseline(JdbcJournal journal,Journal.Lease lease,Collection<TableSchema> schemas,
                                        Map<String,Journal.SnapshotState> snapshots,SnapshotDispatcher.Health health,
                                        SubscriberFailure diagnostic)throws Exception{
        if(!hasParquetBaseline()||!(store instanceof JdbcPublicationStore jdbc))
            throw DorisExistingBaseline.fail("CONFIG_INVALID");
        var selected=schemas.stream().filter(this::includes).toList();
        if(selected.size()!=1)throw DorisExistingBaseline.fail("SINGLE_TABLE_REQUIRED");
        var table=selected.getFirst();
        var snapshot=SnapshotDispatcher.snapshot(snapshots,table);
        health.check();
        activate(lease.epoch);
        io.github.rivomesh.api.AnalyticalBaseline.PriorReceipt previous;
        try (var connection = journal.connect()) {
            var receipt = jdbc.offlineReceipt(connection, settings.generation);
            previous = new io.github.rivomesh.api.AnalyticalBaseline.PriorReceipt(
                    receipt.progress(), receipt.sequence(), receipt.identityHash(), journal.hasTargetSnapshotReceipt(settings.subscriptionId));
        }
        try(var materializer=new DorisMaterializer(settings)){
            materializer.verifyAndRetainParquetBaseline(journal,jdbc,lease.epoch,previous,table,snapshot,health::check);
        }
        SnapshotDispatcher.prepare(journal,lease,this,schemas,snapshots,health,diagnostic);
    }
    @Override public String id(){return delegate.id();}
    @Override public boolean includes(TableSchema table){return delegate.includes(table);}
    @Override public Consistency consistency(){return Consistency.VERSIONED_MATERIALIZATION;}
    @Override public void prepare(long epoch,TableSchema table)throws Exception{delegate.prepare(epoch,table);}
    @Override public Checkpoint activate(long epoch)throws Exception{return delegate.activate(epoch);}
    @Override public Checkpoint checkpoint()throws Exception{return delegate.checkpoint();}
    @Override public void apply(long epoch,long sequence,SourceTransaction tx)throws Exception{delegate.apply(epoch,sequence,tx);}
    @Override public SnapshotCheckpoint beginSnapshot(long epoch,TableSchema table,Journal.SnapshotState snapshot)throws Exception{return delegate.beginSnapshot(epoch,table,snapshot);}
    @Override public void snapshotPart(long epoch,TableSchema table,String id,Journal.SnapshotPart part)throws Exception{delegate.snapshotPart(epoch,table,id,part);}
    @Override public void finishSnapshot(long epoch,TableSchema table,Journal.SnapshotState snapshot)throws Exception{delegate.finishSnapshot(epoch,table,snapshot);}
    @Override public Map<String,Object> diagnostics()throws Exception{Map<String,Object> result=delegate.diagnostics();result.put("consistency",consistency().name());return result;}
    @Override public void close(){delegate.close();}
}

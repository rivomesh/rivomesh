package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalOperations;
import io.github.rivomesh.api.AnalyticalTargetProvider;

import java.util.*;

/** Versioned materialization; publication receipts do not imply cross-row SQL transactions. */
public final class LegacyAnalyticalSink implements SinkAdapter {
    private final MessageSink delegate;
    private final AnalyticalTargetProvider.Settings settings;
    private final PublicationStore store;
    private final AnalyticalOperations provider;
    private final AnalyticalOperations.Baseline baseline;

    public LegacyAnalyticalSink(String product, AnalyticalTargetProvider.Settings settings, PublicationStore store,
                                int maximumMessageBytes, boolean incrementalOnly) throws Exception {
        this.settings = settings;
        this.store = store;
        provider = AnalyticalTargets.operations(product);
        baseline = provider.baseline(settings.options(), incrementalOnly);
        delegate = new MessageSink(settings.subscriptionId(), settings.mappings(), store,
                () -> AnalyticalTargets.open(product, settings), maximumMessageBytes, null,
                baseline.publicationOnly(), settings.routing());
    }

    public boolean hasBaseline() { return baseline.configured(); }

    public void prepareVerifiedBaseline(JdbcJournal journal, Journal.Lease lease, Collection<TableSchema> schemas,
                                         Map<String, Journal.SnapshotState> snapshots, SnapshotDispatcher.Health health,
                                         SubscriberFailure diagnostic) throws Exception {
        if (!baseline.configured() || !(store instanceof JdbcPublicationStore jdbc))
            throw baseline.invalid("CONFIG_INVALID");
        var selected=schemas.stream().filter(this::includes).toList();
        if(selected.size()!=1)throw baseline.invalid("SINGLE_TABLE_REQUIRED");
        var table=selected.getFirst();
        var snapshot=SnapshotDispatcher.snapshot(snapshots,table);
        health.check();
        activate(lease.epoch);
        io.github.rivomesh.api.AnalyticalBaseline.PriorReceipt previous;
        try (var connection = journal.connect()) {
            var receipt = jdbc.offlineReceipt(connection, settings.generation());
            previous = new io.github.rivomesh.api.AnalyticalBaseline.PriorReceipt(
                    receipt.progress(), receipt.sequence(), receipt.identityHash(), journal.hasTargetSnapshotReceipt(settings.subscriptionId()));
        }
        provider.retainBaseline(settings, journal, jdbc, lease.epoch,
                previous, table, snapshot, health::check);
        if (baseline.delivery() == AnalyticalOperations.BaselineDelivery.COPY_SNAPSHOT) {
            SnapshotDispatcher.prepare(journal, lease, this, schemas, snapshots, health, diagnostic);
            return;
        }
        delegate.prepare(lease.epoch,table);
        for (var observed : schemas) {
            health.check();
            try { journal.acknowledgeSnapshot(lease,id(),SnapshotDispatcher.snapshot(snapshots,observed)); }
            catch (JdbcJournal.Fenced|InterruptedException|FanoutDispatcher.JournalFailure failure) { throw failure; }
            catch (Exception failure) { throw new FanoutDispatcher.JournalFailure(PipelineFailure.Phase.JOURNAL_STORAGE,failure); }
        }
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

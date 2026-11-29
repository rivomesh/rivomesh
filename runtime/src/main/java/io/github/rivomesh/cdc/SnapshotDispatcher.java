package io.github.rivomesh.cdc;

import java.util.*;

/** Snapshot replay shares the destination checkpoint protocol and isolates journal failures. */
public final class SnapshotDispatcher {
    public interface Health {void check()throws Exception;}
    private SnapshotDispatcher(){}
    public static void prepareVerifiedBaseline(Journal journal,Journal.Lease lease,JdbcSink sink,Collection<TableSchema> schemas,
                                               Map<String,Journal.SnapshotState> snapshots,Health health,
                                               SubscriberFailure diagnostic)throws Exception{
        diagnostic.phase=SubscriberFailure.Phase.TARGET_ACTIVATE;
        sink.activate(lease.epoch);
        diagnostic.phase=SubscriberFailure.Phase.TARGET_PREPARE;
        sink.verifyExistingBaseline(journal,lease,schemas,snapshots,health);
        diagnostic.phase=SubscriberFailure.Phase.JOURNAL_ACK;
        for(TableSchema table:schemas){
            health.check();
            try{journal.acknowledgeSnapshot(lease,sink.id(),snapshot(snapshots,table));}
            catch(JdbcJournal.Fenced|InterruptedException|FanoutDispatcher.JournalFailure failure){throw failure;}
            catch(Exception failure){throw new FanoutDispatcher.JournalFailure(PipelineFailure.Phase.JOURNAL_ACK,failure);}
        }
    }

    static Journal.SnapshotState snapshot(Map<String,Journal.SnapshotState> snapshots,TableSchema table)throws FanoutDispatcher.JournalFailure{
        Journal.SnapshotState snapshot=snapshots.get(table.id);
        if(snapshot==null)throw new FanoutDispatcher.JournalFailure(PipelineFailure.Phase.JOURNAL_STORAGE,new IllegalStateException("SNAPSHOT_MANIFEST_MISSING"));
        return snapshot;
    }
    public static void prepareForChanges(Journal.Lease lease,SinkAdapter sink,Collection<TableSchema> schemas,
                                         Health health,SubscriberFailure diagnostic)throws Exception{
        diagnostic.phase=SubscriberFailure.Phase.TARGET_ACTIVATE;
        sink.activate(lease.epoch);
        for(TableSchema table:schemas){
            if(!sink.includes(table))continue;
            health.check();
            diagnostic.phase=SubscriberFailure.Phase.TARGET_PREPARE;
            sink.prepare(lease.epoch,table);
        }
    }
    public static void prepare(Journal journal,Journal.Lease lease,SinkAdapter sink,Collection<TableSchema> schemas,
                               Map<String,Journal.SnapshotState> snapshots,Health health,SubscriberFailure diagnostic)throws Exception{
        diagnostic.sequence=0;diagnostic.transactionId=null;diagnostic.projectedHash=null;
        diagnostic.phase=SubscriberFailure.Phase.TARGET_ACTIVATE;sink.activate(lease.epoch);
        for(TableSchema table:schemas){
            Journal.SnapshotState snapshot=snapshot(snapshots,table);
            diagnostic.phase=SubscriberFailure.Phase.PROJECT;
            if(sink.includes(table)){
                health.check();diagnostic.phase=SubscriberFailure.Phase.TARGET_PREPARE;sink.prepare(lease.epoch,table);
                diagnostic.phase=SubscriberFailure.Phase.TARGET_SNAPSHOT;SinkAdapter.SnapshotCheckpoint cp=sink.beginSnapshot(lease.epoch,table,snapshot);
                if(cp==null||cp.nextPart<0||cp.nextPart>snapshot.nextPart)throw new IllegalStateException("SNAPSHOT_CHECKPOINT_INVALID");
                for(int part=cp.nextPart;part<snapshot.nextPart;part++){
                    health.check();Journal.SnapshotPart chunk;
                    diagnostic.phase=SubscriberFailure.Phase.JOURNAL_READ;
                    try{chunk=journal.snapshotParts("source",table.id,snapshot.snapshotId,part,1).get(0);}
                    catch(JdbcJournal.Fenced|InterruptedException global){throw global;}
                    catch(Exception storage){throw new FanoutDispatcher.JournalFailure(PipelineFailure.Phase.JOURNAL_STORAGE,storage);}
                    diagnostic.phase=SubscriberFailure.Phase.TARGET_SNAPSHOT;sink.snapshotPart(lease.epoch,table,snapshot.snapshotId,chunk);
                }diagnostic.phase=SubscriberFailure.Phase.TARGET_SNAPSHOT;sink.finishSnapshot(lease.epoch,table,snapshot);
            }
            diagnostic.phase=SubscriberFailure.Phase.JOURNAL_ACK;
            try{journal.acknowledgeSnapshot(lease,sink.id(),snapshot);}
            catch(JdbcJournal.Fenced|InterruptedException global){throw global;}
            catch(Exception storage){throw new FanoutDispatcher.JournalFailure(PipelineFailure.Phase.JOURNAL_ACK,storage);}
        }
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.recovery.SkipPlan;
import io.github.rivomesh.recovery.SkipReceipt;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

import static io.github.rivomesh.recovery.FailureEvidence.hash;

/** Durable opt-in attempt evidence for the one unconfirmed business transaction per subscription. */
final class JdbcPublicationAttempt {
    static final String TABLE="publication_attempt";
    enum State { IDLE, REJECTED_BEFORE_SEND, SEND_ATTEMPTED }
    private record Gap(String operation,String receiptHash,String transaction,String transactionHash) {}
    private record Entry(long completed,State state,String projectedHash,Gap gap) {}

    private JdbcPublicationAttempt(){}

    static void create(JdbcJournal journal,Connection c)throws SQLException{
        journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+journal.table(TABLE)
                +" (pipeline_id VARCHAR(128) NOT NULL, subscription_id VARCHAR(128) NOT NULL,"
                +" generation VARCHAR(128) NOT NULL, completed_seq BIGINT NOT NULL, attempt_state VARCHAR(32) NOT NULL,"
                +" projected_hash VARCHAR(64), gap_operation VARCHAR(128), gap_receipt_hash VARCHAR(64),"
                +" gap_transaction VARCHAR(512), gap_transaction_hash VARCHAR(64), PRIMARY KEY (pipeline_id,subscription_id))");
        journal.requirePhysicalEvidenceTable(c,TABLE);
    }

    static void seed(JdbcJournal journal,Connection c,String target,String generation)throws SQLException{
        JdbcJournal.execute(c,"INSERT INTO "+journal.table(TABLE)
                +" (pipeline_id,subscription_id,generation,completed_seq,attempt_state)"
                +" VALUES (?,?,?,0,'IDLE')",journal.settings.pipelineId,target,generation);
    }

    static void record(JdbcJournal journal,Connection c,String target,String generation,long acknowledged,
                       String projectedHash,State state)throws SQLException{
        if(state==State.IDLE||!hash(projectedHash))throw cutChanged();
        Entry entry=readAt(journal,c,target,generation,acknowledged);
        if(entry.state!=State.IDLE&&!Objects.equals(entry.projectedHash,projectedHash))throw cutChanged();
        if(entry.state==State.SEND_ATTEMPTED||entry.state==state)return;
        update(journal,c,target,acknowledged,state,projectedHash,entry.gap);
    }

    static State review(JdbcJournal journal,Connection c,String target,String generation,long acknowledged,
                        String projectedHash)throws SQLException{
        journal.requirePhysicalEvidenceTable(c,TABLE);
        Entry entry=readAt(journal,c,target,generation,acknowledged);
        if(entry.state!=State.IDLE&&!Objects.equals(entry.projectedHash,projectedHash))throw cutChanged();
        return entry.state;
    }

    static void committed(JdbcJournal journal,Connection c,String target,String generation,long acknowledged,
                          String projectedHash)throws SQLException{
        Entry entry=readAt(journal,c,target,generation,acknowledged);
        if(entry.state!=State.SEND_ATTEMPTED||!Objects.equals(entry.projectedHash,projectedHash))throw cutChanged();
        update(journal,c,target,Math.addExact(acknowledged,1),State.IDLE,null,null);
    }

    static void skipped(JdbcJournal journal,Connection c,SkipPlan plan,SkipReceipt receipt)throws SQLException{
        Entry entry=readAt(journal,c,plan.subscriptionId,plan.generation,plan.acknowledged);
        if(entry.gap!=null||entry.state!=State.REJECTED_BEFORE_SEND||!plan.projectedHash.equals(entry.projectedHash))
            throw cutChanged();
        update(journal,c,plan.subscriptionId,plan.sequence,State.IDLE,null,
                new Gap(plan.id,receipt.hash(),plan.transactionId,plan.projectedHash));
    }

    static SinkAdapter.Checkpoint logicalCheckpoint(JdbcJournal journal,Connection c,String target,
                                                    SinkAdapter.Checkpoint physical)throws SQLException{
        Entry entry=read(journal,c,target,null,false);
        if(entry.gap==null){
            if(physical.sequence!=entry.completed)throw cutChanged();
            return physical;
        }
        if(Math.addExact(physical.sequence,1)!=entry.completed)throw cutChanged();
        physical.sequence=entry.completed;
        physical.transactionId=entry.gap.transaction;
        physical.transactionHash=entry.gap.transactionHash;
        physical.skipOperation=entry.gap.operation;
        physical.skipHash=entry.gap.receiptHash;
        return physical;
    }

    private static Entry readAt(JdbcJournal journal,Connection c,String target,String generation,long acknowledged)throws SQLException{
        Entry entry=read(journal,c,target,generation,true);
        if(acknowledged!=entry.completed)throw cutChanged();
        return entry;
    }

    private static Entry read(JdbcJournal journal,Connection c,String target,String generation,boolean lock)throws SQLException{
        try(var query=c.prepareStatement("SELECT generation,completed_seq,attempt_state,projected_hash,"
                +"gap_operation,gap_receipt_hash,gap_transaction,gap_transaction_hash FROM "
                +journal.table(TABLE)+" WHERE pipeline_id=? AND subscription_id=?"+(lock?" FOR UPDATE":""))){
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,target);
            try(var rows=query.executeQuery()){
                if(!rows.next()||generation!=null&&!generation.equals(rows.getString(1)))throw cutChanged();
                State state=State.valueOf(rows.getString(3));
                String projectedHash=rows.getString(4);
                if(state==State.IDLE?projectedHash!=null:!hash(projectedHash))throw cutChanged();
                String op=rows.getString(5),receipt=rows.getString(6),tx=rows.getString(7),txHash=rows.getString(8);
                Gap gap=null;
                if(op!=null){
                    if(!op.matches("[A-Za-z0-9_-]{8,128}")||!hash(receipt)||tx==null||tx.isBlank()||!hash(txHash))
                        throw cutChanged();
                    gap=new Gap(op,receipt,tx,txHash);
                }else if(receipt!=null||tx!=null||txHash!=null)throw cutChanged();
                return new Entry(rows.getLong(2),state,projectedHash,gap);
            }
        }
    }

    private static void update(JdbcJournal journal,Connection c,String target,long sequence,State state,
                               String projectedHash,Gap gap)throws SQLException{
        if(JdbcJournal.execute(c,"UPDATE "+journal.table(TABLE)
                        +" SET completed_seq=?,attempt_state=?,projected_hash=?,gap_operation=?,gap_receipt_hash=?,"
                        +"gap_transaction=?,gap_transaction_hash=? WHERE pipeline_id=? AND subscription_id=?",
                sequence,state.name(),projectedHash,gap==null?null:gap.operation,gap==null?null:gap.receiptHash,
                gap==null?null:gap.transaction,gap==null?null:gap.transactionHash,journal.settings.pipelineId,target)!=1)
            throw cutChanged();
    }

    private static IllegalStateException cutChanged(){return new IllegalStateException("PUBLICATION_ATTEMPT_CUT_CHANGED");}
}

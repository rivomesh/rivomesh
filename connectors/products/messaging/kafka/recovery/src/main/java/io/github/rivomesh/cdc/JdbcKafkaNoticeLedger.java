package io.github.rivomesh.cdc;

import io.github.rivomesh.cdc.KafkaNoticeProtocol.Attempt;
import io.github.rivomesh.cdc.KafkaNoticeProtocol.Authority;
import io.github.rivomesh.cdc.KafkaNoticeProtocol.LedgerEntry;
import io.github.rivomesh.cdc.KafkaNoticeProtocol.NoticeState;
import io.github.rivomesh.cdc.KafkaNoticeProtocol.Failure;
import io.github.rivomesh.cdc.KafkaNoticeProtocol.Plan;
import io.github.rivomesh.cdc.KafkaNoticeProtocol.Receipt;
import io.github.rivomesh.cdc.KafkaNoticeProtocol.Topic;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Internal ledger for one transactional control notice per failed target sequence. */
final class JdbcKafkaNoticeLedger implements KafkaNoticeProtocol.Ledger {
    @FunctionalInterface
    private interface Transaction<T> { T run(Connection connection,Map<String,Object> job)throws Exception; }

    private final MessageNoticeJournal journal;
    private final String table;

    JdbcKafkaNoticeLedger(MessageNoticeJournal journal){
        this.journal=journal;
        table=journal.table("kafka_recovery_notice");
    }

    void provision()throws Exception {
        try(Connection c=journal.connect()){
            journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+table+" (pipeline_id VARCHAR(128) NOT NULL,"
                    +"notice_id VARCHAR(64) NOT NULL,plan_hash VARCHAR(64) NOT NULL,run_state VARCHAR(16) NOT NULL,"
                    +"attempt_no BIGINT NOT NULL,native_offset BIGINT,state_hash VARCHAR(64) NOT NULL,"
                    +"PRIMARY KEY(pipeline_id,notice_id))");
        }
    }

    Plan prepare(String target,long errorGeneration,Topic topic,String previousReceiptHash,Authority authority)throws Exception {
        return prepare(target,errorGeneration,topic,previousReceiptHash,null,authority);
    }

    Plan prepare(String target,long errorGeneration,Topic topic,String previousReceiptHash,String skipApproval,Authority authority)throws Exception {
        return transact((c,job)->{
            authority.verify();
            return new Plan(failedCut(c,job,target,errorGeneration),topic,previousReceiptHash,skipApproval);
        });
    }

    @Override public LedgerEntry existing(Plan plan)throws Exception {
        return transact((c,job)->load(c,plan));
    }

    @Override public LedgerEntry start(Plan plan,Authority authority)throws Exception {
        return transact((c,job)->{
            LedgerEntry current=load(c,plan);
            if(current!=null&&current.hasCommitIntent())return current;
            requireCurrent(c,job,plan,authority);
            // The attempt number fences a stale producer before it may record an intent.
            LedgerEntry next=new LedgerEntry(NoticeState.SENDING,current==null?1:Math.addExact(current.number(),1),null);
            save(c,plan,current,next);
            return next;
        });
    }

    @Override public void commitIntent(Plan plan,long attempt,long offset,Authority authority)throws Exception {
        if(offset<0)throw new IllegalArgumentException("KAFKA_NOTICE_OFFSET_INVALID");
        transact((c,job)->{
            LedgerEntry current=requireAttempt(c,plan,attempt,NoticeState.SENDING);
            requireCurrent(c,job,plan,authority);
            save(c,plan,current,new LedgerEntry(NoticeState.COMMIT_INTENT,attempt,offset));
            return null;
        });
    }

    @Override public void commitUnderFence(Plan plan,long attempt,long offset,Authority authority,Attempt producer)throws Exception {
        transact((c,job)->{
            LedgerEntry current=requireAttempt(c,plan,attempt,NoticeState.COMMIT_INTENT);
            if(current.offset()!=offset)throw changed();
            requireCurrent(c,job,plan,authority);
            authority.commit(producer::commit);
            return null;
        });
    }

    @Override public void retireAborted(Plan plan,LedgerEntry observed,Authority authority)throws Exception{
        transact((c,job)->{
            LedgerEntry current=load(c,plan);
            if(!observed.equals(current)||current.state()!=NoticeState.COMMIT_INTENT)throw changed();
            requireCurrent(c,job,plan,authority);
            save(c,plan,current,new LedgerEntry(NoticeState.SENDING,current.number(),null));
            return null;
        });
    }

    @Override public Receipt recordRetained(Plan plan,Receipt receipt,Authority authority)throws Exception {
        return transact((c,job)->{
            LedgerEntry current=load(c,plan);
            if(current!=null&&current.hasCommitIntent()){
                authority.verify();
                return confirm(c,plan,current,receipt);
            }
            requireCurrent(c,job,plan,authority);
            long attempt=current==null?1:current.number();
            save(c,plan,current,new LedgerEntry(NoticeState.VERIFIED,attempt,receipt.offset()));
            return receipt;
        });
    }

    @Override public Receipt recordVerified(Plan plan,Receipt receipt,Authority authority)throws Exception {
        return transact((c,job)->{
            authority.verify();
            return confirm(c,plan,load(c,plan),receipt);
        });
    }

    private Receipt confirm(Connection c,Plan plan,LedgerEntry current,Receipt receipt)throws SQLException {
        if(current==null||!current.hasCommitIntent()||current.offset()!=receipt.offset())throw changed();
        if(!current.verified())save(c,plan,current,new LedgerEntry(NoticeState.VERIFIED,current.number(),current.offset()));
        return receipt;
    }

    private void requireCurrent(Connection c,Map<String,Object> job,Plan plan,Authority authority)throws Exception {
        if(!plan.failure().equals(failedCut(c,job,plan.failure().target(),plan.failure().errorGeneration())))
            throw new IllegalStateException("KAFKA_NOTICE_FAILURE_CHANGED");
        authority.verify();
    }

    private Failure failedCut(Connection c,Map<String,Object> job,String target,long errorGeneration)throws Exception {
        if(!"PAUSED".equals(job.get("state"))||job.get("owner")!=null)
            throw new IllegalStateException("KAFKA_NOTICE_REQUIRES_PIPELINE_PAUSED");
        var cut=journal.reviewApplyFailure(c,target,errorGeneration);
        if(cut==null)throw new IllegalStateException("KAFKA_NOTICE_REQUIRES_COMPLETE_APPLY_FAILURE");
        return new Failure(cut.pipelineId(),target,cut.generation(),cut.epoch(),errorGeneration,cut.sequence(),cut.contentSha256());
    }

    private LedgerEntry requireAttempt(Connection c,Plan plan,long attempt,NoticeState expected)throws SQLException {
        LedgerEntry current=load(c,plan);
        if(current==null||current.number()!=attempt||current.state()!=expected)
            throw new IllegalStateException("KAFKA_NOTICE_ATTEMPT_FENCED");
        return current;
    }

    private LedgerEntry load(Connection c,Plan plan)throws SQLException {
        if(!journal.pipelineId().equals(plan.failure().pipeline()))throw changed();
        String sql="SELECT plan_hash,run_state,attempt_no,native_offset,state_hash FROM "+table+" WHERE pipeline_id=? AND notice_id=?";
        try(PreparedStatement query=c.prepareStatement(sql)){
            query.setString(1,journal.pipelineId());query.setString(2,plan.id());
            try(ResultSet row=query.executeQuery()){
                if(!row.next())return null;
                if(!plan.hash().equals(row.getString(1)))throw new IllegalStateException("KAFKA_NOTICE_APPROVAL_CHANGED");
                NoticeState state;
                try{state=NoticeState.valueOf(row.getString(2));}
                catch(RuntimeException bad){throw changed();}
                long number=row.getLong(3);
                long offset=row.getLong(4);
                LedgerEntry entry=new LedgerEntry(state,number,row.wasNull()?null:offset);
                if(number<1||entry.hasCommitIntent()&&(entry.offset()==null||entry.offset()<0)
                        ||!entry.hasCommitIntent()&&entry.offset()!=null||!checksum(plan,entry).equals(row.getString(5)))throw changed();
                return entry;
            }
        }
    }

    private void save(Connection c,Plan plan,LedgerEntry current,LedgerEntry next)throws SQLException {
        int affected;
        if(current==null){
            affected=execute(c,"INSERT INTO "+table+" (pipeline_id,notice_id,plan_hash,run_state,attempt_no,native_offset,state_hash)"
                    +" VALUES (?,?,?,?,?,?,?)",journal.pipelineId(),plan.id(),plan.hash(),next.state().name(),
                    next.number(),next.offset(),checksum(plan,next));
        }else{
            affected=execute(c,"UPDATE "+table+" SET run_state=?,attempt_no=?,native_offset=?,state_hash=? "
                    +"WHERE pipeline_id=? AND notice_id=? AND state_hash=?",next.state().name(),next.number(),next.offset(),
                    checksum(plan,next),journal.pipelineId(),plan.id(),checksum(plan,current));
        }
        if(affected!=1)throw changed();
    }

    private String checksum(Plan plan,LedgerEntry state){
        return Codec.sha256(Codec.encode(List.of(plan.id(),plan.hash(),state.state().name(),state.number(),
                state.offset()==null?"":Long.toString(state.offset()))));
    }

    private <T>T transact(Transaction<T> action)throws Exception {
        try(Connection c=journal.connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,15000)){
            c.setAutoCommit(false);
            try{
                T outcome=action.run(c,journal.locked(c));
                deadline.verify();
                c.commit();
                return outcome;
            }catch(Exception failed){
                try{c.rollback();}catch(SQLException rollback){failed.addSuppressed(rollback);}
                throw failed;
            }
        }
    }

    private static int execute(Connection connection,String sql,Object... values)throws SQLException {
        try(var statement=connection.prepareStatement(sql)){
            for(int i=0;i<values.length;i++)statement.setObject(i+1,values[i]);
            return statement.executeUpdate();
        }
    }

    private static IllegalStateException changed(){return new IllegalStateException("KAFKA_NOTICE_LEDGER_CHANGED");}
}

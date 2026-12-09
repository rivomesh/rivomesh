package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

record JdbcNoticeJournal(JdbcJournal journal) implements MessageNoticeJournal {
    @Override public String pipelineId(){return journal.settings.pipelineId;}
    @Override public Connection connect()throws SQLException{return journal.connect();}
    @Override public String table(String name){return journal.table(name);}
    @Override public void ddl(Connection connection,String sql)throws SQLException{journal.ddl(connection,sql);}
    @Override public Map<String,Object> locked(Connection connection)throws SQLException{return journal.locked(connection);}

    @Override public Cut reviewApplyFailure(Connection connection,String target,long errorGeneration)throws Exception {
        var reviewed=new JdbcFailureReview(journal).inspect(connection,target,errorGeneration,JdbcFailureReview.MAXIMUM_BYTES);
        String content=MessageReceiptReviewAccess.failureContentSha256(reviewed);
        if(reviewed.failure.phase!=SubscriberFailure.Phase.TARGET_APPLY||reviewed.failure.sequence!=reviewed.sequence||content==null)
            return null;
        return new Cut(reviewed.pipelineId,reviewed.generation,reviewed.epoch,reviewed.sequence,content);
    }
}

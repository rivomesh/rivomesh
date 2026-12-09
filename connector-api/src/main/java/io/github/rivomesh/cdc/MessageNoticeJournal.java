package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/** Host-owned identity and failure review while a product maintains its notice ledger. */
public interface MessageNoticeJournal {
    record Cut(String pipelineId,String generation,long epoch,long sequence,String contentSha256) {}

    String pipelineId();
    Connection connect() throws SQLException;
    String table(String name);
    void ddl(Connection connection,String sql) throws SQLException;
    Map<String,Object> locked(Connection connection) throws SQLException;
    Cut reviewApplyFailure(Connection connection,String target,long errorGeneration) throws Exception;
}

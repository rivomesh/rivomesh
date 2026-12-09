package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/** Supplies the job scope and SQL capabilities used for physical publication receipts. */
public interface PublicationEvidenceJournal {
    String pipelineId();
    String table(String name);
    boolean localStorage();
    PublicationOwnership.Grant grant();
    Map<String,PublicationOwnership.Topic> fixedTopics();
    void ddl(Connection connection,String sql) throws SQLException;
    void requirePhysicalEvidenceTable(Connection connection,String name) throws SQLException;
    long now(Connection connection) throws SQLException;
}

package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

record JdbcPublicationEvidenceAccess(JdbcJournal journal) implements PublicationEvidenceJournal {
    @Override public String pipelineId(){return journal.settings.pipelineId;}
    @Override public String table(String name){return journal.table(name);}
    @Override public boolean localStorage(){return journal.embeddedJournal();}
    @Override public PublicationOwnership.Grant grant(){return journal.settings.publicationOwnershipGrant;}
    @Override public Map<String,PublicationOwnership.Topic> fixedTopics(){return journal.settings.fixedPublicationTopics;}
    @Override public void ddl(Connection connection,String sql)throws SQLException{journal.ddl(connection,sql);}
    @Override public void requirePhysicalEvidenceTable(Connection connection,String name)throws SQLException{
        journal.requirePhysicalEvidenceTable(connection,name);
    }
    @Override public long now(Connection connection)throws SQLException{return journal.now(connection);}
}

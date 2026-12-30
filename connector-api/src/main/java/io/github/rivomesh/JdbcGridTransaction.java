package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** A grid edit owns one connection. Dialects retain their locks, bindings and row checks. */
public abstract class JdbcGridTransaction<S> implements JdbcWorkspaceWriteProvider {
    @FunctionalInterface
    protected interface Opener {
        Connection open() throws SQLException;
    }

    protected abstract void begin(Connection db, Endpoint endpoint, Table table, Identity identity) throws SQLException;
    protected abstract S verify(Connection db, Table table, Identity identity) throws SQLException;
    protected abstract void apply(Connection db, Table table, S source, Change change,
                                  List<StatementEvidence> evidence) throws SQLException;

    @Override public boolean supportsDelete(){return true;}
    @Override public boolean supportsDdl(){return false;}
    @Override public boolean gridOnly(){return true;}
    @Override public Identity inspect(Endpoint e,Table t,boolean ddl){throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");}
    @Override public Outcome execute(Endpoint e,Table t,Identity i,Column col,Change c,BeforeCommit guard){
        throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
    }

    protected final Outcome runGrid(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                    BeforeCommit guard, Opener opener) {
        if(endpoint.rootCertificatePath()!=null || changes.isEmpty() || changes.size()>16)
            throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
        Connection db=null;
        boolean committing=false;
        var evidence=new ArrayList<StatementEvidence>();
        try{
            db=opener.open();
            begin(db,endpoint,table,identity);
            var source=verify(db,table,identity);
            for(var change:changes)apply(db,table,source,change,evidence);
            verify(db,table,identity);
            guard.verify();
            // From here on, a lost reply cannot prove that the database rolled back.
            committing=true;
            db.commit();
            return new Outcome(State.COMMITTED,"WORKSPACE_WRITE_COMMITTED",null,evidence);
        }catch(Exception failure){
            if(committing)return new Outcome(State.OUTCOME_UNKNOWN,"WORKSPACE_WRITE_OUTCOME_UNKNOWN",null,evidence);
            String code=failure instanceof SQLException?"WORKSPACE_WRITE_DATABASE_ERROR":"WORKSPACE_WRITE_REAUTHORIZATION_FAILED";
            if(failure instanceof Rejection && Set.of("WORKSPACE_WRITE_DESTINATION_CHANGED","WORKSPACE_WRITE_ROW_CHANGED")
                    .contains(failure.getMessage()))code=failure.getMessage();
            return new Outcome(State.ROLLED_BACK,code,null,evidence);
        }finally{
            if(db!=null){
                if(!committing)try{db.rollback();}catch(SQLException ignored){}
                try{db.close();}catch(SQLException ignored){}
            }
        }
    }

    protected boolean rejectsWarning(SQLWarning warning) { return warning != null; }

    protected final void executeMutation(PreparedStatement command, String sql, List<Parameter> parameters,
                                         List<StatementEvidence> evidence) throws SQLException {
        try {
            int count = command.executeUpdate();
            evidence.add(new StatementEvidence(sql, parameters, count, null));
            if (count != 1 || rejectsWarning(command.getWarnings()))
                throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
        } catch (SQLException failure) {
            evidence.add(new StatementEvidence(sql, parameters, null, failure.getSQLState()));
            throw failure;
        }
    }
}

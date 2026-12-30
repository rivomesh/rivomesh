package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport;
import io.github.rivomesh.api.WorkspaceExtension.Action;

import java.sql.*;
import java.util.*;

/** Shared transaction boundary for single-key plans. Dialects must verify the live table before and after DML. */
public abstract class JdbcGridWriter<S> implements JdbcWorkspaceWriteProvider {
    protected abstract Connection open(Endpoint endpoint,Transport transport)throws SQLException;
    protected abstract void begin(Connection db,Endpoint endpoint,Table table,Identity identity)throws SQLException;
    protected abstract S verify(Connection db,Table table,Identity identity)throws SQLException;
    protected abstract JdbcGridPlan planner();
    protected abstract int jdbcType(S source,String name);
    protected void bind(PreparedStatement st,S source,JdbcGridPlan.Parameter p,JsonNode value,
                        List<Parameter> params)throws SQLException {
        GridScalar.bind(st,jdbcType(source,p.name()),value,params);
    }
    @Override public boolean supportsDelete(){return true;}
    @Override public boolean supportsBatch(){return true;}
    @Override public boolean supportsDdl(){return false;}
    @Override public boolean gridOnly(){return true;}
    @Override public Identity inspect(Endpoint e,Table t,boolean ddl){throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");}
    @Override public Outcome execute(Endpoint e,Table t,Identity i,Column col,Change c,BeforeCommit guard){
        throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
    }

    @Override public Outcome executeGrid(Endpoint endpoint,Table table,Identity identity,List<Change> changes,
                                         BeforeCommit guard,Transport transport){
        if(endpoint.rootCertificatePath()!=null || changes.isEmpty() || changes.size()>16)
            throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
        Connection db=null;
        boolean committing=false;
        var evidence=new ArrayList<StatementEvidence>();
        try{
            db=open(endpoint,transport);
            begin(db,endpoint,table,identity);
            var source=verify(db,table,identity);
            for(var change:changes)apply(db,table,source,change,evidence);
            verify(db,table,identity);
            guard.verify();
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

    private void apply(Connection db,Table table,S source,Change change,
                              List<StatementEvidence> evidence)throws SQLException{
        var before=new HashMap<>(change.expected());
        var after=new HashMap<>(change.values());
        var action=Action.valueOf(change.operation().name());
        if(action!=Action.INSERT && !before.keySet().equals(table.fields().keySet())
                || !table.fields().keySet().containsAll(after.keySet()) || action==Action.DELETE && !table.allowDelete()
                || !change.key().isIntegralNumber() || !change.key().canConvertToLong())throw new IllegalArgumentException();
        (action==Action.INSERT?after:before).put(table.key(),change.key());
        if(action!=Action.INSERT)checkRow(db,table,source,change.key(),before,true);
        var nulls=new HashSet<String>();
        before.forEach((n,v)->{if(v.isNull())nulls.add(n);});
        var plan=planner().build(table.schema(),table.name(),table.key(),action,before.keySet(),after.keySet(),nulls,
                n->jdbcType(source,n));
        try(var st=db.prepareStatement(plan.sql())){
            st.setQueryTimeout(4);
            var params=new ArrayList<Parameter>();
            for(var p:plan.parameters()){
                JsonNode value=(p.original()?before:after).get(p.name());
                bind(st,source,p,value,params);
            }
            try{
                int count=st.executeUpdate();
                evidence.add(new StatementEvidence(plan.sql(),params,count,null));
                if(count!=1 || st.getWarnings()!=null)throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
            }catch(SQLException failure){
                evidence.add(new StatementEvidence(plan.sql(),params,null,failure.getSQLState()));
                throw failure;
            }
        }

        if(action!=Action.DELETE)checkRow(db,table,source,change.key(),after,false);
    }

    // Supplement the atomic WHERE predicates with exact comparisons for padded/case-insensitive
    // text and a read-back for silent rounding. The surrounding transaction retains its locks.
    private void checkRow(Connection db,Table table,S source,JsonNode key,Map<String,JsonNode> values,boolean original)
            throws SQLException {
        var dialect=planner();
        var names=new TreeSet<>(values.keySet());
        String sql="SELECT "+String.join(", ",names.stream().map(dialect::quote).toList())
                +" FROM "+dialect.target(table.schema(),table.name())+" WHERE "+dialect.quote(table.key())+" = ?";
        try(var st=db.prepareStatement(sql)){
            st.setQueryTimeout(4);
            st.setLong(1,key.longValue());
            try(var rows=st.executeQuery()){
                if(!rows.next())throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                int i=0;
                for(String name:names){
                    JsonNode v=values.get(name);
                    String expected=v.isNull()?null:v.asText(), stored=rows.getString(++i);
                    if(original?!Objects.equals(expected,stored):!GridScalar.same(jdbcType(source,name),expected,stored))
                        throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                }
                if(rows.next())throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
            }
        }
    }
}

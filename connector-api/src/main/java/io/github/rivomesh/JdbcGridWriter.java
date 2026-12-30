package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport;
import io.github.rivomesh.api.WorkspaceExtension.Action;

import java.sql.*;
import java.util.*;

/** Grid edits using a JDBC plan and column-by-column comparisons. */
public abstract class JdbcGridWriter<S> extends JdbcGridTransaction<S> {
    protected abstract Connection open(Endpoint endpoint,Transport transport)throws SQLException;
    protected abstract JdbcGridPlan planner();
    protected abstract int jdbcType(S source,String name);
    protected void bind(PreparedStatement st,S source,JdbcGridPlan.Parameter p,JsonNode value,
                        List<Parameter> params)throws SQLException {
        GridScalar.bind(st,jdbcType(source,p.name()),value,params);
    }

    @Override public boolean supportsBatch(){return true;}

    @Override public Outcome executeGrid(Endpoint endpoint,Table table,Identity identity,List<Change> changes,
                                         BeforeCommit guard,Transport transport){
        return runGrid(endpoint, table, identity, changes, guard, () -> open(endpoint, transport));
    }

    @Override protected final void apply(Connection db,Table table,S source,Change change,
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
            executeMutation(st, plan.sql(), params, evidence);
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

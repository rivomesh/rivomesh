package io.github.rivomesh;

import io.github.rivomesh.api.WorkspaceExtension;
import java.util.*;

/** Single-key, complete before-image plans shared by preview and bound JDBC execution. */
public abstract class JdbcGridPlan implements WorkspaceExtension.Planner {
    protected abstract String quote(String name);
    protected String predicate(String name,int type){return quote(name)+" = ?";}
    protected static boolean character(int type){
        return type==java.sql.Types.VARCHAR || type==java.sql.Types.NVARCHAR || type==java.sql.Types.CHAR;
    }
    protected String target(String schema,String table){return quote(schema)+"."+quote(table);}
    public record Parameter(String name,boolean original) {}
    public record Mutation(String sql,List<Parameter> parameters) {}
    public final Mutation build(String schema,String table,String key,Action action,Set<String> before,
                          Set<String> after,Set<String> nulls,java.util.function.ToIntFunction<String> jdbc){
        String target=target(schema,table);
        var names=new TreeSet<>(after);
        var params=new ArrayList<Parameter>();
        names.forEach(n->params.add(new Parameter(n,false)));
        if(action==Action.INSERT && before.isEmpty() && names.contains(key)){
            return new Mutation("INSERT INTO "+target+" ("+String.join(", ",names.stream().map(this::quote).toList())
                    +") VALUES ("+String.join(", ",Collections.nCopies(names.size(),"?"))+")",params);
        }
        if(!before.contains(key) || names.contains(key) || !before.containsAll(names)
                || !(action==Action.UPDATE && !names.isEmpty() || action==Action.DELETE && names.isEmpty()))throw invalid();
        String sql=action==Action.DELETE?"DELETE FROM "+target:"UPDATE "+target+" SET "+
                String.join(", ",names.stream().map(n->quote(n)+" = ?").toList());
        var predicates=new ArrayList<String>();
        for(String n:new TreeSet<>(before)){
            if(nulls.contains(n)){predicates.add(quote(n)+" IS NULL");continue;}
            params.add(new Parameter(n,true));
            predicates.add(predicate(n,jdbc.applyAsInt(n)));
        }
        return new Mutation(sql+" WHERE "+String.join(" AND ",predicates),params);
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("INVALID_CHANGE");}
    private static Map<String,Value> values(Origin origin,List<Value> values){
        var result=new HashMap<String,Value>();
        for(var value:values){
            var col=origin.columns().get(value.ordinal());
            String raw=value.value();
            if(result.put(col.name(),value)!=null || raw==null && col.key())throw invalid();
            GridScalar.validate(col.jdbcType(),raw);
        }
        return result;
    }
    @Override public Statement compile(Origin origin,Change change){
        var key=origin.columns().stream().filter(Column::key).findFirst().orElseThrow();
        var before=values(origin,change.before());
        var after=values(origin,change.after());
        if(origin.denial()!=null || change.action()!=Action.INSERT && before.size()!=origin.columns().size())throw invalid();
        var nulls=new HashSet<String>();
        before.forEach((n,v)->{if(v.value()==null)nulls.add(n);});
        var mutation=build(origin.schema(),origin.table(),key.name(),change.action(),before.keySet(),after.keySet(),nulls,
                n->origin.columns().get(before.get(n).ordinal()).jdbcType());
        return new Statement(mutation.sql(),mutation.parameters().stream()
                .map(p->(p.original()?before:after).get(p.name())).toList());
    }
}

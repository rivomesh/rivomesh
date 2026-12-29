package io.github.rivomesh;

import io.github.rivomesh.api.WorkspaceExtension;
import java.util.*;
import static io.github.rivomesh.MysqlGrid.quote;

/** Preview and execution share the same statement and parameter ordering. */
public class MysqlGridPlan implements WorkspaceExtension.Planner {
    String product() { return "MYSQL"; }
    @Override public Descriptor descriptor() {
        return new Descriptor(product(),"change.plan",1,View.TABLE,Set.of(Action.INSERT,Action.UPDATE,Action.DELETE),16);
    }

    record Mutation(String sql, List<String> columns) {}
    static Mutation build(String schema,String table,String key,Action action,Set<String> before,Set<String> after,Set<String> text) {
        String target=quote(schema)+"."+quote(table);
        var names=new ArrayList<>(new TreeSet<>(after));
        if(action==Action.INSERT && before.isEmpty() && after.contains(key)) {
            var fields=names.stream().map(MysqlGrid::quote).toList();
            return new Mutation("INSERT INTO "+target+" ("+String.join(", ",fields)+") VALUES ("+
                    String.join(", ",Collections.nCopies(fields.size(),"?"))+")",names);
        }
        if(!before.contains(key) || after.contains(key) || !before.containsAll(after)
                || !(action==Action.DELETE && after.isEmpty() || action==Action.UPDATE && !after.isEmpty()))
            throw new IllegalArgumentException("INVALID_CHANGE");
        var sql=action==Action.DELETE?"DELETE FROM "+target:"UPDATE "+target+" SET "+
                String.join(", ",names.stream().map(n->quote(n)+" = ?").toList());
        var predicates=new TreeSet<>(before);
        names.addAll(predicates);
        return new Mutation(sql+" WHERE "+String.join(" AND ",predicates.stream().map(n->text.contains(n)?"CAST("+quote(n)+" AS BINARY) <=> CAST(? AS BINARY)":quote(n)+" <=> ?").toList()),names);
    }

    @Override public Statement compile(Origin origin,Change change) {
        var key=origin.columns().stream().filter(Column::key).findFirst().orElseThrow();
        var before=values(origin,change.before());
        var after=values(origin,change.after());
        if(origin.denial()!=null || change.action()!=Action.INSERT && before.size()!=origin.columns().size())
            throw new IllegalArgumentException("INVALID_CHANGE");
        var mutation=build(origin.schema(),origin.table(),key.name(),change.action(),before.keySet(),after.keySet(),
                origin.columns().stream().filter(c->c.jdbcType()==java.sql.Types.VARCHAR).map(Column::name)
                        .collect(java.util.stream.Collectors.toSet()));
        var params=new ArrayList<Value>();
        for(var name:mutation.columns())params.add((params.size()<after.size()?after:before).get(name));
        return new Statement(mutation.sql(),params);
    }

    private static Map<String,Value> values(Origin origin,List<Value> values) {
        var fields=new HashMap<String,Value>();
        for(var value:values){
            var col=origin.columns().get(value.ordinal());
            String raw=value.value();
            boolean valid=switch(col.jdbcType()){
                case java.sql.Types.BIGINT -> raw==null ? !col.key() : Long.toString(Long.parseLong(raw)).equals(raw);
                case java.sql.Types.VARCHAR -> !col.key() && (raw==null || raw.length()<=8192 && raw.indexOf(0)<0);
                default -> false;
            };
            if(!valid || fields.put(col.name(),value)!=null)
                throw new IllegalArgumentException("INVALID_CHANGE");
        }
        return fields;
    }
}

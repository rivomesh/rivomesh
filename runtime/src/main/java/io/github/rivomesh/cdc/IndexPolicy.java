package io.github.rivomesh.cdc;

import java.util.*;

/** Explicit, reviewable secondary-index transformations. Identity keys are never downgraded. */
public final class IndexPolicy {
    private IndexPolicy(){}
    public static final class Decision {
        public String sourceName,targetName,action,reason;
        public boolean unique;
        public List<String> columns;
    }
    public static List<Decision> plan(TableSchema table,TargetProduct product,JdbcSink.UniquePolicy policy){
        return plan(table,product,policy,false);
    }

    public static List<Decision> plan(TableSchema table,TargetProduct product,JdbcSink.UniquePolicy policy,boolean nativeNames){
        List<Decision> result=new ArrayList<>();
        for(TableSchema.Index index:table.indexes){
            String method=index.method==null?"BTREE":index.method.toUpperCase(Locale.ROOT);
            boolean global=method.equals("GSI")||method.contains("GLOBAL");
            if(index.primary&&!global)continue;
            Decision d=new Decision();d.sourceName=index.name;d.targetName=nativeNames?index.name:"rm_"+table.id.substring(0,Math.min(12,table.id.length()))+"_"+Codec.sha256(Codec.encode(index)).substring(0,16);
            d.columns=new ArrayList<>(index.columns);d.unique=index.unique;d.action="CREATE";d.reason="SOURCE_SECONDARY_INDEX";
            boolean identity=index.primary||sameKeyColumns(index.columns,table.primaryKey)||sameKeyColumns(index.columns,table.identityKey);
            if(index.expression!=null||index.columns.isEmpty()||!table.columns.stream().map(c->c.name).collect(java.util.stream.Collectors.toSet()).containsAll(index.columns)
                    ||index.prefixLengths.stream().anyMatch(n->n!=null&&n>0)||index.descending.stream().anyMatch(Boolean.TRUE::equals)
                    ||!Arrays.asList("BTREE","GSI","GLOBAL","GLOBAL_BTREE").contains(method)){
                d.action="REQUIRES_PLAN";d.reason="EXPRESSION_PREFIX_ORDER_OR_METHOD_UNSUPPORTED";
            }else if(global){
                if(identity){d.action="REQUIRES_PLAN";d.reason="GLOBAL_IDENTITY_REQUIRES_DISTRIBUTION_PLAN";}
                else{d.unique=false;d.action="REPLACE_GSI";d.reason="ORDINARY_INDEX_LOSES_GLOBAL_ROUTING_AND_GLOBAL_UNIQUENESS";}
            }else if(index.unique&&policy==JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS&&!identity){
                d.unique=false;d.action="DOWNGRADE_UNIQUE";d.reason="EXCLUSIVE_SYNC_WRITER_RESTORE_CONSTRAINTS_BEFORE_TAKEOVER";
            }
            result.add(d);
        }
        return result;
    }

    static io.github.rivomesh.api.JdbcTargetSchemaChanges.ZeroFilteredIndex reviewedPartial(TableSchema table,Decision decision) {
        if (!"GAUSSDB".equals(table.sourceEngine) || decision.unique || table.version<2) return null;
        var matches=table.indexes.stream().filter(i->Objects.equals(i.name,decision.sourceName)).toList();
        if (matches.size()!=1) return null;
        var i=matches.getFirst();
        if (i.primary || i.unique || !"btree".equals(i.method) || !i.prefixLengths.isEmpty() || !i.descending.isEmpty()
                || i.expression==null || !i.expression.matches("[a-z_][a-z0-9_]{0,62} = 0")) return null;
        String flag=i.expression.substring(0,i.expression.indexOf(' '));
        var names=table.columns.stream().map(c->c.name).toList();
        if (!names.contains(flag) || !names.containsAll(i.columns)) return null;
        return new io.github.rivomesh.api.JdbcTargetSchemaChanges.ZeroFilteredIndex(i.name,i.columns,flag);
    }

    private static boolean sameKeyColumns(List<String> columns,List<String> key){
        return !key.isEmpty()&&columns.size()==key.size()&&new HashSet<>(columns).equals(new HashSet<>(key));
    }
}

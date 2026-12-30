package io.github.rivomesh.nebula;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.*;
import java.util.*;
import static io.github.rivomesh.nebula.GraphSession.quote;
import static io.github.rivomesh.nebula.NativeGraph.*;

/** One small dedicated graph per publication. The key binds both object definitions. */
record GraphReplica(String tag,String edge,String signature) {
    record Arc(String from,String to,long rank,String properties) {}
    record Payload(Map<String,String> vertices,List<Arc> edges) {}

    static GraphReplica inspect(GraphSession g,String space,boolean source) throws Exception {
        var desc=g.space(space);
        g.use(space);
        var tags=g.names("SHOW TAGS");
        var edges=g.names("SHOW EDGES");
        var business=tags.stream().filter(n->!n.startsWith("rm_feed_")).toList();
        if(!"FIXED_STRING(64)".equals(desc.path(6).asText()) || business.size()!=1 || edges.size()!=1
                || tags.size()!=g.rows("SHOW TAGS").size() || edges.size()!=g.rows("SHOW EDGES").size())
            throw invalid();
        String tag=business.getFirst(), edge=edges.getFirst();
        if(!tags.equals(business) && !(source && tags.size()==2 && tags.contains("rm_feed_tag_"+tag)))throw invalid();
        var definitions=new ArrayList<String>();
        for(String label:List.of("TAG "+quote(tag),"EDGE "+quote(edge))){
            String ddl=g.rows("SHOW CREATE "+label).getFirst().path(1).asText();
            if(!ddl.contains("ttl_duration = 0,"))throw invalid();
            definitions.add(ddl);
        }
        return new GraphReplica(tag,edge,Codec.sha256(Codec.encode(definitions)));
    }

    List<String> snapshot(Login login,String space) throws Exception {
        var image=NativeGraph.read(login,space,tag,edge,true);
        var arcs=image.edges().entrySet().stream().map(e->new Arc(e.getKey().from(),e.getKey().to(),
                e.getKey().rank(),e.getValue())).sorted(Comparator.comparing(Arc::from)
                        .thenComparing(Arc::to).thenComparingLong(Arc::rank)).toList();
        return List.of(signature,Codec.encode(new Payload(new TreeMap<>(image.vertices()),arcs)));
    }

    private Image image(List<Cell> row) {
        if(row==null || row.size()!=2 || !row.getFirst().present || !signature.equals(row.getFirst().value)
                || !row.getLast().present || row.getLast().value==null)throw invalid();
        var body=Codec.decode(row.getLast().value,Payload.class);
        if(body.vertices().size()>1000 || body.edges().size()>1000)throw invalid();
        // Reject coercions (for example a decimal rank truncated to a long).
        if(!Codec.decode(row.getLast().value,com.fasterxml.jackson.databind.JsonNode.class)
                .equals(Codec.decode(Codec.encode(body),com.fasterxml.jackson.databind.JsonNode.class)))throw invalid();
        var arcs=new HashMap<Edge,String>();
        for(var arc:body.edges()){
            if(arcs.put(new Edge(arc.from(),arc.to(),arc.rank()),Objects.requireNonNull(arc.properties()))!=null)
                throw invalid();
        }
        return new Image(tag,edge,body.vertices(),arcs);
    }

    void copy(Login login,String space,List<Cell> row) throws Exception {
        NativeGraph.apply(login,space,new Image(tag,edge,Map.of(),Map.of()),image(row));
    }

    void update(Login login,String space,SourceTransaction tx) throws Exception {
        var changes=tx.changes.stream().filter(c->c.operation!=Change.Operation.BARRIER).toList();
        if(changes.size()!=1 || changes.getFirst().operation!=Change.Operation.UPDATE)throw invalid();
        var change=changes.getFirst();
        NativeGraph.apply(login,space,image(change.before),image(change.after));
    }

    static IllegalArgumentException invalid(){return new IllegalArgumentException("NEBULA_SCHEMA_INVALID");}
}

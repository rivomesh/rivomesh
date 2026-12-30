package io.github.rivomesh.nebula;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.Codec;
import java.util.*;
import static io.github.rivomesh.nebula.GraphSession.quote;

/** Small, dedicated spaces with one tag and one edge, fixed string IDs.
 * A feed batch supplies the complete before/after images. Replaying converges after a partial write. */
public final class NativeGraph {
    private NativeGraph(){}
    public record Edge(String from,String to,long rank){}
    public record Image(String tag,String edge,Map<String,String> vertices,Map<Edge,String> edges){
        public Image{
            vertices=Map.copyOf(vertices);
            edges=Map.copyOf(edges);
            quote(tag);quote(edge);
            for(var e:edges.keySet())if(!vertices.containsKey(e.from)||!vertices.containsKey(e.to))throw invalid();
        }
    }
    private static IllegalStateException invalid(){return new IllegalStateException("NEBULA_NATIVE_GRAPH_MISMATCH");}
    public static Image read(Login login,String space,String tag,String edge)throws Exception{
        return read(login,space,tag,edge,false);
    }
    static Image read(Login login,String space,String tag,String edge,boolean source)throws Exception{
        try(var g=new GraphSession(login)){
            g.use(space);
            var tags=g.names("SHOW TAGS");
            if(!g.names("SHOW EDGES").equals(List.of(edge)) || !(tags.equals(List.of(tag))
                    || source && tags.size()==2 && tags.contains(tag) && tags.contains("rm_feed_tag_"+tag)))throw invalid();
            var vertices=new TreeMap<String,String>();
            var edges=new HashMap<Edge,String>();
            var points=GraphSource.page(g,"tag_"+tag,0,1001);
            var arcs=GraphSource.page(g,"edge_"+edge,0,1001);
            if(points.size()>1000||arcs.size()>1000)throw invalid();
            for(var row:points){
                var id=Codec.JSON.readTree(row.get(0)).get(0);
                if(!id.isTextual()||vertices.put(id.textValue(),row.get(1))!=null)throw invalid();
            }
            for(var row:arcs){
                var id=Codec.JSON.readTree(row.get(0));
                if(!id.get(0).isTextual()||!id.get(1).isTextual()||!id.get(2).isIntegralNumber()||!id.get(2).canConvertToLong())throw invalid();
                if(edges.put(new Edge(id.get(0).textValue(),id.get(1).textValue(),id.get(2).longValue()),row.get(1))!=null)throw invalid();
            }
            return new Image(tag,edge,vertices,edges);
        }
    }
    private static String literal(String id){
        if(!id.matches("[a-zA-Z0-9_.-]{1,64}"))throw invalid();
        return "\""+id+"\"";
    }
    private record Query(String text,Map<String,String> args){}
    private static Query insert(String kind,String name,String key,Map<String,String> args,String properties)throws Exception{
        var fields=Codec.JSON.readTree(properties);
        if(!fields.isObject())throw invalid();
        var names=new StringJoiner(",");var values=new StringJoiner(",");
        for(var e:fields.properties()){
            names.add(quote(e.getKey()));
            if(e.getValue().isTextual()){
                String p="v"+args.size();args.put(p,e.getValue().asText());values.add("$"+p);
            }else if(e.getValue().isIntegralNumber()&&e.getValue().canConvertToLong())values.add(e.getValue().toString());
            else throw invalid();
        }
        return new Query("INSERT "+kind+" "+quote(name)+"("+names+") VALUES "+key+":("+values+")",args);
    }
    private static <K> void compatible(Map<K,String> current,Map<K,String> before,Map<K,String> after){
        current.forEach((k,v)->{if(!v.equals(before.get(k))&&!v.equals(after.get(k)))throw invalid();});
    }
    public static void apply(Login login,String space,Image before,Image after)throws Exception{
        if(!before.tag.equals(after.tag)||!before.edge.equals(after.edge))throw invalid();
        Image current=read(login,space,after.tag,after.edge);
        if(current.equals(after))return;
        compatible(current.vertices,before.vertices,after.vertices);
        compatible(current.edges,before.edges,after.edges);
        List<Query> commands=new ArrayList<>();
        for(Edge e:current.edges.keySet())if(!after.edges.containsKey(e))
            commands.add(new Query("DELETE EDGE "+quote(after.edge)+" "+literal(e.from)+"->"+literal(e.to)+"@"+e.rank,Map.of()));
        for(String id:current.vertices.keySet())if(!after.vertices.containsKey(id))
            commands.add(new Query("DELETE VERTEX "+literal(id),Map.of()));
        for(var v:after.vertices.entrySet())if(!v.getValue().equals(current.vertices.get(v.getKey())))
            commands.add(insert("VERTEX",after.tag,literal(v.getKey()),new HashMap<>(),v.getValue()));
        for(var row:after.edges.entrySet())if(!row.getValue().equals(current.edges.get(row.getKey()))){
            var e=row.getKey();
            commands.add(insert("EDGE",after.edge,literal(e.from)+"->"+literal(e.to)+"@"+e.rank,new HashMap<>(),row.getValue()));
        }
        try(var g=new GraphSession(login)){
            g.use(space);
            for(var cmd:commands)g.run(cmd.text,cmd.args);
        }
        if(!read(login,space,after.tag,after.edge).equals(after))throw invalid();
    }
}

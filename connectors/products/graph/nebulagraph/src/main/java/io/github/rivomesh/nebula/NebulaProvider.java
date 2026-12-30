package io.github.rivomesh.nebula;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.util.*;
import static io.github.rivomesh.nebula.GraphSession.*;

public final class NebulaProvider implements NativeSnapshotProvider, ReplicationProfile.KeyedTarget, FidelityProvider {
    @Override public java.util.Optional<Description> describe(Scope scope) {
        var profile=profile();
        if (!scope.product().equals(profile.product()) || !scope.version().equals(profile.id())
                || !scope.stableResourceId().equals(profile.id()) || !"PAIR".equals(scope.dialect())
                || !"SINGLE".equals(scope.topology()) || !"1".equals(scope.revision())) return java.util.Optional.empty();
        return java.util.Optional.of(new Description(1,scope,new Descriptor("PAIR",profile.product(),
                profile.id(),"graph",Map.of("peer",profile.product()),List.of(),"JSON")));
    }

    private static final String SPACES = "{\"operation\":\"spaces\"}";
    @Override public Profile profile(){return new Profile("NEBULAGRAPH","nebula-graph-v1","NEBULA","GRAPH OBJECT",Workspace.QUERY);}
    @Override public ConsoleBrand consoleBrand(){
        return new ConsoleBrand("NebulaGraph","GRAPH","https://www.nebula-graph.io/","META-INF/rivomesh/nebulagraph.png",true);
    }
    @Override public String peerProduct(ConnectorCapability.Role role){return "POSTGRESQL";}
    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role){
        if(role==ConnectorCapability.Role.JOURNAL)return null;
        boolean source=role==ConnectorCapability.Role.SOURCE;
        return new CatalogEvidence(ConnectorCapability.Status.AVAILABLE,
            source?"Pause writes for tag and ranked edge snapshots. Incremental inserts, updates and deletes require a published batch feed for one object. Same-product delivery uses complete before/after graph images. No native WAL capture."
                  :"Project entity_id and properties from PostgreSQL into a dedicated rm_row vertex tag with readback. Dedicated NebulaGraph pairs preserve one tag and edge type with ranks, up to 1,000 vertices and 1,000 edges.",
            source?"暂停写入后全量读取点标签和有向边，保留 Rank。增量需上游发布有序批次，同构任务要求完整的变更前后图映像。不读取原生 WAL。"
                  :"将 PostgreSQL 的 entity_id 和 properties 投影到专用 rm_row 点标签，写入后回读。同构任务使用独立图空间，保留一种标签、一种边和 Rank，点和边各限 1000 条。",
            List.of(new ConnectorCapability.Profile("3.8.0",source?"QUIESCED_GRAPH_TO_POSTGRESQL":"POSTGRESQL_TO_DEDICATED_TAG",
                    List.of(ConnectorCapability.Mode.SNAPSHOT)),
                new ConnectorCapability.Profile("3.8.0","DEDICATED_GRAPH_IMAGE",
                    List.of(ConnectorCapability.Mode.SNAPSHOT,ConnectorCapability.Mode.INCREMENTAL))));
    }
    private static LocalizedText label(String zh,String en){return new LocalizedText(zh,en);}
    @Override public ConsoleHints consoleHints(){
        return new ConsoleHints("nebula://graphd.example:9669",List.of("nebula://"),true,
            "[A-Za-z_][A-Za-z0-9_]{0,62}","NEBULA_NAME_INVALID",SPACES,
            Map.of("sourceRequirements",label("选择一个图空间，暂停写入并选择 tag_ 或 edge_ 对象。增量需单对象有序变更。","Quiesce one space and select tag_ or edge_ objects. Incremental mode requires one published feed."),
                   "sourceSelection",label("点标签与边类型","Tags and edge types"),
                   "targetMapping",label("专用目标图空间","Dedicated target space"),
                   "targetHelp",label("使用空的 FIXED_STRING(64) 图空间，预建 rm_row(payload string)。源表按顺序包含 entity_id 文本主键及 properties JSON。","Use an empty FIXED_STRING(64) space with rm_row(payload string). Source columns must be entity_id (text primary key), then properties (JSON)."),
                   "sourceEndpoint",label("graphd 地址","graphd endpoint"),
                   "workspaceHelp",label("使用 spaces、objects、describe、preview 浏览图空间、结构和数据。","Use spaces, objects, describe and preview to browse graph data."),
                   "connectionHelp",label("填写 nebula://主机:9669、用户名和密码。仅用于可信内网的明文 graphd 服务。","Enter nebula://host:9669, username and password. Use only with plaintext graphd on a trusted network.")),
            Map.of("NEBULA_NAME_INVALID",label("请使用字母、数字、下划线组成的图空间或对象名。","Use a simple graph space or object name."),
                   "NEBULA_SCHEMA_INVALID",label("请核对目标图空间、点标签和源表字段。","Check the target space, vertex tag and source columns."),
                   "NEBULA_ENDPOINT_INVALID",label("请填写 nebula://主机:端口。","Enter nebula://host:port."),
                   "NEBULA_LOGIN_FAILED",label("请检查 graphd 地址与账号凭据。","Check graphd and the saved credentials."),
                   "NEBULA_QUERY_FAILED",label("请核对图空间、对象、查询权限与服务状态。","Check the space, object, permissions and server status.")));
    }
    @Override public List<WorkspaceExample> workspaceExamples(){
        return List.of(new WorkspaceExample(label("图空间","Spaces"),SPACES),
            new WorkspaceExample(label("点和边","Tags and edges"),"{\"operation\":\"objects\",\"space\":\"demo\"}"),
            new WorkspaceExample(label("查看结构","Describe"),"{\"operation\":\"describe\",\"space\":\"demo\",\"object\":\"tag_person\"}"),
            new WorkspaceExample(label("预览边","Preview edges"),"{\"operation\":\"preview\",\"space\":\"demo\",\"object\":\"edge_knows\"}"));
    }
    @Override public void validateEndpoint(String endpoint){address(endpoint);}
    @Override public boolean validObject(String name){return valid(name)||GraphSource.object(name);}
    @Override public String probe(Login login) throws Exception {
        try(var g=new GraphSession(login)){g.rows("SHOW SPACES");return "NebulaGraph";}
    }
    private List<String> objects(GraphSession g,String space) throws Exception {
        g.use(space);
        var names=new TreeSet<String>();
        for(String n:g.names("SHOW TAGS")) if(!n.startsWith("rm_feed_"))names.add("tag_"+n);
        for(String n:g.names("SHOW EDGES"))names.add("edge_"+n);
        return List.copyOf(names);
    }
    @Override public boolean catalogColumns(){return true;}
    @Override public List<CatalogItem> catalog(Login login,CatalogSelection s) throws Exception {
        if(s.schema()!=null||s.table()!=null&&(!valid(s.catalog())||!GraphSource.object(s.table())
                ||s.after()!=null&&!s.after().matches("[1-9][0-9]{0,8}")))throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        try(var g=new GraphSession(login)){
            if(s.table()!=null){
                g.use(s.catalog());
                var fields=g.rows("DESCRIBE "+GraphSource.definition(s.table()));
                var items=new ArrayList<CatalogItem>();
                for(int i=s.after()==null?0:Integer.parseInt(s.after());i<fields.size()&&items.size()<=s.limit();i++){
                    var field=fields.get(i);
                    items.add(new CatalogItem(field.get(0).asText(),field.get(1).asText(),i+1));
                }
                return List.copyOf(items);
            }
            var names=s.catalog()==null?g.names("SHOW SPACES"):objects(g,s.catalog());
            return names.stream().filter(n->s.after()==null||n.compareTo(s.after())>0).limit(s.limit()+1L)
                .map(n->new CatalogItem(n,s.catalog()==null?null:"TABLE",null)).toList();
        }
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");}
    @Override public Preview query(Login login,JsonNode req,int limit) throws Exception {
        if(!req.isObject()||limit<1)throw invalid();
        limit=Math.min(limit,500);
        String op=req.path("operation").asText(), space=req.path("space").textValue(), name=req.path("object").textValue();
        int size=switch(op){case "spaces"->1;case "objects"->2;case "describe","preview"->3;default->throw invalid();};
        if(req.size()!=size||size>1&&!valid(space)||size==3&&!GraphSource.object(name))throw invalid();
        try(var g=new GraphSession(login)){
            if(size<3){
                var names=size==1?g.names("SHOW SPACES"):objects(g,space);
                return new Preview(List.of(size==1?"space":"object"),names.stream().limit(limit).map(List::of).toList(),names.size()>limit);
            }
            g.use(space);
            if(op.equals("describe")){
                var data=g.run("DESCRIBE "+GraphSource.definition(name));
                var rows=GraphSession.rows(data);
                return new Preview(strings(data.path("columns")),rows.stream().limit(limit).map(NebulaProvider::strings).toList(),rows.size()>limit);
            }
            var rows=GraphSource.page(g,name,0,limit+1);
            boolean clipped=rows.stream().flatMap(List::stream).anyMatch(v->v.length()>Preview.CELL_LIMIT);
            return new Preview(List.of("entity_id","properties"),rows.stream().limit(limit)
                .map(r->r.stream().map(Preview::clipCell).toList()).toList(),clipped||rows.size()>limit);
        }
    }
    private static List<String> strings(JsonNode row){
        var values=new ArrayList<String>();
        for(var cell:row)values.add(Preview.clipCell(cell.asText()));
        return values;
    }

    @Override public void validateSource(SourceSettings s){
        validateEndpoint(s.login().endpoint());
        if(s.clusterId()==null||s.clusterId().isBlank()||s.namespaces().size()!=1||!valid(s.namespaces().getFirst())
                ||!s.sourceTables().keySet().equals(Set.copyOf(s.namespaces())))throw invalid();
        var names=s.sourceTables().get(s.namespaces().getFirst());
        if(s.sameProduct() && (names.size()!=1 || !names.getFirst().startsWith("tag_")))throw invalid();
        if(names.isEmpty()||names.stream().distinct().count()!=names.size()||!names.stream().allMatch(GraphSource::object))throw invalid();
    }
    @Override public String changeProtocol(){return PublishedBatchFeed.PROTOCOL;}
    @Override public void validateChanges(SourceSettings s){
        validateSource(s);
        var names=s.sourceTables().values().iterator().next();
        if(names.size()!=1||!valid("rm_feed_"+names.getFirst()))throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
    }
    @Override public SourceAdapter openSource(SourceSettings s)throws Exception{validateSource(s);return new GraphSource(s);}
    @Override public Map<String,Factory> captureFactories(){
        return Map.of("APPEND_FEED", context -> changes(context.settings(),context.maxRows()));
    }
    @Override public SourceAdapter openChanges(SourceSettings s)throws Exception{
        return changes(s,1000);
    }
    private SourceAdapter changes(SourceSettings s,int maximumRows)throws Exception{
        validateChanges(s);
        var base=new GraphSource(s);
        return new PublishedAppendSource(base,s.clusterId(),maximumRows,base.feed());
    }
    @Override public String sinkChangeProtocol(){return "KEYED_PUBLICATION_V1";}
    @Override public void validateSink(SinkSettings s){
        validateEndpoint(s.login().endpoint());
        if(s.mappings().size()!=1||!valid(s.mappings().values().iterator().next())||!s.options().isEmpty()
                ||!"sync_meta".equals(s.metadataNamespace()))throw new IllegalArgumentException("NEBULA_SCHEMA_INVALID");
    }
    @Override public SinkAdapter openSink(SinkSettings s,PublicationStore store){validateSink(s);return new GraphSink(s,store);}
    @Override public void validateTable(SinkSettings s,TableSchema table){GraphSink.validate(table);}
    @Override public String checkTarget(SinkSettings s,List<TableSchema> tables)throws Exception{
        validateSink(s);
        for(var t:tables)if(s.mappings().containsKey(t.database))validateTable(s,t);
        try(var g=new GraphSession(s.login())){
            String space=s.mappings().values().iterator().next();
            var replica=GraphSink.replica(g,space);
            if(replica==null)GraphSink.identity(g,space);
            for(var t:tables)if(s.mappings().containsKey(t.database))GraphSink.requireLayout(t,replica,space);
        }
        return "NebulaGraph";
    }
    @Override public String outputName(SinkSettings s,TableSchema t){return s.mappings().get(t.database)+(GraphSink.nativeGraph(t)?".*":".rm_row");}
    @Override public String columnType(TableSchema.Column column){return "string";}
}

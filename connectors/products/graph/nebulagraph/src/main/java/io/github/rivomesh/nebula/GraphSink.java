package io.github.rivomesh.nebula;

import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;
import io.github.rivomesh.cdc.*;
import java.util.*;

/** Dedicated row projection or a separately bound, complete native graph. */
final class GraphSink implements SinkAdapter {
    private final SinkSettings settings;
    private final PublicationStore store;
    private final KeyedPublication changes = new KeyedPublication();
    private final String space;
    private String binding;
    private GraphReplica replica;

    static boolean nativeGraph(TableSchema t){return "NEBULAGRAPH".equals(t.sourceEngine);}
    static void requireLayout(TableSchema t,GraphReplica replica,String space){
        if(nativeGraph(t)!=(replica!=null) || replica!=null && (space.equals(t.database)
                || !t.name.equals("tag_"+replica.tag())))throw GraphReplica.invalid();
    }
    static GraphReplica replica(GraphSession g,String space)throws Exception{
        g.use(space);
        return g.names("SHOW TAGS").contains("rm_row")?null:GraphReplica.inspect(g,space,false);
    }
    private String targetIdentity(GraphSession g)throws Exception{
        if(replica==null)return identity(g,space);
        if(!replica.equals(GraphReplica.inspect(g,space,false)))throw GraphReplica.invalid();
        return Codec.encode(List.of(g.space(space),replica.signature()));
    }

    GraphSink(SinkSettings settings, PublicationStore store) {
        this.settings=settings;
        this.store=store;
        space=settings.mappings().values().iterator().next();
    }

    static void validate(TableSchema t) {
        if (t.primaryKey.size()!=1 || t.columns.size()!=2 || !t.primaryKey.getFirst().equals("entity_id")
                || !t.columns.getFirst().name.equals("entity_id") || t.columns.getFirst().type!=TableSchema.Type.STRING
                || !t.columns.getLast().name.equals(nativeGraph(t)?"graph_image":"properties") || t.columns.getLast().type!=TableSchema.Type.JSON)
            throw new IllegalArgumentException("NEBULA_SCHEMA_INVALID");
    }

    static String identity(GraphSession g,String space) throws Exception {
        var desc=g.space(space);
        g.use(space);
        var fields=g.rows("DESCRIBE TAG rm_row");
        var ddl=g.rows("SHOW CREATE TAG rm_row").getFirst().get(1).asText();
        if (!"FIXED_STRING(64)".equals(desc.path(6).asText()) || fields.size()!=1
                || !"payload".equals(fields.getFirst().path(0).asText()) || !"string".equals(fields.getFirst().path(1).asText())
                || !ddl.contains("ttl_duration = 0,"))
            throw new IllegalArgumentException("NEBULA_SCHEMA_INVALID");
        return Codec.encode(List.of(desc,ddl));
    }

    @Override public String id(){return settings.subscriptionId();}
    @Override public boolean includes(TableSchema table){return settings.mappings().containsKey(table.database);}
    @Override public Consistency consistency(){return Consistency.BATCH_PUBLICATION;}
    @Override public Checkpoint checkpoint() throws Exception {return store.checkpoint();}

    @Override public Checkpoint activate(long epoch) throws Exception {
        var cp=store.activate(epoch);
        try(var g=new GraphSession(settings.login())){
            replica=replica(g,space);
            String actual=targetIdentity(g);
            store.identity(epoch,Codec.sha256(Codec.encode(List.of(settings.login().endpoint(),actual,settings.fingerprint()))));
            binding=actual;
        }
        return cp;
    }

    private void verify(GraphSession g,long epoch) throws Exception {
        store.check(epoch);
        if(!targetIdentity(g).equals(binding)) throw new IllegalStateException("NEBULA_TARGET_CHANGED");
    }

    @Override public void prepare(long epoch,TableSchema t) throws Exception {
        validate(t);
        if(!includes(t)) throw new IllegalArgumentException("NEBULA_SCHEMA_INVALID");
        try(var g=new GraphSession(settings.login())) {verify(g,epoch);}
        requireLayout(t,replica,space);
        changes.register(t);
        store.schemaPrepared(epoch,t);
    }

    private void write(GraphSession g,long epoch,TableSchema t,String key,List<Cell> image) throws Exception {
        if(key==null) throw new IllegalArgumentException("NEBULA_SCHEMA_INVALID");
        String vid=Codec.sha256(Codec.encode(List.of(store.pipelineId(),id(),t.id,key)));
        String literal="\""+vid+"\"";
        store.check(epoch);
        String expected=null;
        if(image==null) {
            g.run("DELETE TAG rm_row FROM "+literal);
        } else {
            if(image.size()!=2 || !image.get(0).present || !key.equals(image.get(0).value)
                    || !image.get(1).present || image.get(1).value==null)
                throw new IllegalArgumentException("NEBULA_SCHEMA_INVALID");
            expected=Codec.encode(Map.of("entity_id",key,"table",t.name,"properties",Codec.JSON.readTree(image.get(1).value)));
            if(expected.length()>262144) throw new IllegalArgumentException("NEBULA_RESULT_TOO_LARGE");
            g.run("INSERT VERTEX rm_row(payload) VALUES "+literal+":($body)",Map.of("body",expected));
        }
        var found=g.rows("FETCH PROP ON rm_row "+literal+" YIELD properties(vertex).payload");
        if(expected==null ? !found.isEmpty() : found.size()!=1 || !expected.equals(found.getFirst().path(0).textValue()))
            throw new IllegalStateException("NEBULA_WRITE_UNCONFIRMED");
    }

    @Override public SnapshotCheckpoint beginSnapshot(long epoch,TableSchema t,Journal.SnapshotState snap) throws Exception {
        store.check(epoch);
        var cp=store.snapshot(t.id);
        if(cp==null){store.begin(epoch,t,snap);cp=store.snapshot(t.id);}
        if(cp==null || !snap.snapshotId.equals(cp.snapshotId)) throw new IllegalStateException("NEBULA_TARGET_CHANGED");
        return cp;
    }

    @Override public void snapshotPart(long epoch,TableSchema t,String snapshot,Journal.SnapshotPart part) throws Exception {
        var cp=store.snapshot(t.id);
        if(cp==null || !snapshot.equals(cp.snapshotId) || cp.nextPart!=part.part || part.rows.isEmpty())
            throw new IllegalStateException("NEBULA_TARGET_CHANGED");
        try(var g=new GraphSession(settings.login())){
            verify(g,epoch);
            requireLayout(t,replica,space);
            if(replica!=null){
                if(part.rows.size()!=1)throw GraphReplica.invalid();
                replica.copy(settings.login(),space,part.rows.getFirst());
            }else for(var row:part.rows) write(g,epoch,t,row.getFirst().value,row);
        }
        store.part(epoch,t,snapshot,part.part,part.rows.size(),Codec.sha256(Codec.encode(part.rows)));
    }

    @Override public void finishSnapshot(long epoch,TableSchema t,Journal.SnapshotState snap) throws Exception {
        try(var g=new GraphSession(settings.login())) {verify(g,epoch);}
        store.finish(epoch,t,snap);
    }

    @Override public void apply(long epoch,long sequence,SourceTransaction tx) throws Exception {
        if(!settings.incremental()) throw new IllegalArgumentException("NEBULA_SNAPSHOT_ONLY");
        changes.apply(store,epoch,sequence,tx,(digest,rows)->{
            try(var g=new GraphSession(settings.login())){
                verify(g,epoch);
                if(replica!=null)replica.update(settings.login(),space,tx);
                else for(var row:rows) write(g,epoch,row.schema(),row.key().getFirst().value,row.image());
            }
        });
    }

    @Override public Map<String,Object> diagnostics(){return Map.of("id",id(),"consistency",consistency().name());}
    @Override public void close(){}
}

package io.github.rivomesh.nebula;

import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.util.concurrent.*;

/** Disposable fixture only. Exercises real graphd with an in-memory host journal. */
public final class NebulaLive {
    static final class Store implements PublicationStore {
        final SinkAdapter.Checkpoint cp=new SinkAdapter.Checkpoint();
        SinkAdapter.SnapshotCheckpoint snap;
        String binding;
        public String pipelineId(){return "lab";}
        public String generation(){return "g1";}
        public void check(long e){if(e!=1)throw new IllegalStateException();}
        public void identity(long e,String id){check(e);assert binding==null||binding.equals(id);binding=id;}
        public SinkAdapter.Checkpoint activate(long e){check(e);return cp;}
        public SinkAdapter.Checkpoint checkpoint(){return cp;}
        public boolean schemaPrepared(TableSchema t){return true;}
        public void schemaPrepared(long e,TableSchema t){check(e);}
        public void committed(long e,long seq,String id,String hash){check(e);cp.sequence=seq;cp.transactionId=id;cp.transactionHash=hash;}
        public SinkAdapter.SnapshotCheckpoint snapshot(String t){return snap;}
        public void begin(long e,TableSchema t,Journal.SnapshotState s){
            check(e);snap=new SinkAdapter.SnapshotCheckpoint();snap.snapshotId=s.snapshotId;snap.state="LOADING";
        }
        public void part(long e,TableSchema t,String id,int part,int rows,String hash){check(e);snap.rows+=rows;snap.nextPart++;}
        public void finish(long e,TableSchema t,Journal.SnapshotState state){check(e);snap.state="COMPLETE";}
    }
    static void publish(GraphSession graph,String key,Object value)throws Exception{
        graph.run("INSERT VERTEX rm_feed_tag_person(payload) VALUES \""+key+"\":($body)",Map.of("body",Codec.encode(value)));
    }
    public static void main(String[] args)throws Exception{
        if(!NebulaLive.class.desiredAssertionStatus())throw new IllegalArgumentException("enable assertions");
        var login=new Login("nebula://127.0.0.1:"+Integer.parseInt(args[0]),"root","nebula",null);
        var provider=new NebulaProvider();
        var s=new SourceSettings(login,"fixture","3.8.0",List.of("lab"),Map.of("lab",List.of("tag_person")));
        var target=new SinkSettings(login,"test","f","sync_meta",Map.of("lab","dst"),Map.of(),true);
        var journal=new Store();
        try(var g=new GraphSession(login);var base=provider.openSource(s)){
            assert provider.probe(login).equals("NebulaGraph");
            assert provider.catalog(login,new CatalogSelection("lab",null,null,null,10)).size()==2;
            assert provider.catalog(login,new CatalogSelection("lab",null,"tag_person",null,10)).size()==2;
            assert provider.query(login,Codec.JSON.readTree("{\"operation\":\"preview\",\"space\":\"lab\",\"object\":\"edge_knows\"}"),2)
                .rows().getFirst().getFirst().equals("[\"a\",\"b\",1]");
            try{provider.query(login,Codec.JSON.readTree("{\"operation\":\"objects\",\"space\":\"lab;DROP SPACE dst\"}"),2);throw new AssertionError();}
            catch(IllegalArgumentException expected){}
            var t=base.discover().getFirst();
            // Cross-product snapshots carry properties. A native graph pair requires graph_image.
            try { provider.validateTable(target,t); throw new AssertionError("accepted incomplete graph"); }
            catch (IllegalArgumentException e) { assert "NEBULA_SCHEMA_INVALID".equals(e.getMessage()); }
            var projection = Codec.JSON.convertValue(t, TableSchema.class);
            projection.sourceEngine = "POSTGRESQL";
            provider.checkTarget(target,List.of(projection));
            g.use("lab");
            var before=List.of("c","{\"name\":\"one\"}");
            var after=List.of("c","{\"name\":\"二'$\\\"\\\\\"}");
            var events=List.of(Map.of("op","I","after",before),Map.of("op","U","before",before,"after",after),Map.of("op","D","before",after));
            for(int i=0;i<3;i++)publish(g,"fixture-"+(i+1),Map.of("tableId",t.id,"changes",List.of(events.get(i))));
            publish(g,"head",Map.of("tableId",t.id,"sequence",3,"epoch","fixture"));
            try(var source=provider.openChanges(s);var snap=source.snapshot(t);var sink=provider.openSink(target,journal)){
                sink.activate(1);sink.prepare(1,projection);
                var state=new Journal.SnapshotState();state.snapshotId="snapshot";
                sink.beginSnapshot(1,projection,state);
                for(int i=0;i<2;i++){
                    var part=new Journal.SnapshotPart();part.part=i;part.rows=snap.next(1);
                    assert part.rows.size()==1;
                    sink.snapshotPart(1,projection,state.snapshotId,part);
                }
                assert snap.next(1).isEmpty();
                sink.finishSnapshot(1,projection,state);
                var queue=new LinkedBlockingQueue<SourceTransaction>();
                var pos=snap.baseline();
                try(var reader=source.stream(pos,queue::add)){
                    for(int i=1;i<=3;i++){
                        var tx=queue.poll(15,TimeUnit.SECONDS);reader.check();assert tx!=null;
                        sink.apply(1,i,tx);sink.apply(1,i,tx);
                        pos=tx.position;
                        g.use("dst");
                        assert g.rows("MATCH (v:rm_row) RETURN id(v) AS vid LIMIT 10").size()==(i==3?2:3);
                    }
                }
                source.validateFailover(pos,List.of());
                g.use("lab");
                publish(g,"head",Map.of("tableId",t.id,"sequence",4,"epoch","fixture"));
                try{source.validateFailover(pos,List.of());throw new AssertionError();}
                catch(IllegalStateException gap){assert gap.getMessage().equals("SOURCE_LOG_GAP");}
            }
        }
        System.out.println("PASS graph catalog, ranked edge, snapshot, I/U/D, duplicate replay, gap rejection");
    }
}

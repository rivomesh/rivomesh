import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.age.ApacheAgeSnapshotProvider;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.sql.DriverManager;

public class NativeReplayProbe {
    static List<Cell> image(String product,int version){
        String json="{\"revision\":"+version+"}";
        return (switch(product){
            case "APACHE_AGE" -> Arrays.asList("one","v","Person",null,null,json);
            case "QDRANT" -> List.of("1","[1,0]",json);
            default -> List.of("one",json);
        }).stream().map(Cell::value).toList();
    }
    public static void main(String[] args)throws Exception{
        String product=args[0];
        boolean age=product.equals("APACHE_AGE"), vector=product.equals("QDRANT");
        NativeSnapshotProvider provider=NativeSnapshots.require(product);
        var login=age?new Login(args[1],"postgres","testAge",(d,url,u,p,o)->DriverManager.getConnection(url,u,p))
                :new Login(args[1],null,null,null);
        var hash=Codec.sha256("fixture");
        var target=new SinkSettings(login,"out",hash,"sync_meta",Map.of("public","demo"),
                vector?Map.of("vectorDimensions","2"):Map.of(),true);
        var table=new TableSchema();
        table.name=age?"graph_entities":"orders";
        table.database="public";table.sourceEngine="POSTGRESQL";
        table.id=TableSchema.identity("test","public",table.name);
        for(String name:(age?"entity_id kind label start_id end_id properties":vector?"point_id vector payload":"doc_id document").split(" ")){
            var c=new TableSchema.Column();
            c.name=name;
            c.type=Set.of("properties","document","vector","payload").contains(name)?TableSchema.Type.JSON:TableSchema.Type.STRING;
            c.nullable=name.equals("start_id")||name.equals("end_id");
            table.columns.add(c);
        }
        table.primaryKey.add(table.columns.getFirst().name);
        table.validate();
        var cfg=new JdbcJournal.Settings();
        cfg.driver="org.h2.Driver";cfg.url="jdbc:h2:mem:publication";cfg.pipelineId="test";
        try(var journal=new JdbcJournal(cfg)){
            journal.initialize(hash,"test",List.of("out"));
            var lease=journal.claim("worker",120000);
            var store=new JdbcPublicationStore(journal,"out",lease);
            long epoch=lease.epoch;
            var flaky=(PublicationStore)java.lang.reflect.Proxy.newProxyInstance(PublicationStore.class.getClassLoader(),
                    new Class[]{PublicationStore.class},(proxy,method,params)->{
                        if(method.getName().equals("committed"))throw new IllegalStateException("lost ack");
                        try{return method.invoke(store,params);}
                        catch(java.lang.reflect.InvocationTargetException error){throw error.getCause();}
                    });
            var snapshot=new Journal.SnapshotState();
            snapshot.state="COMPLETE";snapshot.tableId=table.id;snapshot.snapshotId=UUID.randomUUID().toString();snapshot.schemaVersion=1;
            try(var sink=provider.openSink(target,store)){
                sink.activate(epoch);sink.prepare(epoch,table);
                sink.beginSnapshot(epoch,table,snapshot);sink.finishSnapshot(epoch,table,snapshot);
            }
            for(int n=1;n<=3;n++){
                var tx=StarRocksAppendProbe.tx(table,n,n==1?null:"one",n==3?null:"one");
                var row=tx.changes.getFirst();
                if(n>1)row.before=image(product,n-1);
                if(n<3)row.after=image(product,n);
                for(var backend:List.of(flaky,store)){
                    try(var sink=provider.openSink(target,backend)){
                        sink.activate(epoch);sink.prepare(epoch,table);
                        sink.finishSnapshot(epoch,table,snapshot);
                        try{sink.apply(epoch,n+1,tx);throw new AssertionError("gap accepted");}
                        catch(IllegalStateException error){if(!"NATIVE_SEQUENCE_GAP".equals(error.getMessage()))throw error;}
                        try{sink.apply(epoch,n,tx);if(backend==flaky)throw new AssertionError();}
                        catch(IllegalStateException e){if(backend!=flaky||!"lost ack".equals(e.getMessage()))throw e;continue;}
                        sink.apply(epoch,n,tx);
                        if(sink.checkpoint().sequence!=n)throw new AssertionError();
                    }
                }
                System.out.println("READBACK "+n);
                if(!"OK".equals(new java.io.BufferedReader(new java.io.InputStreamReader(System.in)).readLine()))throw new AssertionError();
            }
        }
    }
}

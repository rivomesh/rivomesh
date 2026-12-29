package io.github.rivomesh;

import io.github.rivomesh.cdc.TargetProduct;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;


public class VendorSlotPipeline {
    static void await(Connection db,Future<?> worker,String expected)throws Exception{
        for(int attempt=0;attempt<200;attempt++){
            if(worker.isDone()){worker.get(); throw new AssertionError("worker stopped");}
            try(var query=db.createStatement();var rows=query.executeQuery(
                    "SELECT note FROM slot_test.test_log WHERE id=1")){
                if(Objects.equals(expected,rows.next()?rows.getString(1):null))return;
            }catch(SQLException e){if(!"42P01".equals(e.getSQLState()))throw e;}
            Thread.sleep(100);
        }
        throw new AssertionError("PostgreSQL readback timeout");
    }
    public static void main(String[] args)throws Exception{
        var config=new PipelineConfig();
        config.pipelineId="slot_test";
        config.nodeId="node";
        config.source.type=args[3];
        config.source.clusterId=config.pipelineId;
        config.source.topology="SINGLE";
        config.source.captureRouteId=args[4];
        config.source.jdbc=new Config.JdbcSource();
        config.source.jdbc.url=args[0];
        config.source.username=args[5];
        config.source.database=args[6];
        config.sourceTables.put("public",List.of("test_log"));
        config.source.password=System.getenv("POSTGRES_PASSWORD");
        config.databases=List.of("public");
        config.journal.namespace="slot_log";
        config.journal.path=Path.of(args[2],"journal").toString();
        var target=new PipelineConfig.Target();
        target.id="pg";
        target.product=TargetProduct.fromName("POSTGRESQL");
        target.url=args[1];
        target.username="postgres";
        target.password=System.getenv("POSTGRES_PASSWORD");
        target.metadataSchema="slot_meta";
        target.mappings.put("public",config.pipelineId);
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        config.targets.add(target);
        config.validate();
        System.setProperty("rivomesh.logical.slot_test.slot","fixture");
        try(var source=DriverManager.getConnection(args[0],args[5],target.password);
            var q=source.createStatement();
            var db=DriverManager.getConnection(target.url,"postgres",target.password);
            var pool=Executors.newSingleThreadExecutor()){
            try(var reader=PipelineSources.open(config,"slot_probe")){
                var first=reader.position();
                var received=new LinkedBlockingQueue<io.github.rivomesh.cdc.SourceTransaction>();
                q.execute("INSERT INTO public.test_log VALUES (1,'first')");
                try(var stream=reader.stream(first,tx->{received.add(tx);throw new java.io.IOException("journal interrupted");})){
                    for(int i=0;i<80;i++){
                        Thread.sleep(100);
                        try{stream.check();}catch(java.io.IOException expected){
                            if(!"journal interrupted".equals(expected.getMessage()))throw expected;
                            break;
                        }
                    }
                }
                var lost=received.remove();
                try(var stream=reader.stream(first,received::add)){
                    for(int i=0;i<80 && received.isEmpty();i++){Thread.sleep(100);stream.check();}
                    var retry=received.remove();
                    if(!retry.id.equals(lost.id)||!retry.position.equals(lost.position))throw new AssertionError("unstable replay");
                    Thread.sleep(600);
                    stream.check();
                    reader.checkTopology(first,List.of());
                    reader.validateFailover(retry.position,List.of());
                    try{reader.validateFailover(first,List.of());throw new AssertionError("history gap accepted");}
                    catch(IllegalStateException expected){
                        if(!"LOGICAL_SLOT_RECORD_UNSUPPORTED".equals(expected.getMessage()))throw expected;
                    }
                }
            }
            for(int round=0;round<2;round++){
                if(round==1)q.execute("UPDATE public.test_log SET note='offline' WHERE id=1");
                try(var engine=new PipelineEngine(config)){
                    var worker=pool.submit(()->{engine.run();return null;});
                    try{
                        await(db,worker,round==0?"first":"offline");
                        if(round==0){
                            q.execute("BEGIN");
                            q.execute("UPDATE public.test_log SET note='中文' WHERE id=1");
                            q.execute("INSERT INTO public.test_log VALUES (2,'second')");
                            q.execute("COMMIT");
                            await(db,worker,"中文");
                            try(var stmt=db.createStatement();var rows=stmt.executeQuery("SELECT note FROM slot_test.test_log WHERE id=2")){
                                if(!rows.next()||!"second".equals(rows.getString(1)))throw new AssertionError("partial commit");
                            }
                        }else{
                            q.execute("BEGIN");
                            q.execute("UPDATE public.test_log SET note='rollback' WHERE id=1");
                            q.execute("ROLLBACK");
                            q.execute("UPDATE public.test_log SET note=NULL WHERE id=2");
                            q.execute("DELETE FROM public.test_log WHERE id=1");
                            await(db,worker,null);
                            try(var stmt=db.createStatement();var rows=stmt.executeQuery("SELECT note FROM slot_test.test_log WHERE id=2")){
                                if(!rows.next()||rows.getString(1)!=null)throw new AssertionError("NULL update lost");
                            }
                        }
                    }finally{engine.requestStop();}
                    worker.get(15,TimeUnit.SECONDS);
                }
            }
            try(var reader=PipelineSources.open(config,"slot_probe")){
                var pos=reader.position();
                q.execute("ALTER TABLE public.test_log REPLICA IDENTITY DEFAULT");
                try{
                    reader.validateFailover(pos,List.of());
                    throw new AssertionError("reduced replica identity accepted");
                }catch(IllegalStateException expected){
                    if(!"LOGICAL_SLOT_RECORD_UNSUPPORTED".equals(expected.getMessage()))throw expected;
                }
                q.execute("ALTER TABLE public.test_log REPLICA IDENTITY FULL");
                reader.validateFailover(pos,List.of());
                // Identical columns and replica identity, but a different relation OID.
                q.execute("ALTER TABLE public.test_log RENAME TO previous_log");
                q.execute("CREATE TABLE public.test_log(id int primary key, note varchar(64))");
                q.execute("ALTER TABLE public.test_log REPLICA IDENTITY FULL");
                try{
                    reader.validateFailover(pos,List.of());
                    throw new AssertionError("replaced source accepted");
                }catch(IllegalStateException expected){
                    if(!"LOGICAL_SLOT_RECORD_UNSUPPORTED".equals(expected.getMessage()))throw expected;
                }
                System.out.println("PASS "+args[3]+" replaced source rejected");
            }
        }
        System.out.println("PASS "+args[3]+" task snapshot multi-row commit restart and delete");
    }
}

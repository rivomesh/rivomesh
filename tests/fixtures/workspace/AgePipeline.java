package io.github.rivomesh;

import io.github.rivomesh.cdc.TargetProduct;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;


public class AgePipeline {
    static void await(Connection db,Future<?> worker,String expected)throws Exception{
        for(int attempt=0;attempt<200;attempt++){
            if(worker.isDone()){worker.get(); throw new AssertionError("worker stopped");}
            try(var query=db.createStatement();var rows=query.executeQuery(
                    "SELECT string_agg(properties::jsonb->>'name',',' ORDER BY entity_id) FROM age_test.graph_entities WHERE label='Person' AND properties::jsonb->>'name' NOT IN ('seed','two')")){
                if(Objects.equals(expected,rows.next()?rows.getString(1):null))return;
            }catch(SQLException e){if(!"42P01".equals(e.getSQLState()))throw e;}
            Thread.sleep(100);
        }
        throw new AssertionError("PostgreSQL readback timeout");
    }
    public static void main(String[] args)throws Exception{
        var config=new PipelineConfig();
        config.pipelineId="age_test";
        config.nodeId="node";
        config.source.type="APACHE_AGE";
        config.source.clusterId=config.pipelineId;
        config.source.topology="SINGLE";
        config.source.captureRouteId="AGE_PGOUTPUT_V1";
        config.source.jdbc=new Config.JdbcSource();
        config.source.jdbc.url=args[0];
        config.source.username="postgres";
        config.source.password=System.getenv("POSTGRES_PASSWORD");
        config.databases=List.of("demo");
        config.journal.namespace="age_log";
        config.journal.path=Path.of(args[2],"journal").toString();
        var target=new PipelineConfig.Target();
        target.id="pg";
        target.product=TargetProduct.fromName("POSTGRESQL");
        target.url=args[1];
        target.username="postgres";
        target.password=System.getenv("POSTGRES_PASSWORD");
        target.metadataSchema="age_meta";
        target.mappings.put("demo",config.pipelineId);
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        config.targets.add(target);
        config.validate();
        System.setProperty("rivomesh.age.age_test.slot","age_reader");
        System.setProperty("rivomesh.age.age_test.publication","age_labels");
        try(var source=DriverManager.getConnection(args[0],"postgres",target.password);
            var q=source.createStatement();
            var db=DriverManager.getConnection(target.url,"postgres",target.password);
            var pool=Executors.newSingleThreadExecutor()){
            q.execute("LOAD 'age'; SET search_path=ag_catalog,public");
            q.execute("SELECT * FROM cypher('demo',$$ CREATE (:Person {name:'first'}) $$) AS (v agtype)");
            for(int round=0;round<2;round++){
                if(round==1)q.execute("SELECT * FROM cypher('demo',$$ MATCH (v:Person {name:'中文'}) SET v.name='offline' $$) AS (v agtype)");
                try(var engine=new PipelineEngine(config)){
                    var worker=pool.submit(()->{engine.run();return null;});
                    try{
                        await(db,worker,round==0?"first":"offline");
                        if(round==0){
                            q.execute("SELECT * FROM cypher('demo',$$ MATCH (v:Person {name:'first'}) SET v.name='中文' $$) AS (v agtype)");
                            await(db,worker,"中文");
                        }else{
                            q.execute("SELECT * FROM cypher('demo',$$ MATCH (v:Person {name:'offline'}) DELETE v $$) AS (v agtype)");
                            await(db,worker,null);
                        }
                    }finally{engine.requestStop();}
                    worker.get(15,TimeUnit.SECONDS);
                }
            }
        }
        System.out.println("PASS AGE pgoutput to PostgreSQL snapshot update restart offline update delete");
    }
}

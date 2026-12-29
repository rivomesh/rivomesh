package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.util.*;
import java.util.concurrent.*;

public class QdrantDelivery {
    public static void main(String[] args)throws Exception{
        var server=new QdrantHttp(args[0],null);
        var config=new PipelineConfig();
        config.pipelineId="pointtest";
        config.nodeId="fixture";
        config.source.clusterId=config.pipelineId;
        config.source.type="QDRANT";
        config.source.topology="SINGLE";
        config.source.jdbc=new Config.JdbcSource();
        config.source.jdbc.url=args[0];
        config.databases=List.of("collections");
        config.sourceTables.put("collections",List.of("points"));
        config.journal.namespace="points_log";
        config.journal.path=args[2];
        var target=new PipelineConfig.Target();
        target.id="pg";
        target.product=TargetProduct.fromName("POSTGRESQL");
        target.url=args[1];
        target.username="postgres";
        target.password=System.getenv("POSTGRES_PASSWORD");
        target.metadataSchema="point_receipts";
        target.mappings.put("collections","mirror");
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        config.targets.add(target);
        config.validate();
        for(String n:List.of("points","rm_feed_points"))
            server.json("PUT","/collections/"+n,Map.of("vectors",Map.of("size",2,"distance","Dot"),
                    "metadata",Map.of("rivomesh_identity",UUID.randomUUID().toString())));
        server.json("PUT","/collections/points/points?wait=true",Map.of("points",List.of(
                Map.of("id",42,"vector",List.of(1,0),"payload",Map.of("tag","base")))));
        String id=TableSchema.identity(config.pipelineId,"collections","points");
        var before=List.of("1","[1,0]","{\"tag\":\"first\"}");
        var after=List.of("1","[0,1]","{\"tag\":\"second\"}");
        try(var db=DriverManager.getConnection(target.url,target.username,target.password);
            var sql=db.createStatement();var pool=Executors.newSingleThreadExecutor()){
            for(int seq=1;seq<=3;seq++){
                var event=switch(seq){
                    case 1 -> Map.of("op","I","after",before);
                    case 2 -> Map.of("op","U","before",before,"after",after);
                    default -> Map.of("op","D","before",after);
                };
                for(String key:List.of("epoch-"+seq,"head")){
                    var body=key.equals("head")?Map.of("tableId",id,"epoch","epoch","sequence",seq)
                            :Map.of("tableId",id,"changes",List.of(event));
                    server.json("PUT","/collections/rm_feed_points/points?wait=true",Map.of("points",List.of(Map.of(
                            "id",UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString(),
                            "vector",List.of(1,0),"payload",body))));
                }
                try(var engine=new PipelineEngine(config)){
                    var worker=pool.submit(()->{engine.run();return null;});
                    boolean matched=false;
                    try{
                        for(int i=0;!matched&&i<200;i++){
                            if(worker.isDone()){worker.get();throw new AssertionError();}
                            Thread.sleep(100);
                            try(var rows=sql.executeQuery("SELECT count(*),max(payload->>'tag') FILTER(WHERE point_id='1'),count(*) FILTER(WHERE point_id='42' AND payload->>'tag'='base') FROM mirror.points")){
                                matched=rows.next()&&rows.getInt(1)==(seq==3?1:2)&&rows.getInt(3)==1
                                        &&Objects.equals(rows.getString(2),seq==1?"first":seq==2?"second":null);
                            }catch(java.sql.SQLException e){if(!"42P01".equals(e.getSQLState()))throw e;}
                        }
                    }finally{engine.requestStop();}
                    worker.get(20,TimeUnit.SECONDS);
                    if(!matched)throw new AssertionError("readback "+seq);
                }
            }
        }
        System.out.println("PASS Qdrant published snapshot insert update offline delete and PostgreSQL readback");
    }
}

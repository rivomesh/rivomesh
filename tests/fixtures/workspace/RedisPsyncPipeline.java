package io.github.rivomesh;

import io.github.rivomesh.cdc.TargetProduct;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import redis.clients.jedis.Jedis;

public class RedisPsyncPipeline {
    static boolean hashes;
    static void await(Connection db,Future<?> worker,String expected)throws Exception{
        for(int attempt=0;attempt<200;attempt++){
            if(worker.isDone()){worker.get(); throw new AssertionError("worker stopped");}
            try(var query=db.createStatement();var rows=query.executeQuery(
                    "SELECT convert_from(redis_value,'UTF8') FROM psync_test."+(hashes?"redis_hashes":"redis_strings")+" WHERE redis_key=convert_to('k','UTF8')")){
                if(Objects.equals(expected,rows.next()?rows.getString(1):null))return;
            }catch(SQLException e){if(!"42P01".equals(e.getSQLState()))throw e;}
            Thread.sleep(100);
        }
        throw new AssertionError("PostgreSQL readback timeout");
    }
    public static void main(String[] args)throws Exception{
        hashes=args.length==4;
        if(hashes)System.setProperty("rivomesh.psync.psync_test.type","hash");
        var config=new PipelineConfig();
        config.pipelineId="psync_test";
        config.nodeId="node";
        config.source.type="REDIS";
        config.source.clusterId=config.pipelineId;
        config.source.topology="SINGLE";
        config.source.captureRouteId="REDIS_PSYNC_V1";
        config.source.jdbc=new Config.JdbcSource();
        config.source.jdbc.url="redis://127.0.0.1:"+args[0]+(hashes?"/3":"/0");
        config.databases=List.of("redis");
        config.journal.namespace="psync_log";
        config.journal.path=Path.of(args[2],"journal").toString();
        var target=new PipelineConfig.Target();
        target.id="pg";
        target.product=TargetProduct.fromName("POSTGRESQL");
        target.url="jdbc:postgresql://127.0.0.1:"+args[1]+"/postgres";
        target.username="postgres";
        target.password=System.getenv("POSTGRES_PASSWORD");
        target.metadataSchema="psync_meta";
        target.mappings.put("redis",config.pipelineId);
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        config.targets.add(target);
        config.validate();
        System.setProperty("rivomesh.psync.psync_test.endpoint",config.source.jdbc.url);
        System.setProperty("rivomesh.psync.psync_test.directory",args[2]);
        try(var redis=new Jedis("127.0.0.1",Integer.parseInt(args[0]));
            var db=DriverManager.getConnection(target.url,"postgres",target.password);
            var pool=Executors.newSingleThreadExecutor()){
            if(hashes){
                redis.select(3);
                redis.hset("k",Map.of("a","1","b","2"));
            }else redis.set("k","first");
            for(int round=0;round<2;round++){
                if(round==1){
                    if(hashes)redis.hdel("k","a");
                    else redis.set("k","offline");
                }
                try(var engine=new PipelineEngine(config)){
                    var worker=pool.submit(()->{engine.run();return null;});
                    if(hashes){
                        await(db,worker,round==0?"{\"YQ==\":\"MQ==\",\"Yg==\":\"Mg==\"}":"{\"Yg==\":\"Mw==\"}");
                        if(round==0){
                            redis.hset("k","b","3");
                            await(db,worker,"{\"YQ==\":\"MQ==\",\"Yg==\":\"Mw==\"}");
                        }else{
                            redis.hdel("k","b");
                            await(db,worker,null);
                            redis.hset("k","a","1");
                            await(db,worker,"{\"YQ==\":\"MQ==\"}");
                            redis.del("k");
                            await(db,worker,null);
                        }
                    }else{
                    await(db,worker,round==0?"first":"offline");
                    if(round==0){
                        redis.set("k","中文");
                        await(db,worker,"中文");
                    }else{
                        redis.del("k");
                        await(db,worker,null);
                        redis.set("k","temporary");
                        await(db,worker,"temporary");
                        redis.pexpire("k",1200);
                        await(db,worker,null);
                    }
                    }
                    engine.requestStop();
                    worker.get(15,TimeUnit.SECONDS);
                }
            }
        }
        System.out.println(hashes?"PASS Redis hash PSYNC DB 3 replica snapshot update restart offline HDEL delete reinsert":"PASS Redis PSYNC to PostgreSQL snapshot update restart offline update delete expiry");
    }
}

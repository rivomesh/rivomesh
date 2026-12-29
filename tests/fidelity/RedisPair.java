package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.util.*;
import java.net.URI;
import java.util.concurrent.*;
import redis.clients.jedis.Jedis;

public class RedisPair {
    static String password=System.getenv("FD_PASS");
    static Jedis open(String endpoint){return RedisConnections.direct(URI.create(endpoint),"default",password,3000,8000);}
    public static void main(String[] args) throws Exception {
        boolean log=args.length>3;
        boolean feed=log&&args[3].equals("feed");
        for(int n=0;n<=(log?0:1);n++){
            var c=new PipelineConfig();
            c.pipelineId="redis"+n;c.nodeId="test";c.source.clusterId=c.pipelineId;
            c.source.type="REDIS";c.source.topology="SINGLE";c.source.jdbc=new Config.JdbcSource();
            c.source.jdbc.url="redis://127.0.0.1:"+args[0]+"/"+n;
            c.source.username="default";c.source.password=password;
            c.databases=List.of("redis");c.journal.path=args[2]+"/"+n;c.journal.namespace="redis_log";
            var t=new PipelineConfig.Target();t.id="dest";t.setProductId("REDIS");
            t.url="redis://127.0.0.1:"+args[1]+"/"+n;t.username="default";t.password=password;
            t.mappings.put("redis","copy");t.syncMode=PipelineConfig.SyncMode.SNAPSHOT_ONLY;c.targets.add(t);
            if(log){
                t.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
                c.source.captureRouteId=feed?"APPEND_FEED":"REDIS_PSYNC_V1";
                System.setProperty("rivomesh.psync."+c.pipelineId+".endpoint",c.source.jdbc.url);
                System.setProperty("rivomesh.psync."+c.pipelineId+".directory",args[2]);
            }
            c.validate();
            try(var source=open(c.source.jdbc.url);var sink=open(t.url)){
                if(feed){
                    String table=TableSchema.identity(c.pipelineId,"0","redis_strings");
                    var enc=Base64.getEncoder();
                    var images=new ArrayList<List<String>>();
                    for(String value:List.of("one","two")){
                        source.set("k",value);
                        images.add(Arrays.asList("aw==",enc.encodeToString(source.dump("k")),null));
                    }
                    source.del("k");
                    for(int seq=1;seq<=3;seq++){
                        Object change=switch(seq){
                            case 1 -> Map.of("op","I","after",images.get(0));
                            case 2 -> Map.of("op","U","before",images.get(0),"after",images.get(1));
                            default -> Map.of("op","D","before",images.get(1));
                        };
                        source.hset("rm_feed_redis_strings","test-"+seq,Codec.encode(Map.of("tableId",table,"changes",List.of(change))));
                        source.hset("rm_feed_redis_strings","head",Codec.encode(Map.of("tableId",table,"epoch","test","sequence",seq)));
                        if(seq==1)PairCuts.exercise(c);
                        try(var engine=new PipelineEngine(c);var pool=Executors.newSingleThreadExecutor()){
                            var worker=pool.submit(()->{engine.run();return null;});
                            try {await(worker,sink,"k",seq==1?"one":seq==2?"two":null);}
                            finally {engine.requestStop();worker.get(30,TimeUnit.SECONDS);}
                        }
                    }
                    if(sink.exists("rivo:copy:key:rm_feed_redis_strings"))throw new AssertionError("published feed copied");
                    System.out.println("PASS Redis feed "+c.fingerprint());
                    return;
                }
                if(log){
                    source.set("old","first");source.pexpire("old",90000);
                    long expiry=source.pexpireTime("old");
                    PairCuts.exercise(c,"rivomesh.psync."+c.pipelineId+".endpoint","rivomesh.psync."+c.pipelineId+".directory");
                    try(var engine=new PipelineEngine(c);var pool=Executors.newSingleThreadExecutor()){
                        var worker=pool.submit(()->{engine.run();return null;});
                        try {
                            await(worker,sink,"old","first");
                            source.rename("old","new");
                            await(worker,sink,"new","first");
                            if(sink.exists("rivo:copy:key:old")||sink.pexpireTime("rivo:copy:key:new")!=expiry)
                                throw new AssertionError("rename");
                            source.set("new","second");
                            await(worker,sink,"new","second");
                            source.del("new");
                            await(worker,sink,"new",null);
                        } finally {engine.requestStop();worker.get(30,TimeUnit.SECONDS);}
                    }
                    try(var engine=new PipelineEngine(c);var pool=Executors.newSingleThreadExecutor()){
                        var worker=pool.submit(()->{engine.run();return null;});
                        try {
                            source.set("resumed","after");
                            await(worker,sink,"resumed","after");
                            if(sink.exists("rivo:copy:key:new")||sink.exists("rivo:copy:key:old"))
                                throw new AssertionError("replayed deleted key");
                        } finally {engine.requestStop();worker.get(30,TimeUnit.SECONDS);}
                    }
                    System.out.println("PASS Redis PSYNC "+c.fingerprint());
                    return;
                }
                source.eval("redis.call('HSET','h','a','1');redis.call('RPUSH','l','a','b');redis.call('SADD','s','a');redis.call('ZADD','z',2.5,'a');redis.call('XADD','x','1-0','a','1');return 1");
                source.set(new byte[0],new byte[]{0,(byte)255,0});
                byte[] raw={0,(byte)255,0};
                source.set(raw,raw);
                source.set("same","db"+n);
                source.set("life","finite");source.pexpire("life",60000);
                source.set("short","expire");source.pexpire("short",4000);
                String prefix="rivo:copy:key:";
                PipelineEngine.check(c);
                PairCuts.exercise(c);
                for(int i=0;i<2;i++)try(var worker=new PipelineEngine(c)){worker.run();}
                for(String name:List.of("h","l","s","z","x","","same","life")){
                    String target=prefix+name;
                    if(!source.type(name).equals(sink.type(target)) || !Arrays.equals(source.dump(name),sink.dump(target))
                            || !Objects.equals(source.pexpireTime(name),sink.pexpireTime(target)))throw new AssertionError("changed "+name);
                }
                byte[] head=prefix.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                byte[] targetKey=java.nio.ByteBuffer.allocate(head.length+raw.length).put(head).put(raw).array();
                if(!Arrays.equals(raw,sink.get(targetKey)))throw new AssertionError("binary key");
                Thread.sleep(4200);
                try(var worker=new PipelineEngine(c)){worker.run();}
                if(sink.exists(prefix+"short")) throw new AssertionError("revived");
                System.out.println("PASS Redis DB"+n+" "+c.fingerprint());
            }
        }
    }
    static void await(Future<?> worker,Jedis sink,String key,String expected)throws Exception{
        for(int i=0;i<160;i++){
            if(worker.isDone()){worker.get();throw new AssertionError();}
            if(Objects.equals(expected,sink.get("rivo:copy:key:"+key)))return;
            Thread.sleep(150);
        }
        throw new AssertionError("timeout "+key);
    }
}

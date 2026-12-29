package io.github.rivomesh.cdc;

import java.util.*;
import java.util.concurrent.*;
import java.nio.file.*;
import redis.clients.jedis.Jedis;

public class RedisPsyncProbe {
    static RedisPsyncSource open(String endpoint)throws Exception{
        return new RedisPsyncSource(new RedisKeyValueSource.Settings("fixture",endpoint,null,null,null),20);
    }
    static String decode(Cell c){return new String(Base64.getDecoder().decode(c.value),java.nio.charset.StandardCharsets.UTF_8);}
    public static void main(String[] args)throws Exception{
        int port=Integer.parseInt(args[0]);
        boolean hash=args.length==3;
        String endpoint="redis://127.0.0.1:"+port+(hash?"/3":"/0");
        if(hash)System.setProperty("rivomesh.psync.fixture.type","hash");
        String first=hash?"{\"YQ==\":\"YmFzZQ==\"}":"base";
        String second=hash?"{\"YQ==\":\"5Lit5paH\"}":"中文";
        System.setProperty("rivomesh.psync.fixture.endpoint",endpoint);
        System.setProperty("rivomesh.psync.fixture.directory",args[1]);
        try(var redis=new Jedis("127.0.0.1",port)){
            if(hash){redis.select(3);redis.hset("k","a","base");}
            else redis.set("k","base");
            try(var source=open(endpoint);var scan=source.snapshot(source.discover().getFirst())){
                var pos=scan.baseline();
                source.checkTopology(pos,List.of());
                var changed=new HashMap<>(pos.getPayload());
                changed.put("replid","f".repeat(40));
                try {
                    source.checkTopology(new io.github.rivomesh.api.SourcePosition(1,source.type(),"fixture",changed),List.of());
                    throw new AssertionError("accepted old replication identity");
                } catch(java.io.IOException expected) {
                    if(!"REDIS_PSYNC_HISTORY_OR_IDENTITY_GAP".equals(expected.getMessage()))throw expected;
                }
                if(!decode(scan.next(1).getFirst().get(1)).equals(first))throw new AssertionError();
                if(hash)redis.hset("k","a","中文");else redis.set("k","中文");
                var lost=new java.util.concurrent.atomic.AtomicReference<SourceTransaction>();
                try(var stream=source.stream(pos,tx->{
                    lost.set(tx);
                    throw new java.io.IOException("simulated journal failure");
                })){
                    try{
                        for(int i=0;i<100;i++){Thread.sleep(50);stream.check();}
                        throw new AssertionError("Expected failed journal write");
                    }catch(java.io.IOException expected){
                        if(!"simulated journal failure".equals(expected.getMessage()))throw expected;
                    }
                }
                var queue=new LinkedBlockingQueue<SourceTransaction>();
                try(var stream=source.stream(pos,queue::add)){
                    var tx=queue.poll(6,TimeUnit.SECONDS);
                    stream.check();
                    if(!tx.id.equals(lost.get().id)||!tx.position.equals(lost.get().position))
                        throw new AssertionError("Unstable redelivery");
                    var change=tx.changes.getFirst();
                    if(!decode(change.before.get(1)).equals(first)||!decode(change.after.get(1)).equals(second))throw new AssertionError();
                    pos=tx.position;
                }
                var batch=redis.multi();
                batch.del("k");
                if(hash)batch.hset("new","a","1");else batch.set("new","1");
                batch.exec();
                try(var restart=open(endpoint);var stream=restart.stream(pos,queue::add)){
                    var tx=queue.poll(6,TimeUnit.SECONDS);
                    stream.check();
                    if(tx.changes.size()!=2||!decode(tx.changes.getFirst().before.get(1)).equals(second)
                        ||tx.changes.getFirst().operation!=Change.Operation.DELETE||tx.changes.getLast().operation!=Change.Operation.INSERT)
                        throw new AssertionError();
                    pos=tx.position;
                }
                for(int i=0;i<100;i++)if(hash)redis.hset("overrun","a","x".repeat(16384));else redis.set("overrun","x".repeat(16384));
                try(var bad=source.stream(pos,queue::add)){throw new AssertionError("Lost history accepted");}
                catch(java.io.IOException expected){if(!expected.getMessage().contains("GAP"))throw expected;}
                Files.delete(Path.of(args[1],pos.getPayload().get("state")+".json"));
                try(var bad=source.stream(pos,queue::add)){throw new AssertionError("Missing state accepted");}
                catch(java.io.IOException expected){if(!expected.getMessage().contains("GAP"))throw expected;}
                System.out.println(hash?"PASS Hash identity backlog replay":"PASS Redis PSYNC baseline, offline update, restart, atomic delete/insert, backlog and missing image");
            }
        }
    }
}

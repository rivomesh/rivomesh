package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.age.ApacheAgeSnapshotProvider;
import java.util.*;
import java.util.concurrent.*;
import java.sql.*;
import java.nio.charset.StandardCharsets;
import redis.clients.jedis.Jedis;

/** Disposable local instances only. Publish a whole transaction before opening the reader. */
public final class PublishedBatchProbe {
    interface Publish {void put(String record,Map<String,Object> body)throws Exception;}
    interface Open {SourceAdapter get()throws Exception;}
    static void check(SourceAdapter base,Open open,Publish publish,List<String> before,List<String> after)throws Exception{
        String id=base.discover().getFirst().id;
        publish.put("v1-1",Map.of("tableId",id,"changes",List.of(Map.of("op","I","after",before),
                Map.of("op","U","before",before,"after",after),Map.of("op","D","before",after))));
        publish.put("head",Map.of("tableId",id,"epoch","v1","sequence",1));
        var queue=new LinkedBlockingQueue<SourceTransaction>();
        io.github.rivomesh.api.SourcePosition second;
        SourceTransaction first;
        try(var src=open.get();var snap=src.snapshot(src.discover().getFirst());var stream=src.stream(snap.baseline(),queue::add)){
            var tx=queue.poll(5,TimeUnit.SECONDS);
            stream.check();
            if(tx==null||!src.includes(tx.position,tx.id)||src.includes(snap.baseline(),tx.id)
                ||!tx.changes.stream().map(c->c.operation.name()).toList().equals(List.of("INSERT","UPDATE","DELETE"))
                ||!tx.changes.get(1).after.equals(tx.changes.getLast().before))throw new AssertionError();
            first=tx;
        }
        publish.put("v1-2",Map.of("tableId",id,"changes",List.of(Map.of("op","I","after",before))));
        publish.put("head",Map.of("tableId",id,"epoch","v1","sequence",2));
        try(var src=open.get()){
            src.discover();
            try(var stream=src.stream(first.position,queue::add)){
                var next=queue.poll(5,TimeUnit.SECONDS);
                stream.check();
                if(next==null||next.changes.size()!=1||src.includes(first.position,next.id)
                    ||!src.includes(next.position,first.id)||!src.includes(next.position,next.id))throw new AssertionError();
                second=next.position;
            }
            System.out.println(src.type()+"_BATCH_VERIFIED");
        }
        publish.put("v1-3",Map.of("tableId",id,"changes",List.of(Map.of("op","D","before",before))));
        publish.put("head",Map.of("tableId",id,"epoch","v1","sequence",3));
        try(var src=open.get();var stream=src.stream(second,queue::add)){
            var tx=queue.poll(5,TimeUnit.SECONDS);
            stream.check();
            if(tx==null||tx.changes.size()!=1||tx.changes.getFirst().operation!=Change.Operation.DELETE)
                throw new AssertionError("missing offline delete");
        }
        publish.put("v1-2",Map.of("tableId",id,"changes",List.of(Map.of("op","I","after",after))));
        try(var src=open.get()){
            try(var stream=src.stream(second,queue::add)){throw new AssertionError("rewritten batch accepted");}
            catch(IllegalStateException expected){
                if(!"SOURCE_LOG_GAP".equals(expected.getMessage()))throw expected;
            }
            System.out.println(src.type()+"_OFFLINE_DELETE_AND_OVERLAP_VERIFIED");
        }
    }
    public static void main(String[] args)throws Exception{
        try(var redis=new Jedis(java.net.URI.create(args[0]));
            var src=new RedisKeyValueSource(new RedisKeyValueSource.Settings("demo",args[0],null,null,null))){
            check(src,()->new RedisKeyValueSource(new RedisKeyValueSource.Settings("demo",args[0],null,null,null)).publishedChanges("demo",100),(k,v)->redis.hset("rm_feed_redis_strings",k,Codec.encode(v)),
                Arrays.asList("YQ==","Yg==",null),Arrays.asList("YQ==","Yw==",null));
        }
        var login=new Login(args[1],"postgres","testAge",(d,url,u,p,o)->DriverManager.getConnection(url,u,p));
        var age=new ApacheAgeSnapshotProvider();
        var graph=new SourceSettings(login,"demo",null,List.of("demo"),Map.of("demo",List.of("graph_entities")));
        try(var db=DriverManager.getConnection(args[1],"postgres","testAge");var q=db.createStatement();var src=age.openSource(graph)){
            q.execute("CREATE TABLE IF NOT EXISTS public.rm_graph_feed(graph_name text,record_id text,body jsonb,primary key(graph_name,record_id))");
            check(src,()->age.openChanges(graph),(k,v)->{
                try(var p=db.prepareStatement("INSERT INTO public.rm_graph_feed VALUES('demo',?,?::jsonb) ON CONFLICT(graph_name,record_id) DO UPDATE SET body=excluded.body")){
                    p.setString(1,k);p.setString(2,Codec.encode(v));p.executeUpdate();
                }
            },Arrays.asList("1","v","demo",null,null,"{}"),Arrays.asList("1","v","demo",null,null,"{\"x\":1}"));
        }
        var client=new QdrantHttp(args[2],null);
        String name="demo"+System.nanoTime();
        for(String n:List.of(name,"rm_feed_"+name))client.json("PUT","/collections/"+n,Map.of("vectors",Map.of("size",2,"distance","Dot")));
        var qdrant=new QdrantSnapshotProvider();
        var points=new SourceSettings(new Login(args[2],null,null,null),"demo",null,List.of("collections"),Map.of("collections",List.of(name)));
        try(var src=qdrant.openSource(points)){
            check(src,()->qdrant.openChanges(points),(k,v)->client.json("PUT","/collections/rm_feed_"+name+"/points?wait=true",
                    Map.of("points",List.of(Map.of("id",UUID.nameUUIDFromBytes(k.getBytes(StandardCharsets.UTF_8)).toString(),"vector",List.of(1,0),"payload",v)))),
                    List.of("1","[1,0]","{}"),List.of("1","[0,1]","{}"));
        }
    }
}

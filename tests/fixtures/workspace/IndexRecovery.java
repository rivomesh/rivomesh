package io.github.rivomesh.cdc;

import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.api.SourcePosition;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/** Crash before acknowledging a delete, then rewrite the retained batch and replace its epoch. */
public final class IndexRecovery {
    interface Publish {void put(String key,Object body)throws Exception;}
    public static void main(String[] args)throws Exception{
        String product=args[0],url=args[1],table="historyprobe";
        boolean points=product.equals("QDRANT");
        String namespace=points?"collections":"indices";
        NativeSnapshotProvider provider=switch(product){
            case "ELASTICSEARCH" -> new ElasticsearchSnapshotProvider();
            case "OPENSEARCH" -> new OpenSearchSnapshotProvider();
            case "QDRANT" -> new QdrantSnapshotProvider();
            default -> throw new AssertionError();
        };
        Publish publish;
        if(points){
            var server=new QdrantHttp(url,null);
            for(String name:List.of(table,"rm_feed_"+table))
                server.json("PUT","/collections/"+name,Map.of("vectors",Map.of("size",2,"distance","Dot"),
                        "metadata",Map.of("rivomesh_identity",UUID.randomUUID().toString())));
            publish=(key,body)->server.json("PUT","/collections/rm_feed_"+table+"/points?wait=true",Map.of("points",
                    List.of(Map.of("id",UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString(),
                            "vector",List.of(1,0),"payload",body))));
        }else{
            var server=new OpenSearchHttp(url,null,null,product.equals("ELASTICSEARCH"));
            for(String name:List.of(table,"rm_feed_"+table))
                server.json("PUT","/"+name,Map.of("settings",Map.of("number_of_replicas",0)));
            publish=(key,body)->server.json("PUT","/rm_feed_"+table+"/_doc/"+key,body);
        }
        var settings=new SourceSettings(new Login(url,null,null,null),"fixture",null,List.of(namespace),Map.of(namespace,List.of(table)));
        String id;
        try(var base=provider.openSource(settings)){id=base.discover().getFirst().id;}
        Object image=points?List.of("1","[1,0]","{}"):Map.of("id","one","document",Map.of("tag","base"));
        publish.put("a-1",Map.of("tableId",id,"changes",List.of(Map.of("op","I","after",image))));
        publish.put("a-2",Map.of("tableId",id,"changes",List.of(Map.of("op","D","before",image))));
        publish.put("head",Map.of("tableId",id,"epoch","a","sequence",2));
        SourcePosition saved;
        var queue=new LinkedBlockingQueue<SourceTransaction>();
        try(var source=provider.openChanges(settings);var stream=source.stream(source.position(),tx->{
            queue.add(tx);
            if(tx.changes.getFirst().operation==Change.Operation.DELETE)throw new java.io.IOException("unacknowledged");
        })){
            saved=queue.poll(8,TimeUnit.SECONDS).position;
            for(int i=0;;i++){
                try{stream.check();}catch(java.io.IOException e){if(!"unacknowledged".equals(e.getMessage()))throw e;break;}
                if(i>160)throw new AssertionError("missing delete");
                Thread.sleep(50);
            }
        }
        var lost=queue.remove();
        try(var source=provider.openChanges(settings);var stream=source.stream(saved,queue::add)){
            var replay=queue.poll(8,TimeUnit.SECONDS);
            stream.check();
            if(replay==null||!lost.position.equals(replay.position)||!lost.id.equals(replay.id)
                    ||replay.changes.getFirst().operation!=Change.Operation.DELETE)throw new AssertionError();
        }
        for(boolean epoch:List.of(false,true)){
            if(epoch)publish.put("head",Map.of("tableId",id,"epoch","b","sequence",2));
            else publish.put("a-2",Map.of("tableId",id,"changes",List.of(Map.of("op","I","after",image))));
            try(var source=provider.openChanges(settings);var stream=source.stream(lost.position,queue::add)){
                throw new AssertionError("invalid resume accepted");
            }catch(IllegalStateException expected){if(!"SOURCE_LOG_GAP".equals(expected.getMessage()))throw expected;}
        }
        System.out.println("PASS "+product+" delete replay, rewritten history and changed epoch rejection");
    }
}

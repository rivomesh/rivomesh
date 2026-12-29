package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.util.*;

public class IndexPair {
    interface Publish {void put(String id,Object data)throws Exception;}
    interface Read {int get()throws Exception;}

    public static void main(String[] args) throws Exception {
        var c=new PipelineConfig();
        c.pipelineId="nativepair";
        c.nodeId="fixture";
        c.source.clusterId=c.pipelineId;
        c.source.type=args[0];
        c.source.topology="SINGLE";
        c.source.jdbc=new Config.JdbcSource();
        c.source.jdbc.url=args[1];
        boolean vector=args[0].equals("QDRANT");
        String scope=vector?"collections":"indices";
        c.databases=List.of(scope);
        c.sourceTables.put(scope,List.of("items"));
        c.journal.path=args[2];
        c.journal.namespace="nativepair_log";
        var target=new PipelineConfig.Target();
        target.id="dest";
        target.url=args[1];
        target.setProductId(args[0]);
        target.mappings.put(scope,"copy");
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        if(vector) Model.JSON.updateValue(target,Map.of("qdrant",Map.of("dimensions",3)));
        c.targets.add(target);
        c.validate();
        Publish publish;
        Read read;
        Object first,last;
        String table;
        if(vector){
            var http=new QdrantHttp(args[1],null);
            table=TableSchema.identity(c.pipelineId,scope,"items");
            http.json("PUT","/collections/rm_feed_items",Map.of("vectors",Map.of("size",1,"distance","Dot")));
            publish=(id,body)->http.json("PUT","/collections/rm_feed_items/points?wait=true",Map.of("points",List.of(Map.of(
                "id",UUID.nameUUIDFromBytes(id.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString(),"vector",List.of(1),"payload",body))));
            first=List.of("99","{\"v\":[1,2,3]}","{\"n\":1}");
            last=List.of("99","{\"v\":[2,2,3]}","{\"n\":2}");
            read=()->{
                var points=http.json("POST","/collections/copy__items/points",Map.of("ids",List.of(99),"with_payload",true));
                return points.isEmpty()?0:points.get(0).path("payload").path("n").asInt();
            };
        }else{
            var http=new OpenSearchHttp(args[1],null,null,args[0].equals("ELASTICSEARCH"));
            table=TableSchema.identity(c.pipelineId,http.json("GET","/items",null).at("/items/settings/index/uuid").asText(),"items");
            http.json("PUT","/rm_feed_items",Map.of("settings",Map.of("number_of_replicas",0)));
            publish=(id,body)->http.json("PUT","/rm_feed_items/_doc/"+id,body);
            first=Map.of("id","other","routing","r1","document",Map.of("tag","1"));
            last=Map.of("id","other","routing","r1","document",Map.of("tag","2"));
            read=()->http.request("GET","/copy__items/_doc/other?routing=r1",null,200,404).body().at("/_source/tag").asInt(0);
        }
        for(int seq=1;seq<=3;seq++){
            Object event=switch(seq){
                case 1->Map.of("op","I","after",first);
                case 2->Map.of("op","U","before",first,"after",last);
                default->Map.of("op","D","before",last);
            };
            publish.put("test-"+seq,Map.of("tableId",table,"changes",List.of(event)));
            publish.put("head",Map.of("tableId",table,"epoch","test","sequence",seq));
            if(seq==1){PipelineEngine.check(c);PairCuts.exercise(c);}
            try(var pool=java.util.concurrent.Executors.newSingleThreadExecutor();var engine=new PipelineEngine(c)){
                var worker=pool.submit(()->{engine.run();return null;});
                boolean matched=false;
                try {
                    for(int i=0;i<160;i++){
                        if(worker.isDone()){worker.get();throw new AssertionError();}
                        Thread.sleep(100);
                        try{matched=read.get()==seq%3;}catch(io.github.rivomesh.SyncFailure pending){if(seq!=1)throw pending;}
                        if(matched)break;
                    }
                }finally{engine.requestStop();}
                worker.get(20,java.util.concurrent.TimeUnit.SECONDS);
                if(!matched) throw new AssertionError("incremental "+seq);
            }
        }
        System.out.println(args[0]+" "+c.fingerprint());
    }
}

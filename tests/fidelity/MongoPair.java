package io.github.rivomesh;

import java.util.*;
import java.util.concurrent.*;
import org.bson.*;
import org.bson.types.*;
import com.mongodb.client.*;
import com.mongodb.client.model.*;

public class MongoPair {
    public static void main(String[] args) throws Exception {
        String suffix="?directConnection=true&replicaSet=rs";
        var c=new PipelineConfig();
        c.pipelineId="bsonpair";c.nodeId="test";
        c.source.clusterId=c.pipelineId;c.source.type="MONGODB";c.source.topology="SINGLE";
        c.source.jdbc=new Config.JdbcSource();c.source.jdbc.url=args[0]+"origin"+suffix;
        c.databases=List.of("origin");c.sourceTables.put("origin",List.of("items"));
        c.journal.path=args[1];c.journal.namespace="bson_log";
        var target=new PipelineConfig.Target();
        target.id="dest";target.url=args[0]+"replica"+suffix;
        target.username="writer";target.password=System.getenv("FD_PASS");
        target.setProductId("MONGODB");target.mappings.put("origin","replica");
        target.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        c.targets.add(target);
        c.validate();
        try(var client=MongoClients.create(c.source.jdbc.url)){
            var db=client.getDatabase("origin");
            db.runCommand(BsonDocument.parse("{create:'items',changeStreamPreAndPostImages:{enabled:true}}"));
            var source=db.getCollection("items",BsonDocument.class);
            var sink=client.getDatabase("replica").getCollection("items",BsonDocument.class);
            source.createIndex(Indexes.ascending("n"),new IndexOptions().unique(true));
            var id=new BsonObjectId(new ObjectId());
            var doc=new BsonDocument("_id",id).append("n",new BsonInt32(3))
                .append("long",new BsonInt64(3)).append("amount",new BsonDecimal128(Decimal128.parse("12.0400")))
                .append("bytes",new BsonBinary((byte)128,new byte[]{3,0}))
                .append("date",new BsonDateTime(123)).append("time",new BsonTimestamp(1700000000,23))
                .append("nested",new BsonArray(List.of(new BsonDocument("$numberLong",new BsonString("55")),BsonNull.VALUE)));
            source.insertOne(doc);
            PairCuts.exercise(c);
            for(int round=0;round<2;round++)try(var engine=new PipelineEngine(c);var pool=Executors.newSingleThreadExecutor()){
                var worker=pool.submit(()->{engine.run();return null;});
                try {
                    for(int phase=0;phase<2;phase++){
                        if(phase==1)try(var session=client.startSession()){
                            session.startTransaction();
                            source.deleteOne(session,Filters.eq("_id",id));
                            session.abortTransaction();
                            session.startTransaction();
                            source.insertOne(session,new BsonDocument("n",new BsonInt32(4)));
                            if(round==0) doc.append("optional",BsonNull.VALUE);
                            else doc.append("resumed",new BsonInt64(9007199254740993L));
                            source.replaceOne(session,Filters.eq("_id",id),doc);
                            source.deleteOne(session,Filters.eq("n",4));
                            session.commitTransaction();
                        }
                        for(int i=0;;i++){
                            if(worker.isDone()){worker.get();throw new AssertionError();}
                            var result=sink.find().first();
                            if(result!=null&&doc.equals(result)&&doc.toJson().equals(result.toJson())&&sink.countDocuments()==1)break;
                            if(i>160)throw new AssertionError("missing or changed BSON");
                            Thread.sleep(150);
                        }
                        if(sink.listIndexes().into(new ArrayList<>()).stream().noneMatch(index->Boolean.TRUE.equals(index.getBoolean("unique"))))
                            throw new AssertionError("index");
                    }
                } finally {engine.requestStop();worker.get(30,TimeUnit.SECONDS);}
            }
            System.out.println("PASS MongoDB "+c.fingerprint());
        }
    }
}

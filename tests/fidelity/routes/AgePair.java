package io.github.rivomesh;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

import io.github.rivomesh.cdc.*;

public class AgePair {
    static void await(Statement q,String graph,Future<?> worker,int vertices,String edges)throws Exception{
        for(int i=0;i<130;i++){
            if(worker.isDone()){worker.get();throw new AssertionError();}
            try(var r=q.executeQuery("SELECT (SELECT count(*) FROM "+graph+".\"Person\"),string_agg((a.properties::text::json->>'name')||(b.properties::text::json->>'name')||(e.properties::text::json->>'k'),',' ORDER BY e.properties::text::json->>'k') FROM "+graph+".\"Knows\" e JOIN "+graph+".\"Person\" a ON a.id=e.start_id JOIN "+graph+".\"Person\" b ON b.id=e.end_id")){
                if(r.next()&&r.getInt(1)==vertices&&edges.equals(r.getString(2)))return;
            }catch(SQLException ex){if(!Set.of("42P01","3F000").contains(ex.getSQLState()))throw ex;}
            Thread.sleep(180);
        }
        throw new AssertionError("graph "+graph);
    }
    static void projectionGuard(){
        var sink=new io.github.rivomesh.age.ApacheAgeSnapshotProvider();
        var table=new TableSchema();
        table.name="graph_entities";
        table.primaryKey=List.of("entity_id");
        table.columns=new ArrayList<>();
        for(String name:List.of("entity_id","kind","label","start_id","end_id","properties")){
            var column=new TableSchema.Column();
            column.name=name;
            column.type=name.equals("properties")?TableSchema.Type.JSON:TableSchema.Type.STRING;
            table.columns.add(column);
        }
        sink.validateTable(null,table);
        table.columns.removeIf(c->c.name.equals("start_id")||c.name.equals("end_id"));
        try{
            sink.validateTable(null,table);
            throw new AssertionError("vertex-only projection accepted");
        }catch(IllegalStateException expected){
            if(!"AGE_TARGET_ENTITY_TABLE_REQUIRED".equals(expected.getMessage()))throw expected;
        }
        System.out.println("PASS AGE vertex-only projection rejected by shared target");
    }
    public static void main(String[] a)throws Exception{
        projectionGuard();
        String pw=System.getenv("POSTGRES_PASSWORD");
        try(var db=new org.postgresql.Driver().connect(a[0],properties(pw));var q=db.createStatement()){
            q.execute("CREATE EXTENSION IF NOT EXISTS age; LOAD 'age'; SET search_path=ag_catalog,public");
            q.execute("SELECT create_graph('demo')");
            String begin="SELECT * FROM cypher('demo',$$ ",end=" $$) AS (v agtype)";
            q.execute(begin+"CREATE (a:Person {name:'A'}),(b:Person {name:'B'}),(a)-[:Knows {k:1}]->(b),(a)-[:Knows {k:2}]->(b),(a)-[:Knows {k:3}]->(a)"+end);
            var tables=List.of("ONLY demo._ag_label_vertex","ONLY demo._ag_label_edge","ONLY demo.\"Person\"","ONLY demo.\"Knows\"");
            for(var table:tables)q.execute("ALTER TABLE "+table+" REPLICA IDENTITY FULL");
            q.execute("CREATE PUBLICATION age_labels FOR TABLE "+String.join(",",tables));
            q.execute("SELECT pg_create_logical_replication_slot('age_reader','pgoutput')");
            System.setProperty("rivomesh.age.age_test.slot","age_reader");
            System.setProperty("rivomesh.age.age_test.publication","age_labels");
            var c=new PipelineConfig();
            c.pipelineId="age_test";c.nodeId="node";c.source.type="APACHE_AGE";c.source.clusterId=c.pipelineId;
            c.source.topology="SINGLE";c.source.captureRouteId="AGE_PGOUTPUT_V1";c.source.jdbc=new Config.JdbcSource();
            c.source.jdbc.url=a[0];c.source.username="postgres";c.source.password=pw;c.databases=List.of("demo");
            c.journal.path=a[1];c.journal.namespace="age_log";
            var t=new PipelineConfig.Target();t.id="dst";t.setProductId(c.source.type);t.url=a[0];t.username="postgres";t.password=pw;
            t.mappings.put("demo","copy");t.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;c.targets.add(t);
            c.pipelineId=c.source.clusterId="age_feed";
            c.source.captureRouteId="APPEND_FEED";
            c.journal.namespace="feed_log";c.journal.path=a[1]+"/feed";
            t.mappings.put("demo","second");
            q.execute("CREATE TABLE public.rm_graph_feed(graph_name text,record_id text,body jsonb,PRIMARY KEY(graph_name,record_id))");
            String tableId=TableSchema.identity(c.pipelineId,"demo","graph_entities");
            publish(db,tableId,0,null);
            c.validate();PairCuts.exercise(c);
            try(var engine=new PipelineEngine(c);var pool=Executors.newSingleThreadExecutor()){
                var worker=pool.submit(()->{engine.run();return null;});
                try {
                    await(q,"second",worker,2,"AB1,AB2,AA3");
                    var v=Arrays.asList("999","v","Person",null,null,Codec.encode(Map.of("name","Temp")));
                    var w=Arrays.asList("999","v","Person",null,null,Codec.encode(Map.of("name","New")));
                    publish(db,tableId,1,Map.of("op","I","after",v));
                    await(q,"second",worker,3,"AB1,AB2,AA3");
                    publish(db,tableId,2,Map.of("op","U","before",v,"after",w));
                    for(int i=0;;i++){
                        try(var r=q.executeQuery("SELECT count(*) FROM second.\"Person\" WHERE properties::text::json->>'name'='New'")){
                            if(r.next()&&r.getInt(1)==1)break;
                        }
                        if(i>100)throw new AssertionError("feed update");
                        Thread.sleep(180);
                    }
                    publish(db,tableId,3,Map.of("op","D","before",w));
                    await(q,"second",worker,2,"AB1,AB2,AA3");
                }finally{engine.requestStop();worker.get(20,TimeUnit.SECONDS);}
            }
            System.out.println("PASS AGE feed "+c.fingerprint());
            c.pipelineId=c.source.clusterId="age_test";
            c.source.captureRouteId="AGE_PGOUTPUT_V1";
            c.journal.namespace="age_log";c.journal.path=a[1]+"/pg";
            t.mappings.put("demo","copy");
            c.validate();PairCuts.exercise(c,"rivomesh.age.age_test.slot","rivomesh.age.age_test.publication");
            for(int n=0;n<2;n++)try(var engine=new PipelineEngine(c);var pool=Executors.newSingleThreadExecutor()){
                var worker=pool.submit(()->{engine.run();return null;});
                try{
                    if(n==0){
                        await(q,"copy",worker,2,"AB1,AB2,AA3");
                        q.execute(begin+"MATCH (v:Person {name:'B'}) SET v.name='C'"+end);
                        await(q,"copy",worker,2,"AC1,AC2,AA3");
                    }else{
                        q.execute(begin+"MATCH (v:Person {name:'C'}) DETACH DELETE v"+end);
                        await(q,"copy",worker,1,"AA3");
                    }
                }finally{engine.requestStop();worker.get(20,TimeUnit.SECONDS);}
            }
            System.out.println("PASS AGE "+c.fingerprint());
        }
    }
    static void publish(Connection db,String table,int n,Object change)throws Exception{
        try(var stmt=db.prepareStatement("INSERT INTO public.rm_graph_feed VALUES ('demo',?,?::jsonb) ON CONFLICT(graph_name,record_id) DO UPDATE SET body=excluded.body")){
            if(n>0){
                stmt.setString(1,"test-"+n);
                stmt.setString(2,Codec.encode(Map.of("tableId",table,"changes",List.of(change))));
                stmt.executeUpdate();
            }
            stmt.setString(1,"head");
            stmt.setString(2,Codec.encode(Map.of("tableId",table,"epoch","test","sequence",n)));
            stmt.executeUpdate();
        }
    }
    static Properties properties(String password){var p=new Properties();p.setProperty("user","postgres");p.setProperty("password",password);return p;}
}

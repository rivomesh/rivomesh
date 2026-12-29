package io.github.rivomesh.age;
import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
public class AgeSourceProbe {
    public static void main(String[] args)throws Exception{
        String url=args[0], pass=System.getenv("POSTGRES_PASSWORD");
        var login=new Login(url,"postgres",pass,(d,u,n,p,o)->DriverManager.getConnection(u,n,p));
        var config=new SourceSettings(login,"isolated",null,List.of("demo"),Map.of("demo",List.of("graph_entities")));
        System.setProperty("rivomesh.age.isolated.slot","age_reader");
        System.setProperty("rivomesh.age.isolated.publication","age_labels");
        try(var db=DriverManager.getConnection(url,"postgres",pass);var q=db.createStatement()){
            q.execute("LOAD 'age'; SET search_path=ag_catalog,public");
            q.execute("DROP PUBLICATION fixture");
            var tables=ApacheAgeJdbc.labels(db,"demo").stream().map(l->"ONLY "+ApacheAgeJdbc.qualified("demo",l.name())).toList();
            for(var table:tables)q.execute("ALTER TABLE "+table+" REPLICA IDENTITY FULL");
            q.execute("CREATE PUBLICATION age_labels FOR TABLE "+String.join(",",tables));
            q.execute("SELECT pg_create_logical_replication_slot('age_reader','pgoutput')");
            try(var src=(JournalBoundSource)new ApacheAgeSnapshotProvider().openCapture("AGE_PGOUTPUT_V1",
                    new io.github.rivomesh.api.CaptureProvider.Context(config,"fixture",12))){
                src.bindGeneration("fixture");
                var table=src.discover().getFirst();
                var scan=src.snapshot(table);
                var initial=scan.baseline();
                var foreign=new HashMap<>(initial.getPayload());
                foreign.put("binding","0".repeat(64));
                try {
                    src.validateFailover(new io.github.rivomesh.api.SourcePosition(1,src.type(),"isolated",foreign),List.of());
                    throw new AssertionError("foreign binding accepted");
                } catch(IllegalStateException expected) {
                    if(!"AGE_SLOT_PUBLICATION_OR_HISTORY_INVALID".equals(expected.getMessage()))throw expected;
                }
                db.setAutoCommit(false);
                q.execute("SELECT * FROM cypher('demo',$$ CREATE (:Person {name:'discarded'}) $$) AS (v agtype)");
                db.rollback();
                db.setAutoCommit(true);
                q.execute("SELECT * FROM cypher('demo',$$ CREATE (:Person {name:'after'}) $$) AS (v agtype)");
                try(scan){if(scan.next(10).size()!=2)throw new AssertionError("baseline");}
                var queue=new LinkedBlockingQueue<SourceTransaction>();
                try(var stream=src.stream(initial,tx->{queue.add(tx);throw new SQLException("simulated");})){
                    for(int i=0;i<80;i++){
                        Thread.sleep(100);
                        try{stream.check();}catch(SQLException e){if(!"simulated".equals(e.getMessage()))throw e;break;}
                    }
                }
                var lost=queue.remove();
                var inserted=lost.changes.getFirst();
                if(inserted.operation!=Change.Operation.INSERT || !inserted.after.getLast().value.contains("after"))
                    throw new AssertionError("rolled back insert leaked or committed insert lost");
                System.out.println("PASS AGE rejected foreign binding and excluded rollback");
                q.execute("SELECT * FROM cypher('demo',$$ MATCH (v:Person {name:'after'}) SET v.name='中文' $$) AS (v agtype)");
                q.execute("SELECT * FROM cypher('demo',$$ MATCH (v:Person {name:'中文'}) DELETE v $$) AS (v agtype)");
                try(var stream=src.stream(initial,queue::add)){
                    for(int i=0;i<80 && queue.size()<3;i++){Thread.sleep(100);stream.check();}
                    if(!queue.remove().id.equals(lost.id)||!queue.remove().changes.getFirst().after.getLast().value.contains("中文"))
                        throw new AssertionError("replay");
                    var last=queue.remove();
                    if(last.changes.getFirst().operation!=Change.Operation.DELETE)throw new AssertionError();
                    Thread.sleep(450);
                    stream.check();
                    src.checkTopology(initial,List.of(initial));
                    src.validateFailover(last.position,List.of(initial));
                    try(var other=src.stream(last.position,tx->{})){
                        throw new AssertionError("concurrent slot consumer");
                    }catch(IllegalStateException expected){
                        if(!"AGE_SLOT_PUBLICATION_OR_HISTORY_INVALID".equals(expected.getMessage()))throw expected;
                    }
                    try{src.validateFailover(initial,List.of());throw new AssertionError("gap");}
                    catch(IllegalStateException expected){
                        if(!"AGE_SLOT_PUBLICATION_OR_HISTORY_INVALID".equals(expected.getMessage()))throw expected;
                    }
                }
                q.execute("ALTER PUBLICATION age_labels DROP TABLE ONLY demo.\"Knows\"");
                try{src.position();throw new AssertionError("missing label");}
                catch(IllegalStateException expected){
                    if(!"AGE_SLOT_PUBLICATION_OR_HISTORY_INVALID".equals(expected.getMessage()))throw expected;
                }
                q.execute("ALTER PUBLICATION age_labels ADD TABLE ONLY demo.\"Knows\"");
            }
        }
        System.out.println("PASS AGE slot journal failure, replay, update, delete and gap");
    }
}

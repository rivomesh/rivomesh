import io.github.rivomesh.cdc.*;
import io.github.rivomesh.api.SourcePosition;
import java.sql.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.h2.tools.Server;

/** Independent local stores behind one stable TCP endpoint. Copy publication records explicitly to simulate lag and retention. */
class OutboxTakeover {
    static final String secret=UUID.randomUUID().toString();
    static class Node implements AutoCloseable {
        final Server server;
        final String url;
        final OutboxProbe.Open factory;
        Node(Path directory,int port)throws Exception{
            server=Server.createTcpServer("-tcpPort",Integer.toString(port),"-baseDir",directory.toString(),"-ifNotExists").start();
            url="jdbc:h2:tcp://127.0.0.1:"+server.getPort()+"/grid";
            try {factory=OutboxProbe.upper("H2_DATABASE",url,"sa",secret);}
            catch(Exception e){server.stop();throw e;}
        }
        SourceAdapter open()throws Exception{
            var source=factory.open();
            ((JournalBoundSource)source).bindGeneration("g");
            return source;
        }
        void write(String... statements)throws Exception{
            try(var db=DriverManager.getConnection(url,"sa",secret);var s=db.createStatement()){
                db.setAutoCommit(false);
                for(String statement:statements)s.executeUpdate(statement);
                db.commit();
            }
        }
        public void close(){server.stop();}
    }
    static void check(boolean value){if(!value)throw new AssertionError();}
    static void gap(SourceAdapter adapter,SourcePosition cursor)throws Exception{
        try {adapter.validateFailover(cursor,List.of(cursor));throw new AssertionError("gap accepted");}
        catch(IllegalStateException e){if(!"SOURCE_LOG_GAP".equals(e.getMessage()))throw e;}
    }
    static SourceTransaction next(SourceAdapter adapter,SourcePosition cursor)throws Exception{
        adapter.validateFailover(cursor,List.of(cursor));
        var queue=new LinkedBlockingQueue<SourceTransaction>();
        try(var stream=adapter.stream(cursor,queue::add)){
            var tx=queue.poll(8,TimeUnit.SECONDS);
            stream.check();
            check(tx!=null && adapter.includes(tx.position,tx.id));
            return tx;
        }
    }
    static void apply(Map<String,String> sink,SourceTransaction tx){
        for(var row:tx.changes){
            if(row.before!=null)check(sink.remove(row.before.get(0).value,row.before.get(1).value));
            if(row.after!=null)check(sink.putIfAbsent(row.after.get(0).value,row.after.get(1).value)==null);
        }
    }
    public static void main(String[] args)throws Exception{
        var home=Path.of(args[0]);
        var sink=new TreeMap<String,String>();
        String log="INSERT INTO \"rm_cdc_ORDERS\" VALUES ";
        String[] insert={"INSERT INTO orders VALUES(2,20)",log+"('run',1,1,'I',1,2,20)","UPDATE rm_cdc_head SET last_seq=1"};
        String[] update={"UPDATE orders SET n=11 WHERE id=1",log+"('run',2,1,'U0',1,1,10)",log+"('run',2,1,'U1',1,1,11)","UPDATE rm_cdc_head SET last_seq=2"};
        int port;
        SourceTransaction committed,unacked;
        try(var primary=new Node(home.resolve("a"),0);var src=primary.open()){
            port=primary.server.getPort();
            var baseline=src.position();
            try(var snapshot=src.snapshot(src.discover().getFirst())){
                check(snapshot.baseline().equals(baseline));
                for(var row:snapshot.next(10))sink.put(row.get(0).value,row.get(1).value);
            }
            check(sink.equals(Map.of("1","10")));
            primary.write(insert);
            committed=next(src,baseline);
            apply(sink,committed);
            primary.write(update);
            unacked=next(src,committed.position);
        }
        try(var foreign=new Node(home.resolve("foreign"),port);var wrong=foreign.open()){
            foreign.write(insert);
            gap(wrong,committed.position);
        }
        Files.move(home.resolve("a"),home.resolve("demoted"));
        try(var standby=new Node(home.resolve("a"),port);var candidate=standby.open()){
            gap(candidate,committed.position);
            standby.write(insert);
            standby.write(update);
            var replay=next(candidate,committed.position);
            check(replay.id.equals(unacked.id) && replay.position.equals(unacked.position)
                && Codec.encode(replay.changes).equals(Codec.encode(unacked.changes)));
            apply(sink,replay);
            check(sink.equals(Map.of("1","11","2","20")));
            standby.write("UPDATE rm_cdc_head SET last_seq=3","DELETE FROM orders WHERE id=2");
            gap(candidate,replay.position);
            standby.write(log+"('run',3,1,'D',1,2,20)");
            var deleted=next(candidate,replay.position);
            apply(sink,deleted);
            check(sink.equals(Map.of("1","11")));
            standby.write("UPDATE rm_cdc_head SET epoch='replacement'");
            gap(candidate,deleted.position);
        }
        System.out.println("PASS simulated outbox takeover snapshot insert update delete replay lag purge epoch");
    }
}

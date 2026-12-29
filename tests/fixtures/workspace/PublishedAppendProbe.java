import io.github.rivomesh.api.*;
import io.github.rivomesh.cdc.*;
import java.util.*;
import java.util.concurrent.*;

/** Only used with the ClickHouse container owned by analytical_reader.py. */
class PublishedAppendProbe {
    static void check(boolean condition){if(!condition)throw new AssertionError();}
    public static void main(String[] args)throws Exception{
        String url="http://127.0.0.1:"+Integer.parseInt(args[0]);
        String pass=System.getenv("CH_TEST_PASSWORD");
        var login=new NativeSnapshotProvider.Login(url,"default",pass,null);
        var config=new NativeSnapshotProvider.SourceSettings(login,"fixture",null,List.of("default"),Map.of("default",List.of("orders")));
        var feed=PublishedAppendFeed.find("CLICKHOUSE");
        var source=new io.github.rivomesh.ClickHouseSourceProvider();
        try(var client=ClickHouseCatalog.connect(new AnalyticalTargetProvider.Login(url,"default",pass))){
            client.execute("CREATE TABLE default.rm_feed_head(table_name String,epoch String,last_seq Int64) ENGINE=Memory");
            for (String shard : List.of("a","b"))
                client.execute("CREATE TABLE default.part_"+shard+"(epoch String,seq Int64,row_no Int32,row_count Int32,image_json String) ENGINE=MergeTree ORDER BY (epoch,seq,row_no)");
            client.execute("CREATE VIEW default.rm_feed_orders AS SELECT * FROM default.part_a UNION ALL SELECT * FROM default.part_b");
            client.execute("INSERT INTO default.rm_feed_head VALUES ('orders','e1',1)");
            client.execute("INSERT INTO default.part_a VALUES ('e1',1,1,2,'[\"3\",\"three\"]'),('e1',1,2,2,'[\"4\",\"four\"]')");
            SourcePosition second;
            var queue=new LinkedBlockingQueue<SourceTransaction>();
            SourcePosition checkpoint;
            try(var adapter=feed.attach(source.open(config,"journal"),url,"default",pass,"fixture",16);
                var snapshot=adapter.snapshot(adapter.discover().getFirst())){
                check(snapshot.next(4).size()==2);
                check(snapshot.next(4).isEmpty());
                try(var stream=adapter.stream(snapshot.baseline(),queue::add)){
                    var tx=queue.poll(5,TimeUnit.SECONDS);
                    stream.check();
                    check(tx!=null&&tx.changes.size()==2&&tx.changes.get(1).after.get(1).value.equals("four"));
                    checkpoint=tx.position;
                    check(adapter.includes(checkpoint,tx.id)&&adapter.covers(checkpoint,snapshot.baseline()));
                }
            }
            try(var restart=feed.attach(source.open(config,"journal"),url,"default",pass,"fixture",16)){
                restart.validateFailover(checkpoint,List.of());
                client.execute("TRUNCATE TABLE default.rm_feed_head");
                client.execute("INSERT INTO default.rm_feed_head VALUES ('orders','e1',2)");
                try{
                    restart.validateFailover(checkpoint,List.of());
                    throw new AssertionError("missing batch accepted");
                }catch(IllegalStateException error){check("SOURCE_LOG_GAP".equals(error.getMessage()));}
                client.execute("INSERT INTO default.part_a VALUES ('e1',2,1,1,'[\"5\",\"five\"]')");
                try(var stream=restart.stream(checkpoint,queue::add)){
                    var tx=queue.poll(5,TimeUnit.SECONDS);
                    stream.check();
                    second=tx.position;
                    check(tx!=null&&tx.changes.size()==1&&tx.changes.getFirst().after.getFirst().value.equals("5"));
                }
            }
            client.execute("INSERT INTO default.part_a VALUES ('e1',3,1,2,'{\"op\":\"U\",\"before\":[\"3\",\"three\"],\"after\":[\"3\",\"new\"]}')");
            client.execute("TRUNCATE TABLE default.rm_feed_head");
            client.execute("INSERT INTO default.rm_feed_head VALUES ('orders','e1',3)");
            try(var incomplete=feed.attach(source.open(config,"journal"),url,"default",pass,"fixture",16)){
                try {
                    incomplete.validateFailover(second,List.of());
                    throw new AssertionError("partial shard accepted");
                } catch(IllegalStateException error){check("SOURCE_LOG_GAP".equals(error.getMessage()));}
            }
            client.execute("INSERT INTO default.part_b VALUES ('e1',3,2,2,'{\"op\":\"D\",\"before\":[\"4\",\"four\"]}')");
            client.execute("CREATE TABLE default.mirror(id Int64,label String) ENGINE=MergeTree ORDER BY id");
            client.execute("INSERT INTO default.mirror SELECT * FROM default.orders");
            client.execute("INSERT INTO default.mirror VALUES (3,'three'),(4,'four'),(5,'five')");
            try(var restart=feed.attach(source.open(config,"journal"),url,"default",pass,"fixture",16);
                var stream=restart.stream(checkpoint,queue::add)){
                var replay=queue.poll(5,TimeUnit.SECONDS);
                var batch=queue.poll(5,TimeUnit.SECONDS);
                stream.check();
                check(replay!=null&&batch!=null&&batch.changes.size()==2);
                var u=batch.changes.getFirst();
                var d=batch.changes.getLast();
                check(u.operation==Change.Operation.UPDATE&&u.before.get(1).value.equals("three")&&u.after.get(1).value.equals("new"));
                check(d.operation==Change.Operation.DELETE&&d.before.get(1).value.equals("four")&&d.after==null);
                check(replay.position.equals(second));
                check(restart.includes(batch.position,batch.id));
                check(u.before.getFirst().value.equals("3")&&u.after.getFirst().value.equals("3")&&d.before.getFirst().value.equals("4"));
                client.execute("ALTER TABLE default.mirror UPDATE label='"+u.after.get(1).value+"' WHERE id="+Long.parseLong(u.before.getFirst().value)+" AND label='"+u.before.get(1).value+"' SETTINGS mutations_sync=1");
                client.execute("ALTER TABLE default.mirror DELETE WHERE id="+Long.parseLong(d.before.getFirst().value)+" AND label='"+d.before.get(1).value+"' SETTINGS mutations_sync=1");
                client.execute("SELECT throwIf(count()!=4 OR countIf(id=3 AND label='new')!=1 OR countIf(id=4)!=0) FROM default.mirror FORMAT Null");
                System.out.println("PASS ClickHouse two-part feed gap, replay and mirror readback");
            }
            System.out.println("PASS published update and delete after resume");
            System.out.println("PASS ClickHouse immutable baseline, two-row publication, resume, gap rejection");
        }
    }
}

package io.github.rivomesh;

import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

public class TiCdcProbe {
    public static void main(String[] args)throws Exception{
        String broker=System.getProperty("rivomesh.ticdc.sample.brokers");
        if(!broker.matches("127[.]0[.]0[.]1:[0-9]+")||!args[0].matches("jdbc:mysql://127[.]0[.]0[.]1:[0-9]+/(fixture)?[?]useSSL=false"))
            throw new AssertionError("Local isolated fixture only");
        var login=new Login(args[0],"root","",(d,url,u,p,opts)->DriverManager.getConnection(url,u,p));
        try(var db=MysqlCatalogSnapshot.open(login);var q=db.createStatement()){
            if(args.length>1 && args[1].equals("init")){
                q.execute("CREATE DATABASE fixture");
                q.execute("CREATE TABLE fixture.orders(id bigint primary key,note varchar(80))");
                q.execute("INSERT INTO fixture.orders VALUES(1,'base')");
                return;
            }
            // Changefeed creation is asynchronous. Require a record on every partition before the baseline.
            try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",broker,"default.api.timeout.ms",5000,"request.timeout.ms",4000))){
                var request=new HashMap<org.apache.kafka.common.TopicPartition,org.apache.kafka.clients.admin.OffsetSpec>();
                for(int i=0;i<2;i++)request.put(new org.apache.kafka.common.TopicPartition("events",i),org.apache.kafka.clients.admin.OffsetSpec.latest());
                long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(60);
                while(true){
                    if(System.nanoTime()>until)throw new AssertionError("TiCDC did not publish initial watermarks");
                    if(admin.listTopics().names().get().contains("events")
                        && admin.listOffsets(request).all().get().values().stream().allMatch(r->r.offset()>0))break;
                    Thread.sleep(500);
                }
            }
            if(args.length>1){
                switch(args[1]){
                    case "ready" -> {}
                    case "insert" -> {
                        q.execute("BEGIN");
                        q.execute("INSERT INTO orders VALUES(99,'rollback')");
                        q.execute("ROLLBACK");
                        q.execute("INSERT INTO orders VALUES(2,'live')");
                    }
                    case "offline" -> {
                        q.execute("UPDATE orders SET note='updated' WHERE id=1");
                        q.execute("DELETE FROM orders WHERE id=2");
                    }
                    case "expire" -> {
                        try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",broker))){
                            var part=new org.apache.kafka.common.TopicPartition("events",0);
                            long end=admin.listOffsets(Map.of(part,org.apache.kafka.clients.admin.OffsetSpec.latest()))
                                    .all().get().get(part).offset();
                            admin.deleteRecords(Map.of(part,org.apache.kafka.clients.admin.RecordsToDelete.beforeOffset(end))).all().get();
                        }
                    }
                    default -> throw new IllegalArgumentException();
                }
                return;
            }
            var settings=new SourceSettings(login,"sample","8.5",List.of("fixture"),Map.of("fixture",List.of("orders")));
            var provider=new MysqlSourceProvider().compatibleSnapshot("TIDB");
            var context=new io.github.rivomesh.api.CaptureProvider.Context(settings,"journal",20);
            try(var source=provider.openCapture("TICDC_OPEN_V1",context);
                var snapshot=source.snapshot(source.discover().getFirst())){
                var rows=snapshot.next(10);
                if(rows.size()!=1||!"base".equals(rows.getFirst().get(1).value))throw new AssertionError();
                q.execute("CREATE TEMPORARY TABLE mirror(id bigint primary key,note varchar(80))");
                q.execute("INSERT INTO mirror VALUES(1,'base')");
                var pos=snapshot.baseline();
                q.execute("INSERT INTO orders VALUES(2,'中文')");
                q.execute("UPDATE orders SET note='updated' WHERE id=2");
                q.execute("DELETE FROM orders WHERE id=2");
                for(String op:List.of("INSERT","UPDATE","DELETE")){
                    var queue=new LinkedBlockingQueue<SourceTransaction>();
                    try(var stream=source.stream(pos,queue::add)){
                        for(int i=0;i<300&&queue.isEmpty();i++){Thread.sleep(100);stream.check();}
                        var tx=queue.remove();
                        if(!source.includes(tx.position,tx.id)||source.includes(pos,tx.id)||tx.changes.size()!=1
                            ||!op.equals(tx.changes.getFirst().operation.name()))throw new AssertionError();
                        if(op.equals("UPDATE")&&!"中文".equals(tx.changes.getFirst().before.get(1).value))throw new AssertionError();
                        var change=tx.changes.getFirst();
                        var image=change.after==null?change.before:change.after;
                        try(var write=db.prepareStatement(change.after==null?"DELETE FROM mirror WHERE id=?":"REPLACE INTO mirror VALUES(?,?)")){
                            write.setLong(1,Long.parseLong(image.getFirst().value));
                            if(change.after!=null)write.setString(2,image.get(1).value);
                            write.executeUpdate();
                        }
                        try(var read=q.executeQuery("SELECT note FROM mirror WHERE id=2")){
                            if(op.equals("DELETE")?read.next():!read.next()||!(op.equals("INSERT")?"中文":"updated").equals(read.getString(1)))
                                throw new AssertionError("Mirror mismatch");
                        }
                        pos=tx.position;
                    }
                }
                var part=new org.apache.kafka.common.TopicPartition("events",0);
                try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",broker))){
                    long end=admin.listOffsets(Map.of(part,org.apache.kafka.clients.admin.OffsetSpec.latest())).all().get().get(part).offset();
                    admin.deleteRecords(Map.of(part,org.apache.kafka.clients.admin.RecordsToDelete.beforeOffset(end))).all().get();
                }
                try{
                    source.checkTopology(snapshot.baseline(),List.of());
                    throw new AssertionError("Accepted expired offsets");
                }catch(IllegalStateException expected){
                    if(!"TICDC_BOUNDARY".equals(expected.getMessage()))throw expected;
                }
                System.out.println("TICDC_RESUME_GAP_MIRROR_VERIFIED");
            }
        }
    }
}

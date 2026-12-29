package io.github.rivomesh;
import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

public class MariaRowProbe {
    public static void main(String[] args)throws Exception {
        var login=new Login(args[0],"root","testOnlyMaria",(d,url,u,p,opts)->DriverManager.getConnection(url,u,p));
        var settings=new SourceSettings(login,"sample","11.4",List.of("sample"),Map.of("sample",List.of("items")));
        try(var db=MysqlCatalogSnapshot.open(login);var q=db.createStatement()){
            q.execute("CREATE TABLE IF NOT EXISTS items(id int primary key, note varchar(80))");
            q.execute("CREATE TABLE IF NOT EXISTS rm_binlog_config(table_name varchar(64) primary key, replica_id bigint, source_epoch varchar(64))");
            var provider=new MysqlSourceProvider().compatibleSnapshot("MARIADB");
            var context=new io.github.rivomesh.api.CaptureProvider.Context(settings,"journal",20);
            q.execute("DELETE FROM rm_binlog_config WHERE table_name='items'");
            try(var unexpected=provider.openCapture("TRANSACTION_LOG",context)){
                throw new AssertionError("Unexpected binlog fallback");
            }catch(IllegalStateException expected){
                if(!"CAPTURE_ROUTE_UNAVAILABLE".equals(expected.getMessage()))throw expected;
            }
            q.execute("REPLACE INTO rm_binlog_config VALUES('items',54321,'e1')");
            q.execute("CREATE TABLE rm_cdc_head(table_name varchar(64) primary key,epoch varchar(64),last_seq bigint)");
            q.execute("INSERT INTO rm_cdc_head VALUES('items','feed1',0)");
            q.execute("CREATE TABLE rm_cdc_items(_rm_ordinal int,_rm_side varchar(1),_rm_count int,id int,note varchar(80))");
            try(var outbox=provider.openCapture("TRANSACTIONAL_OUTBOX",context);
                var automatic=provider.openChanges(settings,"journal",20)){
                if(!"TRANSACTIONAL_OUTBOX".equals(((io.github.rivomesh.api.ReplicationProfile.BoundCapture)outbox).captureRouteId())
                    ||!"TRANSACTION_LOG".equals(((io.github.rivomesh.api.ReplicationProfile.BoundCapture)automatic).captureRouteId()))
                    throw new AssertionError("Explicit and automatic paths were conflated");
            }
            q.execute("DELETE FROM items");
            q.execute("INSERT INTO items VALUES(1,'abc')");
            try(var source=provider.openCapture("TRANSACTION_LOG",context);
                var snapshot=source.snapshot(source.discover().getFirst())){
                if(snapshot.next(10).size()!=1)throw new AssertionError();
                var pos=snapshot.baseline();
                var binding=(io.github.rivomesh.api.ReplicationProfile.BoundCapture)source;
                if(!"TRANSACTION_LOG".equals(binding.captureRouteId()))throw new AssertionError("Wrong route");
                binding.validateCheckpoint(pos);
                var wrong=new java.util.HashMap<>(pos.getPayload());
                wrong.put("protocol","ordered-feed-v1");
                try{
                    binding.validateCheckpoint(new io.github.rivomesh.api.SourcePosition(1,source.type(),"test",wrong));
                    throw new AssertionError("Accepted a different capture route");
                }catch(IllegalStateException expected){
                    if(!"CAPTURE_ROUTE_CHANGED".equals(expected.getMessage()))throw expected;
                }

                var queue=new LinkedBlockingQueue<SourceTransaction>();
                for(String sql:List.of("INSERT INTO items VALUES(2,'中文')","UPDATE items SET note='test' WHERE id=2","DELETE FROM items WHERE id=2")){
                    q.execute(sql);
                    try(var stream=source.stream(pos,queue::add)){
                        for(int i=0;i<50&&queue.isEmpty();i++){Thread.sleep(100);stream.check();}
                        var tx=queue.remove();
                        if(!source.includes(tx.position,tx.id)||source.includes(pos,tx.id)||tx.changes.size()!=1||!sql.startsWith(tx.changes.getFirst().operation.name()))throw new AssertionError();
                        if(sql.startsWith("UPDATE")&&!"中文".equals(tx.changes.getFirst().before.get(1).value))throw new AssertionError();
                        pos=tx.position;
                    }
                }
                System.out.println("MARIADB_BINLOG_RESUME_VERIFIED");
            }
        }
    }
}

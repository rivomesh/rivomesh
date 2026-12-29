import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;
import io.github.rivomesh.cdc.*;
import java.util.*;

class StarRocksAppendProbe {
    static SourceTransaction tx(TableSchema table,int n,String before,String after){
        var tx=new SourceTransaction();
        tx.id="tx"+n;
        tx.streamGeneration="test";
        tx.position=new io.github.rivomesh.api.SourcePosition(1,"POSTGRESQL","test",Map.of("lsn","0/"+n));
        var row=new Change();
        row.eventId="event"+n;
        row.tableId=table.id;
        row.operation=before==null?Change.Operation.INSERT:after==null?Change.Operation.DELETE:Change.Operation.UPDATE;
        if(before!=null)row.before=List.of(Cell.value(before),Cell.value("initial"));
        if(after!=null)row.after=List.of(Cell.value(after),Cell.value("initial"));
        tx.changes.add(row);
        return tx;
    }
    @SuppressWarnings("unchecked")
    public static void main(String[] args)throws Exception{
        var hash=Codec.sha256("fixture");
        var target=new SinkSettings(NativeSnapshots.login("jdbc:mysql://localhost:9030/app","",""),"out",hash,"sync_meta",Map.of("public","app"),Map.of(),true);
        var table=new TableSchema();
        table.name="orders";table.database="public";table.sourceEngine="POSTGRESQL";
        table.id=TableSchema.identity("test","public","orders");
        var key=new TableSchema.Column();
        key.name="id";key.type=TableSchema.Type.STRING;key.nullable=false;
        table.columns.add(key);
        table.primaryKey.add("id");
        var note=new TableSchema.Column();
        note.name="note";note.type=TableSchema.Type.STRING;note.nullable=false;
        table.columns.add(note);
        table.validate();
        var cfg=new JdbcJournal.Settings();
        cfg.driver="org.h2.Driver";cfg.url="jdbc:h2:mem:publication";cfg.pipelineId="test";
        try(var journal=new JdbcJournal(cfg)){
            journal.initialize(hash,"test",List.of("out"));
            var lease=journal.claim("worker",60000);
            var store=new JdbcPublicationStore(journal,"out",lease);
            long epoch=lease.epoch;
            var loseAck=new java.util.concurrent.atomic.AtomicBoolean(true);
            var flaky=(PublicationStore)java.lang.reflect.Proxy.newProxyInstance(PublicationStore.class.getClassLoader(),
                    new Class[]{PublicationStore.class},(proxy,method,params)->{
                        if(method.getName().equals("committed")&&loseAck.getAndSet(false))
                            throw new IllegalStateException("simulated interruption");
                        try{return method.invoke(store,params);}
                        catch(java.lang.reflect.InvocationTargetException error){throw error.getCause();}
                    });
            // Substitute only physical DDL and transport. Exercise real receipts, hashes and journal.
            try(var db=java.sql.DriverManager.getConnection("jdbc:h2:mem:star;MODE=MySQL");
                var sql=db.createStatement();
                var sink=new StarRocksSnapshotSink(target,flaky,error->false)){
                sink.activate(epoch);
                var type=sink.getClass();
                var conn=type.getDeclaredField("connection");
                conn.setAccessible(true);
                conn.set(sink,db);
                var root=type.getDeclaredMethod("root");
                root.setAccessible(true);
                var receipts=root.invoke(sink);
                sql.execute("CREATE SCHEMA sync_meta");
                sql.execute("CREATE TABLE "+receipts+"(_rm_id varchar primary key,_rm_payload varchar)");
                sql.execute("CREATE TABLE items(_rm_id varchar primary key,_rm_seal varchar,_rm_hash varchar,id varchar,note varchar)");
                var bindings=type.getDeclaredField("bindings");
                bindings.setAccessible(true);
                var constructor=Class.forName(type.getName()+"$TableBinding").getDeclaredConstructors()[0];
                constructor.setAccessible(true);
                ((Map<String,Object>)bindings.get(sink)).put(table.id,constructor.newInstance("items","fixture",table));
                var first=tx(table,1,null,"one");
                try{sink.apply(epoch,1,first);throw new AssertionError();}
                catch(IllegalStateException expected){if(!expected.getMessage().equals("simulated interruption"))throw expected;}
                if(sink.checkpoint().sequence!=0)throw new AssertionError();
                sink.apply(epoch,1,first);
                sink.apply(epoch,1,first);
                var ddl=tx(table,2,null,"schema");
                ddl.kind=SourceTransaction.Kind.DDL;
                for(var bad:List.of(ddl,tx(table,2,"one","two"))){
                    try{sink.apply(epoch,2,bad);throw new AssertionError();}
                    catch(IllegalArgumentException expected){if(!expected.getMessage().contains("INSERT_REQUIRED")&&!expected.getMessage().contains("STABLE_KEY"))throw expected;}
                }
                try{sink.apply(epoch,3,tx(table,3,null,"gap"));throw new AssertionError();}
                catch(IllegalStateException expected){if(!expected.getMessage().contains("SEQUENCE_GAP"))throw expected;}
                sink.apply(epoch,2,tx(table,2,null,"two"));
                var result=sql.executeQuery("SELECT count(*) FROM items i JOIN "+receipts+" r ON i._rm_seal=r._rm_id");
                if(!result.next()||result.getInt(1)!=2||sink.checkpoint().sequence!=2)throw new AssertionError();
                var edit=tx(table,3,"one","one");
                edit.changes.getFirst().after=List.of(Cell.value("one"),Cell.value("changed"));
                var remove=tx(table,4,"one",null);
                remove.changes.getFirst().before=edit.changes.getFirst().after;
                int seq=2;
                for(var change:List.of(edit,remove)){
                    loseAck.set(true);
                    seq++;
                    try{sink.apply(epoch,seq,change);throw new AssertionError();}
                    catch(IllegalStateException expected){if(!expected.getMessage().equals("simulated interruption"))throw expected;}
                    sink.apply(epoch,seq,change);
                    sink.apply(epoch,seq,change);
                    try(var rows=sql.executeQuery("SELECT note FROM items WHERE id='one'")){
                        if(seq==3? !rows.next()||!"changed".equals(rows.getString(1)):rows.next())throw new AssertionError();
                    }
                }
                System.out.println("PASS StarRocks simulated sealed inserts, keyed update/delete, replay, gap and lost ack");
            }
        }
    }
}

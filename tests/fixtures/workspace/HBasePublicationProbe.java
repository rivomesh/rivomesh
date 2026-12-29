import io.github.rivomesh.api.NativeSnapshotProvider.SinkSettings;
import io.github.rivomesh.cdc.*;
import java.util.*;

class HBasePublicationProbe {
    static SourceTransaction tx(TableSchema table,int n,String before,String after){
        var tx=new SourceTransaction();
        tx.id="tx"+n;
        tx.streamGeneration="test";
        tx.position=new io.github.rivomesh.api.SourcePosition(1,"POSTGRESQL","test",Map.of("lsn","0/"+n));
        var row=new Change();
        row.eventId="event"+n;
        row.tableId=table.id;
        row.operation=before==null?Change.Operation.INSERT:after==null?Change.Operation.DELETE:Change.Operation.UPDATE;
        if(before!=null)row.before=List.of(Cell.value(before));
        if(after!=null)row.after=List.of(Cell.value(after));
        tx.changes.add(row);
        return tx;
    }
    public static void main(String[] args)throws Exception{
        var provider=new io.github.rivomesh.hbase.HBaseSnapshotProvider();
        var hash=Codec.sha256("fixture");
        var target=new SinkSettings(NativeSnapshots.login(args[0],"",""),"out",hash,"sync_meta",Map.of("public","default"),Map.of(),true);
        var table=new TableSchema();
        table.name="orders";table.database="public";table.sourceEngine="POSTGRESQL";
        table.id=TableSchema.identity("test","public","orders");
        var key=new TableSchema.Column();
        key.name="id";key.type=TableSchema.Type.STRING;key.nullable=false;
        table.columns.add(key);
        table.primaryKey.add("id");
        table.validate();
        var cfg=new JdbcJournal.Settings();
        cfg.driver="org.h2.Driver";cfg.url="jdbc:h2:mem:publication";cfg.pipelineId="test";
        try(var journal=new JdbcJournal(cfg)){
            journal.initialize(hash,"test",List.of("out"));
            var lease=journal.claim("worker",60000);
            var store=new JdbcPublicationStore(journal,"out",lease);
            long epoch=lease.epoch;
            var snap=new Journal.SnapshotState();
            snap.snapshotId="batch";snap.tableId=table.id;snap.schemaVersion=table.version;snap.nextPart=1;snap.rows=2;
            var part=new Journal.SnapshotPart();
            part.rows=List.of(List.of(Cell.value("一")),List.of(Cell.value("two")));
            try(var sink=provider.openSink(target,store)){
                sink.activate(epoch);
                sink.prepare(epoch,table);
                sink.beginSnapshot(epoch,table,snap);
                try{sink.finishSnapshot(epoch,table,snap);throw new AssertionError();}
                catch(IllegalStateException expected){if(!expected.getMessage().contains("MANIFEST"))throw expected;}
                sink.snapshotPart(epoch,table,"batch",part);
            }
            try(var resumed=provider.openSink(target,store)){
                resumed.activate(epoch);
                resumed.prepare(epoch,table);
                if(resumed.beginSnapshot(epoch,table,snap).nextPart!=1)throw new AssertionError();
                try{resumed.apply(epoch,1,tx(table,1,null,"three"));throw new AssertionError();}
                catch(IllegalStateException expected){if(!expected.getMessage().contains("INCOMPLETE"))throw expected;}
                resumed.finishSnapshot(epoch,table,snap);
                if(!"COMPLETE".equals(store.snapshot(table.id).state))throw new AssertionError();
            }
            try(var sink=provider.openSink(target,store)){
                sink.activate(epoch);
                sink.prepare(epoch,table);
                var first=tx(table,1,null,"three");
                sink.apply(epoch,1,first);
                sink.apply(epoch,1,first);
                try{sink.apply(epoch,1,tx(table,1,null,"different"));throw new AssertionError();}
                catch(IllegalStateException expected){if(!expected.getMessage().contains("MISMATCH"))throw expected;}
                try{sink.apply(epoch,3,tx(table,3,"four",null));throw new AssertionError();}
                catch(IllegalStateException expected){if(!expected.getMessage().contains("GAP"))throw expected;}
                sink.apply(epoch,2,tx(table,2,"three","four"));
            }
            try(var sink=provider.openSink(target,store)){
                if(sink.activate(epoch).sequence!=2)throw new AssertionError();
                sink.prepare(epoch,table);
                sink.apply(epoch,3,tx(table,3,"four",null));
                if(sink.checkpoint().sequence!=3)throw new AssertionError();
            }
            System.out.println("PASS HBase versioned insert, key change, delete, replay, conflict, gap and restart");
            System.out.println("PASS HBase snapshot, premature seal refusal, restart and receipt");
        }
    }
}

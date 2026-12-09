package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Native GBase V8.8 SQLI baseline, transactional rollback and journal-resume fixture. */
public final class Gbase8sExistingBaselineNative {
    private static final String GENERATION="generation", TARGET="8s", FINGERPRINT="a".repeat(64);
    private static final String SERVER="21000000-0000-0000-0000-000000000008";
    private static final String DRIVER="com.gbasedbt.jdbc.Driver";
    private static final String WRITER="baselineverify";

    public static void main(String[] args)throws Exception {
        if(args.length!=4|| !args[0].matches("jdbc:gbasedbt-sqli://127\\.0\\.0\\.1:[0-9]{1,5}/[a-z_0-9]+:.*")
                ||!args[1].matches("rivo8s_[a-z]+")||!Set.of("start","resume","mismatch","raw","lbac","lock").contains(args[3]))
            throw new IllegalArgumentException("Private native fixture required");
        String url=args[0], database=args[1], mode=args[3], pipeline="gbase8s-baseline";
        if(mode.equals("lock")){
            verifyBusy(url);
            return;
        }
        var work=Path.of(args[2]);
        Files.createDirectories(work);
        var settings=new JdbcSink.Settings();
        settings.id=TARGET; settings.pipelineId=pipeline; settings.generation=GENERATION; settings.fingerprint=FINGERPRINT;
        settings.databases=Map.of("sales",database); settings.metadataSchema=database; settings.incrementalOnly=true;
        settings.driver=DRIVER; settings.url=url; settings.setWireProduct("GBASE_8S");
        settings.username=WRITER; settings.password=System.getenv("GBASE_NATIVE_VERIFIER");
        var journalSettings=new JdbcJournal.Settings();
        journalSettings.driver="org.h2.Driver"; journalSettings.pipelineId=pipeline;
        journalSettings.url="jdbc:h2:file:"+work.resolve("journal").toAbsolutePath()+";WRITE_DELAY=0";
        var first=table("base_a"); var second=table("base_b");
        var tables=List.of(first,second);
        Map<String,Journal.SnapshotState> records=new LinkedHashMap<>();
        boolean resume="resume".equals(mode);
        try(var admin=JdbcConnections.open(DRIVER,url,"gbasedbt",System.getenv("GBASE_NATIVE_ADMIN"));
            var journal=new JdbcJournal(journalSettings);
            var sink=resume?JdbcSink.existing(settings):new JdbcSink(settings)){
            journal.initialize(FINGERPRINT,GENERATION,List.of(TARGET));
            var lease=journal.claim("scratch-"+mode,120000);
            if(resume){
                for(var table:tables)records.put(table.id,journal.snapshot("source",table.id));
                require(Files.readString(work.resolve("snapshot-ids")).equals(ids(first,second,records))
                        &&journal.captured().equals(position(2))&&sink.checkpoint().sequence==1,
                        "The restarted Worker did not reopen the original snapshots, capture position and target receipt");
            }else{
                journal.baseline(lease,position(1));
                baseline(journal,lease,first,"first",records);
                baseline(journal,lease,second,"second",records);
                Files.writeString(work.resolve("snapshot-ids"),ids(first,second,records));
            }
            if(!mode.equals("start")&&!resume){
                String code=mode.equals("mismatch")?"TARGET_BASELINE_ROW_MISMATCH":"TARGET_BASELINE_UNSUPPORTED_TABLE";
                try{
                    SnapshotDispatcher.prepareVerifiedBaseline(journal,lease,sink,tables,records,()->{},new SubscriberFailure());
                    throw new AssertionError("The unsafe existing target was accepted");
                }catch(IllegalStateException rejected){
                    if(!code.equals(rejected.getMessage()))throw rejected;
                }
                require(count(admin,"rm_sink_table")==0&&count(admin,"_rivomesh_owner")==0&&sink.checkpoint().sequence==0
                        &&journal.subscriptions().getFirst().acknowledged==0,
                        "Mismatch or unsafe table must roll back all target ownership and baseline receipts");
                require("first".equals(original(admin,"base_a")),"The accepted first table's business row changed");
            }else{
                SnapshotDispatcher.prepareVerifiedBaseline(journal,lease,sink,tables,records,()->{},new SubscriberFailure());
                require(count(admin,"rm_sink_table")==2&&count(admin,"_rivomesh_owner")==2
                        &&"first".equals(original(admin,"base_a"))&&"second".equals(original(admin,"base_b")),
                        "Existing rows and table ownership were not preserved");
                int ordinal=resume?3:2;
                if(resume)sink.apply(lease.epoch,1,change(first,2));
                var change=change(resume?second:first,ordinal);
                require(journal.append(lease,change)==ordinal-1,"Unexpected journal sequence");
                sink.apply(lease.epoch,ordinal-1,change);
                sink.apply(lease.epoch,ordinal-1,change);
                journal.acknowledge(lease,TARGET,ordinal-1);
                require(count(admin,"base_a")==2&&count(admin,"base_b")== (resume?2:1)
                        &&sink.checkpoint().sequence==ordinal-1&&journal.subscriptions().getFirst().acknowledged==ordinal-1,
                        "CDC replay duplicated a row or moved a native checkpoint");
            }
            journal.release(lease);
            System.out.println(Codec.encode(Map.of("status","PASS","case",mode,"sequence",sink.checkpoint().sequence,
                    "server",JdbcVendorProfiles.require("GBASE_8S").checkWriter(admin,database))));
        }
    }

    private static void verifyBusy(String url)throws Exception{
        try(var admin=JdbcConnections.open(DRIVER,url,"gbasedbt",System.getenv("GBASE_NATIVE_ADMIN"));
            var writer=JdbcConnections.open(DRIVER,url,WRITER,System.getenv("GBASE_NATIVE_VERIFIER"));
            var holder=admin.createStatement(); var session=writer.createStatement()){
            admin.setAutoCommit(false);
            writer.setAutoCommit(false);
            holder.execute("LOCK TABLE base_a IN EXCLUSIVE MODE");
            try{
                session.execute("SET LOCK MODE TO WAIT 2");
                try{
                    Gbase8sExistingBaseline.lockPlainTable(writer,"base_a","base_a");
                    throw new AssertionError("The competing GBase 8s table lock was not excluded");
                }catch(SyncFailure busy){
                    require(busy.retryable&&"GBASE8S_BASELINE_TABLE_BUSY".equals(busy.code),
                            "Native lock contention must be retryable");
                }
            }finally{
                writer.rollback();
                admin.rollback();
            }
            Gbase8sExistingBaseline.lockPlainTable(writer,"base_a","base_a");
            writer.rollback();
            System.out.println(Codec.encode(Map.of("status","PASS","case","lock","retryableAfterContention",true)));
        }
    }

    private static String ids(TableSchema first,TableSchema second,Map<String,Journal.SnapshotState> records){
        return records.get(first.id).snapshotId+"\n"+records.get(second.id).snapshotId;
    }

    private static TableSchema table(String name){
        var table=new TableSchema(); table.database="sales"; table.name=name;
        table.id=TableSchema.identity(table.database,"",name); table.sourceEngine="InnoDB"; table.version=1;
        for(String field:List.of("id","sub_id","label")){
            var column=new TableSchema.Column(); column.name=field; column.nullable=false;
            column.type=field.equals("label")?TableSchema.Type.STRING:TableSchema.Type.INT64;
            if(field.equals("label"))column.length=20; else table.primaryKey.add(field);
            table.columns.add(column);
        }
        return table;
    }

    private static void baseline(JdbcJournal journal,Journal.Lease lease,TableSchema table,String label,
                                 Map<String,Journal.SnapshotState> records)throws Exception{
        journal.saveSchema(lease,table);
        var saved=journal.beginSnapshot(lease,"source",table,position(1));
        journal.appendSnapshot(lease,saved,0,List.of(List.of(Cell.value("1"),Cell.value("10"),Cell.value(label))));
        journal.finishSnapshot(lease,saved);
        records.put(table.id,journal.snapshot("source",table.id));
    }

    private static SourcePosition position(int ordinal){
        return new SourcePosition(1,"MYSQL","gbase8s-baseline",Map.of("gtidSet",SERVER+(ordinal==1?":1":":1-"+ordinal),
                "file","bin.000001","offset",Integer.toString(100+ordinal),"serverUuid",SERVER));
    }

    private static SourceTransaction change(TableSchema table,int ordinal){
        var transaction=new SourceTransaction(); transaction.id=SERVER+":"+ordinal;
        transaction.position=position(ordinal); transaction.streamGeneration=GENERATION;
        var insert=new Change(); insert.eventId=transaction.id+":0"; insert.tableId=table.id; insert.operation=Change.Operation.INSERT;
        insert.after=List.of(Cell.value(Integer.toString(ordinal)),Cell.value("10"),Cell.value("CDC"));
        transaction.changes.add(insert);
        return transaction;
    }

    private static int count(Connection db,String table)throws SQLException{
        try(var statement=db.createStatement();var rows=statement.executeQuery("SELECT COUNT(*) FROM "+table)){
            if(!rows.next())throw new SQLException("Missing count"); return rows.getInt(1);
        }
    }

    private static String original(Connection db,String table)throws SQLException{
        try(var statement=db.createStatement();var rows=statement.executeQuery("SELECT label FROM "+table+" WHERE id=1 AND sub_id=10")){
            if(!rows.next())throw new SQLException("Missing original business row"); return rows.getString(1);
        }
    }

    private static void require(boolean condition,String message){if(!condition)throw new AssertionError(message);}
}

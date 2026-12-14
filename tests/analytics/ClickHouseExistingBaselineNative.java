package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Local read-only native Backup seed and independently durable publication and journal witnesses. */
public final class ClickHouseExistingBaselineNative {
    private static final String ID="sink", GENERATION="backup-native-generation", FINGERPRINT="a".repeat(64);
    private static final String SEED="rm_seed_backup", TABLE="orders";
    private static final String SOURCE_UUID="fa78ebb5-6abd-4573-ad7e-022c4fd80d8f";

    public static void main(String[] args) throws Exception {
        String url=System.getenv("CH_TEST_URL"), password=System.getenv("CH_TEST_PASSWORD");
        if(url==null||!url.matches("http://127\\.0\\.0\\.1:[0-9]{1,5}")||password==null||!password.matches("ChT1[a-f0-9]{24}"))
            throw new IllegalArgumentException("Private fixture only");
        String phase=args[0]; Path work=Path.of(args[1]);
        boolean mismatch=phase.equals("mismatch");
        var positiveScope = args.length == 3 && args[2].equals("final-scope") ? "rm_final" : "rm_native";
        boolean duplicate=phase.equals("duplicate"), collision=phase.equals("collision");
        boolean negative=mismatch||duplicate||collision;
        String pipeline=negative?"ch-baseline-"+phase:"ch-baseline-native-"+positiveScope;
        var config=new ClickHouseMaterializer.Settings();
        config.rowEncoder = RowValues::canonical;
        config.http=new ClickHouseHttpClient.Settings();config.http.url=url;config.http.username=phase.equals("verify-server-restart")?"rm_baseline_actor":"default";config.http.password=password;
        config.pipelineId=pipeline;config.subscriptionId=ID;config.generation=GENERATION;config.fingerprint=FINGERPRINT;
        config.metadataDatabase=negative?"rm_"+phase+"_receipts":positiveScope+"_receipts";
        String output=negative?"rm_"+phase+"_output":positiveScope+"_output";
        config.mappings=Map.of("source",output);
        config.secondaryIndexes=ClickHouseIndexPlan.Mode.NONE;
        config.backupBaseline=new io.github.rivomesh.cdc.ClickHouseOptions.BackupBaseline(duplicate?"rm_dup_backup":SEED,TABLE);
        var journalSettings=new JdbcJournal.Settings(); journalSettings.pipelineId=pipeline; journalSettings.driver="org.h2.Driver";
        journalSettings.url="jdbc:h2:file:"+work.resolve("journal").toAbsolutePath()+";WRITE_DELAY=0";
        var table=source();
        var excluded=source();excluded.database="other";excluded.id=TableSchema.identity("other","",TABLE);
        try(var client=new ClickHouseHttpClient(config.http);var journal=new JdbcJournal(journalSettings)) {
            journal.initialize(FINGERPRINT,GENERATION,List.of(ID));
            var lease=journal.claim("native-"+phase,60000);
            var store=new JdbcPublicationStore(journal,ID,lease);
            var snapshot=journal.snapshot("source",table.id);
            if(snapshot==null) {
                journal.baseline(lease,position(1));
                snapshot=journal.beginSnapshot(lease,"source",table,position(1));
                journal.appendSnapshot(lease,snapshot,0,List.of(row(1,mismatch?"same row count but wrong":"from backup"),row(2,"must preserve")));
                journal.finishSnapshot(lease,snapshot);
                var other=journal.beginSnapshot(lease,"source",excluded,position(1));
                journal.finishSnapshot(lease,other);
                snapshot=journal.snapshot("source",table.id);
                Files.writeString(work.resolve("cut"),snapshot.snapshotId);
            }
            require(Files.readString(work.resolve("cut")).equals(snapshot.snapshotId),"Exact original snapshot");
            var sourceTables=List.of(table,excluded);
            Map<String,Journal.SnapshotState> snapshots=Map.of(table.id,snapshot,excluded.id,journal.snapshot("source",excluded.id));
            try(var sink=MessageSink.analytical("CLICKHOUSE", ClickHouseTargetProvider.fromNative(config), store, 1024*1024, false)) {
                if(negative) {
                    try { sink.prepareAnalyticalBaseline(journal,lease,sourceTables,snapshots,()->{},new SubscriberFailure()); }
                    catch(IllegalStateException rejected) {
                        String expected = mismatch ? "CONTENT_MISMATCH" : duplicate ? "DUPLICATE_PRIMARY_KEY" : "OUTPUT_ALREADY_EXISTS";
                        require(("CLICKHOUSE_BACKUP_BASELINE_"+expected).equals(rejected.getMessage()),rejected.getMessage());
                        require(!journal.hasTargetSnapshotReceipt(ID)&&count(client,"system.tables WHERE database='"+config.metadataDatabase+"'")==0,
                                "Rejected baseline must neither acknowledge source nor create native metadata");
                        if(collision) require("[[\"21\",\"original output\"]]".equals(data(client,output+"."+TABLE)),"Existing output data unchanged");
                        else require(count(client,"system.tables WHERE database='"+output+"'")==0,"Rejected baseline must not publish a view");
                        require("[[\"1\",\"from backup\"],[\"2\",\"must preserve\"]]".equals(data(client,SEED+"."+TABLE)),"Backup data unchanged");
                        System.out.println("PASS_BASELINE_REJECTION_NO_NATIVE_OR_H2_RECEIPT_"+expected);
                        journal.release(lease);return;
                    }
                    throw new AssertionError("Mismatch was accepted");
                }
                if(phase.equals("crash")) {
                    sink.prepareAnalyticalBaseline(journal,lease,sourceTables,snapshots,()->{
                        if(store.schemaPrepared(table)&&!journal.hasTargetSnapshotReceipt(ID)) {
                            require("[[\"1\",\"from backup\"],[\"2\",\"must preserve\"]]".equals(data(client,output+"."+TABLE)),"Published baseline output");
                            require(managedParts(client,config.metadataDatabase)==0,"No baseline rows were copied into managed history");
                            Files.writeString(work.resolve("root"),rootIdentity(client,config.metadataDatabase));
                            journal.heartbeat(lease,300);
                            System.out.println("NATIVE_SCHEMA_AND_BASELINE_COMMITTED_BEFORE_SNAPSHOT_ACK");
                            System.out.flush(); Runtime.getRuntime().halt(75);
                        }
                    }, new SubscriberFailure());
                    throw new AssertionError("Crash injection not reached");
                }
                require(Files.readString(work.resolve("root")).equals(rootIdentity(client,config.metadataDatabase)),"Same native publication root");
                if(phase.equals("verify-server-restart")) {
                    require(journal.captured().equals(position(3))&&sink.checkpoint().sequence==2,"Native/replayed cut retained after observer restart");
                    sink.prepareAnalyticalBaseline(journal,lease,sourceTables,snapshots,()->{},new SubscriberFailure());
                    require(acknowledgements(journal)==2&&"[[\"3\",\"moved\"],[\"4\",\"new\"]]".equals(data(client,output+"."+TABLE)),
                            "Published view and both ACKs retained without FILE grant");
                    System.out.println("PASS_NATIVE_OBSERVER_RESTART_SAME_BACKUP_UUID_SCOPED_READER");
                } else if(phase.equals("replaced-seed")) {
                    try { sink.prepareAnalyticalBaseline(journal,lease,sourceTables,snapshots,()->{},new SubscriberFailure()); }
                    catch(IllegalStateException blocked) {
                        require("CLICKHOUSE_BACKUP_BASELINE_SEED_OR_CUT_CHANGED".equals(blocked.getMessage()),blocked.getMessage());
                        require(sink.checkpoint().sequence==2&&acknowledgements(journal)==2,"Original checkpoint stays unchanged");
                        boolean viewBlocked=false;
                        try { data(client,output+"."+TABLE); } catch(io.github.rivomesh.SyncFailure expected) { viewBlocked=true; }
                        require(viewBlocked,"Published view must fail closed when same-name backup is replaced");
                        System.out.println("PASS_SAME_CONTENT_REPLACEMENT_BACKUP_REJECTED_ACTIVE_VIEW_PROTECTED");
                        journal.release(lease);return;
                    }
                    throw new AssertionError("Same rows from a different physical backup were admitted");
                } else if(phase.equals("resume")) {
                    require(!journal.hasTargetSnapshotReceipt(ID),"Persisted native commit existed before H2 snapshot ack");
                    sink.prepareAnalyticalBaseline(journal,lease,sourceTables,snapshots,()->{},new SubscriberFailure());
                    require(acknowledgements(journal)==2&&managedParts(client,config.metadataDatabase)==0,"Recovered baseline without copy");
                    var tx=transaction(2,change(table,"move",Change.Operation.UPDATE,row(1,"from backup"),row(3,"moved")));
                    require(journal.append(lease,tx)==1,"First source change");sink.apply(lease.epoch,1,tx);journal.acknowledge(lease,ID,1);
                    require("[[\"2\",\"must preserve\"],[\"3\",\"moved\"]]".equals(data(client,output+"."+TABLE)),"Old key masked by tombstone");
                    System.out.println("PASS_FIRST_RESTART_NATIVE_ROOT_SOURCE_CUT_AND_PK_TOMBSTONE");
                } else if(phase.equals("advance")) {
                    require(journal.captured().equals(position(2))&&sink.checkpoint().sequence==1,"Exact source and publication restart checkpoint");
                    sink.prepareAnalyticalBaseline(journal,lease,sourceTables,snapshots,()->{},new SubscriberFailure());
                    var old=transaction(2,change(table,"move",Change.Operation.UPDATE,row(1,"from backup"),row(3,"moved")));
                    sink.apply(lease.epoch,1,old);
                    var next=transaction(3,change(table,"delete",Change.Operation.DELETE,row(2,"must preserve"),null),
                            change(table,"insert",Change.Operation.INSERT,null,row(4,"new")));
                    require(journal.append(lease,next)==2,"Second source change");sink.apply(lease.epoch,2,next);sink.apply(lease.epoch,2,next);
                    journal.acknowledge(lease,ID,2);
                    require("[[\"3\",\"moved\"],[\"4\",\"new\"]]".equals(data(client,output+"."+TABLE)),"No duplicate and no seed tombstone leakage");
                    require("[[\"1\",\"from backup\"],[\"2\",\"must preserve\"]]".equals(data(client,SEED+"."+TABLE)),"Original backup remains immutable");
                    System.out.println("PASS_SECOND_RESTART_EXACT_REPLAY_AND_NEXT_TRANSACTION");
                } else throw new IllegalArgumentException("Unknown test phase");
            }
            journal.release(lease);
        }
    }
    private static long acknowledgements(JdbcJournal journal)throws Exception {
        try (var c=journal.connect();var q=c.createStatement();var rows=q.executeQuery("SELECT COUNT(*) FROM " + journal.table("snapshot_ack"))) {
            if (!rows.next()) throw new AssertionError("Snapshot ACK count absent");
            return rows.getLong(1);
        }
    }
    private static String rootIdentity(ClickHouseHttpClient client,String db)throws Exception{
        return client.query("SELECT toString(uuid) FROM system.tables WHERE database='"+db+"' AND startsWith(name,'rm_ch_')").path("data").get(0).get(0).asText();
    }
    private static long managedParts(ClickHouseHttpClient client,String db)throws Exception{
        return client.query("SELECT count() FROM system.parts WHERE active AND database='"+db+"' AND startsWith(table,'rm_data_')").path("data").get(0).get(0).asLong();
    }
    private static long count(ClickHouseHttpClient client,String relation)throws Exception{
        return client.query("SELECT count() FROM "+relation).path("data").get(0).get(0).asLong();
    }
    private static String data(ClickHouseHttpClient client,String relation)throws Exception{
        return client.query("SELECT toString(id),note FROM "+relation+" ORDER BY id").path("data").toString();
    }
    private static TableSchema source(){
        var t=new TableSchema();t.name=TABLE;t.database="source";t.id=TableSchema.identity(t.database,"",TABLE);t.sourceEngine="MYSQL";
        var id=new TableSchema.Column();id.name="id";id.type=TableSchema.Type.INT64;id.nullable=false;id.generationExpression="";
        var note=new TableSchema.Column();note.name="note";note.type=TableSchema.Type.STRING;note.nullable=false;note.generationExpression="";
        t.columns.addAll(List.of(id,note));t.primaryKey.add("id");return t;
    }
    private static List<Cell> row(int id,String note){return List.of(Cell.value(Integer.toString(id)),Cell.value(note));}
    private static Change change(TableSchema table,String event,Change.Operation op,List<Cell> before,List<Cell> after){
        var change=new Change();change.eventId=event;change.tableId=table.id;change.operation=op;change.before=before;change.after=after;return change;
    }
    private static SourceTransaction transaction(int ordinal,Change... changes){
        var t=new SourceTransaction();t.streamGeneration=GENERATION;t.id=SOURCE_UUID+":"+ordinal;t.position=position(ordinal);
        t.changes.addAll(List.of(changes));return t;
    }
    private static SourcePosition position(int phase){return new SourcePosition(1,"MYSQL","native-backup-fixture",Map.of(
            "gtidSet",SOURCE_UUID+(phase==1?":1":":1-"+phase),"file","bin.000001","offset",Integer.toString(100+phase),"serverUuid",SOURCE_UUID));}
    private static void require(boolean condition,String detail){if(!condition)throw new AssertionError(detail);}
}

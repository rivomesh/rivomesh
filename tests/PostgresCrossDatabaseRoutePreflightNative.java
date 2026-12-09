package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Uses real PostgreSQL receipts created by the production journal and sink adapters. */
public final class PostgresCrossDatabaseRoutePreflightNative {
    private static final String SOURCE_UUID = "2e0ba780-2104-11ee-9157-0242ac120006";
    private static final String PIPELINE = "route-copy-native";

    private PostgresCrossDatabaseRoutePreflightNative() {}

    public static void main(String[] args) throws Exception {
        String password=System.getenv("RIVOMESH_CROSS_ROUTE_PG_PASSWORD");
        var before=config(args[0],args[0],password,"replica","items","sync_meta");
        var after=config(args[0],args[1],password,"copied","ledger","candidate_meta");
        String generation=UUID.randomUUID().toString();
        var table=schema();
        try (var journal=new JdbcJournal(before.existingJournalSettings());
             var source=open(args[0],password);var target=open(args[1],password)) {
            journal.initialize(before.fingerprint(),generation,before.subscribers());
            var lease=journal.claim("fixture",30_000,before.fingerprint());
            try(var sink=new JdbcSink(before.targetSettings(before.targets.getFirst(),generation))){
                journal.baseline(lease,position(1));
                journal.saveSchema(lease,table);
                var manifest=journal.beginSnapshot(lease,"source",table,position(1));
                journal.appendSnapshot(lease,manifest,0,List.of(row(1,"snapshot")));
                journal.finishSnapshot(lease,manifest);
                sink.activate(lease.epoch);
                sink.prepare(lease.epoch,table);
                sink.beginSnapshot(lease.epoch,table,manifest);
                sink.snapshotPart(lease.epoch,table,manifest.snapshotId,
                        journal.snapshotParts("source",table.id,manifest.snapshotId,0,1).getFirst());
                sink.finishSnapshot(lease.epoch,table,manifest);
                journal.acknowledgeSnapshot(lease,"pg",manifest);
                var change=new Change();
                change.eventId="fixture-insert";change.tableId=table.id;change.operation=Change.Operation.INSERT;
                change.after=row(2,"before cut");
                var transaction=new SourceTransaction();
                transaction.id=SOURCE_UUID+":2";transaction.streamGeneration=generation;
                transaction.position=position(2);transaction.changes.add(change);
                long sequence=journal.append(lease,transaction);
                var normalized=journal.normalize(lease,journal.read("pg",1).getFirst(),Map.of(table.id,table),
                        Map.of(table.id,position(1)),(baseline,id)->false);
                sink.apply(lease.epoch,sequence,normalized);
                journal.acknowledgeApplied(lease,"pg",sequence);
            }
            if (args.length < 5) {
                execute(target,"CREATE SCHEMA copied; CREATE TABLE copied.ledger(id BIGINT PRIMARY KEY,note VARCHAR(30));"
                        +" INSERT INTO copied.ledger VALUES (2,'before cut'),(1,'snapshot')");
            }
            expect("CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED",()->CrossDatabaseRoutePreflight.review(before,after));
            journal.release(lease);
            String originalState=scalar(source,"SELECT to_jsonb(j)::text FROM sync_log.rm_job j");
            var reviewed=CrossDatabaseRoutePreflight.review(before,after);
            require(reviewed.verifiedRows()==2&&reviewed.cut().sequence()==1&&reviewed.cut().retainedProjectionVerified(),
                    "Expected two canonical rows and a verified retained projection at sequence 1");
            expect("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT",
                    ()->CrossDatabaseRoutePreflight.review(before,after,System.nanoTime()-1));
            assertBoundedLogin(args[1], password);
            require(!reviewed.original().databaseSha256().equals(reviewed.candidate().databaseSha256()),"Physical database aliases were not separated");
            require(originalState.equals(scalar(source,"SELECT to_jsonb(j)::text FROM sync_log.rm_job j"))
                    &&"t".equals(scalar(target,"SELECT to_regnamespace('candidate_meta') IS NULL "
                            +"AND to_regclass('copied._rivomesh_owner') IS NULL")),"Review wrote journal/target metadata");
            System.out.println("PASS exact retained checkpoint, physical database identity, and canonical rows without writes");

            execute(target,"UPDATE copied.ledger SET note='different' WHERE id=2");
            expect("CROSS_DATABASE_ROUTE_ROWS_MISMATCH",()->CrossDatabaseRoutePreflight.review(before,after));
            execute(target,"UPDATE copied.ledger SET note='before cut' WHERE id=2");
            var alias=config(args[0],args[0]+(args[0].contains("?")?"&":"?")+"ApplicationName=alternate",
                    password,"replica","items","candidate_meta");
            expect("CROSS_DATABASE_ROUTE_SAME_DATABASE",()->CrossDatabaseRoutePreflight.review(before,alias));
            execute(target,"CREATE TABLE copied._rivomesh_owner(marker INTEGER)");
            expect("CROSS_DATABASE_ROUTE_CANDIDATE_NOT_ISOLATED",()->CrossDatabaseRoutePreflight.review(before,after));
            execute(target,"DROP TABLE copied._rivomesh_owner");
            execute(target,"CREATE TABLE copied._rivomesh_owner_v3(marker INTEGER)");
            expect("POSTGRES_OWNERSHIP_MIGRATION_REQUIRED",()->CrossDatabaseRoutePreflight.review(before,after));
            execute(target,"DROP TABLE copied._rivomesh_owner_v3");
            execute(target,"CREATE INDEX added_shape ON copied.ledger(note)");
            expect("CROSS_DATABASE_ROUTE_TARGET_CATALOG_MISMATCH",()->CrossDatabaseRoutePreflight.review(before,after));
            execute(target,"DROP INDEX copied.added_shape");
            System.out.println("PASS equal counts with different values, physical aliases, owned metadata, and catalogue drift are refused");

            String normalized=scalar(source,"SELECT payload FROM sync_log.rm_normalized WHERE stream_seq=1");
            execute(source,"UPDATE sync_log.rm_normalized SET payload=repeat(chr(233),1048577) WHERE stream_seq=1");
            expect("CROSS_DATABASE_ROUTE_RECEIPT_LIMIT",()->CrossDatabaseRoutePreflight.review(before,after));
            try(var restore=source.prepareStatement("UPDATE sync_log.rm_normalized SET payload=? WHERE stream_seq=1")){
                restore.setString(1,normalized);
                require(restore.executeUpdate()==1,"Retained normalized receipt was restored");
            }
            execute(source,"UPDATE sync_meta.rm_sink_job SET transaction_hash=repeat('0',64)");
            expect("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED",()->CrossDatabaseRoutePreflight.review(before,after));
            execute(source,"UPDATE sync_meta.rm_sink_job SET transaction_hash='"+reviewed.cut().targetReceiptSha256()+"'");
            expect("CROSS_DATABASE_ROUTE_REVIEW_STALE",()->CrossDatabaseRoutePreflight.review(before,after,()->{
                try{journal.release(journal.claim("stale-cut",30_000,before.fingerprint()));}
                catch(Exception failure){throw new RuntimeException(failure);}
            }));
            if(args.length==3){
                lease=journal.claim("collection",30_000,before.fingerprint());
                require(journal.collect(lease,1)==1,"Expected retained normalized payload to be collected");
                journal.release(lease);
                var collected=CrossDatabaseRoutePreflight.review(before,after);
                require(collected.cut().sequence()==1&&!collected.cut().retainedProjectionVerified()
                        &&reviewed.rowsSha256().equals(collected.rowsSha256()),"Collected checkpoint evidence was overstated or changed");
                System.out.println("PASS compacted receipt reported explicitly");
            }
            Files.writeString(Path.of(args[2],"original.json"),Codec.encode(before));
            Files.writeString(Path.of(args[2],"candidate.json"),Codec.encode(after));
            System.out.println("PASS changed native receipt and stale journal epoch refused");
        }
    }

    private static void assertBoundedLogin(String target, String password) throws Exception {
        try (var silent = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            String stalled = "jdbc:postgresql://127.0.0.1:"+silent.getLocalPort()+"/original?sslmode=require";
            var original = config(stalled, stalled, password, "replica", "items", "sync_meta");
            var candidate = config(stalled, target, password, "copied", "ledger", "candidate_meta");
            long start = System.nanoTime();
            expect("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT",
                    () -> CrossDatabaseRoutePreflight.review(original,candidate,start+TimeUnit.MILLISECONDS.toNanos(300)));
            require(System.nanoTime()-start < TimeUnit.SECONDS.toNanos(2), "Login exceeded the owner's review deadline");
        }
    }

    private static PipelineConfig config(String journal,String target,String password,String schema,String table,String metadata){
        var config=new PipelineConfig();config.pipelineId=PIPELINE;config.databases.add("sales");
        config.source.clusterId="native-source";config.source.database="sales";config.source.username="fixture";
        config.source.host="127.0.0.1";config.source.serverId=19413;
        config.journal.mode="EXTERNAL";config.journal.url=journal;config.journal.username="postgres";config.journal.password=password;
        String journalProduct = System.getenv("RIVOMESH_CROSS_ROUTE_JOURNAL_PRODUCT");
        if (journalProduct != null) config.journal.setProductId(journalProduct);
        var sink=new PipelineConfig.Target();sink.id="pg";sink.product=TargetProduct.fromName("POSTGRESQL");
        sink.url=target;sink.username="postgres";sink.password=password;sink.metadataSchema=metadata;sink.mappings.put("sales","replica");
        sink.explicitTablesOnly=true;sink.tableRoutes.add(new TableRouting.Rule("sales","items",schema,table));
        config.targets.add(sink);config.validate();return config;
    }

    static TableSchema schema(){
        var table=new TableSchema();table.database="sales";table.name="items";table.sourceEngine="MYSQL";
        table.id=TableSchema.identity(table.database,"",table.name);table.primaryKey.add("id");
        var id=new TableSchema.Column();id.name="id";id.type=TableSchema.Type.INT64;id.sourceType="bigint";id.nullable=false;
        var note=new TableSchema.Column();note.name="note";note.type=TableSchema.Type.STRING;note.sourceType="varchar";note.length=30;
        table.columns.addAll(List.of(id,note));return table;
    }

    static SourcePosition position(int sequence){
        return new SourcePosition(1,"MYSQL","native-source",Map.of("gtidSet",SOURCE_UUID+":1-"+sequence,
                "file","mysql-bin.000001","offset",Integer.toString(100+sequence),"serverUuid",SOURCE_UUID));
    }

    private static List<Cell> row(int id,String note){return List.of(Cell.value(Integer.toString(id)),Cell.value(note));}
    private static Connection open(String url,String password)throws Exception{return JdbcConnections.open("org.postgresql.Driver",url,"postgres",password);}
    private static void execute(Connection c,String sql)throws Exception{try(var statement=c.createStatement()){statement.execute(sql);}}
    private static String scalar(Connection c,String sql)throws Exception{try(var statement=c.createStatement();var rows=statement.executeQuery(sql)){rows.next();return rows.getString(1);}}
    private static void require(boolean test,String message){if(!test)throw new AssertionError(message);}
    @FunctionalInterface private interface Check {void run()throws Exception;}
    private static void expect(String code,Check operation)throws Exception{
        try{operation.run();throw new AssertionError("Expected "+code);}
        catch(IllegalStateException refused){require(code.equals(refused.getMessage()),"Expected "+code+". Observed "+refused.getMessage());}
    }
}

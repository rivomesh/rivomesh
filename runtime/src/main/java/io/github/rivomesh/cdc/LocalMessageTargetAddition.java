package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/** Retains native broker receipts while a local journal transaction advances the task configuration. */
final class LocalMessageTargetAddition {
    private static final String FILE_UNVERIFIED = "TARGET_ADDITION_LOCAL_FILE_UNVERIFIED";

    private LocalMessageTargetAddition() {}

    static void requireProfile(PipelineConfig before,PipelineConfig after,PipelineConfig.Target added) {
        if(before.targets.size()>4||!retainedCutProfile(added)
                ||before.targets.stream().anyMatch(target->!added.productId().equals(target.productId()) || !retainedCutProfile(target)
                    ||target.effectiveSyncMode()!=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL))
            throw refused(MessageConnectorV1.localAppendCode(added.productId(), "PROFILE_UNSUPPORTED"));
        if(!before.localDirectory().equals(after.localDirectory()))throw refused(FILE_UNVERIFIED);
    }

    private static boolean retainedCutProfile(PipelineConfig.Target target) {
        var profile = MessageConnectorV1.destination(target.productId());
        return profile != null && profile.localAppend() && target.messaging.endpoints.isEmpty()
                &&target.messaging.replicas==1&&!target.messaging.retainPublicationAttempts
                &&target.tableRoutes.isEmpty()&&!target.explicitTablesOnly;
    }

    static String fileIdentity(PipelineConfig config) throws Exception {
        Path directory=config.localDirectory();
        Path file=directory.resolve("rivomesh.mv.db");
        try {
            if(!Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS)||!directory.equals(directory.toRealPath())
                    ||!Files.getPosixFilePermissions(directory).equals(PosixFilePermissions.fromString("rwx------")))
                throw refused(FILE_UNVERIFIED);
            var key=Files.readAttributes(file,BasicFileAttributes.class,LinkOption.NOFOLLOW_LINKS).fileKey();
            if(key==null)throw refused(FILE_UNVERIFIED);
            return Codec.sha256(file+":"+key);
        }catch(java.io.IOException|UnsupportedOperationException failure){
            throw new IllegalStateException(FILE_UNVERIFIED,failure);
        }
    }

    static void checkStorage(JdbcJournal journal,Connection connection,PipelineConfig config,String expected)throws Exception {
        if(!journal.embeddedJournal()||!expected.equals(fileIdentity(config)))throw refused(FILE_UNVERIFIED);
        try(var query=connection.createStatement();var rows=query.executeQuery("SELECT DATABASE_PATH()")){
            if(!rows.next()||rows.getString(1)==null
                    ||!config.localDirectory().resolve("rivomesh").equals(Path.of(rows.getString(1))))
                throw refused(FILE_UNVERIFIED);
        }
        journal.requireLocalNamespace(connection);
        JdbcSubscriptionStart.requireLocalIntroductionLayout(journal,connection);
    }

    static void begin(Connection connection,boolean review)throws SQLException {
        try(var settings=connection.createStatement()){settings.execute("SET LOCK_TIMEOUT 2400");}
        if(review)connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        connection.setAutoCommit(false);
    }

    static void syncCommitted(Connection connection)throws SQLException {
        connection.setAutoCommit(true);
        try(var statement=connection.createStatement()){statement.execute("CHECKPOINT SYNC");}
    }

    static void requireBoundedSchemas(JdbcJournal journal, Connection connection, PipelineConfig.Target added) throws SQLException {
        try(var query=connection.prepareStatement("SELECT DISTINCT table_id FROM "+journal.table("schema")
                +" WHERE pipeline_id=? FETCH FIRST 129 ROWS ONLY")){
            query.setString(1,journal.settings.pipelineId);
            try(var rows=query.executeQuery()){
                int count=0;
                while(rows.next())if(++count>128)throw refused(MessageConnectorV1.localAppendCode(added.productId(), "SCOPE_TOO_LARGE"));
            }
        }
    }

    static void verifyOriginal(JdbcJournal journal,Connection connection,PipelineConfig config,PipelineConfig.Target added,
                               String generation,long epoch,long sequence,SourcePosition capture,List<TableSchema> tables,
                               Map<String,Journal.SnapshotState> snapshots)throws Exception {
        var profile = MessageConnectorV1.destination(added.productId());
        if (sequence < 1) throw refused(profile.localAppendCode("NONZERO_CUT_REQUIRED"));
        String receiptChanged = profile.localAppendCode("RECEIPT_CHANGED");
        for(var target:config.targets){
            var store=new JdbcPublicationStore(journal,target.id,null);
            var current=store.offlineReceipt(connection,generation);
            if(current.sequence()!=sequence||current.transactionId()==null||!hash(current.transactionHash())
                    ||!hash(current.identityHash())||current.progress()==null)
                throw refused(receiptChanged);
            requirePublication(journal,connection,target.id,generation,epoch,current,receiptChanged);
            var mapped=tables.stream().filter(target::includes).toList();
            if(mapped.isEmpty()||!mapped.stream().allMatch(table->snapshots.get(table.id).schemaVersion==table.version))
                throw refused(receiptChanged);
            for(var table:mapped)requireTableReceipt(journal,connection,target.id,table,snapshots.get(table.id),receiptChanged);

            String namespace=new TreeSet<>(target.mappings.values()).last();
            String event=MessageSink.eventId(config.pipelineId,generation,target.id,
                    MessageSink.transactionEventKey(current.transactionId(),namespace,"COMMIT"));
            try(var broker=publisher(target,MessagePublishers.binding(config.pipelineId,target.id,generation))){
                var observed=broker.requireIntroductionCut(current.progress(),current.identityHash(),event);
                if(observed.version!=1||observed.sequence!=sequence||!"COMMIT".equals(observed.kind)
                        ||!event.equals(observed.id)||!config.pipelineId.equals(observed.pipelineId)
                        ||!target.id.equals(observed.subscriptionId)||!generation.equals(observed.generation)
                        ||!namespace.equals(observed.namespace)||!current.transactionId().equals(observed.transactionId)
                        ||!current.transactionHash().equals(observed.contentHash)||!capture.equals(observed.position))
                    throw refused(receiptChanged);
            }catch(Exception failure){
                throw new IllegalStateException(receiptChanged,failure);
            }
        }
        try(var broker=publisher(added,null)){
            broker.requireVacantIntroduction();
        }catch(Exception failure){
            if(profile.localAppendCode("DESTINATION_OCCUPIED").equals(failure.getMessage()))throw failure;
            throw new IllegalStateException(profile.localAppendCode("UNAVAILABLE"), failure);
        }
    }

    private static void requirePublication(JdbcJournal journal,Connection connection,String subscriber,
                                           String generation,long epoch,JdbcPublicationStore.OfflineReceipt current,String receiptChanged)throws SQLException {
        try(var query=connection.prepareStatement("SELECT p.generation,p.epoch,r.stream_seq,r.payload_hash FROM "
                +journal.table("publication")+" p JOIN "+journal.table("receipt")
                +" r ON r.pipeline_id=p.pipeline_id AND r.transaction_id=p.transaction_id "
                +"WHERE p.pipeline_id=? AND p.subscription_id=?")){
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,subscriber);
            try(var rows=query.executeQuery()){
                if(!rows.next()||!generation.equals(rows.getString(1))||rows.getLong(2)!=epoch
                        ||rows.getLong(3)!=current.sequence()||!hash(rows.getString(4))||rows.next())
                    throw refused(receiptChanged);
            }
        }
    }

    private static void requireTableReceipt(JdbcJournal journal,Connection connection,String subscriber,
                                            TableSchema table,Journal.SnapshotState source,String receiptChanged)throws SQLException {
        String sql="SELECT t.payload_hash,p.snapshot_id,p.run_state,p.next_part,p.row_count,a.snapshot_id FROM "
                +journal.table("publication_schema")+" t JOIN "+journal.table("publication_snapshot")
                +" p ON p.pipeline_id=t.pipeline_id AND p.subscription_id=t.subscription_id AND p.table_id=t.table_id JOIN "
                +journal.table("snapshot_ack")+" a ON a.pipeline_id=t.pipeline_id AND a.subscription_id=t.subscription_id"
                +" AND a.table_id=t.table_id AND a.snapshot_scope='source' WHERE t.pipeline_id=? AND t.subscription_id=?"
                +" AND t.table_id=? AND t.schema_version=?";
        try(var query=connection.prepareStatement(sql)){
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,subscriber);
            query.setString(3,table.id);
            query.setInt(4,table.version);
            try(var rows=query.executeQuery()){
                if(!rows.next()||!Codec.sha256(Codec.encode(table)).equals(rows.getString(1))
                        ||!source.snapshotId.equals(rows.getString(2))||!"COMPLETE".equals(rows.getString(3))
                        ||source.nextPart!=rows.getInt(4)||source.rows!=rows.getLong(5)
                        ||!source.snapshotId.equals(rows.getString(6))||rows.next())
                    throw refused(receiptChanged);
            }
        }
    }

    static ConfirmedPublisher.RetainedCut publisher(PipelineConfig.Target target, String binding) throws Exception {
        var opened = MessagePublishers.open(bounded(target), binding);
        if (opened instanceof ConfirmedPublisher.RetainedCut retained) return retained;
        opened.close();
        throw refused(MessageConnectorV1.localAppendCode(target.productId(), "UNAVAILABLE"));
    }

    private static PipelineConfig.Target bounded(PipelineConfig.Target target) {
        var copy=Codec.decode(Codec.encode(target),PipelineConfig.Target.class);
        copy.messaging.connectTimeoutMillis=Math.min(800,target.messaging.connectTimeoutMillis);
        copy.messaging.requestTimeoutMillis=Math.min(800,target.messaging.requestTimeoutMillis);
        return copy;
    }

    private static boolean hash(String value) { return value!=null&&value.matches("[0-9a-f]{64}"); }

    private static IllegalStateException refused(String code) { return new IllegalStateException(code); }
}

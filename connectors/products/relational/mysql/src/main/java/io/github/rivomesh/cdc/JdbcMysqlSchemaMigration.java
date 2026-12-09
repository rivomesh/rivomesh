package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetSchemaChanges.IndexChange;
import io.github.rivomesh.MysqlCdcSource;
import io.github.rivomesh.MysqlQueryEvidence;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.nio.file.Files;
import java.nio.file.Path;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Task;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Target;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Session;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Participant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** Reviewed MySQL column and secondary-index recovery on PostgreSQL journals and destinations. */
public final class JdbcMysqlSchemaMigration {
    private static final String LEDGER = "approved_mysql_ddl";
    private static final String INTENT = "approved_mysql_ddl_intent";
    public static final String MIGRATION_PENDING = "MYSQL_DDL_MIGRATION_PENDING";

    private JdbcMysqlSchemaMigration() {}

    public record Plan(String pipelineId, String fingerprint, String generation, long epoch,
                       long failureGeneration, long deliveredSequence, String snapshotId,
                       Map<String, JsonNode> destinations,
                       String database, String table,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       String column, String sourceGtid, String evidenceSha256,
                       String checkpointBeforeSha256, String checkpointAfterSha256, String schemaBeforeSha256,
                       String schemaAfterSha256, int schemaVersion,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       String mysqlType,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       IndexChange index) {
        public String digest() { return Codec.sha256(Codec.encode(this)); }
    }

    public record Receipt(String requestId, String approvedSha256, Plan plan, long resumeGeneration) {}

    private record Intent(String requestId,Plan plan,TableSchema before,TableSchema after,SourcePosition positionAfter) {}

    public static Map<String, Object> review(Task task, Path original, long failureGeneration) throws Exception {
        return operate(task, original, failureGeneration, null, null,()->{});
    }

    public static Map<String, Object> apply(Task task, Path original, long failureGeneration,
                                             String approvedSha256, String requestId) throws Exception {
        validateApproval(approvedSha256,requestId);
        return operate(task, original, failureGeneration, approvedSha256, requestId,()->{});
    }

    public static Map<String,Object> reviewNative(Task task,long failureGeneration)throws Exception{
        return operate(task,null,failureGeneration,null,null,()->{});
    }

    public static Map<String,Object> applyNative(Task task,long failureGeneration,
                                                 String approvedSha256,String requestId,Runnable authorize)throws Exception{
        validateApproval(approvedSha256,requestId);
        return operate(task,null,failureGeneration,approvedSha256,requestId,authorize);
    }

    public static void validateApproval(String approvedSha256,String requestId){
        if(approvedSha256==null||!approvedSha256.matches("[a-f0-9]{64}")||requestId==null
                ||!requestId.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
            throw new IllegalArgumentException("MYSQL_DDL_APPROVAL_INVALID");
    }

    private static Map<String, Object> operate(Task task, Path original, long failureGeneration,
                                                String approvedSha256, String requestId,Runnable authorize) throws Exception {
        var targets = task.targets();
        boolean applying = approvedSha256 != null;
        try (var journal = task.open()) {
            var c = journal.connection();
            boolean shared = journal.shared();
            journal.beginRecovery();
            Map<String, Object> state = journal.lockedJob();
            if (!task.fingerprint().equals(state.get("fingerprint")))
                throw new IllegalStateException("JOURNAL_IDENTITY_MISMATCH");
            String generation = (String)state.get("generation");
            if (applying) {
                Receipt previous = readReceipt(c, journal, task.pipelineId(), requestId);
                if(previous!=null)
                    return replay(c,previous,state,failureGeneration,approvedSha256,authorize);
            }
            if(!shared&&MIGRATION_PENDING.equals(state.get("errorCode")))
                return recoverSplit(c,journal,task.pipelineId(),targets,state,failureGeneration,approvedSha256,requestId,authorize);
            if (failureGeneration != (long)state.get("errorGeneration") || !"ERROR".equals(state.get("state"))
                    || !MysqlQueryEvidence.FAILURE_CODE.equals(state.get("errorCode")) || state.get("owner") != null)
                throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
            long sequence = (long)state.get("next") - 1;
            journal.requireDrained(sequence, state, "MYSQL_DDL");
            SourcePosition checkpoint = Codec.decode((String)state.get("captured"), SourcePosition.class);
            Map<?, ?> observation = journal.failureEvidence(MysqlQueryEvidence.FAILURE_CODE, failureGeneration, checkpoint)
                    .get("blockedMysqlQueryEvent") instanceof Map<?, ?> observed ? observed : Map.of();
            if (!(observation.get("event") instanceof MysqlQueryEvidence evidence))
                throw new IllegalStateException("MYSQL_DDL_ORIGINAL_QUERY_UNAVAILABLE");
            if (evidence.decodedSqlBytes()>MysqlSchemaChangeReview.MAX_SQL_BYTES)
                throw new IllegalArgumentException("MYSQL_DDL_ORIGINAL_QUERY_LIMIT");
            var old = byId(journal.currentSchemas());
            SourcePosition afterPosition = evidence.positionAfter(checkpoint);
            MysqlSchemaChangeReview.Addition addition;
            MysqlSchemaChangeReview.Verified review;
            TableSchema before;
            TableSchema after;
            try (var opened = task.openSource(generation)) {
                if (!(opened instanceof MysqlCdcSource source))
                    throw new IllegalStateException("MYSQL_DDL_SHARED_POSTGRESQL_REQUIRED");
                byte[] sql;
                if(original==null)sql=source.reviewedMigrationQuery(checkpoint,evidence);
                else try(var input=Files.newInputStream(original)){sql=input.readNBytes(MysqlSchemaChangeReview.MAX_SQL_BYTES+1);}
                if(sql.length>MysqlSchemaChangeReview.MAX_SQL_BYTES)throw new IllegalArgumentException("MYSQL_DDL_ORIGINAL_QUERY_LIMIT");
                addition=MysqlSchemaChangeReview.parse(evidence,sql);
                var tableId=TableSchema.identity(addition.database(),"",addition.table());
                before=old.get(tableId);
                if(before==null)throw new IllegalStateException("MYSQL_DDL_TABLE_NOT_CAPTURED");
                var live = byId(source.reviewedMigrationCatalog(checkpoint, evidence));
                if (!old.keySet().equals(live.keySet())) throw new IllegalStateException("MYSQL_DDL_CATALOG_CHANGED");
                review=MysqlSchemaChangeReview.verify(addition,before,live.remove(tableId));
                after=review.after();
                for (var entry : live.entrySet()) {
                    TableSchema prior = old.get(entry.getKey());
                    entry.getValue().version = prior.version;
                    if (!Codec.encode(prior).equals(Codec.encode(entry.getValue())))
                        throw new IllegalStateException("MYSQL_DDL_CATALOG_CHANGED");
                }
            }
            Journal.SnapshotState snapshot = journal.snapshot(before.id);
            if (snapshot == null || !"COMPLETE".equals(snapshot.state))
                throw new IllegalStateException("MYSQL_DDL_SNAPSHOT_INCOMPLETE");
            var destinations = new TreeMap<String, JsonNode>();
            var participants = new TreeMap<String, Participant>();
            IndexChange index = review.index();
            for (var target : targets) {
                if (!target.includes(before)) continue;
                journal.requireSnapshotAcknowledged(target, snapshot, "MYSQL_DDL");
                if (shared) {
                    var participant = journal.openParticipant(target, generation, false);
                    destinations.put(target.id(), participant.review(before, after, index, snapshot, sequence, applying, false));
                    participants.put(target.id(), participant);
                } else try (var participant = journal.openParticipant(target, generation, false)) {
                    destinations.put(target.id(), participant.review(before, after, index, snapshot, sequence, applying, false));
                    participant.rollback();
                }
            }
            if(destinations.isEmpty())throw new IllegalStateException("MYSQL_DDL_TABLE_NOT_CAPTURED");
            Plan plan = new Plan(task.pipelineId(), task.fingerprint(), generation, (long)state.get("epoch"),
                    failureGeneration, sequence, snapshot.snapshotId, Map.copyOf(destinations),
                    addition.database(), addition.table(), review.column(), evidence.transactionId(),
                    (String)observation.get("fingerprint"), Codec.sha256(Codec.encode(checkpoint)),
                    Codec.sha256(Codec.encode(afterPosition)), Codec.sha256(Codec.encode(before)),
                    Codec.sha256(Codec.encode(after)), after.version, review.nativeDeclaration(), index);
            if (!applying) {
                c.rollback();
                return Map.of("state", "REVIEWED", "plan", plan, "sha256", plan.digest());
            }
            if (!approvedSha256.equals(plan.digest())) throw new IllegalStateException("MYSQL_DDL_APPROVED_PLAN_CHANGED");
            authorize.run();
            if(!shared){
                journal.requireSafeDdlSession("MYSQL_DDL");
                writeIntent(journal,new Intent(requestId,plan,before,after,afterPosition));
                journal.update("UPDATE "+journal.table("job")+" SET error_code=? WHERE pipeline_id=?",
                        MIGRATION_PENDING,task.pipelineId());
                authorize.run();
                c.commit();
                journal.beginRecovery();
                return recoverSplit(c,journal,task.pipelineId(),targets,journal.lockedJob(),failureGeneration,
                        approvedSha256,requestId,authorize);
            }
            journal.requireSafeDdlSession("MYSQL_DDL");
            for (var participant : participants.entrySet())
                participant.getValue().apply(before, after, index, destinations.get(participant.getKey()));
            Receipt receipt=complete(journal,plan,after,afterPosition,requestId);
            authorize.run();
            c.commit();
            return Map.of("state", "APPLIED", "receipt", receipt);
        }
    }

    private static Map<String,Object> replay(Connection c,Receipt receipt,Map<String,Object> state,
                                              long generation,String approved,Runnable authorize)throws Exception{
        if(!approved.equals(receipt.approvedSha256())||!receipt.plan().generation().equals(state.get("generation"))
                ||!receipt.plan().fingerprint().equals(state.get("fingerprint"))
                ||generation!=receipt.plan().failureGeneration())
            throw new IllegalStateException("MYSQL_DDL_REQUEST_CONFLICT");
        authorize.run();
        c.rollback();
        return Map.of("state","REPLAYED","receipt",receipt);
    }

    private static Map<String,Object> recoverSplit(Connection c,Session journal,String pipelineId,
                                                   List<Target> targets,
                                                   Map<String,Object> state,long generation,String digest,
                                                   String requestId,Runnable authorize)throws Exception{
        if(digest!=null){
            Receipt prior=readReceipt(c,journal,pipelineId,requestId);
            if(prior!=null)return replay(c,prior,state,generation,digest,authorize);
        }
        if(generation!=(long)state.get("errorGeneration")||!"ERROR".equals(state.get("state"))
                ||state.get("owner")!=null||!MIGRATION_PENDING.equals(state.get("errorCode")))
            throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
        Intent intent=readIntent(c,journal,pipelineId,generation);
        Plan plan=intent.plan();
        if(!plan.generation().equals(state.get("generation"))||!plan.fingerprint().equals(state.get("fingerprint"))
                ||plan.epoch()!=(long)state.get("epoch")||plan.deliveredSequence()!=(long)state.get("next")-1
                ||!plan.checkpointBeforeSha256().equals(Codec.sha256((String)state.get("captured"))))
            throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
        if(digest==null){
            c.rollback();
            return Map.of("state","REVIEWED","plan",plan,"sha256",plan.digest(),"commitInProgress",true);
        }
        if(!digest.equals(plan.digest()))throw new IllegalStateException("MYSQL_DDL_APPROVED_PLAN_CHANGED");
        journal.requireDrained(plan.deliveredSequence(), state, "MYSQL_DDL");
        TableSchema stored=byId(journal.currentSchemas()).get(intent.before().id);
        if(stored==null||!plan.schemaBeforeSha256().equals(Codec.sha256(Codec.encode(stored))))
            throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
        Journal.SnapshotState snapshot=journal.snapshot(intent.before().id);
        if(snapshot==null||!"COMPLETE".equals(snapshot.state)||!plan.snapshotId().equals(snapshot.snapshotId))
            throw new IllegalStateException("MYSQL_DDL_SNAPSHOT_INCOMPLETE");
        authorize.run();
        journal.requireSafeDdlSession("MYSQL_DDL");
        for(var target:targets){
            JsonNode expected=plan.destinations().get(target.id());
            if(expected==null)continue;
            journal.requireSnapshotAcknowledged(target, snapshot, "MYSQL_DDL");
            applyDestination(journal, target, intent, snapshot, expected, authorize);
        }
        Receipt receipt=complete(journal,plan,intent.after(),intent.positionAfter(),requestId);
        if(!intent.requestId().equals(requestId))
            writeReceipt(journal,new Receipt(intent.requestId(),digest,plan,receipt.resumeGeneration()));
        journal.update("DELETE FROM "+journal.table(INTENT)+" WHERE pipeline_id=? AND error_generation=?",
                plan.pipelineId(),generation);
        authorize.run();
        c.commit();
        return Map.of("state","APPLIED","receipt",receipt);
    }

    private static void applyDestination(Session journal, Target target, Intent intent,
            Journal.SnapshotState snapshot, JsonNode expected, Runnable authorize) throws Exception {
        Plan plan = intent.plan();
        try (var participant = journal.openParticipant(target, plan.generation(), true)) {
            boolean committed = participant.alreadyApplied(intent.before(), intent.after());
            JsonNode observed = participant.review(intent.before(), intent.after(), plan.index(), snapshot,
                    plan.deliveredSequence(), true, committed);
            if (!Codec.encode(expected).equals(Codec.encode(observed)))
                throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
            if (committed) {
                participant.rollback();
                return;
            }
            authorize.run();
            participant.requireSafeDdlSession("MYSQL_DDL");
            participant.apply(intent.before(), intent.after(), plan.index(), expected);
            authorize.run();
            participant.commit();
        } catch (java.sql.SQLException unavailable) {
            if (unavailable.getSQLState() != null && unavailable.getSQLState().startsWith("08"))
                throw new IllegalStateException("MYSQL_DDL_TARGET_UNAVAILABLE", unavailable);
            throw unavailable;
        }
    }

    private static Receipt complete(Session journal,Plan plan,TableSchema after,
                                    SourcePosition afterPosition,String requestId)throws Exception{
        journal.update("INSERT INTO "+journal.table("schema")
                        +" (pipeline_id,table_id,schema_version,payload,payload_hash) VALUES (?,?,?,?,?)",
                plan.pipelineId(),after.id,after.version,Codec.encode(after),plan.schemaAfterSha256());
        long resumeGeneration=Math.addExact(plan.failureGeneration(),1);
        journal.update("UPDATE "+journal.table("job")
                        +" SET captured=?,run_state='PAUSED',error_code=?,error_generation=? WHERE pipeline_id=?",
                Codec.encode(afterPosition),"MYSQL_DDL_MIGRATION_APPLIED",resumeGeneration,plan.pipelineId());
        Receipt receipt=new Receipt(requestId,plan.digest(),plan,resumeGeneration);
        writeReceipt(journal,receipt);
        return receipt;
    }

    private static void writeIntent(Session journal,Intent intent)throws Exception{
        journal.executeDdl("CREATE TABLE IF NOT EXISTS "+journal.table(INTENT)
                +" (pipeline_id VARCHAR(128) NOT NULL,error_generation BIGINT NOT NULL,payload TEXT NOT NULL,"
                +"payload_hash VARCHAR(64) NOT NULL,PRIMARY KEY (pipeline_id,error_generation))");
        journal.requirePhysicalEvidenceTable(INTENT);
        String payload=Codec.encode(intent);
        journal.update("INSERT INTO "+journal.table(INTENT)+" (pipeline_id,error_generation,payload,payload_hash) VALUES (?,?,?,?)",
                intent.plan().pipelineId(),intent.plan().failureGeneration(),payload,Codec.sha256(payload));
    }

    private static Intent readIntent(Connection c,Session journal,String pipelineId,long generation)throws Exception{
        journal.requirePhysicalEvidenceTable(INTENT);
        try(var query=c.prepareStatement("SELECT payload,payload_hash FROM "+journal.table(INTENT)
                +" WHERE pipeline_id=? AND error_generation=?")){
            query.setString(1,pipelineId);
            query.setLong(2,generation);
            try(var rows=query.executeQuery()){
                if(!rows.next())throw new IllegalStateException("MYSQL_DDL_INTENT_INVALID");
                String payload=rows.getString(1);
                if(!Codec.sha256(payload).equals(rows.getString(2)))
                    throw new IllegalStateException("MYSQL_DDL_INTENT_INVALID");
                Intent intent=Codec.decode(payload,Intent.class);
                Plan plan=intent.plan();
                if(!pipelineId.equals(plan.pipelineId())||plan.failureGeneration()!=generation
                        ||!plan.schemaBeforeSha256().equals(Codec.sha256(Codec.encode(intent.before())))
                        ||!plan.schemaAfterSha256().equals(Codec.sha256(Codec.encode(intent.after())))
                        ||!plan.checkpointAfterSha256().equals(Codec.sha256(Codec.encode(intent.positionAfter()))))
                    throw new IllegalStateException("MYSQL_DDL_INTENT_INVALID");
                validateApproval(plan.digest(),intent.requestId());
                return intent;
            }
        }
    }

    private static Map<String, TableSchema> byId(List<TableSchema> tables) {
        var result = new TreeMap<String, TableSchema>();
        for (TableSchema table : tables) {
            if (result.putIfAbsent(table.id, table) != null) throw new IllegalStateException("MYSQL_DDL_CATALOG_CHANGED");
        }
        return result;
    }

    private static Receipt readReceipt(Connection c, Session journal, String pipelineId, String requestId) throws Exception {
        String table = journal.table(LEDGER);
        if (!journal.receiptExists(LEDGER)) return null;
        journal.requirePhysicalEvidenceTable(LEDGER);
        try (var query = c.prepareStatement("SELECT payload,payload_hash FROM "+table+" WHERE pipeline_id=? AND request_id=?")) {
            query.setString(1,pipelineId);query.setString(2,requestId);
            try (var result=query.executeQuery()) {
                if (!result.next()) return null;
                String payload=result.getString(1);
                if (!Codec.sha256(payload).equals(result.getString(2))) throw new IllegalStateException("MYSQL_DDL_RECEIPT_INVALID");
                Receipt receipt=Codec.decode(payload,Receipt.class);
                if (!Objects.equals(receipt.requestId(),requestId) || !Objects.equals(receipt.approvedSha256(),receipt.plan().digest())
                        || !pipelineId.equals(receipt.plan().pipelineId()))
                    throw new IllegalStateException("MYSQL_DDL_RECEIPT_INVALID");
                return receipt;
            }
        }
    }

    private static void writeReceipt(Session journal, Receipt receipt) throws Exception {
        String table=journal.table(LEDGER);
        journal.executeDdl("CREATE TABLE IF NOT EXISTS "+table
                +" (pipeline_id VARCHAR(128) NOT NULL,request_id VARCHAR(36) NOT NULL,payload TEXT NOT NULL,"
                +"payload_hash VARCHAR(64) NOT NULL,PRIMARY KEY (pipeline_id,request_id))");
        journal.requirePhysicalEvidenceTable(LEDGER);
        String payload=Codec.encode(receipt);
        journal.update("INSERT INTO "+table+" (pipeline_id,request_id,payload,payload_hash) VALUES (?,?,?,?)",
                receipt.plan().pipelineId(),receipt.requestId(),payload,Codec.sha256(payload));
    }
}

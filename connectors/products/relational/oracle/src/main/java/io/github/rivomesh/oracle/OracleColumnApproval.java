package io.github.rivomesh.oracle;

import io.github.rivomesh.api.SourceRecoveryApprovalProvider;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.api.SourcePosition;
import java.util.Map;

/** Applies one reviewed nullable Oracle column addition to PostgreSQL with its journal in the same database. */
public final class OracleColumnApproval implements SourceRecoveryApprovalProvider {
    private static final String LEDGER="approved_oracle_column";
    private static final String BLOCKED="ORACLE_REDO_DDL_REQUIRES_PLAN";

    public record Plan(String pipeline,String fingerprint,String generation,long epoch,long failureGeneration,long sequence,
                       String snapshotId,String owner,String table,String column,int precision,int scale,
                       String eventScn,String closedScn,String eventSha256,String sourceBeforeSha256,String sourceAfterSha256,
                       String schemaBeforeSha256,String schemaAfterSha256,int schemaVersion,
                       Map<String,ColumnCut> destinations,
                       @JsonInclude(JsonInclude.Include.NON_NULL) String oracleType){
        public String digest(){return Codec.sha256(Codec.encode(this));}
    }
    public record Receipt(String requestId,String approvedSha256,Plan plan,long resumeGeneration){}

    @Override public Profile profile() {
        return new Profile("ORACLE_COLUMN_APPLY", "ORACLE_DDL", "ORACLE_DDL_SHARED_POSTGRESQL_REQUIRED",
                "ORACLE_DDL_MIGRATION_APPLIED", true, "[A-Za-z0-9_-]{8,128}", "ORACLE_DDL_APPROVAL_REQUIRED", "oracleColumnReviewAvailable");
    }

    @Override public Map<String,Object> operate(ApprovalContext context, long failureGeneration, String approved,
                                                String requestId, Runnable authorize) throws Exception {
        boolean applying = approved != null;
        context.beginRecovery();
        var c = context.connection();
        var state=context.lockedJob();
        String generation=(String)state.get("generation");
        if(!context.fingerprint().equals(state.get("fingerprint")))throw rejected("JOURNAL_IDENTITY_MISMATCH");
        if(applying){
            var stored=receipt(context,requestId);
            if(stored!=null){
                if(!approved.equals(stored.approvedSha256())||failureGeneration!=stored.plan().failureGeneration()
                        ||!generation.equals(stored.plan().generation()))throw rejected("ORACLE_DDL_REQUEST_CONFLICT");
                authorize.run();
                c.rollback();
                return Map.of("state","APPLIED","receipt",stored);
            }
        }
        if(!"ERROR".equals(state.get("state"))||state.get("owner")!=null
                ||!BLOCKED.equals(state.get("errorCode"))||failureGeneration!=(long)state.get("errorGeneration"))
            throw rejected("ORACLE_DDL_CAPTURE_CUT_CHANGED");
        long sequence=(long)state.get("next")-1;
        context.requireDrained(sequence,state,"ORACLE_DDL");
        var checkpoint=Codec.decode((String)state.get("captured"),SourcePosition.class);
        var review = context.failureEvidence(BLOCKED, failureGeneration, checkpoint);
        if (!(review.get("blockedArchiveEvent") instanceof Map<?, ?> evidence) || evidence.get("event") == null)
            throw rejected("ORACLE_DDL_ORIGINAL_EVENT_UNAVAILABLE");
        Object event=evidence.get("event");
        var change=context.archivedColumn(failureGeneration,generation,checkpoint,event);
        var before=change.before();
        var after=change.after();
        var snapshot=context.snapshot(before.id);
        if(snapshot==null||!"COMPLETE".equals(snapshot.state))throw rejected("ORACLE_DDL_SNAPSHOT_INCOMPLETE");
        var targets = context.reviewColumnTargets(before, after, snapshot, sequence, generation, applying, "ORACLE_DDL");
        var destinations = targets.cuts();
        if (destinations.isEmpty()) throw rejected("ORACLE_DDL_TABLE_NOT_CAPTURED");
        var plan=new Plan(context.pipelineId(),context.fingerprint(),generation,(long)state.get("epoch"),failureGeneration,
                sequence,snapshot.snapshotId,before.database,before.name,change.column(),change.precision(),change.scale(),
                Codec.JSON.valueToTree(event).path("eventScn").asText(),change.position().getPayload().get("scn"),(String)evidence.get("fingerprint"),hash(checkpoint),hash(change.position()),
                hash(before),hash(after),after.version,Map.copyOf(destinations),change.nativeType());
        if(!applying){
            c.rollback();
            return Map.of("state","REVIEWED","plan",plan,"sha256",plan.digest());
        }
        if(!approved.equals(plan.digest()))throw rejected("ORACLE_DDL_APPROVED_PLAN_CHANGED");
        authorize.run();
        context.requireSafeDdlSession("ORACLE_DDL");
        targets.apply();
        execute(context,"INSERT INTO "+context.table("schema")
                        +" (pipeline_id,table_id,schema_version,payload,payload_hash) VALUES (?,?,?,?,?)",
                plan.pipeline(),after.id,after.version,Codec.encode(after),plan.schemaAfterSha256());
        long resumeGeneration=Math.addExact(failureGeneration,1);
        execute(context,"UPDATE "+context.table("job")
                        +" SET captured=?,run_state='PAUSED',error_code='ORACLE_DDL_MIGRATION_APPLIED',error_generation=? WHERE pipeline_id=?",
                Codec.encode(change.position()),resumeGeneration,plan.pipeline());
        var receipt=new Receipt(requestId,approved,plan,resumeGeneration);
        context.executeDdl("CREATE TABLE IF NOT EXISTS "+context.table(LEDGER)
                +" (pipeline_id VARCHAR(128) NOT NULL,request_id VARCHAR(128) NOT NULL,payload TEXT NOT NULL,"
                +"payload_hash VARCHAR(64) NOT NULL,PRIMARY KEY(pipeline_id,request_id))");
        execute(context,"INSERT INTO "+context.table(LEDGER)+" VALUES (?,?,?,?)",
                plan.pipeline(),requestId,Codec.encode(receipt),hash(receipt));
        authorize.run();
        c.commit();
        return Map.of("state","APPLIED","receipt",receipt);
    }

    @Override public void restore(ReadContext context, SourceAdapter source, SourcePosition checkpoint, String generation) {}

    private static void execute(ReadContext context, String sql, Object... parameters) throws Exception {
        try (var statement = context.connection().prepareStatement(sql)) {
            for (int i = 0; i < parameters.length; i++) statement.setObject(i + 1, parameters[i]);
            statement.executeUpdate();
        }
    }

    private static Receipt receipt(ReadContext context,String request)throws Exception{
        if (!context.receiptExists(LEDGER)) return null;
        context.requirePhysicalEvidenceTable(LEDGER);
        try(var query=context.connection().prepareStatement("SELECT payload,payload_hash FROM "+context.table(LEDGER)
                +" WHERE pipeline_id=? AND request_id=?")){
            query.setString(1,context.pipelineId());
            query.setString(2,request);
            try(var row=query.executeQuery()){
                if(!row.next())return null;
                String json=row.getString(1);
                if(json==null||json.length()>131072||!Codec.sha256(json).equals(row.getString(2)))
                    throw rejected("ORACLE_DDL_RECEIPT_CHANGED");
                var stored=Codec.decode(json,Receipt.class);
                if(!request.equals(stored.requestId())||!context.pipelineId().equals(stored.plan().pipeline())
                        ||!stored.plan().digest().equals(stored.approvedSha256())||!hash(stored).equals(row.getString(2)))
                    throw rejected("ORACLE_DDL_RECEIPT_CHANGED");
                return stored;
            }
        }
    }

    private static String hash(Object value){return Codec.sha256(Codec.encode(value));}
    private static IllegalStateException rejected(String code){return new IllegalStateException(code);}
}

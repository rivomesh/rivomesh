package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PostgresqlCapture;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SourceRecoveryApprovalProvider;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

/** Binds approval to one retained native TRUNCATE and replays its entire original WAL transaction. */
public final class PostgresTruncateApproval implements SourceRecoveryApprovalProvider {
    private static final String LEDGER = "approved_postgres_truncate";
    static final String PREFIX = "POSTGRESQL_TRUNCATE";
    private static final int MAX_APPROVAL_LENGTH = 65536;

    @Override public Profile profile() {
        return new Profile("POSTGRES_TRUNCATE_APPROVE", PREFIX, PREFIX + "_SHARED_POSTGRESQL_REQUIRED",
                PREFIX + "_APPROVED");
    }

    public record RelationCut(long relationOid,String tableId,String schemaSha256,String snapshotId,
                              Map<String,String> destinations) {}

    public record Plan(String pipeline,String generation,String fingerprint,long failureGeneration,long epoch,
                       long acknowledgedSequence,String tableId,String schemaSha256,String snapshotId,
                       PostgresTruncateEvidence event,Map<String,String> destinations,
                       @JsonInclude(JsonInclude.Include.NON_NULL) List<RelationCut> relationCuts) {
        public String digest(){return Codec.sha256(Codec.encode(this));}

        public List<RelationCut> orderedCuts(){
            if(relationCuts!=null)return relationCuts;
            if(event.relations().size()!=1)throw new IllegalStateException(PREFIX+"_APPROVAL_INVALID");
            return List.of(new RelationCut(event.relations().getFirst().relationOid(),
                    tableId,schemaSha256,snapshotId,destinations));
        }

        public PostgresTruncateProof captureProof() {
            return new PostgresTruncateProof(event, digest(), orderedCuts().stream().map(cut ->
                    new PostgresTruncateProof.RelationCut(cut.relationOid(), cut.tableId(), cut.schemaSha256(),
                            cut.snapshotId(), cut.destinations())).toList());
        }
    }

    public record Approval(String requestId,Plan plan,long resumeGeneration) {}

    @Override
    public Map<String, Object> operate(ApprovalContext context, long errorGeneration,
                                       String digest, String requestId, Runnable authorize) throws Exception {
        Connection c = context.connection();
        openSession(c);
        var job=context.lockedJob();
        String generation=(String)job.get("generation");
        if(requestId!=null){
            Approval previous=read(context,"request_id",requestId);
            if(previous!=null){
                authorize.run();
                if(!digest.equals(previous.plan().digest())||errorGeneration!=previous.plan().failureGeneration()
                        ||!generation.equals(previous.plan().generation())
                        ||!context.fingerprint().equals(previous.plan().fingerprint()))
                    throw new IllegalStateException(PREFIX+"_REQUEST_CONFLICT");
                c.rollback();
                return Map.of("state","REPLAYED","approval",previous);
            }
        }
        if(!"ERROR".equals(job.get("state"))||job.get("owner")!=null
                ||!PostgresTruncateEvidence.FAILURE_CODE.equals(job.get("errorCode"))
                ||errorGeneration!=(long)job.get("errorGeneration"))
            throw new IllegalStateException(PREFIX+"_CUT_CHANGED");
        SourcePosition checkpoint=Codec.decode((String)job.get("captured"),SourcePosition.class);
        var observed=context.failureEvidence(PostgresTruncateEvidence.FAILURE_CODE,errorGeneration,checkpoint)
                .get("blockedTruncateEvent");
        if(!(observed instanceof Map<?,?> review)||!(review.get("event") instanceof PostgresTruncateEvidence event))
            throw new IllegalStateException(PREFIX+"_EVIDENCE_REQUIRED");
        long sequence=(long)job.get("next")-1;
        context.requireDrained(sequence,job,PREFIX);
        var schemas=new java.util.HashMap<String,TableSchema>();
        for(var table:context.currentSchemas())schemas.put(table.id,table);
        var snapshots=new LinkedHashMap<TableSchema,Journal.SnapshotState>();
        for(var relation:event.relations()){
            var table=relation.recordedNamespace()==null?null:schemas.get(
                    TableSchema.identity(context.sourceDatabase(),relation.recordedNamespace(),relation.recordedRelation()));
            if(table==null)throw new IllegalStateException(PREFIX+"_RELATION_UNKNOWN");
            if(table.primaryKey.isEmpty())throw new IllegalStateException(PREFIX+"_PRIMARY_KEY_REQUIRED");
            var snapshot=context.snapshot(table.id);
            if(snapshot==null||!"COMPLETE".equals(snapshot.state))
                throw new IllegalStateException(PREFIX+"_SNAPSHOT_INCOMPLETE");
            snapshots.put(table,snapshot);
        }
        var destinationsByTable=context.reviewTruncateTargets(snapshots,sequence,generation,event.restartIdentity(),PREFIX);
        var cuts=new ArrayList<RelationCut>();
        int offset=0;
        for(var entry:snapshots.entrySet()){
            var table=entry.getKey();
            var destinations=destinationsByTable.get(table.id);
            if(destinations.isEmpty())throw new IllegalStateException(PREFIX+"_RELATION_UNKNOWN");
            cuts.add(new RelationCut(event.relations().get(offset++).relationOid(),table.id,
                    Codec.sha256(Codec.encode(table)),entry.getValue().snapshotId,destinations));
        }
        boolean single=cuts.size()==1;
        var first=cuts.getFirst();
        Plan plan=new Plan(context.pipelineId(),generation,context.fingerprint(),errorGeneration,(long)job.get("epoch"),
                sequence,single?first.tableId():null,single?first.schemaSha256():null,
                single?first.snapshotId():null,event,single?first.destinations():null,
                single?null:List.copyOf(cuts));
        if(Codec.encode(new Approval("00000000-0000-0000-0000-000000000000",plan,Math.addExact(errorGeneration,1))).length()>MAX_APPROVAL_LENGTH)
            throw new IllegalStateException(PREFIX+"_APPROVAL_TOO_LARGE");
        context.verifyDeadline();
        if(digest==null){
            c.rollback();
            return Map.of("state","REVIEWED","plan",plan,"sha256",plan.digest());
        }
        if(!digest.equals(plan.digest()))throw new IllegalStateException(PREFIX+"_APPROVAL_CHANGED");
        authorize.run();
        long resume=Math.addExact(errorGeneration,1);
        Approval approval=new Approval(requestId,plan,resume);
        context.requireSafeDdlSession(PREFIX);
        context.executeDdl("CREATE TABLE IF NOT EXISTS "+context.table(LEDGER)+" (pipeline_id VARCHAR(128) NOT NULL,"
                +" request_id VARCHAR(36) NOT NULL, checkpoint_hash VARCHAR(64) NOT NULL,"
                +" payload TEXT NOT NULL, payload_hash VARCHAR(64) NOT NULL,"
                +" PRIMARY KEY (pipeline_id,request_id), UNIQUE (pipeline_id,checkpoint_hash))");
        context.requirePhysicalEvidenceTable(LEDGER);
        String payload=Codec.encode(approval);
        execute(c,"INSERT INTO "+context.table(LEDGER)
                        +" (pipeline_id,request_id,checkpoint_hash,payload,payload_hash) VALUES (?,?,?,?,?)",
                context.pipelineId(),requestId,event.checkpointSha256(),payload,Codec.sha256(payload));
        execute(c,"UPDATE "+context.table("job")
                        +" SET run_state='PAUSED',error_code=?,error_generation=? WHERE pipeline_id=?",
                PREFIX+"_APPROVED",resume,context.pipelineId());
        context.verifyDeadline();
        authorize.run();
        c.commit();
        return Map.of("state","APPROVED","approval",approval);
    }

    @Override public void restore(ReadContext context, SourceAdapter source, SourcePosition captured,
                                   String generation) throws Exception {
        if (!(source instanceof PostgresqlCapture capture)) return;
        if (context == null || captured == null) {
            capture.approveTruncate(null);
            return;
        }
        Approval result = read(context, "checkpoint_hash", Codec.sha256(Codec.encode(captured)));
        if (result == null) {
            capture.approveTruncate(null);
            return;
        }
        Plan plan = result.plan();
        if (!generation.equals(plan.generation()) || !context.fingerprint().equals(plan.fingerprint())
                || !PostgresTruncateEvidence.binds(plan.event(), captured))
            throw new IllegalStateException(PREFIX + "_APPROVAL_INVALID");
        capture.approveTruncate(plan.captureProof());
    }

    static void openSession(Connection c) throws Exception {
        c.setAutoCommit(false);
        try (var statement = c.createStatement()) {
            statement.execute("SET LOCAL search_path TO pg_catalog");
            statement.execute("SET LOCAL row_security TO off");
            statement.execute("SET LOCAL statement_timeout TO '30s'");
            statement.execute("SET LOCAL idle_in_transaction_session_timeout TO '30s'");
            statement.execute("SET LOCAL lock_timeout TO '2s'");
        }
    }

    private static void execute(Connection c, String sql, Object ... parameters) throws Exception {
        try (var statement = c.prepareStatement(sql)) {
            for (int index = 0; index < parameters.length; index++)
                statement.setObject(index + 1, parameters[index]);
            statement.executeUpdate();
        }
    }

    private static Approval read(ReadContext context,String column,String value)throws Exception{
        Connection c=context.connection();
        String table=context.table(LEDGER);
        try(var exists=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){
            exists.setString(1,table);
            try(var rows=exists.executeQuery()){
                if(!rows.next()||!rows.getBoolean(1))return null;
            }
        }
        context.requirePhysicalEvidenceTable(LEDGER);
        try(var query=c.prepareStatement("SELECT request_id,checkpoint_hash,payload,payload_hash FROM "+table
                +" WHERE pipeline_id=? AND "+column+"=?")){
            query.setQueryTimeout(5);
            query.setString(1,context.pipelineId());
            query.setString(2,value);
            try(var rows=query.executeQuery()){
                if(!rows.next())return null;
                String request=rows.getString(1),checkpoint=rows.getString(2),payload=rows.getString(3);
                if(payload==null||payload.length()>MAX_APPROVAL_LENGTH||!Codec.sha256(payload).equals(rows.getString(4)))
                    throw new IllegalStateException(PREFIX+"_APPROVAL_INVALID");
                Approval approval=Codec.decode(payload,Approval.class);
                Plan plan=approval.plan();
                if(!request.equals(approval.requestId())||!context.pipelineId().equals(plan.pipeline())
                        ||!checkpoint.equals(plan.event().checkpointSha256())||rows.next()
                        ||approval.resumeGeneration()!=plan.failureGeneration()+1)
                    throw new IllegalStateException(PREFIX+"_APPROVAL_INVALID");
                return approval;
            }
        }
    }
}

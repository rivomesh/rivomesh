package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/** Binds approval to one retained native TRUNCATE and replays its entire original WAL transaction. */
public final class PostgresTruncateRecovery {
    private static final String LEDGER="approved_postgres_truncate";
    private static final String PREFIX="POSTGRESQL_TRUNCATE";
    private static final int MAX_APPROVAL_LENGTH=65536;
    public static final String PROOF=Change.POSTGRESQL_TRUNCATE_APPROVAL;
    public static final String SOURCE_RESTART_IDENTITY=PostgresTruncateProof.SOURCE_RESTART_IDENTITY;

    private PostgresTruncateRecovery(){}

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

    public static boolean supports(PipelineConfig config){
        return "POSTGRESQL".equals(config.effectiveSourceType())&&"EXTERNAL".equals(config.journal.mode)
                &&config.journal.product==TargetProduct.POSTGRESQL
                &&config.targets.stream().allMatch(target->target.product==TargetProduct.POSTGRESQL
                    &&config.journal.url.equals(target.url)&&config.journal.username.equals(target.username));
    }

    public static Map<String,Object> review(PipelineConfig config,long errorGeneration)throws Exception{
        return operate(config,errorGeneration,null,null,null);
    }

    public static Map<String,Object> approve(PipelineConfig config,long errorGeneration,String digest,
                                             String requestId)throws Exception{
        return approve(config,errorGeneration,digest,requestId,()->{});
    }

    public static Map<String,Object> approve(PipelineConfig config,long errorGeneration,String digest,
                                             String requestId,Runnable authorize)throws Exception{
        validateApproval(digest,requestId);
        return operate(config,errorGeneration,digest,requestId,java.util.Objects.requireNonNull(authorize));
    }

    public static void validateApproval(String digest,String requestId){
        if(!PostgresRelationEvidence.hash(digest)||requestId==null
                ||!requestId.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
            throw new IllegalArgumentException(PREFIX+"_APPROVAL_INVALID");
    }

    private static Map<String,Object> operate(PipelineConfig config,long errorGeneration,String digest,
                                               String requestId,Runnable authorize)throws Exception{
        if(!supports(config))throw new IllegalStateException(PREFIX+"_SHARED_POSTGRESQL_REQUIRED");
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings());
            Connection c=journal.connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,30000)){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            JdbcMysqlSchemaMigration.ddlSession(c,false);
            var job=journal.locked(c);
            String generation=(String)job.get("generation");
            if(requestId!=null){
                Approval previous=read(c,journal,"request_id",requestId);
                if(previous!=null){
                    authorize.run();
                    if(!digest.equals(previous.plan().digest())||errorGeneration!=previous.plan().failureGeneration()
                            ||!generation.equals(previous.plan().generation())
                            ||!config.fingerprint().equals(previous.plan().fingerprint()))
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
            var observed=journal.postgresTruncateEvidence(errorGeneration,checkpoint);
            if(!(observed.get("event") instanceof PostgresTruncateEvidence event))
                throw new IllegalStateException(PREFIX+"_EVIDENCE_REQUIRED");
            long sequence=(long)job.get("next")-1;
            JdbcMysqlSchemaMigration.requireDrained(c,journal,config.targets,sequence,job,PREFIX);
            var schemas=new java.util.HashMap<String,TableSchema>();
            for(var table:journal.currentSchemas(c))schemas.put(table.id,table);
            var snapshots=new LinkedHashMap<TableSchema,Journal.SnapshotState>();
            var destinationsByTable=new TreeMap<String,Map<String,String>>();
            for(var relation:event.relations()){
                var table=relation.recordedNamespace()==null?null:schemas.get(
                        TableSchema.identity(config.source.database,relation.recordedNamespace(),relation.recordedRelation()));
                if(table==null)throw new IllegalStateException(PREFIX+"_RELATION_UNKNOWN");
                if(table.primaryKey.isEmpty())throw new IllegalStateException(PREFIX+"_PRIMARY_KEY_REQUIRED");
                var snapshot=journal.snapshot(c,"source",table.id,true);
                if(snapshot==null||!"COMPLETE".equals(snapshot.state))
                    throw new IllegalStateException(PREFIX+"_SNAPSHOT_INCOMPLETE");
                snapshots.put(table,snapshot);
                destinationsByTable.put(table.id,new TreeMap<>());
            }
            for(var target:config.targets.stream().sorted(java.util.Comparator.comparing(t->t.id)).toList()){
                var projected=new LinkedHashMap<TableSchema,String>();
                for(var entry:snapshots.entrySet()){
                    if(!target.includes(entry.getKey()))continue;
                    var snapshot=entry.getValue();
                    JdbcMysqlSchemaMigration.requireSnapshotAcknowledged(c,journal,target.id,snapshot,PREFIX);
                    projected.put(entry.getKey(),snapshot.snapshotId);
                }
                if(projected.isEmpty())continue;
                JdbcSink sink=JdbcSink.reviewedMysqlDdl(config.targetSettings(target,generation),c);
                sink.reviewPostgresTruncate(c,projected,sequence,event.restartIdentity()).forEach((tableId,cut)->
                        destinationsByTable.get(tableId).put(target.id,cut));
            }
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
            Plan plan=new Plan(config.pipelineId,generation,config.fingerprint(),errorGeneration,(long)job.get("epoch"),
                    sequence,single?first.tableId():null,single?first.schemaSha256():null,
                    single?first.snapshotId():null,event,single?first.destinations():null,
                    single?null:List.copyOf(cuts));
            if(Codec.encode(new Approval("00000000-0000-0000-0000-000000000000",plan,Math.addExact(errorGeneration,1))).length()>MAX_APPROVAL_LENGTH)
                throw new IllegalStateException(PREFIX+"_APPROVAL_TOO_LARGE");
            guard.verify();
            if(digest==null){
                c.rollback();
                return Map.of("state","REVIEWED","plan",plan,"sha256",plan.digest());
            }
            if(!digest.equals(plan.digest()))throw new IllegalStateException(PREFIX+"_APPROVAL_CHANGED");
            authorize.run();
            long resume=Math.addExact(errorGeneration,1);
            Approval approval=new Approval(requestId,plan,resume);
            PostgresUniqueRestoreEvidence.requireSafeDdlSession(c,PREFIX);
            journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+journal.table(LEDGER)+" (pipeline_id VARCHAR(128) NOT NULL,"
                    +" request_id VARCHAR(36) NOT NULL, checkpoint_hash VARCHAR(64) NOT NULL,"
                    +" payload TEXT NOT NULL, payload_hash VARCHAR(64) NOT NULL,"
                    +" PRIMARY KEY (pipeline_id,request_id), UNIQUE (pipeline_id,checkpoint_hash))");
            journal.requirePhysicalEvidenceTable(c,LEDGER);
            String payload=Codec.encode(approval);
            JdbcJournal.execute(c,"INSERT INTO "+journal.table(LEDGER)
                            +" (pipeline_id,request_id,checkpoint_hash,payload,payload_hash) VALUES (?,?,?,?,?)",
                    config.pipelineId,requestId,event.checkpointSha256(),payload,Codec.sha256(payload));
            JdbcJournal.execute(c,"UPDATE "+journal.table("job")
                            +" SET run_state='PAUSED',error_code=?,error_generation=? WHERE pipeline_id=?",
                    PREFIX+"_APPROVED",resume,config.pipelineId);
            guard.verify();
            authorize.run();
            c.commit();
            return Map.of("state","APPROVED","approval",approval);
        }
    }

    public static Plan pending(PipelineConfig config,JdbcJournal journal,SourcePosition captured,
                               String generation)throws Exception{
        if(!supports(config)||captured==null)return null;
        try(Connection c=journal.connect()){
            Approval result=read(c,journal,"checkpoint_hash",Codec.sha256(Codec.encode(captured)));
            if(result==null)return null;
            Plan plan=result.plan();
            if(!generation.equals(plan.generation())||!config.fingerprint().equals(plan.fingerprint())
                    ||!PostgresTruncateEvidence.binds(plan.event(),captured))
                throw new IllegalStateException(PREFIX+"_APPROVAL_INVALID");
            return plan;
        }
    }

    private static Approval read(Connection c,JdbcJournal journal,String column,String value)throws Exception{
        String table=journal.table(LEDGER);
        try(var exists=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){
            exists.setString(1,table);
            try(var rows=exists.executeQuery()){
                if(!rows.next()||!rows.getBoolean(1))return null;
            }
        }
        journal.requirePhysicalEvidenceTable(c,LEDGER);
        try(var query=c.prepareStatement("SELECT request_id,checkpoint_hash,payload,payload_hash FROM "+table
                +" WHERE pipeline_id=? AND "+column+"=?")){
            query.setQueryTimeout(5);
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,value);
            try(var rows=query.executeQuery()){
                if(!rows.next())return null;
                String request=rows.getString(1),checkpoint=rows.getString(2),payload=rows.getString(3);
                if(payload==null||payload.length()>MAX_APPROVAL_LENGTH||!Codec.sha256(payload).equals(rows.getString(4)))
                    throw new IllegalStateException(PREFIX+"_APPROVAL_INVALID");
                Approval approval=Codec.decode(payload,Approval.class);
                Plan plan=approval.plan();
                if(!request.equals(approval.requestId())||!journal.settings.pipelineId.equals(plan.pipeline())
                        ||!checkpoint.equals(plan.event().checkpointSha256())||rows.next()
                        ||approval.resumeGeneration()!=plan.failureGeneration()+1)
                    throw new IllegalStateException(PREFIX+"_APPROVAL_INVALID");
                return approval;
            }
        }
    }
}

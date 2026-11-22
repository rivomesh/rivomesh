package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.OracleColumnTransition;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import java.sql.Connection;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** Applies one reviewed nullable Oracle column addition to PostgreSQL with its journal in the same database. */
public final class JdbcOracleColumnMigration {
    private static final String LEDGER="approved_oracle_column";
    private static final String BLOCKED="ORACLE_REDO_DDL_REQUIRES_PLAN";

    public record Plan(String pipeline,String fingerprint,String generation,long epoch,long failureGeneration,long sequence,
                       String snapshotId,String owner,String table,String column,int precision,int scale,
                       String eventScn,String closedScn,String eventSha256,String sourceBeforeSha256,String sourceAfterSha256,
                       String schemaBeforeSha256,String schemaAfterSha256,int schemaVersion,
                       Map<String,JdbcMysqlSchemaMigration.Destination> destinations,
                       @JsonInclude(JsonInclude.Include.NON_NULL) String oracleType){
        public String digest(){return Codec.sha256(Codec.encode(this));}
    }
    public record Receipt(String requestId,String approvedSha256,Plan plan,long resumeGeneration){}

    private JdbcOracleColumnMigration(){}

    public static boolean supports(PipelineConfig config){
        return "ORACLE".equals(config.effectiveSourceType())&&"EXTERNAL".equals(config.journal.mode)
                &&config.journal.product==TargetProduct.POSTGRESQL&&!config.targets.isEmpty()
                &&config.targets.stream().allMatch(target->target.product==TargetProduct.POSTGRESQL
                    &&Objects.equals(config.journal.url,target.url)&&Objects.equals(config.journal.username,target.username)
                    &&Objects.equals(config.journal.password,target.password));
    }

    public static Map<String,Object> review(PipelineConfig config,long failureGeneration)throws Exception{
        return operate(config,failureGeneration,null,null,()->{});
    }

    public static Map<String,Object> apply(PipelineConfig config,long failureGeneration,String approved,
                                           String requestId,Runnable authorize)throws Exception{
        validateApproval(approved,requestId);
        return operate(config,failureGeneration,approved,requestId,authorize);
    }

    public static void validateApproval(String approved,String requestId){
        if(approved==null||!approved.matches("[a-f0-9]{64}")||requestId==null||!requestId.matches("[A-Za-z0-9_-]{8,128}"))
            throw new IllegalArgumentException("ORACLE_DDL_APPROVAL_REQUIRED");
    }

    private static Map<String,Object> operate(PipelineConfig config,long failureGeneration,String approved,
                                             String requestId,Runnable authorize)throws Exception{
        if(!supports(config))throw rejected("ORACLE_DDL_SHARED_POSTGRESQL_REQUIRED");
        boolean applying=approved!=null;
        var targets=config.targets.stream().sorted(Comparator.comparing(target->target.id)).toList();
        try(var journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            try(var c=journal.connect()){
                JdbcMysqlSchemaMigration.ddlSession(c,true);
                var state=journal.locked(c);
                String generation=(String)state.get("generation");
                if(!config.fingerprint().equals(state.get("fingerprint")))throw rejected("JOURNAL_IDENTITY_MISMATCH");
                if(applying){
                    var stored=receipt(c,journal,requestId);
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
                JdbcMysqlSchemaMigration.requireDrained(c,journal,targets,sequence,state,"ORACLE_DDL");
                var checkpoint=Codec.decode((String)state.get("captured"),SourcePosition.class);
                var evidence=journal.oracleDdlEvidence(failureGeneration,checkpoint);
                if(!(evidence.get("event") instanceof OracleDdlEvidence event))throw rejected("ORACLE_DDL_ORIGINAL_EVENT_UNAVAILABLE");
                var change=OracleColumnTransition.inspect(config,generation,checkpoint,journal.dependencies(),journal.currentSchemas(c),event);
                var before=change.before();
                var after=change.after();
                var snapshot=journal.snapshot(c,"source",before.id,true);
                if(snapshot==null||!"COMPLETE".equals(snapshot.state))throw rejected("ORACLE_DDL_SNAPSHOT_INCOMPLETE");
                var destinations=new TreeMap<String,JdbcMysqlSchemaMigration.Destination>();
                var sinks=new TreeMap<String,JdbcSink>();
                for(var target:targets){
                    if(!target.mappings.containsKey(before.database))continue;
                    JdbcMysqlSchemaMigration.requireSnapshotAcknowledged(c,journal,target.id,snapshot,"ORACLE_DDL");
                    var sink=JdbcSink.reviewedMysqlDdl(config.targetSettings(target,generation),c);
                    destinations.put(target.id,sink.lockReviewedMysqlDdl(c,before,after,null,snapshot,sequence,applying,false,false));
                    sinks.put(target.id,sink);
                }
                if(destinations.isEmpty())throw rejected("ORACLE_DDL_TABLE_NOT_CAPTURED");
                var plan=new Plan(config.pipelineId,config.fingerprint(),generation,(long)state.get("epoch"),failureGeneration,
                        sequence,snapshot.snapshotId,before.database,before.name,change.column(),change.precision(),change.scale(),
                        event.eventScn(),change.position().getPayload().get("scn"),(String)evidence.get("fingerprint"),hash(checkpoint),hash(change.position()),
                        hash(before),hash(after),after.version,Map.copyOf(destinations),change.oracleType());
                if(!applying){
                    c.rollback();
                    return Map.of("state","REVIEWED","plan",plan,"sha256",plan.digest());
                }
                if(!approved.equals(plan.digest()))throw rejected("ORACLE_DDL_APPROVED_PLAN_CHANGED");
                authorize.run();
                PostgresUniqueRestoreEvidence.requireSafeDdlSession(c,"ORACLE_DDL");
                for(var sink:sinks.entrySet())
                    sink.getValue().applyReviewedMysqlDdl(c,before,after,null,destinations.get(sink.getKey()));
                JdbcJournal.execute(c,"INSERT INTO "+journal.table("schema")
                                +" (pipeline_id,table_id,schema_version,payload,payload_hash) VALUES (?,?,?,?,?)",
                        plan.pipeline(),after.id,after.version,Codec.encode(after),plan.schemaAfterSha256());
                long resumeGeneration=Math.addExact(failureGeneration,1);
                JdbcJournal.execute(c,"UPDATE "+journal.table("job")
                                +" SET captured=?,run_state='PAUSED',error_code='ORACLE_DDL_MIGRATION_APPLIED',error_generation=? WHERE pipeline_id=?",
                        Codec.encode(change.position()),resumeGeneration,plan.pipeline());
                var receipt=new Receipt(requestId,approved,plan,resumeGeneration);
                journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+journal.table(LEDGER)
                        +" (pipeline_id VARCHAR(128) NOT NULL,request_id VARCHAR(128) NOT NULL,payload TEXT NOT NULL,"
                        +"payload_hash VARCHAR(64) NOT NULL,PRIMARY KEY(pipeline_id,request_id))");
                JdbcJournal.execute(c,"INSERT INTO "+journal.table(LEDGER)+" VALUES (?,?,?,?)",
                        plan.pipeline(),requestId,Codec.encode(receipt),hash(receipt));
                authorize.run();
                c.commit();
                return Map.of("state","APPLIED","receipt",receipt);
            }
        }
    }

    private static Receipt receipt(Connection c,JdbcJournal journal,String request)throws Exception{
        try(var probe=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){
            probe.setString(1,journal.table(LEDGER));
            try(var row=probe.executeQuery()){
                if(!row.next()||!row.getBoolean(1))return null;
            }
        }
        journal.requirePhysicalEvidenceTable(c,LEDGER);
        try(var query=c.prepareStatement("SELECT payload,payload_hash FROM "+journal.table(LEDGER)
                +" WHERE pipeline_id=? AND request_id=?")){
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,request);
            try(var row=query.executeQuery()){
                if(!row.next())return null;
                String json=row.getString(1);
                if(json==null||json.length()>131072||!Codec.sha256(json).equals(row.getString(2)))
                    throw rejected("ORACLE_DDL_RECEIPT_CHANGED");
                var stored=Codec.decode(json,Receipt.class);
                if(!request.equals(stored.requestId())||!journal.settings.pipelineId.equals(stored.plan().pipeline())
                        ||!stored.plan().digest().equals(stored.approvedSha256())||!hash(stored).equals(row.getString(2)))
                    throw rejected("ORACLE_DDL_RECEIPT_CHANGED");
                return stored;
            }
        }
    }

    private static String hash(Object value){return Codec.sha256(Codec.encode(value));}
    private static IllegalStateException rejected(String code){return new IllegalStateException(code);}
}

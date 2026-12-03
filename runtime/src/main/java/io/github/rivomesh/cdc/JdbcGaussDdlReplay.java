package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.GaussDbDdlBatch;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Replays an approved GaussDB batch with a durable local intent and transactional PostgreSQL DDL. */
public final class JdbcGaussDdlReplay {
    public static final String REQUIRED = "GAUSSDB_DDL_REQUIRES_PLAN";
    public static final String PENDING = "GAUSSDB_DDL_MIGRATION_PENDING";
    public static final String APPLIED = "GAUSSDB_DDL_MIGRATION_APPLIED";
    private static final String LEDGER = "gauss_ddl_replay";
    private static final Set<String> BLOCKED = Set.of(REQUIRED,"SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN","GAUSSDB_CDC_FRAME_INVALID");

    public record Plan(String pipelineId, String fingerprint, String generation, long epoch, long failureGeneration,
                       long sequence, String snapshotId, String checkpointBefore, String checkpointAfter,
                       String boundaryDigest, String checkpointBeforeDigest, String checkpointAfterDigest,
                       String schemaBefore, String schemaAfter,
                       GaussDbDdlBatch.Change change, GaussDbDdlBatch.Rows rows,
                       Map<String,JdbcSink.GaussDdlDestination> destinations,
                       @JsonInclude(JsonInclude.Include.NON_NULL) List<ColumnPlan> columnBatch) {
        public String digest() { return hash(this); }
    }

    public record ColumnPlan(GaussDbDdlBatch.Change change, String schemaBefore, String schemaAfter,
                             String snapshotId, JdbcSink.GaussDdlDestination destination) {}

    record Intent(String request, Plan plan, TableSchema before, TableSchema after, SourcePosition position, boolean automatic,
                  @JsonInclude(JsonInclude.Include.NON_NULL) List<GaussDbDdlBatch.ColumnChange> columns) {}
    private record Stored(Intent intent, boolean applied) {}

    private JdbcGaussDdlReplay() {}

    public static boolean supports(PipelineConfig config) {
        return GaussDbDdlBatch.supports(config) && LocalJournalNamespaceMigration.supportsManaged(config)
                && config.targets.size() == 1 && config.targets.getFirst().product == TargetProduct.POSTGRESQL;
    }

    public static boolean canReview(PipelineConfig config, String code) {
        return code != null && (BLOCKED.contains(code) || PENDING.equals(code)) && supports(config);
    }

    public static void validateApproval(String approved, String request) {
        if (approved == null || !approved.matches("[a-f0-9]{64}") || request == null
                || !request.matches("[A-Za-z0-9_-]{8,128}")) throw rejected("APPROVAL_REQUIRED");
    }

    public static Map<String,Object> review(PipelineConfig config, long failureGeneration) throws Exception {
        return operate(config,failureGeneration,null,null,false,()->{});
    }

    public static Map<String,Object> apply(PipelineConfig config, long failureGeneration,
                                           String approved, String request, Runnable authorize) throws Exception {
        validateApproval(approved,request);
        return operate(config,failureGeneration,approved,request,false,authorize);
    }

    public static String automaticallyReplay(PipelineConfig config, long failureGeneration, Runnable authorize) throws Exception {
        return (String) operate(config,failureGeneration,null,"auto-gauss-ddl-"+failureGeneration,true,authorize).get("state");
    }

    private static Map<String,Object> operate(PipelineConfig config, long failureGeneration,
                                             String approved, String request, boolean automatic, Runnable authorize) throws Exception {
        require(supports(config),"PROFILE_UNSUPPORTED");
        if (automatic) require(config.automaticGaussDdl(),"APPROVAL_REQUIRED");
        boolean applying = automatic || approved != null;
        var target = config.targets.getFirst();
        try (var journal = new JdbcJournal(config.existingJournalSettings()); var db = journal.connect()) {
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            if (applying) {
                authorize.run();
                // H2 commits transactional DDL implicitly. Provision the ledger before locking the journal cut.
                journal.ddl(db,"CREATE TABLE IF NOT EXISTS "+journal.table(LEDGER)+"""
                         (pipeline_id VARCHAR(128) NOT NULL,error_generation BIGINT NOT NULL,
                          payload CLOB NOT NULL,payload_hash VARCHAR(64) NOT NULL,applied BOOLEAN NOT NULL,
                          PRIMARY KEY(pipeline_id,error_generation))
                        """);
            }
            db.setAutoCommit(false);
            var state = applying ? journal.locked(db) : journal.readJob(db);
            require(config.fingerprint().equals(state.get("fingerprint")),"CAPTURE_CUT_CHANGED");
            var previous = applying || PENDING.equals(state.get("errorCode"))
                    ? stored(db,journal,failureGeneration) : null;
            if (previous != null && previous.applied()) {
                require(state.get("generation").equals(previous.intent().plan().generation())
                        && (automatic ? previous.intent().automatic() : previous.intent().plan().digest().equals(approved)),
                        "APPROVED_PLAN_CHANGED");
                authorize.run();
                db.rollback();
                return receipt("REPLAYED",previous.intent());
            }
            require("ERROR".equals(state.get("state")) && state.get("owner")==null
                    && failureGeneration==(long)state.get("errorGeneration")
                    && canReview(config,(String)state.get("errorCode")),"CAPTURE_CUT_CHANGED");
            long sequence = (long)state.get("next") - 1;
            String generation = (String)state.get("generation");
            var checkpoint = Codec.decode((String)state.get("captured"),SourcePosition.class);

            Intent intent;
            if (previous != null || PENDING.equals(state.get("errorCode"))) {
                require(previous != null && PENDING.equals(state.get("errorCode")),"INTENT_CHANGED");
                intent = previous.intent();
                if (automatic && !intent.automatic()) throw rejected("APPROVAL_REQUIRED");
            } else {
                if (automatic && GaussDbDdlBatch.nextDdlOutsideCaptureScope(config,generation,checkpoint)) {
                    authorize.run();
                    JdbcJournal.execute(db,"UPDATE "+journal.table("job")
                                    +" SET run_state='RUNNING',error_code=NULL,error_generation=? WHERE pipeline_id=?",
                            Math.addExact(failureGeneration,1),config.pipelineId);
                    authorize.run();
                    db.commit();
                    return Map.of("state","OUTSIDE_SCOPE");
                }
                JdbcMysqlSchemaMigration.requireDrained(db,journal,List.of(target),sequence,state,"GAUSSDB_DDL");
                var history = journal.currentSchemas(db);
                var batch = GaussDbDdlBatch.inspectHistoricalBatch(config,generation,checkpoint,history);
                if (batch != null) {
                    intent = planHistoricalBatch(db,journal,config,target,state,sequence,failureGeneration,checkpoint,batch,request,automatic);
                } else {
                    var transition = GaussDbDdlBatch.inspect(config,generation,checkpoint,history);
                    var snapshot = snapshot(journal,db,target,transition.before());
                    try (var remote = openTarget(target)) {
                        JdbcMysqlSchemaMigration.ddlSession(remote,false);
                        var sink = JdbcSink.reviewedMysqlDdl(config.targetSettings(target,generation),remote);
                        require(!sink.reviewedMysqlDdlApplied(remote,transition.before(),transition.after()),"TARGET_CUT_CHANGED");
                        var destination = sink.reviewGaussDdl(remote,transition.before(),transition.after(),snapshot,sequence,
                                false,false,transition.change(),transition.rows(),null);
                        var plan = new Plan(config.pipelineId,config.fingerprint(),generation,(long)state.get("epoch"),
                                failureGeneration,sequence,snapshot.snapshotId,cursor(checkpoint),cursor(transition.position()),
                                transition.transactionDigest(),hash(checkpoint),hash(transition.position()),
                                hash(transition.before()),hash(transition.after()),
                                transition.change(),transition.rows(),Map.of(target.id,destination),null);
                        intent = new Intent(request,plan,transition.before(),transition.after(),transition.position(),automatic,null);
                        remote.rollback();
                    }
                }
            }
            if (!applying) {
                db.rollback();
                return Map.of("state","REVIEWED","plan",intent.plan(),"sha256",intent.plan().digest(),
                        "commitInProgress",previous != null);
            }
            if (!automatic) require(intent.plan().digest().equals(approved),"APPROVED_PLAN_CHANGED");
            if (previous == null) {
                authorize.run();
                String json = Codec.encode(intent);
                JdbcJournal.execute(db,"INSERT INTO "+journal.table(LEDGER)+" VALUES (?,?,?,?,FALSE)",
                        config.pipelineId,failureGeneration,json,Codec.sha256(json));
                JdbcJournal.execute(db,"UPDATE "+journal.table("job")+" SET error_code=? WHERE pipeline_id=?",
                        PENDING,config.pipelineId);
                authorize.run();
                db.commit();
            }
            return finish(db,journal,config,target,intent,authorize);
        }
    }

    private static Intent planHistoricalBatch(Connection db, JdbcJournal journal, PipelineConfig config,
                                            PipelineConfig.Target target, Map<String,Object> state, long sequence,
                                            long failureGeneration, SourcePosition checkpoint, GaussDbDdlBatch.HistoricalBatch batch,
                                            String request, boolean automatic) throws Exception {
        String generation = (String)state.get("generation");
        var plans = new ArrayList<ColumnPlan>();
        var relations = new java.util.HashSet<String>();
        try (var remote = openTarget(target)) {
            JdbcMysqlSchemaMigration.ddlSession(remote,false);
            var sink = JdbcSink.reviewedMysqlDdl(config.targetSettings(target,generation),remote);
            for (var member : batch.columns()) {
                var snapshot = snapshot(journal,db,target,member.before());
                require(!sink.reviewedMysqlDdlApplied(remote,member.before(),member.after()),"TARGET_CUT_CHANGED");
                var destination = sink.reviewGaussDdl(remote,member.before(),member.after(),snapshot,sequence,
                        false,false,member.change(),null,null);
                require(relations.add(destination.relation()),"TARGET_SCOPE_INVALID");
                plans.add(new ColumnPlan(member.change(),hash(member.before()),hash(member.after()),snapshot.snapshotId,destination));
            }
            remote.rollback();
        }
        var plan = new Plan(config.pipelineId,config.fingerprint(),generation,(long)state.get("epoch"),
                failureGeneration,sequence,null,cursor(checkpoint),cursor(batch.position()),batch.transactionDigest(),
                hash(checkpoint),hash(batch.position()),null,null,null,null,Map.of(),List.copyOf(plans));
        return new Intent(request,plan,null,null,batch.position(),automatic,batch.columns());
    }

    private static Map<String,Object> finish(Connection db, JdbcJournal journal, PipelineConfig config,
                                            PipelineConfig.Target target, Intent intent, Runnable authorize) throws Exception {
        Plan plan = intent.plan();
        var state = journal.locked(db);
        var committed = stored(db,journal,plan.failureGeneration());
        require(committed != null && committed.intent().plan().digest().equals(plan.digest()), "INTENT_CHANGED");
        if (committed.applied()) {
            require(plan.generation().equals(state.get("generation")), "CAPTURE_CUT_CHANGED");
            authorize.run();
            db.rollback();
            return receipt("REPLAYED",committed.intent());
        }
        require("ERROR".equals(state.get("state")) && PENDING.equals(state.get("errorCode")) && state.get("owner")==null
                && plan.failureGeneration()==(long)state.get("errorGeneration")
                && plan.epoch()==(long)state.get("epoch") && plan.sequence()==(long)state.get("next")-1
                && plan.generation().equals(state.get("generation")) && plan.fingerprint().equals(state.get("fingerprint")),
                "CAPTURE_CUT_CHANGED");
        var checkpoint = Codec.decode((String)state.get("captured"),SourcePosition.class);
        require(plan.checkpointBeforeDigest().equals(hash(checkpoint)),"CAPTURE_CUT_CHANGED");
        JdbcMysqlSchemaMigration.requireDrained(db,journal,List.of(target),plan.sequence(),state,"GAUSSDB_DDL");
        var history = journal.currentSchemas(db);
        if (intent.columns() != null) {
            finishHistoricalBatch(db,journal,config,target,checkpoint,history,intent,authorize);
        } else {
            require(history.stream().anyMatch(table -> hash(table).equals(plan.schemaBefore())),"CAPTURE_CUT_CHANGED");
            var snapshot = snapshot(journal,db,target,intent.before());
            require(plan.snapshotId().equals(snapshot.snapshotId),"SNAPSHOT_INCOMPLETE");
            authorize.run();

            try (var remote = openTarget(target); var guard = new RepairConnectionGuard(remote,30_000)) {
                JdbcMysqlSchemaMigration.ddlSession(remote,false);
                var sink = JdbcSink.reviewedMysqlDdl(config.targetSettings(target,plan.generation()),remote);
                boolean completed = sink.reviewedMysqlDdlApplied(remote,intent.before(),intent.after());
                var destination=sink.reviewGaussDdl(remote,intent.before(),intent.after(),snapshot,plan.sequence(),
                        true,completed,plan.change(),plan.rows(),null);
                require(hash(plan.destinations().get(target.id)).equals(hash(destination)),"TARGET_CUT_CHANGED");
                if (!completed) {
                    var rechecked = GaussDbDdlBatch.inspect(config,plan.generation(),checkpoint,history);
                    require(plan.boundaryDigest().equals(rechecked.transactionDigest()) && plan.rows().equals(rechecked.rows())
                            && plan.checkpointAfterDigest().equals(hash(rechecked.position()))
                            && plan.schemaAfter().equals(hash(rechecked.after())),"SOURCE_CUT_CHANGED");
                    PostgresUniqueRestoreEvidence.requireSafeDdlSession(remote,"GAUSSDB_DDL");
                    authorize.run();
                    sink.applyGaussDdl(remote,intent.before(),intent.after(),destination,plan.change());
                    require(plan.rows().equals(GaussDbDdlBatch.rows(remote,destination.relation(),
                            intent.after().primaryKey.getFirst(),plan.change(),true)),"BACKFILL_UNVERIFIED");
                    guard.verify();
                    authorize.run();
                    remote.commit();
                } else remote.rollback();
            }

            JdbcJournal.execute(db,"INSERT INTO "+journal.table("schema")
                            +" (pipeline_id,table_id,schema_version,payload,payload_hash) VALUES (?,?,?,?,?)",
                    plan.pipelineId(),intent.after().id,intent.after().version,Codec.encode(intent.after()),plan.schemaAfter());
        }
        JdbcJournal.execute(db,"UPDATE "+journal.table("job")
                        +" SET captured=?,run_state=?,error_code=?,error_generation=? WHERE pipeline_id=?",
                Codec.encode(intent.position()),intent.automatic() ? "RUNNING" : "PAUSED",intent.automatic() ? null : APPLIED,
                Math.addExact(plan.failureGeneration(),1),plan.pipelineId());
        JdbcJournal.execute(db,"UPDATE "+journal.table(LEDGER)+" SET applied=TRUE WHERE pipeline_id=? AND error_generation=?",
                plan.pipelineId(),plan.failureGeneration());
        authorize.run();
        db.commit();
        return receipt("APPLIED",intent);
    }

    private static void finishHistoricalBatch(Connection db, JdbcJournal journal, PipelineConfig config,
                                             PipelineConfig.Target target, SourcePosition checkpoint,
                                             List<TableSchema> history, Intent intent, Runnable authorize) throws Exception {
        var plan = intent.plan();
        var members = intent.columns();
        authorize.run();
        try (var remote = openTarget(target); var guard = new RepairConnectionGuard(remote,30_000)) {
            JdbcMysqlSchemaMigration.ddlSession(remote,false);
            var sink = JdbcSink.reviewedMysqlDdl(config.targetSettings(target,plan.generation()),remote);
            Boolean completed = null;
            var destinations = new ArrayList<JdbcSink.GaussDdlDestination>();
            for (int index = 0; index < members.size(); index++) {
                var member = members.get(index);
                var approved = plan.columnBatch().get(index);
                require(history.stream().anyMatch(table -> hash(table).equals(approved.schemaBefore())),"CAPTURE_CUT_CHANGED");
                var snapshot = snapshot(journal,db,target,member.before());
                require(approved.snapshotId().equals(snapshot.snapshotId),"SNAPSHOT_INCOMPLETE");
                boolean done = sink.reviewedMysqlDdlApplied(remote,member.before(),member.after());
                require(completed == null || completed == done,"TARGET_CUT_CHANGED");
                completed = done;
                var destination = sink.reviewGaussDdl(remote,member.before(),member.after(),snapshot,plan.sequence(),
                        true,done,member.change(),approved.destination().constantRows(),approved.destination());
                require(approved.destination().equals(destination),"TARGET_CUT_CHANGED");
                destinations.add(destination);
            }
            if (!Boolean.TRUE.equals(completed)) {
                var observed = GaussDbDdlBatch.inspectHistoricalBatch(config,plan.generation(),checkpoint,history);
                require(observed != null && plan.boundaryDigest().equals(observed.transactionDigest())
                        && plan.checkpointAfterDigest().equals(hash(observed.position()))
                        && hash(members).equals(hash(observed.columns())),"SOURCE_CUT_CHANGED");
                PostgresUniqueRestoreEvidence.requireSafeDdlSession(remote,"GAUSSDB_DDL");
                for (int index = 0; index < members.size(); index++) {
                    var member = members.get(index);
                    var destination = destinations.get(index);
                    authorize.run();
                    sink.applyGaussDdl(remote,member.before(),member.after(),destination,member.change());
                    if (member.change().constantAddition())
                        require(destination.constantRows().equals(GaussDbDdlBatch.rows(remote,destination.relation(),
                                member.after().primaryKey.getFirst(),member.change(),true)),"BACKFILL_UNVERIFIED");
                }
                guard.verify();
                authorize.run();
                remote.commit();
            } else remote.rollback();
        }
        for (int index = 0; index < members.size(); index++) {
            var after = members.get(index).after();
            JdbcJournal.execute(db,"INSERT INTO "+journal.table("schema")
                            +" (pipeline_id,table_id,schema_version,payload,payload_hash) VALUES (?,?,?,?,?)",
                    plan.pipelineId(),after.id,after.version,Codec.encode(after),plan.columnBatch().get(index).schemaAfter());
        }
    }

    private static boolean validIntentSchemas(Intent intent) {
        var plan = intent.plan();
        if (intent.columns()==null) return plan.columnBatch()==null && intent.before()!=null && intent.after()!=null
                && hash(intent.before()).equals(plan.schemaBefore()) && hash(intent.after()).equals(plan.schemaAfter());
        if (plan.columnBatch()==null || plan.columnBatch().size()!=intent.columns().size() || intent.columns().isEmpty()) return false;
        for (int index = 0; index < intent.columns().size(); index++) {
            var member = intent.columns().get(index);
            var approved = plan.columnBatch().get(index);
            boolean hasProof;
            if (member.change().columnDefault() != null) hasProof = validHash(approved.destination().defaultBeforeHash());
            else if (member.change().varcharWidening()) hasProof = validHash(approved.destination().varcharBeforeHash());
            else if (member.change().columnRemoval()) hasProof = validHash(approved.destination().dropBeforeHash());
            else hasProof = member.change().constantAddition() && approved.destination().constantRows() != null;
            if (!hasProof || !member.change().equals(approved.change())
                    || !hash(member.before()).equals(approved.schemaBefore()) || !hash(member.after()).equals(approved.schemaAfter()))
                return false;
        }
        return true;
    }

    private static boolean validHash(String value) {
        return value != null && value.matches("[0-9a-f]{64}");
    }

    private static Journal.SnapshotState snapshot(JdbcJournal journal, Connection db, PipelineConfig.Target target,
                                                   TableSchema before) throws Exception {
        var snapshot = journal.snapshot(db,"source",before.id,true);
        require(snapshot!=null && "COMPLETE".equals(snapshot.state),"SNAPSHOT_INCOMPLETE");
        JdbcMysqlSchemaMigration.requireSnapshotAcknowledged(db,journal,target.id,snapshot,"GAUSSDB_DDL");
        return snapshot;
    }

    private static Stored stored(Connection db, JdbcJournal journal, long generation) throws Exception {
        journal.requirePhysicalEvidenceTable(db,LEDGER);
        try (var query = db.prepareStatement("SELECT payload,payload_hash,applied FROM "+journal.table(LEDGER)
                +" WHERE pipeline_id=? AND error_generation=?")) {
            query.setString(1,journal.settings.pipelineId);query.setLong(2,generation);
            try (var row = query.executeQuery()) {
                if (!row.next()) return null;
                String json=row.getString(1);
                require(json!=null && json.length()<=8_388_608 && Codec.sha256(json).equals(row.getString(2)),"INTENT_CHANGED");
                var intent=Codec.decode(json,Intent.class);
                var plan=intent.plan();
                require(plan.pipelineId().equals(journal.settings.pipelineId) && plan.failureGeneration()==generation
                        && validIntentSchemas(intent)
                        && plan.checkpointAfter().equals(cursor(intent.position()))
                        && plan.boundaryDigest().equals(intent.position().getPayload().get("approvedDdl"))
                        && plan.checkpointAfterDigest().equals(hash(intent.position())),"INTENT_CHANGED");
                return new Stored(intent,row.getBoolean(3));
            }
        }
    }

    private static Map<String,Object> receipt(String state, Intent intent) {
        return Map.of("state",state,"plan",intent.plan(),"sha256",intent.plan().digest(),
                "resumeGeneration",Math.addExact(intent.plan().failureGeneration(),1),"requestId",intent.request());
    }

    private static Connection openTarget(PipelineConfig.Target target) throws SQLException {
        return JdbcConnections.open("org.postgresql.Driver",target.url,target.username,target.password,
                Map.of("connectTimeout","5","socketTimeout","15"));
    }

    private static String cursor(SourcePosition position) { return position.getPayload().get("lsn"); }
    private static String hash(Object o) { return Codec.sha256(Codec.encode(o)); }
    private static void require(boolean ok,String reason) { if (!ok) throw rejected(reason); }
    private static IllegalStateException rejected(String reason) { return new IllegalStateException("GAUSSDB_DDL_"+reason); }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.GaussDbCaptureSettings;
import io.github.rivomesh.GaussDbSourceProvider;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.*;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.GaussDbDdlBatch;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.RecoveryBudget;
import io.github.rivomesh.api.SourcePosition;

import io.github.rivomesh.recovery.GaussCnGapPlan;
import io.github.rivomesh.recovery.GaussKeylessRiskPlan;
import java.sql.Connection;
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
    private static final Set<String> BLOCKED = Set.of(REQUIRED,"SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN","GAUSSDB_CDC_FRAME_INVALID",
            "GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED");

    public record Plan(String pipelineId, String fingerprint, String generation, long epoch, long failureGeneration,
                       long sequence, String snapshotId, String checkpointBefore, String checkpointAfter,
                       String boundaryDigest, String checkpointBeforeDigest, String checkpointAfterDigest,
                       String schemaBefore, String schemaAfter,
                       GaussDbDdlBatch.Change change, GaussDbDdlBatch.Rows rows,
                       Map<String,DecodedDdlTarget.Cut> destinations,
                       @JsonInclude(JsonInclude.Include.NON_NULL) List<ColumnPlan> columnBatch,
                       @JsonInclude(JsonInclude.Include.NON_NULL) String startupReceiptDigest,
                       @JsonInclude(JsonInclude.Include.NON_NULL) String intervalDigest) {
        public String digest() { return hash(this); }
    }

    public record ColumnPlan(GaussDbDdlBatch.Change change, String schemaBefore, String schemaAfter,
                             String snapshotId, DecodedDdlTarget.Cut destination) {}

    record Intent(String request, Plan plan, TableSchema before, TableSchema after, SourcePosition position, boolean automatic,
                  @JsonInclude(JsonInclude.Include.NON_NULL) List<GaussDbDdlBatch.ColumnChange> columns) {}
    private record Stored(Intent intent, boolean applied) {}

    private JdbcGaussDdlReplay() {}

    public static boolean supports(Task config) {
        var settings = captureSettings(config);
        return settings != null && GaussDbDdlBatch.supports(settings) && config.managedLocalJournal()
                && config.targets().size() == 1 && config.targets().getFirst().transactionalReplay();
    }

    public static boolean canReview(Task config, String code) {
        return reviewableCode(code) && supports(config);
    }

    static boolean reviewableCode(String code) {
        return code != null && (BLOCKED.contains(code) || PENDING.equals(code));
    }

    public static void validateApproval(String approved, String request) {
        if (approved == null || !approved.matches("[a-f0-9]{64}") || request == null
                || !request.matches("[A-Za-z0-9_-]{8,128}")) throw rejected("APPROVAL_REQUIRED");
    }

    public static Map<String,Object> review(Task config, long failureGeneration) throws Exception {
        return operate(config,failureGeneration,null,null,false,()->{});
    }

    public static Map<String,Object> apply(Task config, long failureGeneration,
                                           String approved, String request, Runnable authorize) throws Exception {
        validateApproval(approved,request);
        return operate(config,failureGeneration,approved,request,false,authorize);
    }

    public static String automaticallyReplay(Task config, long failureGeneration, Runnable authorize) throws Exception {
        return (String) operate(config,failureGeneration,null,"auto-gauss-ddl-"+failureGeneration,true,authorize).get("state");
    }

    private static Map<String,Object> operate(Task config, long failureGeneration,
                                             String approved, String request, boolean automatic, Runnable authorize) throws Exception {
        require(supports(config),"PROFILE_UNSUPPORTED");
        if (automatic) require(automaticPolicy(config),"APPROVAL_REQUIRED");
        boolean applying = automatic || approved != null;
        var target = config.targets().getFirst();
        try (var journal = config.open()) {
            var db = journal.connection();
            if (applying) {
                authorize.run();
                // H2 commits transactional DDL implicitly. Provision the ledger before locking the journal cut.
                journal.executeDdl("CREATE TABLE IF NOT EXISTS "+journal.table(LEDGER)+"""
                         (pipeline_id VARCHAR(128) NOT NULL,error_generation BIGINT NOT NULL,
                          payload CLOB NOT NULL,payload_hash VARCHAR(64) NOT NULL,applied BOOLEAN NOT NULL,
                          PRIMARY KEY(pipeline_id,error_generation))
                        """);
            }
            db.setAutoCommit(false);
            var state = applying ? journal.lockedJob() : journal.readJob();
            require(config.fingerprint().equals(state.get("fingerprint")),"CAPTURE_CUT_CHANGED");
            var previous = applying || PENDING.equals(state.get("errorCode"))
                    ? stored(journal,config.pipelineId(),failureGeneration) : null;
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
                var history = journal.currentSchemas();
                var batch = GaussDbDdlBatch.inspectHistoricalBatch(captureSettings(config),generation,checkpoint,history,!automatic,config::reportProgress,authorize);
                config.reportProgress("VERIFY_PLAN",0);
                if (batch != null && batch.outsideScope()) {
                    require(automatic,"BATCH_UNSUPPORTED");
                    authorize.run();
                    journal.update("UPDATE "+journal.table("job")
                                    +" SET captured=?,run_state='RUNNING',error_code=NULL,error_generation=? WHERE pipeline_id=?",
                            Codec.encode(batch.position()),Math.addExact(failureGeneration,1),config.pipelineId());
                    authorize.run();
                    db.commit();
                    return Map.of("state","OUTSIDE_SCOPE");
                }
                if (batch != null) {
                    intent = planHistoricalBatch(journal,config,target,state,sequence,failureGeneration,checkpoint,batch,request,automatic);
                } else {
                    journal.requireDrained(sequence,state,"GAUSSDB_DDL");
                    var transition = GaussDbDdlBatch.inspect(captureSettings(config),generation,checkpoint,history);
                    var snapshot = snapshot(journal,target,transition.before());
                    try (var participant = journal.openParticipant(target,generation,false,RecoveryBudget.BOUNDED)) {
                        var remote = participant.connection();
                        require(!participant.alreadyApplied(transition.before(),transition.after()),"TARGET_CUT_CHANGED");
                        var destination = new DecodedDdlTarget(participant).review(remote,transition.before(),transition.after(),snapshot,sequence,
                                false,false,transition.change(),transition.rows(),null);
                        var plan = new Plan(config.pipelineId(),config.fingerprint(),generation,(long)state.get("epoch"),
                                failureGeneration,sequence,snapshot.snapshotId,cursor(checkpoint),cursor(transition.position()),
                                transition.transactionDigest(),hash(checkpoint),hash(transition.position()),
                                hash(transition.before()),hash(transition.after()),
                                transition.change(),transition.rows(),Map.of(target.id(),destination),null,null,null);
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
                journal.update("INSERT INTO "+journal.table(LEDGER)+" VALUES (?,?,?,?,FALSE)",
                        config.pipelineId(),failureGeneration,json,Codec.sha256(json));
                journal.update("UPDATE "+journal.table("job")+" SET error_code=? WHERE pipeline_id=?",
                        PENDING,config.pipelineId());
                authorize.run();
                db.commit();
            }
            if (intent.columns()==null) config.reportProgress("APPLY_PLAN",0);
            return finish(journal,config,target,intent,authorize);
        }
    }

    static boolean baselineDecision(String key, Map<String,Object> receipt, SourcePosition cut) {
        if (key == null || !(receipt.get("planHash") instanceof String digest) || !validHash(digest)) return false;
        if (key.startsWith(GaussKeylessRiskPlan.PREFIX))
            return GaussKeylessRiskPlan.CODE.equals(receipt.get("code"))
                    && receipt.get("tableIds") instanceof Map<?,?> tables && !tables.isEmpty();
        if (!key.startsWith(GaussCnGapPlan.STARTUP_PREFIX) || !GaussCnGapPlan.CODE.equals(receipt.get("code"))
                || !Boolean.TRUE.equals(receipt.get("startup")) || !"0".equals(receipt.get("afterSequence"))
                || !cut.getPayload().get("slot").equals(receipt.get("slot"))) return false;
        var resume = Codec.decode(Codec.encode(receipt.get("resumePosition")),SourcePosition.class);
        if (resume == null || !cut.getSourceId().equals(resume.getSourceId())
                || !cut.getSourceType().equals(resume.getSourceType())) return false;
        var lineage = new java.util.TreeMap<>(resume.getPayload());
        var csn = lineage.remove("csn");
        return csn != null && csn.equals(receipt.get("resumeCsn")) && lineage.containsKey("slot")
                && cut.getPayload().entrySet().containsAll(lineage.entrySet())
                && Long.compareUnsigned(Long.parseUnsignedLong(csn),Long.parseUnsignedLong(cut.getPayload().get("csn")))<=0;
    }

    private static String verifyDelivery(Session journal, Map<String,Object> state, long sequence,
                                         SourcePosition checkpoint, List<GaussDbDdlBatch.ColumnChange> columns,
                                         boolean automatic) throws Exception {
        // Only the initial snapshot can cover sequence-zero decisions. For automatic
        // replay restrict the exception to additions and seal the receipts into the plan.
        if (columns==null || columns.isEmpty() || sequence<=0
                || !"DISTRIBUTED_CN_CSN_EXPERIMENTAL".equals(checkpoint.getPayload().get("profile"))
                || columns.stream().anyMatch(member -> !(automatic ? member.change().automaticAddition()
                        : manualAfterStartup(member.change())))) {
            journal.requireDrained(sequence,state,"GAUSSDB_DDL");
            return null;
        }
        var evidence = new ArrayList<String>();
        journal.requireDrainedAtBaseline(sequence,state,"GAUSSDB_DDL",(key,receipt)->{
            if (!baselineDecision(key,receipt,checkpoint)) return false;
            evidence.add(hash(List.of(key,receipt)));
            return true;
        });
        return evidence.isEmpty()?null:hash(evidence);
    }

    private static boolean manualAfterStartup(GaussDbDdlBatch.Change change) {
        if (change.action()!=null) return switch (change.action().kind()) {
            case TABLE_COMMENT, COLUMN_COMMENT -> true;
            default -> false;
        };
        return change.binaryConstraint()!=null || change.dropRename()!=null || change.nullableAddition() || change.varcharTypeChange() || change.columnDefault()!=null;
    }

    private static Intent planHistoricalBatch(Session journal, Task config,
                                            Target target, Map<String,Object> state, long sequence,
                                            long failureGeneration, SourcePosition checkpoint, GaussDbDdlBatch.HistoricalBatch batch,
                                            String request, boolean automatic) throws Exception {
        String generation = (String)state.get("generation");
        if (automatic && batch.columns().stream().anyMatch(member -> member.change().dropRename()!=null
                || member.change().filteredIndex()!=null || member.change().binaryConstraint()!=null))
            throw rejected("APPROVAL_REQUIRED");
        var startup = verifyDelivery(journal,state,sequence,checkpoint,batch.columns(),automatic);
        var plans = new ArrayList<ColumnPlan>();
        var relations = new java.util.HashSet<String>();
        try (var participant = journal.openParticipant(target,generation,false,RecoveryBudget.BOUNDED)) {
            var remote = participant.connection();
            for (var member : batch.columns()) {
                var snapshot = snapshot(journal,target,member.before());
                require(!participant.alreadyApplied(member.before(),member.after()),"TARGET_CUT_CHANGED");
                var destination = new DecodedDdlTarget(participant).review(remote,member.before(),member.after(),snapshot,sequence,
                        false,false,member.change(),null,null);
                if (member.change().action()!=null && member.change().action().kind()==GaussDbDdlBatch.ActionKind.INDEX_REPLACE)
                    requirePriorIndex(journal,config.pipelineId(),generation,failureGeneration,target.id(),member,destination);
                require(relations.add(destination.relation()),"TARGET_SCOPE_INVALID");
                plans.add(new ColumnPlan(member.change(),hash(member.before()),hash(member.after()),snapshot.snapshotId,destination));
            }
            remote.rollback();
        }
        var plan = new Plan(config.pipelineId(),config.fingerprint(),generation,(long)state.get("epoch"),
                failureGeneration,sequence,null,cursor(checkpoint),cursor(batch.position()),batch.transactionDigest(),
                hash(checkpoint),hash(batch.position()),null,null,null,null,Map.of(),List.copyOf(plans),startup,batch.intervalDigest());
        return new Intent(request,plan,null,null,batch.position(),automatic,batch.columns());
    }

    private static void requirePriorIndex(Session journal,String pipeline,String generation,long failure,String target,
                                          GaussDbDdlBatch.ColumnChange member,DecodedDdlTarget.Cut destination) throws Exception {
        int matches = 0;
        try (var query = journal.connection().prepareStatement("SELECT error_generation FROM "+journal.table(LEDGER)
                +" WHERE pipeline_id=? AND applied=TRUE AND error_generation<?")) {
            query.setString(1,pipeline);
            query.setLong(2,failure);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var previous = stored(journal,pipeline,rows.getLong(1));
                    if (previous==null || !previous.applied()) continue;
                    var intent = previous.intent();
                    var plan = intent.plan();
                    var old = plan.change();
                    if (!generation.equals(plan.generation()) || old==null
                            || !member.change().action().replacement().equals(old.index())
                            || !member.change().schema().equals(old.schema())) continue;
                    var cut = plan.destinations().get(target);
                    require(member.change().table().equals(old.table()) && member.change().column().equals(old.column())
                            && member.before().id.equals(intent.after().id) && member.before().version>=intent.after().version
                            && cut!=null && destination.relation().equals(cut.relation())
                            && destination.index().equals(cut.index()),"INDEX_NOT_TRACKED");
                    matches++;
                }
            }
        }
        require(matches==1,"INDEX_NOT_TRACKED");
    }

    private static Map<String,Object> finish(Session journal, Task config,
                                            Target target, Intent intent, Runnable authorize) throws Exception {
        var db = journal.connection();
        Plan plan = intent.plan();
        var state = journal.lockedJob();
        var committed = stored(journal,config.pipelineId(),plan.failureGeneration());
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
        require(java.util.Objects.equals(plan.startupReceiptDigest(),
                verifyDelivery(journal,state,plan.sequence(),checkpoint,intent.columns(),intent.automatic())),"CAPTURE_CUT_CHANGED");
        var history = journal.currentSchemas();
        if (intent.columns() != null) {
            finishHistoricalBatch(journal,config,target,checkpoint,history,intent,authorize);
        } else {
            require(history.stream().anyMatch(table -> hash(table).equals(plan.schemaBefore())),"CAPTURE_CUT_CHANGED");
            var snapshot = snapshot(journal,target,intent.before());
            require(plan.snapshotId().equals(snapshot.snapshotId),"SNAPSHOT_INCOMPLETE");
            authorize.run();

            try (var participant = journal.openParticipant(target,plan.generation(),true,RecoveryBudget.BOUNDED)) {
                var remote = participant.connection();
                boolean completed = participant.alreadyApplied(intent.before(),intent.after());
                var destination=new DecodedDdlTarget(participant).review(remote,intent.before(),intent.after(),snapshot,plan.sequence(),
                        true,completed,plan.change(),plan.rows(),null);
                require(hash(plan.destinations().get(target.id())).equals(hash(destination)),"TARGET_CUT_CHANGED");
                if (!completed) {
                    var rechecked = GaussDbDdlBatch.inspect(captureSettings(config),plan.generation(),checkpoint,history);
                    require(plan.boundaryDigest().equals(rechecked.transactionDigest()) && plan.rows().equals(rechecked.rows())
                            && plan.checkpointAfterDigest().equals(hash(rechecked.position()))
                            && plan.schemaAfter().equals(hash(rechecked.after())),"SOURCE_CUT_CHANGED");
                    participant.requireSafeDdlSession("GAUSSDB_DDL");
                    authorize.run();
                    new DecodedDdlTarget(participant).apply(remote,intent.before(),intent.after(),destination,plan.change());
                    require(plan.rows().equals(GaussDbDdlBatch.rows(remote,destination.relation(),
                            intent.after().primaryKey.getFirst(),plan.change(),true)),"BACKFILL_UNVERIFIED");
                    participant.verifyDeadline();
                    authorize.run();
                    remote.commit();
                } else remote.rollback();
            }

            journal.update("INSERT INTO "+journal.table("schema")
                            +" (pipeline_id,table_id,schema_version,payload,payload_hash) VALUES (?,?,?,?,?)",
                    plan.pipelineId(),intent.after().id,intent.after().version,Codec.encode(intent.after()),plan.schemaAfter());
        }
        journal.update("UPDATE "+journal.table("job")
                        +" SET captured=?,run_state=?,error_code=?,error_generation=? WHERE pipeline_id=?",
                Codec.encode(intent.position()),intent.automatic() ? "RUNNING" : "PAUSED",intent.automatic() ? null : APPLIED,
                Math.addExact(plan.failureGeneration(),1),plan.pipelineId());
        journal.update("UPDATE "+journal.table(LEDGER)+" SET applied=TRUE WHERE pipeline_id=? AND error_generation=?",
                plan.pipelineId(),plan.failureGeneration());
        authorize.run();
        db.commit();
        return receipt("APPLIED",intent);
    }

    static boolean inspectReceipts(Session journal, Target target, String generation,
                                   List<GaussDbDdlBatch.ColumnChange> members) throws Exception {
        require(!members.isEmpty(),"INTENT_CHANGED");
        try (var probe = journal.openParticipant(target,generation,true,RecoveryBudget.BOUNDED)) {
            // Only separately managed journals support historical replay.
            require(probe.connection()!=journal.connection(),"TARGET_SCOPE_INVALID");
            Boolean applied = null;
            for (var member : members) {
                boolean done = probe.alreadyApplied(member.before(),member.after());
                require(applied == null || applied == done,"TARGET_CUT_CHANGED");
                applied = done;
            }
            probe.verifyDeadline();
            probe.rollback();
            return Boolean.TRUE.equals(applied);
        }
    }

    private static void finishHistoricalBatch(Session journal, Task config,
                                             Target target, SourcePosition checkpoint,
                                             List<TableSchema> history, Intent intent, Runnable authorize) throws Exception {
        var plan = intent.plan();
        var members = intent.columns();
        authorize.run();
        // A CN proof may take minutes. Never hold a target transaction or its 30s
        // repair deadline while waiting for the source. The durable intent remains fenced.
        boolean applied = inspectReceipts(journal,target,plan.generation(),members);
        if (!applied) {
            var observed = GaussDbDdlBatch.inspectHistoricalBatch(captureSettings(config),plan.generation(),checkpoint,history,!intent.automatic(),config::reportProgress,authorize);
            require(observed != null && plan.boundaryDigest().equals(observed.transactionDigest())
                    && java.util.Objects.equals(plan.intervalDigest(),observed.intervalDigest())
                    && plan.checkpointAfterDigest().equals(hash(observed.position()))
                    && hash(members).equals(hash(observed.columns())),"SOURCE_CUT_CHANGED");
            authorize.run();
        }
        config.reportProgress("APPLY_PLAN",0);
        try (var participant = journal.openParticipant(target,plan.generation(),true,RecoveryBudget.BOUNDED)) {
            var remote = participant.connection();
            var destinations = new ArrayList<DecodedDdlTarget.Cut>();
            for (int index = 0; index < members.size(); index++) {
                var member = members.get(index);
                var approved = plan.columnBatch().get(index);
                require(history.stream().anyMatch(table -> hash(table).equals(approved.schemaBefore())),"CAPTURE_CUT_CHANGED");
                var snapshot = snapshot(journal,target,member.before());
                require(approved.snapshotId().equals(snapshot.snapshotId),"SNAPSHOT_INCOMPLETE");
                boolean done = participant.alreadyApplied(member.before(),member.after());
                require(applied == done,"TARGET_CUT_CHANGED");
                var destination = new DecodedDdlTarget(participant).review(remote,member.before(),member.after(),snapshot,plan.sequence(),
                        true,done,member.change(),approved.destination().constantRows(),approved.destination());
                require(hash(approved.destination()).equals(hash(destination)),"TARGET_CUT_CHANGED");
                destinations.add(destination);
            }
            if (!applied) {
                participant.requireSafeDdlSession("GAUSSDB_DDL");
                for (int index = 0; index < members.size(); index++) {
                    var member = members.get(index);
                    var destination = destinations.get(index);
                    authorize.run();
                    new DecodedDdlTarget(participant).apply(remote,member.before(),member.after(),destination,member.change());
                    if (member.change().constantAddition())
                        require(destination.constantRows().equals(GaussDbDdlBatch.rows(remote,destination.relation(),
                                member.after().primaryKey.getFirst(),member.change(),true)),"BACKFILL_UNVERIFIED");
                }
                participant.verifyDeadline();
                authorize.run();
                remote.commit();
            } else remote.rollback();
        }
        for (int index = 0; index < members.size(); index++) {
            var after = members.get(index).after();
            journal.update("INSERT INTO "+journal.table("schema")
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
            else if (member.change().varcharTypeChange()) hasProof = validHash(approved.destination().varcharBeforeHash());
            else if (member.change().columnRemoval()) hasProof = validHash(approved.destination().dropBeforeHash());
            else if (member.change().action() != null || member.change().nullableAddition())
                hasProof = validHash(approved.destination().actionBeforeHash())
                        || approved.destination().indexAction() != null && validHash(approved.destination().identity());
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

    private static Journal.SnapshotState snapshot(Session journal, Target target,
                                                   TableSchema before) throws Exception {
        var snapshot = journal.snapshot(before.id);
        require(snapshot!=null && "COMPLETE".equals(snapshot.state),"SNAPSHOT_INCOMPLETE");
        journal.requireSnapshotAcknowledged(target,snapshot,"GAUSSDB_DDL");
        return snapshot;
    }

    private static Stored stored(Session journal, String pipelineId, long generation) throws Exception {
        journal.requirePhysicalEvidenceTable(LEDGER);
        try (var query = journal.connection().prepareStatement("SELECT payload,payload_hash,applied FROM "+journal.table(LEDGER)
                +" WHERE pipeline_id=? AND error_generation=?")) {
            query.setString(1,pipelineId);query.setLong(2,generation);
            try (var row = query.executeQuery()) {
                if (!row.next()) return null;
                String json=row.getString(1);
                require(json!=null && json.length()<=8_388_608 && Codec.sha256(json).equals(row.getString(2)),"INTENT_CHANGED");
                var intent=Codec.decode(json,Intent.class);
                var plan=intent.plan();
                require(plan.pipelineId().equals(pipelineId) && plan.failureGeneration()==generation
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

    public static GaussDbCaptureSettings captureSettings(Task task) {
        var settings = task.sourceSettings();
        return settings instanceof GaussDbSourceProvider.Settings source ? source.capture() : null;
    }

    static boolean automaticPolicy(Task task) {
        return !"REVIEW".equals(task.policy("gaussDdlPolicy"));
    }

    private static String cursor(SourcePosition position) {
        return position.getPayload().getOrDefault("csn",position.getPayload().get("lsn"));
    }
    private static String hash(Object o) { return Codec.sha256(Codec.encode(o)); }
    private static void require(boolean ok,String reason) { if (!ok) throw rejected(reason); }
    private static IllegalStateException rejected(String reason) { return new IllegalStateException("GAUSSDB_DDL_"+reason); }
}

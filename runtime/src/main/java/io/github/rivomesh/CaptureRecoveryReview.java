package io.github.rivomesh;

import io.github.rivomesh.cdc.SourceSchemaWorkflows;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.RetainedTransactionSource;
import io.github.rivomesh.api.RetainedCaptureArchive;
import io.github.rivomesh.api.DatabaseSourceProvider.RecoveryCatalog;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.api.ArchivedSourceRecovery;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.recovery.CaptureExclusionPlan;

import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;

/** Checks source admission at a failed capture checkpoint without changing the journal or source. */
public final class CaptureRecoveryReview {
    private CaptureRecoveryReview() {}

    public static Map<String,Object> inspect(PipelineConfig config)throws Exception{return inspect(config,false,null);}

    static Map<String,Object> inspect(PipelineConfig config,boolean verifyContents,Path archiveDirectory)throws Exception{
        return inspect(config,verifyContents,archiveDirectory,null);
    }

    public static Map<String,Object> retain(PipelineConfig config,Path archiveDirectory,long errorGeneration,
                                             String boundaryHash,Callable<Void> authorize)throws Exception{
        return retain(config,archiveDirectory,errorGeneration,boundaryHash,null,authorize);
    }

    public static Map<String,Object> retain(PipelineConfig config,Path archiveDirectory,long errorGeneration,
                                             String boundaryHash,RetainedCaptureArchive.Owner original,
                                             Callable<Void> authorize)throws Exception{
        if(original!=null&&!config.pipelineId.equals(original.task()))
            throw new IllegalArgumentException("CAPTURE_EVIDENCE_OWNER_INVALID");
        if(errorGeneration<0||boundaryHash==null||!boundaryHash.matches("[0-9a-f]{64}")||authorize==null)
            throw new IllegalArgumentException("CAPTURE_EVIDENCE_REQUEST_INVALID");
        return inspect(config,true,archiveDirectory,new Retention(errorGeneration,boundaryHash,original,authorize));
    }

    public static Map<String,Object> exclude(PipelineConfig config, Path archiveDirectory,
                long errorGeneration, String boundaryHash, String archiveSha256, String planHash,
                String operation, String actor, String reason, Callable<Void> authorize) throws Exception {
        String approvalHash = Codec.sha256(Codec.encode(Arrays.asList(
                errorGeneration, boundaryHash, archiveSha256, planHash, actor, reason)));
        authorize.call();
        try (JdbcJournal journal = new JdbcJournal(config.existingJournalSettings())) {
            journal.verifyIdentity(config.fingerprint(), config.subscribers());
            Map<String,Object> receipt = journal.excludedCapture(operation, approvalHash);
            if (receipt != null) {
                authorize.call();
                return receipt;
            }
            Map<String,Object> before = journal.status();
            SourcePosition checkpoint = journal.captured();
            if (checkpoint == null || !"SOURCE_DECODE".equals(before.get("errorStage"))
                    || "CLAIMED".equals(before.get("captureLeaseState"))
                    || !Objects.equals(errorGeneration, before.get("errorGeneration")))
                throw new IllegalStateException("SOURCE_REVIEW_STALE");
            String checkpointHash = Codec.sha256(Codec.encode(checkpoint));
            var archive = DatabaseSources.retainedArchive(config.effectiveSourceType());
            if (archive == null) throw new IllegalStateException("CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED");
            Path directory = archive.directory(archiveDirectory, false);
            Map<String,Object> retained = archive.existing(directory,
                    archiveCut(config,before,checkpointHash,errorGeneration,boundaryHash,null));
            if (retained == null) throw new IllegalStateException("CAPTURE_EXCLUSION_ARCHIVE_REQUIRED");
            CaptureExclusionPlan plan = plan(config,journal,before,retained);
            if (!planHash.equals(plan.hash()) || !archiveSha256.equals(plan.archiveSha256))
                throw new IllegalStateException("CAPTURE_EXCLUSION_APPROVAL_STALE");

            Map<?,?> boundary = (Map<?,?>) retained.get("nextTransactionHeaders");
            List<SourcePosition> dependencies = journal.dependencies();
            SourcePosition after;
            try (SourceAdapter opened = PipelineSources.open(config,plan.generation)) {
                if (!(opened instanceof RetainedTransactionSource source))
                    throw new IllegalStateException("CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED");
                source.validateFailover(checkpoint, dependencies);
                if (!Codec.encode(boundary).equals(Codec.encode(source.inspectDecodeBoundary(checkpoint))))
                    throw new IllegalStateException("CAPTURE_EXCLUSION_BOUNDARY_UNAVAILABLE");
                after = source.positionAfterExclusion(checkpoint, boundary, plan.transactionId);
                source.validateFailover(after,dependencies);
            }
            requireUnchanged(journal,before,checkpoint);
            return journal.excludeCapture(plan,after,operation,approvalHash,actor,reason,authorize);
        }
    }

    private static final class Retention {
        final long errorGeneration;
        final String boundaryHash;
        final RetainedCaptureArchive.Owner original;
        final Callable<Void> authorize;
        Retention(long errorGeneration,String boundaryHash,RetainedCaptureArchive.Owner original,Callable<Void> authorize){
            this.errorGeneration=errorGeneration;this.boundaryHash=boundaryHash;this.original=original;this.authorize=authorize;
        }
    }

    private static Map<String,Object> inspect(PipelineConfig config,boolean verifyContents,Path archiveDirectory,
                                              Retention request)throws Exception{
        return inspect(config,verifyContents,archiveDirectory,request,false);
    }

    public static Map<String,Object> summary(PipelineConfig config) throws Exception {
        return inspect(config,false,null,null,true);
    }

    private static Map<String,Object> inspect(PipelineConfig config, boolean verifyContents, Path archiveDirectory,
                                               Retention request, boolean summary) throws Exception {
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            Map<String,Object> before=journal.status();
            String phase=(String)before.get("errorStage");
            if(!"ERROR".equals(before.get("run_state"))||phase==null||
                    !Arrays.asList("SOURCE_CONNECT","SOURCE_READ","SOURCE_DECODE","SOURCE_SNAPSHOT","SOURCE_DISCOVERY","DDL","NORMALIZE").contains(phase))
                throw new IllegalStateException("SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR");
            var archive = DatabaseSources.retainedArchive(config.effectiveSourceType());
            String unavailable = archive == null ? "SOURCE_RETAINED_ARCHIVE_UNAVAILABLE" : archive.unavailableCode();
            if (archive == null && archiveDirectory != null) throw new IllegalStateException(unavailable);
            if(verifyContents&&(!config.supportsRetainedTransactionReview()||!"SOURCE_DECODE".equals(phase)
                    ||"CLAIMED".equals(before.get("captureLeaseState"))))
                throw new IllegalStateException(unavailable);
            SourcePosition checkpoint=journal.captured();
            String checkpointHash=checkpoint==null?null:Codec.sha256(Codec.encode(checkpoint));
            RetainedCaptureArchive.Cut capture = null;
            if(request!=null){
                request.authorize.call();
                if(checkpointHash==null||!(before.get("errorGeneration") instanceof Number)
                        ||((Number)before.get("errorGeneration")).longValue()!=request.errorGeneration)
                    throw new IllegalStateException("SOURCE_REVIEW_STALE");
                if (archive == null) throw new IllegalStateException(unavailable);
                archiveDirectory=archive.directory(archiveDirectory,true);
                capture=archiveCut(config,before,checkpointHash,request.errorGeneration,request.boundaryHash,request.original);
                Map<String,Object> existing=archive.existing(archiveDirectory,capture);
                if(existing!=null){
                    requireUnchanged(journal,before,checkpoint);
                    request.authorize.call();
                    addExclusionPlan(config,journal,before,existing);
                    return existing;
                }
            }
            Map<String,Object> nativeEvidence=new LinkedHashMap<>();
            if ("DDL".equals(phase))
                nativeEvidence.putAll(journal.sourceFailureEvidence((String)before.get("errorCode"),
                        ((Number)before.get("errorGeneration")).longValue(),checkpoint));
            ByteArrayOutputStream retained=archiveDirectory==null?null:new ByteArrayOutputStream();
            var installedSource = DatabaseSources.find(config.effectiveSourceType());
            boolean checkInitial = installedSource != null && installedSource.initialConnectionReviewCode() != null
                    && "SOURCE_CONNECT".equals(phase);
            boolean deferred = summary && "DDL".equals(phase) && "GAUSSDB".equals(config.effectiveSourceType())
                    && checkpoint!=null && checkpoint.getPayload().containsKey("csn");
            String admission = deferred ? "GAUSSDB_SOURCE_PROBE_DEFERRED" : SourceCaptureRecovery.inspect(config, journal, before, checkpoint, phase, nativeEvidence,
                    initial -> checkpoint == null && !initial && !checkInitial ? "SOURCE_POSITION_UNAVAILABLE"
                            : probe(config, (String) before.get("generation"), checkpoint, journal, phase,
                                    nativeEvidence, verifyContents, retained, request == null ? null : request.boundaryHash));

            var catalogReview = recoveryCatalog(config.effectiveSourceType());
            if (!deferred && catalogReview != null) catalogUnavailable(nativeEvidence, catalogReview, admission);

            if(verifyContents&&!nativeEvidence.containsKey("nextTransactionContents"))
                throw new IllegalStateException(request==null?unavailable+": "+admission:
                        "SOURCE_REVIEW_STALE".equals(admission)?admission:unavailable);
            requireUnchanged(journal,before,checkpoint);

            Map<String,Object> report=new LinkedHashMap<>();
            report.put("taskId",config.pipelineId);
            report.put("sourceType",config.effectiveSourceType());
            report.put("errorGeneration",before.get("errorGeneration"));
            report.put("phase",phase);
            report.put("failureCode",before.get("errorCode"));
            report.put("lastCapturedSequence",before.get("lastSequence").toString());
            if(checkpointHash!=null)report.put("checkpointHash",checkpointHash);
            report.put("sourceAdmission",admission);
            if ("SOURCE_CONNECT".equals(phase))
                report.put("sourceEndpoints", SourceConnectionDiagnostics.endpoints(config));
            report.put("affectedSubscriptions",config.subscribers());
            report.put("scope","UNPROVEN_SOURCE_RANGE");
            report.put("actions",deferred ? List.of() : actions(admission,phase,config.effectiveSourceType(),(String)before.get("errorCode")));
            report.putAll(nativeEvidence);
            if (nativeEvidence.get("blockedArchiveOperation") instanceof Map<?, ?> operation
                    && "MATCHED".equals(operation.get("state"))) {
                String reviewFlag = io.github.rivomesh.cdc.SourceDdlRecovery.reviewReportFlag(config);
                if (reviewFlag != null) report.put(reviewFlag, true);
            }
            if (catalogReview != null && TaskScopes.coLocatedExternalJournal(config, config.effectiveSourceType())) {
                for (var failure : catalogReview.failures()) {
                    if (failure.coLocatedExternalReviewFlag() != null && failure.event(nativeEvidence) != null)
                        report.put(failure.coLocatedExternalReviewFlag(), true);
                }
            }
            var schemaWorkflow = SourceSchemaWorkflows.forTask(config);
            if (schemaWorkflow != null) {
                var observation = new SourceSchemaWorkflows.Observation(before, checkpoint, phase, nativeEvidence,
                        journal::schemas, () -> requireUnchanged(journal,before,checkpoint), PipelineEngine::sourceErrorCode);
                schemaWorkflow.addReviewEvidence(config, observation, report);
            }
            if(archiveDirectory!=null){
                if(request!=null)request.authorize.call();
                report.put("retainedEvidence",archive.retain(archiveDirectory,report,retained.toByteArray(),capture));
                if(request!=null)addExclusionPlan(config,journal,before,report);
            }
            return report;
        }
    }

    private static RetainedCaptureArchive.Cut archiveCut(PipelineConfig config, Map<String,Object> state, String checkpoint,
            long errorGeneration, String boundary, RetainedCaptureArchive.Owner owner) {
        return new RetainedCaptureArchive.Cut(config.pipelineId, config.fingerprint(), (String)state.get("generation"),
                checkpoint, errorGeneration, boundary, owner);
    }

    private static void addExclusionPlan(PipelineConfig config, JdbcJournal journal, Map<String,Object> state,
                                         Map<String,Object> report) throws Exception {
        try {
            report.put("exclusionPlan",plan(config,journal,state,report).summary());
        } catch (IllegalStateException ineligible) {
            if (!"CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED".equals(ineligible.getMessage())) throw ineligible;
            report.put("exclusionBlock",ineligible.getMessage());
        }
    }

    private static CaptureExclusionPlan plan(PipelineConfig config, JdbcJournal journal, Map<String,Object> state,
                                             Map<String,Object> report) throws Exception {
        Map<?,?> boundary = (Map<?,?>) report.get("nextTransactionHeaders");
        Map<?,?> archive = (Map<?,?>) report.get("retainedEvidence");
        CaptureExclusionPlan plan = new CaptureExclusionPlan();
        plan.pipelineId = config.pipelineId;
        plan.generation = (String) state.get("generation");
        plan.epoch = ((Number) state.get("epoch")).longValue();
        plan.errorGeneration = ((Number) state.get("errorGeneration")).longValue();
        plan.afterSequence = ((Number) state.get("lastSequence")).longValue();
        plan.checkpointHash = (String) report.get("checkpointHash");
        plan.boundaryHash = (String) boundary.get("boundaryHash");
        plan.transactionId = (String) boundary.get("transactionId");
        plan.archiveSha256 = (String) archive.get("archiveSha256");
        var provider = DatabaseSources.find(config.effectiveSourceType());
        for (Object rawName : (Iterable<?>) boundary.get("tables")) {
            String tableName = (String) rawName;
            int separator = tableName.indexOf('.');
            String database = tableName.substring(0,separator);
            if (!config.databases.contains(database)) continue;
            String tableId = TableSchema.identity(database,"",tableName.substring(separator+1));
            TableSchema table = journal.latestSchema(tableId);
            Journal.SnapshotState snapshot = journal.snapshot("source",tableId);
            if (table == null || provider == null || !provider.permitsTransactionExclusion(table)
                    || snapshot == null || !"COMPLETE".equals(snapshot.state)
                    || snapshot.schemaVersion != table.version)
                throw new IllegalStateException("CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED");
            for (PipelineConfig.Target target : config.targets) {
                if (!target.mappings.containsKey(database)) continue;
                if (!target.product.jdbcSink())
                    throw new IllegalStateException("CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED");
                plan.affectedSubscriptions.computeIfAbsent(target.id,ignored -> new ArrayList<>()).add(tableName);
            }
        }
        if (plan.affectedSubscriptions.isEmpty())
            throw new IllegalStateException("CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED");
        return plan;
    }

    static void requireUnchanged(JdbcJournal journal,Map<String,Object> before,SourcePosition checkpoint)throws Exception{
        Map<String,Object> after=journal.status();
        for(String key:Arrays.asList("generation","epoch","run_state","errorGeneration","errorCode","lastSequence"))
            if(!Objects.equals(before.get(key),after.get(key)))throw new IllegalStateException("SOURCE_REVIEW_STALE");
        if(!Objects.equals(checkpoint,journal.captured()))throw new IllegalStateException("SOURCE_REVIEW_STALE");
    }

    private static String probe(PipelineConfig config,String generation,SourcePosition checkpoint,JdbcJournal journal,
                                String phase,Map<String,Object> nativeEvidence,boolean verifyContents,
                                ByteArrayOutputStream retained,String expectedBoundary)throws Exception{
        // Read journal dependencies before the source probe so storage errors cannot look like source failures.
        List<SourcePosition> dependencies=journal.dependencies();
        String sourceType = config.effectiveSourceType();
        String schemaScope = schemaScope(sourceType, phase);
        List<TableSchema> history = schemaScope == null ? List.of() : journal.schemas();
        var catalogReview = recoveryCatalog(sourceType);
        try(SourceAdapter source=PipelineSources.open(config,generation)){
            source.validateFailover(checkpoint,dependencies);
            if (checkpoint == null) {
                var installedSource = DatabaseSources.find(sourceType);
                String code = installedSource == null ? null : installedSource.initialConnectionReviewCode();
                return code == null ? SourceCaptureRecovery.initialProbeSuccessCode(sourceType) : code;
            }
            if (nativeEvidence.get("blockedArchiveEvent") instanceof Map<?, ?> proof && proof.get("event") != null
                    && source instanceof ArchivedSourceRecovery archive) {
                try {
                    nativeEvidence.put("blockedArchiveOperation",
                            archive.reviewArchivedFailure(checkpoint, history, Codec.JSON.valueToTree(proof.get("event"))));
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                } catch (Exception unavailable) {
                    nativeEvidence.put("blockedArchiveOperation", Map.of("state", "UNAVAILABLE",
                            "code", PipelineEngine.sourceErrorCode(unavailable)));
                }
            }
            if(schemaScope!=null){
                try{
                    List<TableSchema> catalog=source.discover();
                    var modifier = catalogReview == null ? null : catalogReview.columnModifier();
                    var drift = modifier == null ? SourceSchemaReview.compare(schemaScope, history, catalog)
                            : SourceSchemaReview.compare(schemaScope, history, catalog, modifier);
                    nativeEvidence.put("schemaDrift", drift);
                    if (catalogReview != null) {
                        for (var failure : catalogReview.failures()) {
                            var inspected = failure.inspect(source, nativeEvidence);
                            if (inspected != null) nativeEvidence.put(failure.catalogKey(), inspected);
                        }
                    }
                }catch(InterruptedException interrupted){
                    throw interrupted;
                }catch(Exception unavailable){
                    String code=PipelineEngine.sourceErrorCode(unavailable);
                    nativeEvidence.put("schemaDrift",SourceSchemaReview.unavailable(schemaScope,code));
                    if (catalogReview != null) catalogUnavailable(nativeEvidence, catalogReview, code);
                }
            }
            if(source instanceof RetainedTransactionSource retainedSource&&"SOURCE_DECODE".equals(phase)){
                try{
                    Map<String,Object> boundary=retainedSource.inspectDecodeBoundary(checkpoint);
                    if(boundary!=null){
                        if(expectedBoundary!=null&&!expectedBoundary.equals(boundary.get("boundaryHash")))
                            return "SOURCE_REVIEW_STALE";
                        nativeEvidence.put("nextTransactionHeaders",boundary);
                        if(verifyContents)nativeEvidence.put("nextTransactionContents",retainedSource.verifyTransactionContents(checkpoint,boundary,retained));
                    }
                }catch(java.sql.SQLException unavailable){
                    // A missing, rotated or unreadable source file leaves only the admission result.
                }
            }
            return "SOURCE_CHECKPOINT_AVAILABLE";
        }catch(InterruptedException interrupted){
            Thread.currentThread().interrupt();
            throw interrupted;
        }catch(Exception failure){
            String code = PipelineEngine.sourceErrorCode(failure,io.github.rivomesh.cdc.PipelineFailure.Phase.valueOf(phase),
                    config.effectiveSourceType());
            if ("SOURCE_CONNECT".equals(phase)) nativeEvidence.put("sourceConnectionCheck",
                    FailureDiagnostics.context(phase,code,null,failure));
            return code;
        }
    }

    private static void catalogUnavailable(Map<String, Object> evidence, RecoveryCatalog catalog, String code) {
        for (var failure : catalog.failures()) {
            if (failure.event(evidence) != null)
                evidence.putIfAbsent(failure.catalogKey(), Map.of("state", "UNAVAILABLE", "code", code));
        }
    }

    private static RecoveryCatalog recoveryCatalog(String sourceType) {
        var provider = DatabaseSources.find(sourceType);
        return provider == null ? null : provider.recoveryCatalog();
    }

    static String schemaScope(String sourceType, String phase) {
        if (!"DDL".equals(phase) || sourceType == null) return null;
        var policy = recoveryCatalog(sourceType);
        return policy == null ? null : policy.schemaScope();
    }

    static List<String> actions(String admission,String phase,String sourceType,String failureCode){
        var provider = DatabaseSources.find(sourceType);
        var actions = provider == null ? List.<String>of() : provider.recoveryActions(admission);
        if (!actions.isEmpty()) return actions;
        if("SOURCE_CONNECTION_CHECK_PASSED".equals(admission))
            return List.of("PRESERVE_SOURCE_LOGS","REPAIR_CAPTURE_CAUSE");
        if("SOURCE_POSITION_UNAVAILABLE".equals(admission))
            return Arrays.asList("PRESERVE_SOURCE_LOGS","REPAIR_CAPTURE_CAUSE","REVIEW_NEW_BASELINE");
        if("SOURCE_CHECKPOINT_AVAILABLE".equals(admission)){
            var policy = recoveryCatalog(sourceType);
            boolean requiresBaseline = policy != null && failureCode != null && policy.newBaselineFailures().contains(failureCode);
            if ("DDL".equals(phase) && requiresBaseline)
                return Arrays.asList("PRESERVE_SOURCE_LOGS","REVIEW_NEW_BASELINE");
            if("SOURCE_CONNECT".equals(phase)||"SOURCE_READ".equals(phase))
                return Arrays.asList("PRESERVE_SOURCE_LOGS","RETRY_ORIGINAL_CHECKPOINT");
            return Arrays.asList("PRESERVE_SOURCE_LOGS","REPAIR_CAPTURE_CAUSE","RETRY_ORIGINAL_CHECKPOINT");
        }
        return Arrays.asList("PRESERVE_SOURCE_LOGS","RESTORE_LOGS_OR_SELECT_ELIGIBLE_SOURCE","REVIEW_NEW_BASELINE");
    }
}

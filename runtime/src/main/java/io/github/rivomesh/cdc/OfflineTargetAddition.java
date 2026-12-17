package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.api.SourcePosition;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Adds one supported message target for CDC only at an eligible stopped task's captured cut. */
public final class OfflineTargetAddition {
    private static final java.util.Map<String, String> TARGET_ADDITION_TIMEOUTS = java.util.Map.of(
            "loginTimeout", "1", "connectTimeout", "1", "socketTimeout", "1", "cancelSignalTimeout", "1",
            "sslResponseTimeout", "1000", "gssResponseTimeout", "1000");
    private OfflineTargetAddition() {}

    public record Result(String code,String targetId,String generation,long startSequence,SourcePosition startPosition) {}
    public enum ReviewStatus { READY, BLOCKED, ALREADY_APPLIED }
    public record Review(ReviewStatus status,String code,String targetId,Long observedStartSequence,String nextAction) {}
    public record ApprovalPreview(Review review,String cutSha256) {}
    public static final class CommitUncertain extends SQLException {
        private CommitUncertain(Exception cause){super("TARGET_ADDITION_COMMIT_UNCERTAIN",cause);}
    }
    private record Cut(long epoch,String generation,long sequence,SourcePosition capture,boolean alreadyApplied,String localFile) {}

    /** Review validated configurations in a single metadata snapshot without reserving a cut or contacting a broker. */
    public static Review review(PipelineConfig before,PipelineConfig after) {
        return approvalPreview(before,after).review;
    }

    /** Returns a digest that the controller can bind to the reviewed candidate and current authorization. */
    public static ApprovalPreview approvalPreview(PipelineConfig before,PipelineConfig after) {
        String targetId=null;
        try {
            var addition=explicitAddition(before,after);
            targetId=addition.id;
            if(PreparedMessageTargets.prepared(addition))
                return new ApprovalPreview(rejectedReview(targetId,PreparedMessageTargets.operatorRequired(addition)),null);
            if(addition.fixedMessageAppend())
                return new ApprovalPreview(rejectedReview(targetId,
                        BrokerMessageBindings.physicalTopicProfile(addition.productId()).codes().clusterRequired()),null);
            String localFile=local(before)?LocalMessageTargetAddition.fileIdentity(before):null;
            try(var journal=new JdbcJournal(before.existingJournalSettings());var connection=journal.connect();
                var deadline=new RepairConnectionGuard(connection,30000)) {
                if (localFile != null) LocalMessageTargetAddition.begin(connection, true);
                else nativeAddition(before).begin(connection, true, 25000);
                var cut=checkCut(journal,connection,before,after,addition,before.fingerprint(),after.fingerprint(),false,()->{},localFile);
                deadline.verify();
                connection.rollback();
                return new ApprovalPreview(reviewResult(targetId,cut),cut.alreadyApplied?null:cutSha256(cut));
            }
        }catch(SQLException failure){
            return new ApprovalPreview(databaseReviewFailure(targetId,failure.getSQLState()),null);
        }catch(Exception failure){
            return new ApprovalPreview(rejectedReview(targetId,failure.getMessage()),null);
        }
    }

    /** The owner read returns a cut digest; the control plane decides whether it can authorize an apply. */
    public static ApprovalPreview ownerReview(PipelineConfig before,PipelineConfig after,long deadlineNanos){
        return ownerReview(before,after,deadlineNanos,null);
    }

    public static ApprovalPreview ownerReview(PipelineConfig before,PipelineConfig after,long deadlineNanos,
                                               PreparedMessageTargets.OwnerAuthority preparedAuthority){
        String targetId=null;
        try{
            var addition=explicitAddition(before,after);
            targetId=addition.id;
            if(PreparedMessageTargets.prepared(addition)&&preparedAuthority==null)
                return new ApprovalPreview(rejectedReview(targetId,PreparedMessageTargets.operatorRequired(addition)),null);
            if(local(before))return new ApprovalPreview(rejectedReview(targetId,"TARGET_ADDITION_LOCAL_OWNER_UNSUPPORTED"),null);
            if(remainingMillis(deadlineNanos)<2000)return new ApprovalPreview(ownerReviewUnavailable(targetId),null);
            var settings=before.existingJournalSettings();
            var nativeAddition = nativeAddition(before);
            try(var connection=io.github.rivomesh.JdbcConnections.hasManagedCaReference(settings.url)
                    ? io.github.rivomesh.platform.WorkerJdbcTrust.openBounded(settings.driver, settings.url,
                            settings.username, settings.password, TARGET_ADDITION_TIMEOUTS)
                    : nativeAddition.connectReview(settings.url, settings.username, settings.password)){
                if(connection==null)return new ApprovalPreview(ownerReviewUnavailable(targetId),null);
                long remaining=remainingMillis(deadlineNanos);
                if(remaining<1)return new ApprovalPreview(ownerReviewUnavailable(targetId),null);
                try(var guard=new RepairConnectionGuard(connection,remaining)){
                    nativeAddition.begin(connection,true,remaining);
                    try(var journal=JdbcJournal.openReview(settings,connection)){
                        var cut=checkCut(journal,connection,before,after,addition,before.fingerprint(),after.fingerprint(),false,()->{},null);
                        var preparedSchemas=preparedAuthority!=null&&!cut.alreadyApplied?journal.currentSchemas(connection):null;
                        if(preparedAuthority!=null&&cut.alreadyApplied)verifyPreparedCursor(journal,connection,before,addition,cut);
                        guard.verify();
                        connection.rollback();
                        if(preparedSchemas!=null){
                            try(var prepared=PreparedMessageTargets.open(preparedAuthority.brokerTools(),before,addition,cut.generation,
                                    preparedSchemas,deadlineNanos)){
                                var profile = PreparedMessageTargets.originReview(addition);
                                return new ApprovalPreview(new Review(ReviewStatus.READY,profile.verifiedCode(),
                                        targetId,cut.sequence,profile.verifiedAction()),
                                        preparedApproval(cut,preparedAuthority,prepared.identityHash()));
                            }
                        }
                        var isolation = BrokerMessageBindings.sharedAppendIsolation(addition);
                        if(!cut.alreadyApplied && isolation != null)
                            return new ApprovalPreview(new Review(ReviewStatus.BLOCKED,isolation.sharedIsolationCode(),
                                    targetId,cut.sequence,isolation.sharedIsolationAction()),null);
                        if(!cut.alreadyApplied&&MessageDestinationReservations.additionProfile(addition)){
                            String refused=MessageDestinationReservations.nativeVacancy(addition,deadlineNanos);
                            if(refused!=null)return new ApprovalPreview(new Review(ReviewStatus.BLOCKED,refused,
                                    targetId,cut.sequence,MessageDestinationReservations.action(addition.productId(), refused)),null);
                        }
                        return new ApprovalPreview(reviewResult(targetId,cut),cut.alreadyApplied?null:cutSha256(cut));
                    }
                }
            }
        }catch(SQLException failure){
            return new ApprovalPreview(remainingMillis(deadlineNanos)<=0?ownerReviewUnavailable(targetId)
                    :databaseReviewFailure(targetId,failure.getSQLState()),null);
        }catch(Exception failure){
            return new ApprovalPreview(remainingMillis(deadlineNanos)<=0?ownerReviewUnavailable(targetId)
                    :rejectedReview(targetId,failure.getMessage()),null);
        }
    }

    private static long remainingMillis(long deadlineNanos){
        return TimeUnit.NANOSECONDS.toMillis(deadlineNanos-System.nanoTime());
    }

    private static Review ownerReviewUnavailable(String targetId){
        return blocked(targetId,"TARGET_ADDITION_OWNER_REVIEW_UNAVAILABLE",
                "The owner could not finish the database review within the read budget. Retry from the management console.");
    }

    private static Review reviewResult(String targetId,Cut cut){
        if(cut.alreadyApplied)
            return new Review(ReviewStatus.ALREADY_APPLIED,"TARGET_ADDITION_ALREADY_APPLIED",targetId,cut.sequence,
                    "Use the applied candidate configuration. Its recorded starting sequence is shown.");
        return new Review(ReviewStatus.READY,"TARGET_ADDITION_REVIEW_READY",targetId,cut.sequence,
                "Keep the worker stopped. The starting sequence is checked again before applying. The broker is checked when the target starts.");
    }

    public static Result apply(PipelineConfig before,PipelineConfig after)throws Exception{
        return apply(before,after,null,()->{},()->{},false,null,null);
    }

    public static Result applyPreparedMessage(PipelineConfig before,PipelineConfig after,java.nio.file.Path brokerTools)throws Exception{
        return apply(before,after,null,()->{},()->{},false,Objects.requireNonNull(brokerTools),null);
    }

    /** Applies a reviewed cut; reconciliation of an already committed cut needs no second write authorization. */
    public static Result applyReviewed(PipelineConfig before,PipelineConfig after,String approvedCut,
                                       Runnable authorize,Runnable confirmOriginal)throws Exception{
        if(approvedCut==null||!approvedCut.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("TARGET_ADDITION_APPROVAL_INVALID");
        return apply(before,after,approvedCut,authorize,confirmOriginal,false,null,null);
    }

    public static Result applyOwnerReviewed(PipelineConfig before,PipelineConfig after,String approvedCut,
                                            Runnable authorize,Runnable confirmOriginal)throws Exception{
        return applyOwnerReviewed(before,after,approvedCut,authorize,confirmOriginal,null);
    }

    public static Result applyOwnerReviewed(PipelineConfig before,PipelineConfig after,String approvedCut,
                                            Runnable authorize,Runnable confirmOriginal,
                                            PreparedMessageTargets.OwnerAuthority preparedAuthority)throws Exception{
        if(approvedCut==null||!approvedCut.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("TARGET_ADDITION_APPROVAL_INVALID");
        return apply(before,after,approvedCut,authorize,confirmOriginal,true,
                preparedAuthority==null?null:preparedAuthority.brokerTools(),preparedAuthority);
    }

    private static Result apply(PipelineConfig before,PipelineConfig after,String approvedCut,
                                Runnable authorize,Runnable confirmOriginal,boolean owner,java.nio.file.Path brokerTools,
                                PreparedMessageTargets.OwnerAuthority preparedAuthority)throws Exception{
        var addition=explicitAddition(before,after);
        if(PreparedMessageTargets.prepared(addition)!=(brokerTools!=null))
            throw new IllegalArgumentException(PreparedMessageTargets.operatorRequired(addition));
        if(PreparedMessageTargets.prepared(addition)&&(PreparedMessageTargets.ownerNode(addition)!=null)!=(preparedAuthority!=null))
            throw new IllegalArgumentException(PreparedMessageTargets.ownerRequired(addition));
        if(owner&&(local(before)||!supportsOwnerApply(addition)))
            throw new IllegalArgumentException("TARGET_ADDITION_RATIS_PROFILE_UNSUPPORTED");
        if(!owner&&addition.fixedMessageAppend())
            throw new IllegalArgumentException(BrokerMessageBindings.physicalTopicProfile(addition.productId()).codes().clusterRequired());
        var settings=before.existingJournalSettings();
        String localFile=local(before)?LocalMessageTargetAddition.fileIdentity(before):null;
        var external=localFile==null?nativeAddition(before):null;
        if (owner) {
            if (io.github.rivomesh.JdbcConnections.hasManagedCaReference(settings.url))
                settings.managedLoginTimeouts = TARGET_ADDITION_TIMEOUTS;
            else settings.url=external.boundedUrl(settings.url);
        }
        String previous=before.fingerprint(), candidate=after.fingerprint();
        boolean committing=false;
        try(var journal=new JdbcJournal(settings);var connection=journal.connect();
            var deadline=new RepairConnectionGuard(connection,owner&&preparedAuthority==null?8000:30000)){
            if(localFile!=null)LocalMessageTargetAddition.begin(connection,false);
            else external.begin(connection,false,owner&&preparedAuthority==null?4000:25000);
            var cut=checkCut(journal,connection,before,after,addition,previous,candidate,true,confirmOriginal,localFile);
            if(approvedCut!=null&&preparedAuthority==null&&!approvedCut.equals(cutSha256(cut)))
                throw new IllegalStateException("TARGET_ADDITION_PREVIEW_STALE");
            if(cut.alreadyApplied){
                if(brokerTools!=null){
                    String identity=verifyPreparedCursor(journal,connection,before,addition,cut);
                    if(preparedAuthority!=null&&!approvedCut.equals(preparedApproval(cut,preparedAuthority,identity)))
                        throw new IllegalStateException("TARGET_ADDITION_PREVIEW_STALE");
                }
                deadline.verify();
                connection.rollback();
                if(localFile!=null){
                    committing=true;
                    LocalMessageTargetAddition.syncCommitted(connection);
                }
                return new Result("TARGET_ADDITION_ALREADY_APPLIED",addition.id,cut.generation,cut.sequence,cut.capture);
            }

            long sequence=cut.sequence,epoch=cut.epoch;
            String generation=cut.generation;
            SourcePosition capture=cut.capture;
            if(preparedAuthority!=null)authorize.run();
            try(var prepared=brokerTools==null?null:PreparedMessageTargets.open(brokerTools,before,addition,generation,
                    journal.currentSchemas(connection))){
            if(preparedAuthority!=null&&!approvedCut.equals(preparedApproval(cut,preparedAuthority,prepared.identityHash())))
                throw new IllegalStateException("TARGET_ADDITION_PREVIEW_STALE");
            authorize.run();
            if(addition.fixedMessageAppend()){
                var profile = BrokerMessageBindings.physicalTopicProfile(addition.productId());
                var readiness = profile.inspect(addition, addition.messaging.physicalTopic,
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(2400));
                if (!profile.codes().observed().equals(readiness.code()))
                    throw new IllegalStateException(readiness.code());
            }
            if(owner&&MessageDestinationReservations.additionProfile(addition)){
                String refused=MessageDestinationReservations.nativeVacancy(addition,System.nanoTime()+TimeUnit.SECONDS.toNanos(1));
                if(refused!=null)throw new IllegalStateException(refused);
            }
            JdbcSubscriptionStart.introduced(journal,connection,external,addition.id,generation,previous,capture,sequence);
            int affected=JdbcJournal.execute(connection,"INSERT INTO "+journal.table("subscription")
                    +" (pipeline_id,subscription_id,acknowledged,run_state,error_generation) VALUES (?,?,?,'RUNNING',0)",
                    before.pipelineId,addition.id,sequence);
            if(affected!=1)throw new IllegalStateException("TARGET_ADDITION_SUBSCRIPTION_CHANGED");
            if(prepared!=null){
                JdbcJournal.execute(connection,"INSERT INTO "+journal.table("publication_schema")
                        +" (pipeline_id,subscription_id,table_id,schema_version,payload_hash) VALUES (?,?,'_transport',0,?)",
                        before.pipelineId,addition.id,prepared.identityHash());
                JdbcJournal.execute(connection,"INSERT INTO "+journal.table("publication_transport")
                        +" (pipeline_id,subscription_id,generation,payload) VALUES (?,?,?,?)",
                        before.pipelineId,addition.id,generation,prepared.progress());
            }
            affected=JdbcJournal.execute(connection,"INSERT INTO "+journal.table("publication")
                    +" (pipeline_id,subscription_id,generation,epoch,stream_seq) VALUES (?,?,?,?,?)",
                    before.pipelineId,addition.id,generation,epoch,sequence);
            if(affected!=1)throw new IllegalStateException("TARGET_ADDITION_SUBSCRIPTION_CHANGED");
            if(localFile==null){
                for(var target:before.targets){
                    if (TargetReceiptFingerprints.replace(connection, target, new Scope(before.pipelineId, target.id, generation),
                            previous, candidate) != 1) throw new IllegalStateException("TARGET_ADDITION_RECEIPT_CHANGED");
                }
            }else{
                LocalMessageTargetAddition.checkStorage(journal,connection,before,localFile);
            }
            exactUpdate(connection,"UPDATE "+journal.table("job")+" SET fingerprint=?,owner=NULL,lease_until=0"
                    +" WHERE pipeline_id=? AND generation=? AND fingerprint=?",candidate,before.pipelineId,generation,previous);
            journal.verifyIdentity(connection,candidate,after.subscribers());
            if(prepared!=null)prepared.verifyStillExclusive();
            deadline.verify(1000);
            authorize.run();
            deadline.verify(1000);
            committing=true;
            connection.commit();
            if(localFile!=null)LocalMessageTargetAddition.syncCommitted(connection);
            return new Result("TARGET_ADDITION_APPLIED",addition.id,generation,sequence,capture);
            }
        }catch(Exception failure){
            if(committing)throw new CommitUncertain(failure);
            throw failure;
        }
    }

    private static String verifyPreparedCursor(JdbcJournal journal,Connection connection,PipelineConfig config,
                                           PipelineConfig.Target target,Cut cut)throws Exception{
        var saved=new JdbcPublicationStore(journal,target.id,null).offlineReceipt(connection,cut.generation);
        String expected=PreparedMessageTargets.initialProgress(config,target,cut.generation);
        PreparedMessageTargets.validateProgress(target,saved.progress());
        if(saved.identityHash()==null||!saved.identityHash().matches("[a-f0-9]{64}")
                ||saved.sequence()==cut.sequence&&!expected.equals(saved.progress())
                ||saved.sequence()>cut.sequence&&expected.equals(saved.progress()))
            throw new IllegalStateException(PreparedMessageTargets.changedJournal(target));
        return saved.identityHash();
    }

    private static String preparedApproval(Cut cut,PreparedMessageTargets.OwnerAuthority authority,String identity){
        return Codec.sha256(Codec.encode(Map.of("cut",cutSha256(cut),"ownerDirectory",authority.directoryBinding(),
                "nativeReceipt",identity)));
    }

    private static String cutSha256(Cut cut){
        if(cut.localFile!=null)return Codec.sha256(Codec.encode(Map.of("generation",cut.generation,"startSequence",cut.sequence,
                "startPosition",cut.capture,"localFile",cut.localFile)));
        return Codec.sha256(Codec.encode(Map.of("generation",cut.generation,"startSequence",cut.sequence,"startPosition",cut.capture)));
    }

    private static JournalStoreProvider.OfflineTargetAddition nativeAddition(PipelineConfig config) {
        var provider = JournalStores.find(config.journal.productId());
        var profile = provider == null ? null : provider.offlineTargetAddition();
        if (profile == null) throw new IllegalArgumentException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
        return profile;
    }

    private static Cut checkCut(JdbcJournal journal,Connection connection,PipelineConfig before,PipelineConfig after,
                                PipelineConfig.Target addition,String previous,String candidate,boolean lock,Runnable confirmOriginal,
                                String localFile)throws Exception{
        if(localFile!=null)LocalMessageTargetAddition.checkStorage(journal,connection,before,localFile);
        var state=lock?journal.locked(connection):journal.readJob(connection);
        String fingerprint=(String)state.get("fingerprint"),generation=(String)state.get("generation");
        long sequence=(long)state.get("next")-1,epoch=(long)state.get("epoch");
        if(candidate.equals(fingerprint)){
            journal.verifyIdentity(connection,candidate,after.subscribers());
            var start=JdbcSubscriptionStart.introduction(journal,connection,addition.id,generation,previous,sequence);
            requireCapture(before,start.position());
            verifyNewCursor(journal,connection,addition.id,generation,start.excludedThrough(),lock);
            return new Cut(epoch,generation,start.excludedThrough(),start.position(),true,localFile);
        }
        if(!previous.equals(fingerprint))throw new IllegalStateException("JOURNAL_IDENTITY_MISMATCH");
        confirmOriginal.run();
        if((int)state.get("format")!=3)throw new IllegalStateException("TARGET_ADDITION_JOURNAL_PROFILE_UNSUPPORTED");
        if(state.get("owner")!=null&&(localFile!=null||(long)state.get("lease")>journal.now(connection)))
            throw new IllegalStateException("TARGET_ADDITION_STOP_WORKER_REQUIRED");
        if(!("RUNNING".equals(state.get("state"))||"OPERATOR_PAUSED".equals(state.get("errorCode"))))
            throw new IllegalStateException("TARGET_ADDITION_HEALTHY_TASK_REQUIRED");
        if(localFile!=null&&(!"RUNNING".equals(state.get("state"))||state.get("errorCode")!=null))
            throw new IllegalStateException("TARGET_ADDITION_HEALTHY_TASK_REQUIRED");
        journal.verifyIdentity(connection,previous,before.subscribers());
        if((long)state.get("normalized")!=sequence)throw drainRequired();
        for(var subscription:journal.subscriptions(connection))
            if(subscription.acknowledged!=sequence||!"RUNNING".equals(subscription.state)||subscription.errorCode!=null)
                throw drainRequired();
        String captureJson=(String)state.get("captured");
        SourcePosition capture=captureJson==null?null:Codec.decode(captureJson,SourcePosition.class);
        requireCapture(before,capture);
        if(localFile!=null)LocalMessageTargetAddition.requireBoundedSchemas(journal,connection,addition);
        List<TableSchema> tables=journal.currentSchemas(connection);
        if(tables.stream().noneMatch(addition::includes))throw new IllegalStateException("TARGET_ADDITION_SCOPE_EMPTY");
        Map<String,Journal.SnapshotState> snapshots=new HashMap<>();
        for(TableSchema table:tables){
            var snapshot=journal.snapshot(connection,"source",table.id,lock);
            if(snapshot==null||!"COMPLETE".equals(snapshot.state))throw drainRequired();
            if(!DatabaseSources.coversRetainedPosition(before.effectiveSourceType(),capture,snapshot.baseline))
                throw new IllegalStateException("TARGET_ADDITION_SNAPSHOT_AHEAD_OF_CUT");
            snapshots.put(table.id,snapshot);
        }
        if(localFile!=null){
            LocalMessageTargetAddition.verifyOriginal(journal,connection,before,addition,generation,epoch,sequence,capture,tables,snapshots);
            return new Cut(epoch,generation,sequence,capture,false,localFile);
        }
        for(var target:before.targets){
            JdbcTargets.require(target.productId()).provider().checkReceiptLayout(connection,target.metadataSchema);
            JdbcTargets.requireMaintenance(target.productId()).requireReleasedWriter(connection,target.metadataSchema);
            var routing=target.routing();
            routing.verify(tables);
            JdbcSink.requireConsistentTargetCut(before.targetSettings(target,generation),connection,
                    tables.stream().filter(routing::includes).toList(),snapshots,sequence,epoch,lock);
        }
        return new Cut(epoch,generation,sequence,capture,false,null);
    }

    private static Review rejectedReview(String targetId,String reason){
        String code=reason==null?"":reason;
        String brokerAction = MessageConnectorV1.localAppendAction(code);
        if (brokerAction == null) brokerAction = PreparedMessageTargets.action(code);
        if (brokerAction == null) brokerAction = BrokerMessageBindings.fixedAppendAction(code);
        String guidance = brokerAction == null ? LegacyJdbcOperations.targetAdditionGuidance(code) : brokerAction;
        String action=guidance != null ? guidance : switch(code){
            case "TARGET_ADDITION_PROFILE_UNSUPPORTED","TARGET_ADDITION_JOURNAL_PROFILE_UNSUPPORTED" ->
                    "Use a stopped task whose source supports offline target addition with colocated JDBC storage or private local journal storage and an eligible message target.";
            case "TARGET_ADDITION_LOCAL_OWNER_UNSUPPORTED" ->
                    "For a local journal, use standalone mode with existing full-and-incremental message targets and a new incremental message target.";
            case "TARGET_ADDITION_LOCAL_LAYOUT_REQUIRED" ->
                    "Start the original task with this release to prepare its local journal metadata, then drain and stop the worker before reviewing.";
            case "TARGET_ADDITION_LOCAL_FILE_UNVERIFIED" ->
                    "Use the existing private local journal directory and the same canonical path in both configurations.";
            case "TARGET_ADDITION_CONFIG_SCOPE_CHANGED" ->
                    "Create a candidate that keeps the original configuration and adds exactly one target.";
            case "TARGET_ADDITION_NEW_TARGET_UNSUPPORTED" ->
                    "Choose an incremental-only target with automatic creation and a supported offline publication profile.";
            case "TARGET_ADDITION_STOP_WORKER_REQUIRED" ->
                    "Stop the worker and wait for its lease to release before reviewing again.";
            case "TARGET_ADDITION_HEALTHY_TASK_REQUIRED" ->
                    "Resolve the task error and bring the existing task to a healthy state before stopping the worker.";
            case "TARGET_ADDITION_DRAIN_REQUIRED" ->
                    "Finish the source snapshot and let every existing target acknowledge pending changes, then stop the worker.";
            case "TARGET_ADDITION_SCOPE_EMPTY" ->
                    "Map at least one source table already captured by the task.";
            case "TARGET_ADDITION_SNAPSHOT_AHEAD_OF_CUT" ->
                    "Catch up the source capture to the completed snapshot and let existing targets acknowledge the cut.";
            case "TARGET_ADDITION_GAP_REQUIRES_PLAN" ->
                    "Review prior skipped transactions and reconcile the target before attempting to add another target.";
            case "JOURNAL_IDENTITY_MISMATCH","JOURNAL_NOT_INITIALIZED","SUBSCRIPTION_MIGRATION_REQUIRED" ->
                    "Check the original task configuration and select its existing journal.";
            case "TARGET_ADDITION_PROVENANCE_MISSING","TARGET_ADDITION_START_CHANGED" ->
                    "Review the existing target addition records before retrying the operation.";
            case "JOURNAL_NAMESPACE_MIGRATION_REQUIRED","JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED" ->
                    "Upgrade the existing journal metadata through the supported migration before reviewing again.";
            case "WRITER_ASSIGNMENT_TARGET_CHECKPOINT_CHANGED","WRITER_ASSIGNMENT_TARGET_SNAPSHOT_CHANGED",
                    "DESTINATION_ALREADY_OWNED","SINK_IDENTITY_MISMATCH","SINK_SCHEMA_NOT_PREPARED",
                    "SINK_SCHEMA_MIGRATION_REQUIRED","SINK_RECOVERY_METADATA_INCOMPLETE","SINK_SKIP_CHECKPOINT_INVALID",
                    "TARGET_PRIMARY_KEY_MISMATCH","TARGET_FOREIGN_KEYS_REQUIRE_PLAN","TARGET_TRIGGERS_REQUIRE_PLAN" ->
                    "Reconcile the existing target's saved checkpoint, ownership and table structure before retrying.";
            case "REPAIR_TIMED_OUT","REPAIR_INTERRUPTED" ->
                    "Retry the review after the database is available and idle.";
            default -> null;
        };
        return action==null
                ? blocked(targetId,"TARGET_ADDITION_REVIEW_FAILED","Check the existing journal and target metadata before retrying the review.")
                : blocked(targetId,code,action);
    }

    private static Review databaseReviewFailure(String targetId,String sqlState){
        if(sqlState!=null&&(sqlState.startsWith("08")||sqlState.startsWith("28")))
            return blocked(targetId,"TARGET_ADDITION_DATABASE_UNAVAILABLE","Check the database endpoint and login used by the existing task.");
        return switch(sqlState==null?"":sqlState){
            case "42501" -> blocked(targetId,"TARGET_ADDITION_READ_PERMISSION_REQUIRED","Grant the task login access to read the existing journal, target metadata and tables.");
            case "42P01","42703","3F000" -> blocked(targetId,"TARGET_ADDITION_METADATA_MISSING","Verify the existing journal and target schemas and complete any required metadata migration.");
            case "55P03","57014","40001" -> blocked(targetId,"TARGET_ADDITION_REVIEW_BUSY","Retry the review after the database is idle.");
            default -> rejectedReview(targetId,null);
        };
    }

    private static Review blocked(String targetId,String code,String action){
        return new Review(ReviewStatus.BLOCKED,code,targetId,null,action);
    }

    static PipelineConfig.Target explicitAddition(PipelineConfig before,PipelineConfig after){
        var storage=before.journal;
        boolean local=local(before);
        if(!before.supportsLegacyTask(LegacyTaskFeature.OFFLINE_TARGET_ADDITION)
                ||!local&&!"EXTERNAL".equals(storage.mode)
                ||storage.managedWriter||storage.writerAssignment!=null
                ||storage.splitStoreHandoff||storage.automaticFailover||storage.replicateLocalJournal
                ||before.targets.isEmpty()||before.hasFlatHistoricalStart()||before.publicationHistoryFromFirstSend)
            throw new IllegalArgumentException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
        if(!local){
            var profile = nativeAddition(before);
            for(var target:before.targets){
                if(!profile.supportsTarget(target.productId())
                        ||target.effectiveSyncMode()!=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                        ||target.existingForeignKeys||target.tableRoutes.stream().anyMatch(TableRouting.Rule::sharded))
                    throw new IllegalArgumentException("TARGET_ADDITION_PROFILE_UNSUPPORTED");
                if(!Objects.equals(storage.url,target.url)||!Objects.equals(storage.username,target.username))
                    throw new IllegalArgumentException(LegacyJdbcOperations.name("targetAdditionJournalRequired",
                            "TARGET_ADDITION_COLOCATED_JDBC_REQUIRED"));
            }
        }
        var ids=before.subscribers();
        if(after.targets.size()!=before.targets.size()+1)
            throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
        var added=after.targets.stream().filter(target->!ids.contains(target.id)).toList();
        if(added.size()!=1)throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
        var addition=added.getFirst();
        if(!supportsPublicationStart(addition))
            throw new IllegalArgumentException("TARGET_ADDITION_NEW_TARGET_UNSUPPORTED");
        requireUnchangedScope(Codec.JSON.valueToTree(before),Codec.JSON.valueToTree(after),after.targets.indexOf(addition));
        if(local)LocalMessageTargetAddition.requireProfile(before,after,addition);
        return addition;
    }

    // Compare a detached document. A bound task adds exactly one destination and its matching pin.
    static void requireUnchangedScope(ObjectNode original,ObjectNode candidate,int index) {
        var added=((ArrayNode)candidate.get("targets")).remove(index);
        if (original.hasNonNull("connectionBindings")) {
            String id=added.path("id").textValue();
            if (id==null || !(candidate.at("/connectionBindings/targets") instanceof ObjectNode pins)
                    || original.at("/connectionBindings/targets").has(id) || !pins.hasNonNull(id))
                throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
            var pin=pins.remove(id);
            if (!pin.path("id").isTextual() || !pin.path("revision").isTextual()
                    || pin.size()!=(pin.has("role")?3:2) || pin.has("role") && !"SINK".equals(pin.path("role").textValue()))
                throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
        }
        if (!candidate.equals(original)) throw new IllegalArgumentException("TARGET_ADDITION_CONFIG_SCOPE_CHANGED");
    }

    private static boolean local(PipelineConfig config){return "LOCAL".equals(config.journal.mode);}
    private static boolean supportsPublicationStart(PipelineConfig.Target target) {
        if(target.fixedMessageAppend()||PreparedMessageTargets.prepared(target))return true;
        var messaging = target.messaging;
        if (target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY || messaging == null
                || messaging.retainPublicationAttempts || !messaging.autoCreate) {
            return false;
        }
        return BrokerMessageBindings.offlineAppend(target) || target.physicalMessageTarget()
                && messaging.physicalTopic == null && messaging.recoveryNotice == null;
    }

    public static boolean supportsOwnerApply(PipelineConfig.Target target) {
        return supportsPublicationStart(target) && (BrokerMessageBindings.ownerAppend(target) || target.fixedMessageAppend()
                || MessageDestinationReservations.additionProfile(target)
                || PreparedMessageTargets.prepared(target)&&PreparedMessageTargets.ownerNode(target)!=null);
    }

    private static void verifyNewCursor(JdbcJournal journal,Connection connection,String target,String generation,
                                        long start,boolean lock)throws SQLException{
        long acknowledged=journal.subscription(connection,target,lock).acknowledged;
        try(var query=connection.prepareStatement("SELECT stream_seq FROM "+journal.table("publication")
                +" WHERE pipeline_id=? AND subscription_id=? AND generation=?")){
            query.setString(1,journal.settings.pipelineId);
            query.setString(2,target);
            query.setString(3,generation);
            try(var rows=query.executeQuery()){
                if(acknowledged<start||!rows.next()||rows.getLong(1)<acknowledged)
                    throw new IllegalStateException("TARGET_ADDITION_START_CHANGED");
            }
        }
    }

    private static void requireCapture(PipelineConfig config,SourcePosition position){
        if(position==null||!config.source.clusterId.equals(position.getSourceId())
                ||!DatabaseSources.coversRetainedPosition(config.effectiveSourceType(),position,position))throw drainRequired();
    }

    private static IllegalStateException drainRequired(){return new IllegalStateException("TARGET_ADDITION_DRAIN_REQUIRED");}

    private static void exactUpdate(Connection connection,String sql,Object... values)throws SQLException{
        if(JdbcJournal.execute(connection,sql,values)!=1)throw new IllegalStateException("TARGET_ADDITION_RECEIPT_CHANGED");
    }
}

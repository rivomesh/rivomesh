package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.recovery.FailureEvidenceStore;
import io.github.rivomesh.recovery.SkipPlan;
import io.github.rivomesh.recovery.SkipReceipt;
import io.github.rivomesh.recovery.SkipResolution;

import java.sql.Connection;
import java.time.Instant;

/** Forward-only approval for a transaction rejected by the durable pre-send message size check. */
final class MessageTransactionSkip {
    private MessageTransactionSkip() {}

    static boolean supports(PipelineConfig.Target target) {
        return target!=null&&target.messaging!=null&&target.messaging.retainPublicationAttempts
                &&DestinationGapNotice.supports(target);
    }

    static FailureCheckpointInspection.Observation observe(PipelineConfig config,PipelineConfig.Target target,
                                                           FailureEvidenceStore.Envelope retained)throws Exception{
        try(var journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            try(var c=journal.connect();var deadline=new RepairConnectionGuard(c,30000)){
                c.setAutoCommit(false);
                var cut=requireCandidate(config,target,journal,c,retained);
                deadline.verify();
                c.rollback();
                var review=retained.value.review;
                var observation=new FailureCheckpointInspection.Observation();
                observation.evidenceId=retained.value.id;
                observation.evidenceHash=retained.hash;
                observation.observedAt=Instant.now().toString();
                observation.subscriptionId=target.id;
                observation.pipelineId=config.pipelineId;
                observation.generation=cut.generation();
                observation.fingerprint=config.fingerprint();
                observation.projectedHash=review.failure.projectedHash;
                observation.journalEpoch=cut.epoch();
                observation.errorGeneration=review.subscription.errorGeneration;
                observation.sequence=cut.failedSequence();
                observation.acknowledged=cut.acknowledged();
                observation.targetCheckpoint=checkpoint(cut);
                observation.verdict=FailureCheckpointInspection.Verdict.CHECKPOINT_NOT_ADVANCED;
                return observation;
            }
        }
    }

    static TransactionSkipRecovery.Result execute(PipelineConfig config,PipelineConfig.Target target,
                                                   FailureEvidenceStore.Envelope retained,String operation,
                                                   String actor,String reason,boolean acceptDataLoss)throws Exception{
        if(!acceptDataLoss)throw new IllegalArgumentException("SKIP_DATA_LOSS_APPROVAL_REQUIRED");
        String requestHash=SkipPlan.requestHash(operation,retained.value.id,retained.hash,actor,reason);
        try(var journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            var stored=TransactionSkipRecovery.lookup(journal,operation);
            if(stored==null){
                JdbcSkipJournal.ensureMetadata(journal,retained.value);
                try(var c=journal.connect();var deadline=new RepairConnectionGuard(c,30000)){
                    c.setAutoCommit(false);
                    journal.locked(c);
                    stored=JdbcSkipJournal.load(journal,c,operation);
                    if(stored==null){
                        var cut=requireCandidate(config,target,journal,c,retained);
                        var plan=create(retained,target,operation,actor,reason,checkpoint(cut),digest(cut));
                        stored=JdbcSkipJournal.prepare(journal,c,plan,retained.value);
                    }
                    deadline.verify();
                    c.commit();
                }
            }
            if(!requestHash.equals(stored.plan.requestHash))throw new IllegalStateException("SKIP_REQUEST_CONFLICT");
            return resume(config,target,journal,retained,stored,operation,actor,reason,false);
        }
    }

    static TransactionSkipRecovery.Result resume(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,
                                                  FailureEvidenceStore.Envelope retained,JdbcSkipJournal.Stored stored,
                                                  String request,String actor,String reason,boolean cancel)throws Exception{
        if(!supports(target)||!stored.plan.messageSkip)throw new IllegalStateException("SKIP_TARGET_UNSUPPORTED");
        var plan=stored.plan;
        var expected=create(retained,target,plan.id,plan.createdBy,plan.reason,plan.expectedCheckpoint,plan.messageCutSha256);
        expected.createdAt=plan.createdAt;
        if(!stored.hash.equals(expected.hash())||!config.fingerprint().equals(plan.fingerprint))
            throw new IllegalStateException("SKIP_PLAN_SCOPE_CHANGED");
        if(cancel)throw new IllegalStateException("MESSAGE_SKIP_FORWARD_RECOVERY_REQUIRED");
        if("COMPLETED".equals(stored.state))return TransactionSkipRecovery.result(stored);
        try(var c=journal.connect();var deadline=new RepairConnectionGuard(c,45000)){
            c.setAutoCommit(false);
            journal.locked(c);
            var current=JdbcSkipJournal.load(journal,c,plan.id);
            if(current==null||!stored.hash.equals(current.hash))throw new IllegalStateException("SKIP_PLAN_CHANGED");
            if("COMPLETED".equals(current.state)){
                c.rollback();
                return TransactionSkipRecovery.result(current);
            }
            if(!"PREPARED".equals(current.state))throw new IllegalStateException("SKIP_PLAN_CANCELLED");
            var cut=requireCandidate(config,target,journal,c,retained);
            if(!plan.messageCutSha256.equals(digest(cut))||!Codec.encode(checkpoint(cut)).equals(Codec.encode(plan.expectedCheckpoint)))
                throw new IllegalStateException("MESSAGE_SKIP_PREDECESSOR_CHANGED");
            var previous=previousNotice(journal,c,plan);
            var resolution=SkipResolution.create(plan.id,request,"SKIP_COMMITTED",actor,reason);
            var notice=DestinationGapNotice.publishSkip(config,target,cut,plan,previous,deadline);
            var receipt=receipt(plan,resolution);
            receipt.nativeGapNotice=notice;
            var completed=JdbcSkipJournal.complete(journal,c,plan,receipt,retained.value,resolution);
            JdbcPublicationAttempt.skipped(journal,c,plan,receipt);
            deadline.verify();
            c.commit();
            return TransactionSkipRecovery.result(completed);
        }
    }

    private static SkipPlan create(FailureEvidenceStore.Envelope retained,PipelineConfig.Target target,String operation,
                                   String actor,String reason,SinkAdapter.Checkpoint checkpoint,String messageCutSha256){
        var plan=SkipPlan.create(retained,operation,actor,reason,
                FailureCheckpointInspection.projected(retained.value,target.mappings),checkpoint);
        plan.messageSkip=true;
        plan.messageCutSha256=messageCutSha256;
        return plan;
    }

    private static DestinationReceiptReview.Cut requireCandidate(PipelineConfig config,PipelineConfig.Target target,
                                                                 JdbcJournal journal,Connection c,
                                                                 FailureEvidenceStore.Envelope retained)throws Exception{
        if(!supports(target))throw new IllegalStateException("SKIP_TARGET_UNSUPPORTED");
        var expected=retained.value.review;
        if(!config.pipelineId.equals(expected.pipelineId)||!target.id.equals(expected.subscription.id)
                ||!config.fingerprint().equals(expected.fingerprint))
            throw new IllegalStateException("SKIP_CONFIGURATION_CHANGED");
        FailureCheckpointInspection.verify(expected,new JdbcFailureReview(journal).inspect(c,target.id,
                expected.subscription.errorGeneration,JdbcFailureReview.MAXIMUM_BYTES));
        if(!"MESSAGE_TOO_LARGE".equals(expected.subscription.errorCode))
            throw new IllegalStateException("MESSAGE_SKIP_PRE_SEND_REJECTION_REQUIRED");
        var cut=DestinationReceiptReview.cut(journal,c,target.id,expected.subscription.errorGeneration,
                DestinationReceiptReview.errorPrefix(target));
        if(cut.deliveryAttempt()!=JdbcPublicationAttempt.State.REJECTED_BEFORE_SEND)
            throw new IllegalStateException("MESSAGE_SKIP_PRE_SEND_REJECTION_REQUIRED");
        DestinationReceiptReview.verifyNative(config,target,cut);
        return cut;
    }

    private static DestinationGapNotice.Receipt previousNotice(JdbcJournal journal,Connection c,SkipPlan plan)throws Exception{
        String sql="SELECT operation_id FROM "+journal.table("gap")
                +" WHERE pipeline_id=? AND subscription_id=? ORDER BY stream_seq DESC LIMIT 1";
        try(var query=c.prepareStatement(sql)){
            query.setString(1,plan.pipelineId);
            query.setString(2,plan.subscriptionId);
            try(var rows=query.executeQuery()){
                if(!rows.next())return null;
                var previous=JdbcSkipJournal.load(journal,c,rows.getString(1));
                if(previous==null||previous.receipt==null||!previous.plan.messageSkip
                        ||!plan.generation.equals(previous.plan.generation))
                    throw new IllegalStateException("MESSAGE_SKIP_PREDECESSOR_CHANGED");
                return previous.receipt.nativeGapNotice;
            }
        }
    }

    private static String digest(DestinationReceiptReview.Cut cut){
        return Codec.sha256(Codec.encode(cut));
    }

    private static SinkAdapter.Checkpoint checkpoint(DestinationReceiptReview.Cut cut){
        var checkpoint=new SinkAdapter.Checkpoint();
        checkpoint.epoch=cut.epoch();
        checkpoint.sequence=cut.acknowledged();
        checkpoint.transactionId=cut.precedingTransactionId();
        checkpoint.transactionHash=cut.precedingTransactionHash();
        return checkpoint;
    }

    static SkipReceipt receipt(SkipPlan plan,SkipResolution resolution){
        var receipt=new SkipReceipt();
        receipt.operationId=plan.id;
        receipt.planHash=plan.hash();
        receipt.pipelineId=plan.pipelineId;
        receipt.subscriptionId=plan.subscriptionId;
        receipt.generation=plan.generation;
        receipt.fingerprint=plan.fingerprint;
        receipt.transactionId=plan.transactionId;
        receipt.projectedHash=plan.projectedHash;
        receipt.epoch=plan.epoch;
        receipt.sequence=plan.sequence;
        receipt.committedAt=Instant.now().toString();
        receipt.executionRequest=resolution.requestId;
        receipt.executedBy=resolution.actor;
        receipt.executionReason=resolution.reason;
        receipt.executionReasonHash=Codec.sha256(resolution.reason);
        return receipt;
    }
}

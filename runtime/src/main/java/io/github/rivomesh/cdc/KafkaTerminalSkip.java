package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.recovery.FailureEvidence;
import io.github.rivomesh.recovery.FailureEvidenceStore;
import io.github.rivomesh.recovery.SkipPlan;
import io.github.rivomesh.recovery.SkipResolution;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/** Binds one intentionally omitted Kafka transaction to its exact native notice. */
public final class KafkaTerminalSkip {
    public record Proof(KafkaRecoveryNotice.Plan notice,long offset) {
        public Proof {
            if(notice==null||notice.terminalApprovalSha256()==null||offset<0)
                throw rejected("KAFKA_NOTICE_SKIP_RECEIPT_INVALID");
        }
    }

    private KafkaTerminalSkip(){}

    static void requireRoute(PipelineConfig config,PipelineConfig.Target target,KafkaRecoveryNotice.Topic topic){
        var messaging=target.messaging;
        if(target.product!=TargetProduct.KAFKA||messaging==null||!messaging.retainPublicationAttempts
                ||!config.kafkaHistoryFromFirstSend||messaging.physicalTopic==null||messaging.recoveryNotice==null)
            throw rejected("KAFKA_NOTICE_SKIP_PROFILE_REQUIRED");
        var reservation=messaging.recoveryNotice;
        if(!topic.name().equals(reservation.controlTopic)||!topic.clusterSha256().equals(reservation.clusterSha256)
                ||!topic.topicId().equals(reservation.topicId)||!topic.clusterSha256().equals(messaging.physicalTopic.clusterSha256())
                ||topic.topicId().equals(messaging.physicalTopic.topicId()))
            throw rejected("KAFKA_NOTICE_CONTROL_TOPIC_CHANGED");
    }

    static void prepare(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,KafkaNoticePlanning.Prepared approval,
                        KafkaRecoveryNotice.Plan notice,KafkaRecoveryNotice.Authority authority)throws Exception{
        var evidence=evidence(journal,approval,notice);
        JdbcSkipJournal.ensureMetadata(journal,evidence.value);
        try(var c=journal.connect();var deadline=new RepairConnectionGuard(c,30000)){
            c.setAutoCommit(false);
            var candidate=plan(config,target,journal,c,evidence,approval,notice);
            var stored=JdbcSkipJournal.prepare(journal,c,candidate,evidence.value);
            requireIntent(stored,candidate);
            deadline.verify();
            authority.commit(c::commit);
        }
    }

    static void complete(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,KafkaNoticePlanning.Prepared approval,
                         KafkaRecoveryNotice.Plan notice,KafkaRecoveryNotice.Receipt nativeReceipt,
                         KafkaRecoveryNotice.Authority authority)throws Exception{
        if(!notice.id().equals(nativeReceipt.noticeId())||!notice.topic().equals(nativeReceipt.topic())
                ||!notice.payloadSha256().equals(nativeReceipt.payloadSha256()))
            throw rejected("KAFKA_NOTICE_SKIP_RECEIPT_INVALID");
        var evidence=evidence(journal,approval,notice);
        try(var c=journal.connect();var deadline=new RepairConnectionGuard(c,30000)){
            c.setAutoCommit(false);
            var candidate=plan(config,target,journal,c,evidence,approval,notice);
            var stored=JdbcSkipJournal.load(journal,c,notice.id());
            requireIntent(stored,candidate);
            var resolution=SkipResolution.create(candidate.id,candidate.id,"SKIP_COMMITTED",candidate.createdBy,candidate.reason);
            var receipt=MessageTransactionSkip.receipt(candidate,resolution);
            receipt.kafkaNotice=new Proof(notice,nativeReceipt.offset());
            JdbcSkipJournal.complete(journal,c,candidate,receipt,evidence.value,resolution);
            JdbcPublicationAttempt.skipped(journal,c,candidate,receipt);
            deadline.verify();
            authority.commit(c::commit);
        }
    }

    static KafkaRecoveryNotice.Receipt completed(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,
                                                 KafkaRecoveryNotice.Plan notice)throws Exception{
        var stored=TransactionSkipRecovery.lookup(journal,notice.id());
        if(stored==null||!"COMPLETED".equals(stored.state))return null;
        var proof=stored.receipt.kafkaNotice;
        if(proof==null||!notice.equals(proof.notice()))throw rejected("KAFKA_NOTICE_SKIP_RECEIPT_INVALID");
        return readRetained(config,target,proof);
    }

    public static void verifyReceipt(SkipPlan skip,Proof proof){
        if(proof==null)throw rejected("KAFKA_NOTICE_SKIP_RECEIPT_INVALID");
        var notice=proof.notice();
        var failure=notice.failure();
        if(!notice.id().equals(skip.id)||!notice.hash().equals(skip.messageCutSha256)
                ||!failure.pipeline().equals(skip.pipelineId)||!failure.target().equals(skip.subscriptionId)
                ||!failure.generation().equals(skip.generation)||failure.epoch()!=skip.epoch
                ||failure.errorGeneration()!=skip.errorGeneration||failure.sequence()!=skip.sequence)
            throw rejected("KAFKA_NOTICE_SKIP_RECEIPT_INVALID");
    }

    public static void verifyRetained(PipelineConfig config,PipelineConfig.Target target,Proof proof)throws Exception{
        readRetained(config,target,proof);
    }

    private static KafkaRecoveryNotice.Receipt readRetained(PipelineConfig config,PipelineConfig.Target target,Proof proof)throws Exception{
        var notice=proof.notice();
        if(!config.pipelineId.equals(notice.failure().pipeline())||!target.id.equals(notice.failure().target()))
            throw rejected("KAFKA_NOTICE_SKIP_RECEIPT_INVALID");
        requireRoute(config,target,notice.topic());
        var receipt=new KafkaNoticeBroker(target).read(notice,proof.offset());
        if(receipt==null)throw rejected("KAFKA_NOTICE_SKIP_RECEIPT_LOST");
        return receipt;
    }

    private static void requireIntent(JdbcSkipJournal.Stored stored,SkipPlan candidate){
        if(stored==null||!"PREPARED".equals(stored.state)||!stored.hash.equals(candidate.hash()))
            throw rejected("KAFKA_NOTICE_SKIP_INTENT_CHANGED");
    }

    private static SkipPlan plan(PipelineConfig config,PipelineConfig.Target target,JdbcJournal journal,Connection c,
                                 FailureEvidenceStore.Envelope evidence,KafkaNoticePlanning.Prepared approval,
                                 KafkaRecoveryNotice.Plan notice)throws Exception{
        var failure=notice.failure();
        var cut=KafkaRecoveryReview.cut(journal,c,target.id,failure.errorGeneration());
        FailureCheckpointInspection.verify(evidence.value.review,new JdbcFailureReview(journal).inspect(c,target.id,
                failure.errorGeneration(),JdbcFailureReview.MAXIMUM_BYTES));
        if(!config.fingerprint().equals(evidence.value.review.fingerprint)||cut.epoch()!=failure.epoch()
                ||cut.failedSequence()!=failure.sequence()||!cut.generation().equals(failure.generation())
                ||!cut.originalFailure().contentSha256().equals(failure.contentSha256())
                ||cut.deliveryAttempt()!=JdbcPublicationAttempt.State.REJECTED_BEFORE_SEND)
            throw rejected("KAFKA_NOTICE_PRE_SEND_REJECTION_REQUIRED");
        var checkpoint=new SinkAdapter.Checkpoint();
        checkpoint.epoch=cut.epoch();
        checkpoint.sequence=cut.acknowledged();
        checkpoint.transactionId=cut.transactionId();
        checkpoint.transactionHash=cut.transactionHash();
        var skip=SkipPlan.create(evidence,notice.id(),approval.administrator().actorId(),approval.skipReason(),
                FailureCheckpointInspection.projected(evidence.value,target.mappings),checkpoint);
        skip.createdAt=approval.terminal().predecessorObservedAt();
        skip.messageSkip=true;
        skip.kafkaTerminal=true;
        skip.messageCutSha256=notice.hash();
        return skip;
    }

    private static FailureEvidenceStore.Envelope evidence(JdbcJournal journal,KafkaNoticePlanning.Prepared approval,
                                                           KafkaRecoveryNotice.Plan notice)throws Exception{
        var review=journal.inspectFailure(notice.failure().target(),notice.failure().errorGeneration(),
                JdbcFailureReview.MAXIMUM_BYTES);
        if(!"MESSAGE_TOO_LARGE".equals(review.subscription.errorCode)||review.normalized==null)
            throw rejected("KAFKA_NOTICE_PRE_SEND_REJECTION_REQUIRED");
        var value=new FailureEvidence();
        value.id=UUID.nameUUIDFromBytes(("rivomesh/kafka-skip/"+notice.id()).getBytes(StandardCharsets.UTF_8)).toString();
        value.requestId=notice.id();
        value.createdBy=approval.administrator().actorId();
        value.createdAt=approval.terminal().predecessorObservedAt();
        value.configurationRevision=approval.task().revision();
        value.scope=new FailureEvidence.Scope();
        value.scope.taskId=approval.task().taskId();
        value.scope.ownerNodeId=approval.task().ownerNodeId();
        value.scope.ownerDirectoryId=approval.task().ownerDirectoryId();
        value.review=review;
        Set<String> references=new TreeSet<>();
        for(var transaction:java.util.List.of(review.raw,review.normalized)){
            for(var change:transaction.changes)
                if(change.operation!=Change.Operation.BARRIER)references.add(change.tableId+"/"+change.schemaVersion);
        }
        value.schemas=journal.historicalSchemas(references,2L*1024*1024);
        value.validate();
        // Internal, reconstructed from the paused journal and authenticated command on each attempt.
        var evidence=new FailureEvidenceStore.Envelope();
        evidence.value=value;
        evidence.hash=Codec.sha256(Codec.encode(value));
        return evidence;
    }

    private static IllegalStateException rejected(String code){return new IllegalStateException(code);}
}

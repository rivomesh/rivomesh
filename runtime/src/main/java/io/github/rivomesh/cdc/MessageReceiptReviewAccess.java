package io.github.rivomesh.cdc;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.MessagePublicationReview;
import io.github.rivomesh.recovery.FailureEvidence;
import io.github.rivomesh.cdc.MessageReceiptReview.Observation;
import io.github.rivomesh.cdc.MessageReceiptReview.OriginalFailure;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.function.Predicate;

/** Binds the product's receipt review to the task journal and configured destination. */
public final class MessageReceiptReviewAccess {
    record Cut(String generation,long epoch,long acknowledged,long failedSequence,String rawHash,
                       String normalizedHash,String transactionId,String transactionHash,String clusterHash,
                       OriginalFailure originalFailure,JdbcPublicationAttempt.State deliveryAttempt){}
    private MessageReceiptReviewAccess() {}

    public static Observation inspect(PipelineConfig config,String targetId,long expectedErrorGeneration)throws Exception{
        PipelineConfig.Target target=config.targets.stream().filter(item->item.id.equals(targetId)).findFirst()
                .orElseThrow(()->new IllegalArgumentException(MessageRecoveryV1.code("RECOVERY_TARGET_UNKNOWN")));
        if(!target.physicalMessageTarget())throw new IllegalArgumentException(MessageRecoveryV1.code("RECOVERY_TARGET_UNSUPPORTED"));
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            Cut before=cut(journal,targetId,expectedErrorGeneration);
            var proof = nativeProof(target, config.pipelineId, before);
            if(!before.equals(cut(journal,targetId,expectedErrorGeneration)))throw rejected(MessageRecoveryV1.code("RECOVERY_CUT_CHANGED"));
            return MessageReceiptReview.observe(targetId, expectedErrorGeneration, before.epoch(),
                    before.acknowledged(), before.failedSequence(), before.originalFailure(),
                    before.deliveryAttempt() == null ? null : before.deliveryAttempt().name(), proof);
        }
    }

    private static Cut cut(JdbcJournal journal,String target,long errorGeneration)throws Exception{
        try(Connection c=journal.connect();RepairConnectionGuard deadline=new RepairConnectionGuard(c,10000)){
            c.setAutoCommit(false);
            Cut result=cut(journal,c,target,errorGeneration);
            deadline.verify();c.rollback();return result;
        }
    }

    static Cut cut(JdbcJournal journal,Connection c,String target,long errorGeneration)throws Exception{
        Map<String,Object> job=journal.locked(c);
        if(!"PAUSED".equals(job.get("state"))||job.get("owner")!=null)
            throw rejected(MessageRecoveryV1.code("RECOVERY_REQUIRES_PIPELINE_PAUSED"));
        Journal.FailureReview failure=new JdbcFailureReview(journal).inspect(c,target,errorGeneration,JdbcFailureReview.MAXIMUM_BYTES);
        if(failure.failure.phase!=SubscriberFailure.Phase.TARGET_APPLY||failure.failure.sequence!=failure.sequence
                ||failure.normalizedHash==null)throw rejected(MessageRecoveryV1.code("RECOVERY_REQUIRES_COMPLETE_APPLY_FAILURE"));
        String sql="SELECT p.generation,p.epoch,p.stream_seq,p.transaction_id,p.transaction_hash,s.payload_hash FROM "+journal.table("publication")+" p"
                +" JOIN "+journal.table("publication_schema")+" s ON s.pipeline_id=p.pipeline_id AND s.subscription_id=p.subscription_id"
                +" AND s.table_id='_transport' AND s.schema_version=0 WHERE p.pipeline_id=? AND p.subscription_id=?";
        Cut result;
        try(PreparedStatement query=c.prepareStatement(sql)){
            query.setString(1,journal.settings.pipelineId);query.setString(2,target);
            try(ResultSet rows=query.executeQuery()){
                if(!rows.next())throw rejected(MessageRecoveryV1.code("RECOVERY_PRECEDING_RECEIPT_UNAVAILABLE"));
                long sequence=rows.getLong(3);
                String transaction=rows.getString(4),hash=rows.getString(5),cluster=rows.getString(6);
                if(!failure.generation.equals(rows.getString(1))||rows.getLong(2)!=failure.epoch
                        ||sequence<1||sequence!=failure.subscription.acknowledged||transaction==null||transaction.isBlank()
                        ||!FailureEvidence.hash(hash)||!FailureEvidence.hash(cluster))
                    throw rejected(MessageRecoveryV1.code("RECOVERY_PRECEDING_RECEIPT_UNAVAILABLE"));
                var attempt=journal.settings.publicationAttemptTargets.contains(target)
                        ?JdbcPublicationAttempt.review(journal,c,target,failure.generation,sequence,
                            failure.failure.projectedHash):null;
                result=new Cut(failure.generation,failure.epoch,sequence,failure.sequence,failure.rawHash,
                        failure.normalizedHash,transaction,hash,cluster,originalFailure(failure,cluster),attempt);
            }
        }
        return result;
    }

    static String failureContentSha256(Journal.FailureReview failure){
        return MessageReceiptReview.failureContentSha256(failure.fingerprint, failure.failureEpoch,
                failure.rawHash, failure.normalizedHash, failure.failure.projectedHash);
    }

    private static OriginalFailure originalFailure(Journal.FailureReview failure,String cluster){
        String content=failureContentSha256(failure);
        return content==null?null:new OriginalFailure(failure.generation,content,cluster);
    }

    private static MessagePublicationReview.Proof nativeProof(PipelineConfig.Target target, String pipeline, Cut cut)
            throws Exception {
        return provider(target).reviewPublication(BrokerMessageBindings.targetSettings(target), pipeline,
                new MessagePublicationReview.Cut(cut.generation(), cut.acknowledged(), cut.transactionId(),
                        cut.transactionHash(), cut.clusterHash()));
    }

    static PublicationOwnership.Topic matchingPhysicalTopic(PipelineConfig.Target target,Observation expected)throws Exception{
        var destination = provider(target).matchingDestination(BrokerMessageBindings.targetSettings(target),
                expected.observedTopicIdentitySha256());
        return destination == null ? null : new PublicationOwnership.Topic(destination.brokerIdentity(),destination.resourceId());
    }

    public static String inspectTopicIdentity(PipelineConfig.Target target,long deadline)throws Exception{
        return provider(target).inspectDestinationIdentity(BrokerMessageBindings.targetSettings(target), deadline);
    }

    @FunctionalInterface interface TopicRead {
        PublicationOwnership.Topic read(PipelineConfig.Target target, Observation predecessor) throws Exception;
    }

    public static Map<String, Object> inspectPublication(PipelineConfig config, PublicationOwnership.Scope scope,
            MessageNoticePlanning.Predecessor predecessor, String key, Predicate<PublicationOwnership.MemberWitness> verifyMember)
            throws Exception {
        return inspectPublication(config, scope, predecessor, key, verifyMember, MessageReceiptReviewAccess::matchingPhysicalTopic);
    }

    static Map<String, Object> inspectPublication(PipelineConfig config, PublicationOwnership.Scope scope,
            MessageNoticePlanning.Predecessor predecessor, String key, Predicate<PublicationOwnership.MemberWitness> verifyMember,
            TopicRead topics) throws Exception {
        if (!scope.task().equals(config.pipelineId) || !scope.task().equals(predecessor.taskId())
                || !scope.configurationVersion().equals(predecessor.configurationVersion())
                || !scope.ownerDirectory().equals(predecessor.ownerDirectoryId()) || predecessor.observation().originalFailure() == null)
            throw rejected(MessageRecoveryV1.code("PHYSICAL_RECEIPT_SCOPE_CHANGED"));
        var observed = predecessor.observation();
        var target = config.targets.stream().filter(t -> t.id.equals(observed.target()) && t.physicalMessageTarget())
                .findFirst().orElseThrow(() -> rejected(MessageRecoveryV1.code("PHYSICAL_RECEIPT_TARGET_UNSUPPORTED")));
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            journal.verifyIdentity(config.fingerprint(), config.subscribers());
            var expected = new PublicationReceiptReview.Predecessor(predecessor.ownerNodeId(), observed.target(),
                    observed.acknowledgedSequence(), observed.nativeReceipts().stream()
                            .map(receipt -> new PublicationReceiptReview.Receipt(receipt.namespace(),
                                    receipt.offset(), receipt.payloadSha256())).toList());
            return PublicationReceiptProtocol.require().reviews().inspect(scope, expected, key, verifyMember,
                    () -> publicationSnapshot(journal, observed, scope.configurationVersion()),
                    () -> topics.read(target, observed));
        }
    }

    private static PublicationReceiptReview.Snapshot<Cut> publicationSnapshot(JdbcJournal journal,Observation observed,String version)throws Exception{
        try(Connection c=journal.connect();RepairConnectionGuard guard=new RepairConnectionGuard(c,10000)){
            c.setAutoCommit(false);
            Cut cut;
            try{cut=cut(journal,c,observed.target(),Long.parseLong(observed.errorGeneration()));}
            catch(IllegalStateException failure){throw rejected(MessageRecoveryV1.code("PHYSICAL_RECEIPT_FAILURE_CHANGED"));}
            if(!observed.originalFailure().equals(cut.originalFailure())||!observed.epoch().equals(Long.toString(cut.epoch()))
                    ||!observed.acknowledgedSequence().equals(Long.toString(cut.acknowledged()))
                    ||!observed.failedSequence().equals(Long.toString(cut.failedSequence())))
                throw rejected(MessageRecoveryV1.code("PHYSICAL_RECEIPT_FAILURE_CHANGED"));
            var proof=readPublicationProof(journal,c,observed.target(),cut.generation(),version);
            guard.verify();c.rollback();
            return new PublicationReceiptReview.Snapshot<>(cut, cut.generation(), cut.epoch(),
                    cut.acknowledged(), cut.transactionHash(), cut.clusterHash(), proof);
        }
    }

    private static PublicationOwnership.Signed readPublicationProof(JdbcJournal journal,Connection c,String target,String generation,String version)throws Exception{
        var point=c.setSavepoint();
        try{return PublicationReceiptProtocol.require().attested(new JdbcPublicationEvidenceAccess(journal),c,target,generation,version);}
        catch(IllegalArgumentException|IllegalStateException invalid){return null;}
        catch(SQLException missing){
            String state=missing.getSQLState();
            if(!"42S02".equals(state)&&!"42S04".equals(state)&&!"42P01".equals(state))throw missing;
            c.rollback(point);return null;
        }finally{c.releaseSavepoint(point);}
    }

    private static MessagePublicationReview provider(PipelineConfig.Target target) {
        if (MessageConnectors.require(target.productId()).provider() instanceof MessagePublicationReview review) return review;
        throw rejected(MessageRecoveryV1.code("RECOVERY_NATIVE_READ_UNAVAILABLE"));
    }
    private static IllegalStateException rejected(String code){return new IllegalStateException(code);}
}

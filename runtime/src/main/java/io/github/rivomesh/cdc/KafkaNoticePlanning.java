package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.KafkaRecoveryReview.Observation;
import io.github.rivomesh.cdc.KafkaRecoveryReview.OriginalFailure;
import io.github.rivomesh.recovery.FailureEvidence;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Inputs carrying authority come from the authenticated control store. */
public final class KafkaNoticePlanning {
    public record TaskScope(String taskId,String ownerNodeId,String ownerDirectoryId,String configurationVersion,
                            String revision) {
        public TaskScope {
            if(!id(taskId)||!id(ownerNodeId)||!uuid(ownerDirectoryId)||!uuid(configurationVersion)||!uuid(revision))
                throw rejected("KAFKA_NOTICE_TASK_SCOPE_INVALID");
        }
    }

    public record Administrator(String actorId,String authorizationRevision) {
        public Administrator {
            if(!id(actorId)||!uuid(authorizationRevision)
                    &&(authorizationRevision==null||!authorizationRevision.matches("[a-f0-9]{64}")))
                throw rejected("KAFKA_NOTICE_ADMINISTRATOR_INVALID");
        }
    }

    /** The completed, authenticated command record retained by shared management. */
    public record Predecessor(String requestId,String taskId,String ownerNodeId,String ownerDirectoryId,
                              String configurationVersion,String actorId,Observation observation) {
        public Predecessor {
            if(requestId==null||!requestId.matches("[A-Za-z0-9_-]{8,128}")||!id(taskId)||!id(ownerNodeId)
                    ||!uuid(ownerDirectoryId)||!uuid(configurationVersion)||!id(actorId)||observation==null)
                throw rejected("KAFKA_NOTICE_PREDECESSOR_INVALID");
        }

        String digest(){return Codec.sha256(Codec.encode(this));}
    }

    /** A dedicated topic already reserved for this task and destination by management. */
    public record TopicReservation(String reservationId,String taskId,String targetId,String topicName,
                                   String kafkaClusterSha256,String topicId) {
        public TopicReservation {
            if(!uuid(reservationId)||!id(taskId)||!id(targetId))throw rejected("KAFKA_NOTICE_CONTROL_TOPIC_REQUIRED");
            new KafkaRecoveryNotice.Topic(topicName,kafkaClusterSha256,topicId);
        }
    }

    public record FailedTransaction(String targetId,String journalGeneration,String epoch,String errorGeneration,
                                    String acknowledgedSequence,String failedSequence,String contentSha256) {}

    /** Both physical identities were observed by the routed current owner at the same reviewed failure. */
    public record CatalogIdentity(String businessTopicSha256,String controlTopicSha256) {
        public CatalogIdentity {
            if(!FailureEvidence.hash(businessTopicSha256)||!FailureEvidence.hash(controlTopicSha256))
                throw rejected("KAFKA_NOTICE_CATALOG_IDENTITY_INVALID");
        }
    }

    public record Prepared(TaskScope task,Administrator administrator,String predecessorRequestId,String predecessorActorId,
                           String predecessorReceiptSha256,TopicReservation controlTopic,FailedTransaction failure,
                           String noticeId,String payloadSha256,@JsonInclude(JsonInclude.Include.NON_NULL) CatalogIdentity catalogIdentity,
                           @JsonInclude(JsonInclude.Include.NON_NULL) TerminalApproval terminal) {
        public Prepared(TaskScope task,Administrator administrator,String predecessorRequestId,String predecessorActorId,
                        String predecessorReceiptSha256,TopicReservation controlTopic,FailedTransaction failure,
                        String noticeId,String payloadSha256,CatalogIdentity catalogIdentity){
            this(task,administrator,predecessorRequestId,predecessorActorId,predecessorReceiptSha256,controlTopic,failure,
                    noticeId,payloadSha256,catalogIdentity,null);
        }
        public String approvalSha256(){return Codec.sha256(Codec.encode(this));}
        public String skipReason(){return terminal==null?null:terminal.reason();}
    }

    public record TerminalApproval(String reason,String predecessorObservedAt) {
        public TerminalApproval {
            if(!validSkipReason(reason)||predecessorObservedAt==null||predecessorObservedAt.length()>40)
                throw rejected("KAFKA_NOTICE_TERMINAL_APPROVAL_INVALID");
            Instant.parse(predecessorObservedAt);
        }
    }

    public static boolean validSkipReason(String reason){
        return reason!=null&&reason.trim().length()>=8&&reason.length()<=512
                &&reason.codePoints().noneMatch(Character::isISOControl);
    }

    @FunctionalInterface
    public interface CommitAction { void run()throws Exception; }

    public interface DispatchFence {
        void verify()throws Exception;
        void commit(CommitAction action)throws Exception;
    }

    public record DispatchReceipt(String noticeId,String targetId,String topicId,long nativeOffset,String payloadSha256,
                                  @JsonInclude(JsonInclude.Include.NON_NULL) String skippedSequence){
        public DispatchReceipt(String noticeId,String targetId,String topicId,long nativeOffset,String payloadSha256){
            this(noticeId,targetId,topicId,nativeOffset,payloadSha256,null);
        }
        public DispatchReceipt {
            if(!FailureEvidence.hash(noticeId)||!id(targetId)||topicId==null||!topicId.matches("[A-Za-z0-9_-]{22}")
                    ||nativeOffset<0||!FailureEvidence.hash(payloadSha256)
                    ||skippedSequence!=null&&!skippedSequence.matches("[1-9][0-9]{0,18}"))
                throw rejected("KAFKA_NOTICE_RECEIPT_INVALID");
        }
    }

    /** Runs only for an authenticated durable request, with the exact approval and a live authority fence. */
    public static DispatchReceipt dispatch(PipelineConfig config,Prepared prepared,List<String> endpoints,String username,String password,
                                           DispatchFence fence)throws Exception{
        if(fence==null)throw rejected("KAFKA_NOTICE_APPROVAL_CHANGED");
        var target=dispatchTarget(config,prepared);
        var plan=nativePlan(prepared);
        KafkaRecoveryNotice.Authority authority=new KafkaRecoveryNotice.Authority(){
            @Override public void verify()throws Exception{fence.verify();}
            @Override public void commit(CommitAction action)throws Exception{fence.commit(action);}
        };
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            var ledger=new JdbcKafkaNoticeLedger(journal);
            if(!plan.equals(ledger.prepare(target.id,plan.failure().errorGeneration(),plan.topic(),
                    plan.precedingReceiptSha256(),plan.terminalApprovalSha256(),authority)))
                throw rejected("KAFKA_NOTICE_FAILURE_CHANGED");
            if(prepared.terminal()!=null)KafkaTerminalSkip.prepare(config,target,journal,prepared,plan,authority);
            ledger.provision();
            var broker=KafkaNoticeBroker.physicallyAddressed(target,endpoints,username,password);
            var receipt=new KafkaRecoveryNotice(ledger,broker).publish(plan,plan.hash(),authority);
            if(receipt!=null&&prepared.terminal()!=null)
                KafkaTerminalSkip.complete(config,target,journal,prepared,plan,receipt,authority);
            return receipt==null?null:receipt(prepared,receipt);
        }
    }

    /** Rechecks the exact committed record if the journal commit preceded a lost command reply. */
    public static DispatchReceipt completedTerminal(PipelineConfig config,Prepared prepared,DispatchFence fence)throws Exception{
        if(prepared.terminal()==null)return null;
        var target=dispatchTarget(config,prepared);
        try(var journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            var receipt=KafkaTerminalSkip.completed(config,target,journal,nativePlan(prepared));
            fence.verify();
            return receipt==null?null:receipt(prepared,receipt);
        }
    }

    private static DispatchReceipt receipt(Prepared prepared,KafkaRecoveryNotice.Receipt receipt){
        return new DispatchReceipt(receipt.noticeId(),prepared.failure().targetId(),receipt.topic().topicId(),
                receipt.offset(),receipt.payloadSha256(),prepared.terminal()==null?null:prepared.failure().failedSequence());
    }

    private static PipelineConfig.Target dispatchTarget(PipelineConfig config,Prepared prepared){
        if(prepared==null||!config.pipelineId.equals(prepared.task().taskId())||!config.kafkaHistoryFromFirstSend)
            throw rejected("KAFKA_NOTICE_APPROVAL_CHANGED");
        var failure=prepared.failure();
        var control=prepared.controlTopic();
        var target=config.targets.stream().filter(t->t.product==TargetProduct.KAFKA&&failure.targetId().equals(t.id))
                .findFirst().orElseThrow(()->rejected("KAFKA_NOTICE_TARGET_UNSUPPORTED"));
        var fixed=target.messaging.physicalTopic;
        if(fixed==null||!fixed.clusterSha256().equals(control.kafkaClusterSha256())||fixed.topicId().equals(control.topicId()))
            throw rejected("KAFKA_NOTICE_PHYSICAL_HISTORY_CHANGED");
        if(prepared.terminal()!=null)KafkaTerminalSkip.requireRoute(config,target,topic(control));
        return target;
    }

    private static KafkaRecoveryNotice.Topic topic(TopicReservation control){
        return new KafkaRecoveryNotice.Topic(control.topicName(),control.kafkaClusterSha256(),control.topicId());
    }

    private static KafkaRecoveryNotice.Plan nativePlan(Prepared prepared){
        var failure=prepared.failure();
        var nativeFailure=new KafkaRecoveryNotice.Failure(prepared.task().taskId(),failure.targetId(),failure.journalGeneration(),
                Long.parseLong(failure.epoch()),Long.parseLong(failure.errorGeneration()),Long.parseLong(failure.failedSequence()),
                failure.contentSha256());
        var plan=new KafkaRecoveryNotice.Plan(nativeFailure,topic(prepared.controlTopic()),prepared.predecessorReceiptSha256(),
                terminalDigest(prepared.task(),prepared.administrator(),prepared.controlTopic(),prepared.terminal()));
        if(!prepared.noticeId().equals(plan.id())||!prepared.payloadSha256().equals(plan.payloadSha256())
                ||Long.parseLong(failure.acknowledgedSequence())!=plan.failure().sequence()-1)
            throw rejected("KAFKA_NOTICE_FAILURE_CHANGED");
        return plan;
    }

    private static String terminalDigest(TaskScope task,Administrator administrator,TopicReservation reservation,TerminalApproval terminal){
        return terminal==null?null:Codec.sha256(Codec.encode(List.of(task,administrator,reservation,terminal)));
    }

    interface NativeReads {
        Observation inspectPredecessor(PipelineConfig config,String target,long errorGeneration)throws Exception;
        String inspectControlTopic(PipelineConfig.Target target,KafkaRecoveryNotice.Plan plan)throws Exception;
    }

    private KafkaNoticePlanning(){}

    public static Prepared inspect(PipelineConfig config,TaskScope task,Administrator administrator,Predecessor predecessor,
                                   TopicReservation reservation)throws Exception{
        return inspect(config,task,administrator,predecessor,reservation,(String)null);
    }

    public static Prepared inspect(PipelineConfig config,TaskScope task,Administrator administrator,Predecessor predecessor,
                                   TopicReservation reservation,String skipReason)throws Exception{
        return inspect(config,task,administrator,predecessor,reservation,skipReason,new NativeReads(){
            @Override public Observation inspectPredecessor(PipelineConfig cfg,String target,long generation)throws Exception{
                return KafkaRecoveryReview.inspect(cfg,target,generation);
            }
            @Override public String inspectControlTopic(PipelineConfig.Target target,KafkaRecoveryNotice.Plan plan)throws Exception{
                return new KafkaNoticeBroker(target).inspectControlTopic(plan);
            }
        });
    }

    static Prepared inspect(PipelineConfig config,TaskScope task,Administrator administrator,Predecessor predecessor,
                            TopicReservation reservation,NativeReads reads)throws Exception{
        return inspect(config,task,administrator,predecessor,reservation,null,reads);
    }

    private static Prepared inspect(PipelineConfig config,TaskScope task,Administrator administrator,Predecessor predecessor,
                                    TopicReservation reservation,String skipReason,NativeReads reads)throws Exception{
        Objects.requireNonNull(administrator);
        requireScope(config,task,predecessor,reservation);
        Observation observation=predecessor.observation();
        OriginalFailure original=observation.originalFailure();
        if(original==null)throw rejected("KAFKA_NOTICE_PREDECESSOR_REFRESH_REQUIRED");
        if(!original.kafkaClusterSha256().equals(reservation.kafkaClusterSha256()))
            throw rejected("KAFKA_NOTICE_CONTROL_CLUSTER_CHANGED");
        PipelineConfig.Target target=config.targets.stream().filter(item->item.id.equals(observation.target())
                        &&item.product==TargetProduct.KAFKA).findFirst()
                .orElseThrow(()->rejected("KAFKA_NOTICE_TARGET_UNSUPPORTED"));
        if(config.targets.stream().anyMatch(item->item.product==TargetProduct.KAFKA&&item.messaging!=null
                &&reservation.topicName().equals(item.messaging.topic)))
            throw rejected("KAFKA_NOTICE_CONTROL_TOPIC_REQUIRED");
        Set<String> namespaces=new HashSet<>();
        for(KafkaRecoveryReview.Receipt receipt:observation.nativeReceipts())namespaces.add(receipt.namespace());
        if(!namespaces.equals(new HashSet<>(target.mappings.values())))throw rejected("KAFKA_NOTICE_PREDECESSOR_CHANGED");

        long errorGeneration=Long.parseLong(observation.errorGeneration());
        KafkaRecoveryNotice.Topic topic=topic(reservation);
        TerminalApproval terminal=skipReason==null?null:new TerminalApproval(skipReason,observation.observedAt());
        if(terminal!=null){
            KafkaTerminalSkip.requireRoute(config,target,topic);
            if(!"REJECTED_BEFORE_SEND".equals(observation.deliveryAttempt()))
                throw rejected("KAFKA_NOTICE_PRE_SEND_REJECTION_REQUIRED");
        }
        String approval=terminalDigest(task,administrator,reservation,terminal);
        String predecessorDigest=predecessor.digest();
        KafkaRecoveryNotice.Plan plan;
        CatalogIdentity identity;
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            JdbcKafkaNoticeLedger ledger=new JdbcKafkaNoticeLedger(journal);
            plan=ledger.prepare(target.id,errorGeneration,topic,predecessorDigest,approval,()->{});
            requireFailure(plan.failure(),observation);
            Observation fresh=reads.inspectPredecessor(config,target.id,errorGeneration);
            if(!samePredecessor(observation,fresh))throw rejected("KAFKA_NOTICE_PREDECESSOR_CHANGED");
            String controlIdentity=reads.inspectControlTopic(target,plan);
            identity=new CatalogIdentity(fresh.observedTopicIdentitySha256(),controlIdentity);
            if(!plan.equals(ledger.prepare(target.id,errorGeneration,topic,predecessorDigest,approval,()->{})))
                throw rejected("KAFKA_NOTICE_FAILURE_CHANGED");
        }
        FailedTransaction failure=new FailedTransaction(target.id,original.journalGeneration(),observation.epoch(),
                observation.errorGeneration(),observation.acknowledgedSequence(),observation.failedSequence(),
                original.contentSha256());
        return new Prepared(task,administrator,predecessor.requestId(),predecessor.actorId(),predecessorDigest,
                reservation,failure,plan.id(),plan.payloadSha256(),identity,terminal);
    }

    /** Both prepared snapshots must come from management, including a fresh owner-side inspection. */
    public static void validateApproval(Prepared reviewed,String approvedSha256,Prepared current){
        if(reviewed==null||current==null||!FailureEvidence.hash(approvedSha256)
                ||!reviewed.approvalSha256().equals(approvedSha256))
            throw rejected("KAFKA_NOTICE_APPROVAL_CHANGED");
        if(!reviewed.administrator().equals(current.administrator()))throw rejected("KAFKA_NOTICE_ADMINISTRATOR_CHANGED");
        if(!reviewed.equals(current))throw rejected("KAFKA_NOTICE_PLAN_CHANGED");
    }

    private static void requireScope(PipelineConfig config,TaskScope task,Predecessor predecessor,TopicReservation reservation){
        if(!task.taskId().equals(config.pipelineId)||!task.taskId().equals(predecessor.taskId())
                ||!task.ownerNodeId().equals(predecessor.ownerNodeId())||!task.ownerDirectoryId().equals(predecessor.ownerDirectoryId())
                ||!task.configurationVersion().equals(predecessor.configurationVersion()))
            throw rejected("KAFKA_NOTICE_PREDECESSOR_SCOPE_CHANGED");
        if(!task.taskId().equals(reservation.taskId())||!predecessor.observation().target().equals(reservation.targetId()))
            throw rejected("KAFKA_NOTICE_CONTROL_TOPIC_REQUIRED");
    }

    private static void requireFailure(KafkaRecoveryNotice.Failure current,Observation observed){
        if(!current.generation().equals(observed.originalFailure().journalGeneration())
                ||!current.contentSha256().equals(observed.originalFailure().contentSha256())
                ||!Long.toString(current.epoch()).equals(observed.epoch())
                ||!Long.toString(current.sequence()).equals(observed.failedSequence())
                ||!Long.toString(current.sequence()-1).equals(observed.acknowledgedSequence()))
            throw rejected("KAFKA_NOTICE_FAILURE_CHANGED");
    }

    private static boolean samePredecessor(Observation before,Observation fresh){
        return fresh!=null&&before.target().equals(fresh.target())&&before.epoch().equals(fresh.epoch())
                &&before.errorGeneration().equals(fresh.errorGeneration())
                &&before.acknowledgedSequence().equals(fresh.acknowledgedSequence())
                &&before.failedSequence().equals(fresh.failedSequence())
                &&before.originalFailure().equals(fresh.originalFailure())
                &&Objects.equals(before.deliveryAttempt(),fresh.deliveryAttempt())
                &&before.observedTopicIdentitySha256().equals(fresh.observedTopicIdentitySha256())
                &&before.nativeReceipts().equals(fresh.nativeReceipts());
    }

    private static boolean id(String value){return value!=null&&value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");}
    private static boolean uuid(String value){return value!=null&&value.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}");}
    private static IllegalStateException rejected(String code){return new IllegalStateException(code);}
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.MessageRecoveryV1;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JournalStoreProvider;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.cdc.MessageReceiptReview.Observation;
import io.github.rivomesh.cdc.MessageReceiptReview.OriginalFailure;
import io.github.rivomesh.recovery.FailureEvidence;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/** Inputs carrying authority come from the authenticated control store. */
public final class MessageNoticePlanning {
    /** Validates the V1 fixed routes and history during task configuration parsing. */
    public static final class ConfigurationTopology {
        private final PipelineConfig config;
        private final Set<String> businessTopics = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        private final Set<String> controlTopics = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        private final Set<PublicationOwnership.Topic> fixedBusinessTopics = new HashSet<>();
        private final Set<PublicationOwnership.Topic> fixedControlTopics = new HashSet<>();

        public ConfigurationTopology(PipelineConfig config) { this.config = config; }

        public boolean supportsAttempts(PipelineConfig.Target target) {
            return target.physicalMessageTarget() && config.publicationHistoryFromFirstSend
                    && target.messaging.physicalTopic != null && target.messaging.recoveryNotice != null
                    && target.messaging.physicalTopic.clusterSha256().equals(target.messaging.recoveryNotice.clusterSha256);
        }

        public void add(PipelineConfig.Target target) {
            var options = target.messaging;
            if (options == null) return;
            if (target.physicalMessageTarget()) businessTopics.add(options.topic);
            if (options.legacyBrokerOption(MessageRecoveryV1.name("FIXED_APPEND_OPTION")).asBoolean() && !target.fixedMessageAppend())
                throw new IllegalArgumentException(MessageRecoveryV1.code("FIXED_TOPIC_PROFILE_INVALID"));
            if (options.physicalTopic != null) {
                var profile = BrokerMessageBindings.physicalTopicProfile(target.productId());
                boolean append = profile != null && target.fixedMessageAppend()
                        && profile.sourceProduct().equals(config.effectiveSourceType())
                        && "EXTERNAL".equals(config.journal.mode)
                        && JournalStores.supportsFeature(config.journal.productId(), JournalStoreProvider.Feature.PHYSICAL_PUBLICATION);
                if (profile == null || (!config.publicationHistoryFromFirstSend && !append) || !profile.allowsRoute(options)
                        || !fixedBusinessTopics.add(options.physicalTopic))
                    throw new IllegalArgumentException(MessageRecoveryV1.code("PHYSICAL_ROUTE_CONFIG_INVALID"));
                var protocol = PublicationReceiptProtocol.installed();
                if (protocol != null) protocol.validateTopic(options.physicalTopic);
            }
            var notice = options.recoveryNotice;
            if (notice == null) return;
            if (!target.physicalMessageTarget()) throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_CONFIG_INVALID"));
            var operations = operations();
            try {
                var reservation = new TopicReservation(notice.reservationId, config.pipelineId, target.id,
                        notice.controlTopic, notice.clusterSha256, notice.topicId);
                operations.validateTopic(topic(reservation));
            } catch (RuntimeException invalid) {
                throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_CONFIG_INVALID"));
            }
            if (!controlTopics.add(notice.controlTopic)
                    || !fixedControlTopics.add(new PublicationOwnership.Topic(notice.clusterSha256, notice.topicId)))
                throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_TOPIC_COLLISION"));
        }

        public void validateRoutes() {
            if (controlTopics.stream().anyMatch(businessTopics::contains)
                    || fixedControlTopics.stream().anyMatch(fixedBusinessTopics::contains))
                throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_TOPIC_COLLISION"));
            if (!fixedBusinessTopics.isEmpty() && config.targets.stream()
                    .anyMatch(target -> target.physicalMessageTarget() && target.messaging.physicalTopic == null))
                throw new IllegalArgumentException(MessageRecoveryV1.code("PHYSICAL_ROUTE_REQUIRED_FOR_ALL_TARGETS"));
        }

        public void validateHistoryOrigin() {
            if (config.publicationHistoryFromFirstSend && (!"LOCAL".equals(config.journal.mode) || businessTopics.isEmpty()))
                throw new IllegalArgumentException(MessageRecoveryV1.code("HISTORY_ORIGIN_PROFILE_REQUIRED"));
        }
    }

    public record TaskScope(String taskId,String ownerNodeId,String ownerDirectoryId,String configurationVersion,
                            String revision) {
        public TaskScope {
            if(!id(taskId)||!id(ownerNodeId)||!uuid(ownerDirectoryId)||!uuid(configurationVersion)||!uuid(revision))
                throw rejected(MessageRecoveryV1.code("NOTICE_TASK_SCOPE_INVALID"));
        }
    }

    public record Administrator(String actorId,String authorizationRevision) {
        public Administrator {
            if(!id(actorId)||!uuid(authorizationRevision)
                    &&(authorizationRevision==null||!authorizationRevision.matches("[a-f0-9]{64}")))
                throw rejected(MessageRecoveryV1.code("NOTICE_ADMINISTRATOR_INVALID"));
        }
    }

    /** The completed, authenticated command record retained by shared management. */
    public record Predecessor(String requestId,String taskId,String ownerNodeId,String ownerDirectoryId,
                              String configurationVersion,String actorId,Observation observation) {
        public Predecessor {
            if(requestId==null||!requestId.matches("[A-Za-z0-9_-]{8,128}")||!id(taskId)||!id(ownerNodeId)
                    ||!uuid(ownerDirectoryId)||!uuid(configurationVersion)||!id(actorId)||observation==null)
                throw rejected(MessageRecoveryV1.code("NOTICE_PREDECESSOR_INVALID"));
        }

        String digest(){return Codec.sha256(Codec.encode(this));}
    }

    /** A dedicated topic already reserved for this task and destination by management. */
    @com.fasterxml.jackson.databind.annotation.JsonNaming(MessageRecoveryV1.PropertyNames.class)
    public record TopicReservation(String reservationId,String taskId,String targetId,String topicName,
                                   String brokerClusterSha256,String topicId) {
        public TopicReservation {
            if(!uuid(reservationId)||!id(taskId)||!id(targetId))throw rejected(MessageRecoveryV1.code("NOTICE_CONTROL_TOPIC_REQUIRED"));
            if (topicName == null || topicName.isBlank() || !FailureEvidence.hash(brokerClusterSha256)
                    || topicId == null || topicId.isBlank())
                throw rejected(MessageRecoveryV1.code("NOTICE_TOPIC_INVALID"));
        }
    }

    public record FailedTransaction(String targetId,String journalGeneration,String epoch,String errorGeneration,
                                    String acknowledgedSequence,String failedSequence,String contentSha256) {}

    /** Both physical identities were observed by the routed current owner at the same reviewed failure. */
    public record CatalogIdentity(String businessTopicSha256,String controlTopicSha256) {
        public CatalogIdentity {
            if(!FailureEvidence.hash(businessTopicSha256)||!FailureEvidence.hash(controlTopicSha256))
                throw rejected(MessageRecoveryV1.code("NOTICE_CATALOG_IDENTITY_INVALID"));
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
                throw rejected(MessageRecoveryV1.code("NOTICE_TERMINAL_APPROVAL_INVALID"));
            Instant.parse(predecessorObservedAt);
        }
    }

    public static boolean validSkipReason(String reason){
        return reason!=null&&reason.trim().length()>=8&&reason.length()<=512
                &&reason.codePoints().noneMatch(Character::isISOControl);
    }

    public interface DispatchFence extends MessageNoticeRecovery.Fence {
        @Override void commit(MessageNoticeRecovery.CommitAction action) throws Exception;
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
                throw rejected(MessageRecoveryV1.code("NOTICE_RECEIPT_INVALID"));
        }
    }

    /** Runs only for an authenticated durable request, with the exact approval and a live authority fence. */
    public static DispatchReceipt dispatch(PipelineConfig config,Prepared prepared,List<String> endpoints,String username,String password,
                                           DispatchFence fence)throws Exception{
        if(fence==null)throw rejected(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        var target=dispatchTarget(config,prepared);
        var plan=nativePlan(prepared);
        var settings = BrokerMessageBindings.targetSettings(target);
        var provider = noticeProvider(target);
        var writer = new MessageNoticeRecovery.Writer(endpoints, username, password);
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            var ledger = operations().ledger(new JdbcNoticeJournal(journal));
            var publication = ledger.publication(provider, settings, writer);
            if(!plan.equals(ledger.prepare(target.id,plan.failure().errorGeneration(),plan.topic(),
                    plan.precedingReceiptSha256(),plan.terminalApprovalSha256(),fence)))
                throw rejected(MessageRecoveryV1.code("NOTICE_FAILURE_CHANGED"));
            if(prepared.terminal()!=null)MessageTerminalSkip.prepare(config,target,journal,prepared,plan,fence);
            ledger.provision();
            var receipt = publication.publish(plan, operations().identify(plan).hash(), fence);
            if(receipt!=null&&prepared.terminal()!=null)
                MessageTerminalSkip.complete(config,target,journal,prepared,plan,receipt,fence);
            return receipt==null?null:receipt(prepared,receipt);
        }
    }

    /** Rechecks the exact committed record if the journal commit preceded a lost command reply. */
    public static DispatchReceipt completedTerminal(PipelineConfig config,Prepared prepared,DispatchFence fence)throws Exception{
        if(prepared.terminal()==null)return null;
        var target=dispatchTarget(config,prepared);
        try(var journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            var receipt=MessageTerminalSkip.completed(config,target,journal,nativePlan(prepared));
            fence.verify();
            return receipt==null?null:receipt(prepared,receipt);
        }
    }

    private static DispatchReceipt receipt(Prepared prepared,MessageNoticeRecovery.Receipt receipt){
        return new DispatchReceipt(receipt.noticeId(),prepared.failure().targetId(),receipt.topic().topicId(),
                receipt.offset(),receipt.payloadSha256(),prepared.terminal()==null?null:prepared.failure().failedSequence());
    }

    private static PipelineConfig.Target dispatchTarget(PipelineConfig config,Prepared prepared){
        if(prepared==null||!config.pipelineId.equals(prepared.task().taskId())||!config.publicationHistoryFromFirstSend)
            throw rejected(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        var failure=prepared.failure();
        var control=prepared.controlTopic();
        var target=config.targets.stream().filter(t->t.physicalMessageTarget()&&failure.targetId().equals(t.id))
                .findFirst().orElseThrow(()->rejected(MessageRecoveryV1.code("NOTICE_TARGET_UNSUPPORTED")));
        var fixed=target.messaging.physicalTopic;
        if(fixed==null||!fixed.clusterSha256().equals(control.brokerClusterSha256())||fixed.topicId().equals(control.topicId()))
            throw rejected(MessageRecoveryV1.code("NOTICE_PHYSICAL_HISTORY_CHANGED"));
        if(prepared.terminal()!=null)MessageTerminalSkip.requireRoute(config,target,topic(control));
        return target;
    }

    private static MessageNoticeRecovery.Topic topic(TopicReservation control){
        return new MessageNoticeRecovery.Topic(control.topicName(),control.brokerClusterSha256(),control.topicId());
    }

    private static MessageNoticeRecovery.Plan nativePlan(Prepared prepared){
        var failure=prepared.failure();
        var nativeFailure=new MessageNoticeRecovery.Failure(prepared.task().taskId(),failure.targetId(),failure.journalGeneration(),
                Long.parseLong(failure.epoch()),Long.parseLong(failure.errorGeneration()),Long.parseLong(failure.failedSequence()),
                failure.contentSha256());
        var plan=new MessageNoticeRecovery.Plan(nativeFailure,topic(prepared.controlTopic()),prepared.predecessorReceiptSha256(),
                terminalDigest(prepared.task(),prepared.administrator(),prepared.controlTopic(),prepared.terminal()));
        var identity = operations().identify(plan);
        if(!prepared.noticeId().equals(identity.id())||!prepared.payloadSha256().equals(identity.payloadSha256())
                ||Long.parseLong(failure.acknowledgedSequence())!=plan.failure().sequence()-1)
            throw rejected(MessageRecoveryV1.code("NOTICE_FAILURE_CHANGED"));
        return plan;
    }

    private static String terminalDigest(TaskScope task,Administrator administrator,TopicReservation reservation,TerminalApproval terminal){
        return terminal==null?null:Codec.sha256(Codec.encode(List.of(task,administrator,reservation,terminal)));
    }

    interface NativeReads {
        Observation inspectPredecessor(PipelineConfig config,String target,long errorGeneration)throws Exception;
        String inspectControlTopic(PipelineConfig.Target target,MessageNoticeRecovery.Plan plan)throws Exception;
    }

    private MessageNoticePlanning(){}

    public static Prepared inspect(PipelineConfig config,TaskScope task,Administrator administrator,Predecessor predecessor,
                                   TopicReservation reservation)throws Exception{
        return inspect(config,task,administrator,predecessor,reservation,(String)null);
    }

    public static Prepared inspect(PipelineConfig config,TaskScope task,Administrator administrator,Predecessor predecessor,
                                   TopicReservation reservation,String skipReason)throws Exception{
        return inspect(config,task,administrator,predecessor,reservation,skipReason,new NativeReads(){
            @Override public Observation inspectPredecessor(PipelineConfig cfg,String target,long generation)throws Exception{
                return MessageReceiptReviewAccess.inspect(cfg,target,generation);
            }
            @Override public String inspectControlTopic(PipelineConfig.Target target,MessageNoticeRecovery.Plan plan)throws Exception{
                return operations().inspectTopic(noticeProvider(target), BrokerMessageBindings.targetSettings(target), plan);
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
        if(original==null)throw rejected(MessageRecoveryV1.code("NOTICE_PREDECESSOR_REFRESH_REQUIRED"));
        if(!original.brokerClusterSha256().equals(reservation.brokerClusterSha256()))
            throw rejected(MessageRecoveryV1.code("NOTICE_CONTROL_CLUSTER_CHANGED"));
        PipelineConfig.Target target=config.targets.stream().filter(item->item.id.equals(observation.target())
                        &&item.physicalMessageTarget()).findFirst()
                .orElseThrow(()->rejected(MessageRecoveryV1.code("NOTICE_TARGET_UNSUPPORTED")));
        if(config.targets.stream().anyMatch(item->item.physicalMessageTarget()&&item.messaging!=null
                &&reservation.topicName().equals(item.messaging.topic)))
            throw rejected(MessageRecoveryV1.code("NOTICE_CONTROL_TOPIC_REQUIRED"));
        Set<String> namespaces=new HashSet<>();
        for(MessageReceiptReview.Receipt receipt:observation.nativeReceipts())namespaces.add(receipt.namespace());
        if(!namespaces.equals(new HashSet<>(target.mappings.values())))throw rejected(MessageRecoveryV1.code("NOTICE_PREDECESSOR_CHANGED"));

        long errorGeneration=Long.parseLong(observation.errorGeneration());
        MessageNoticeRecovery.Topic topic=topic(reservation);
        TerminalApproval terminal=skipReason==null?null:new TerminalApproval(skipReason,observation.observedAt());
        if(terminal!=null){
            MessageTerminalSkip.requireRoute(config,target,topic);
            if(!"REJECTED_BEFORE_SEND".equals(observation.deliveryAttempt()))
                throw rejected(MessageRecoveryV1.code("NOTICE_PRE_SEND_REJECTION_REQUIRED"));
        }
        String approval=terminalDigest(task,administrator,reservation,terminal);
        String predecessorDigest=predecessor.digest();
        MessageNoticeRecovery.Plan plan;
        CatalogIdentity identity;
        try(JdbcJournal journal=new JdbcJournal(config.existingJournalSettings())){
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            var ledger=operations().ledger(new JdbcNoticeJournal(journal));
            plan=ledger.prepare(target.id,errorGeneration,topic,predecessorDigest,approval,()->{});
            requireFailure(plan.failure(),observation);
            Observation fresh=reads.inspectPredecessor(config,target.id,errorGeneration);
            if(!samePredecessor(observation,fresh))throw rejected(MessageRecoveryV1.code("NOTICE_PREDECESSOR_CHANGED"));
            String controlIdentity=reads.inspectControlTopic(target,plan);
            identity=new CatalogIdentity(fresh.observedTopicIdentitySha256(),controlIdentity);
            if(!plan.equals(ledger.prepare(target.id,errorGeneration,topic,predecessorDigest,approval,()->{})))
                throw rejected(MessageRecoveryV1.code("NOTICE_FAILURE_CHANGED"));
        }
        FailedTransaction failure=new FailedTransaction(target.id,original.journalGeneration(),observation.epoch(),
                observation.errorGeneration(),observation.acknowledgedSequence(),observation.failedSequence(),
                original.contentSha256());
        var nativeIdentity = operations().identify(plan);
        return new Prepared(task,administrator,predecessor.requestId(),predecessor.actorId(),predecessorDigest,
                reservation,failure,nativeIdentity.id(),nativeIdentity.payloadSha256(),identity,terminal);
    }

    /** Both prepared snapshots must come from management, including a fresh owner-side inspection. */
    public static void validateApproval(Prepared reviewed,String approvedSha256,Prepared current){
        if(reviewed==null||current==null||!FailureEvidence.hash(approvedSha256)
                ||!reviewed.approvalSha256().equals(approvedSha256))
            throw rejected(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        if(!reviewed.administrator().equals(current.administrator()))throw rejected(MessageRecoveryV1.code("NOTICE_ADMINISTRATOR_CHANGED"));
        if(!reviewed.equals(current))throw rejected(MessageRecoveryV1.code("NOTICE_PLAN_CHANGED"));
    }

    private static void requireScope(PipelineConfig config,TaskScope task,Predecessor predecessor,TopicReservation reservation){
        if(!task.taskId().equals(config.pipelineId)||!task.taskId().equals(predecessor.taskId())
                ||!task.ownerNodeId().equals(predecessor.ownerNodeId())||!task.ownerDirectoryId().equals(predecessor.ownerDirectoryId())
                ||!task.configurationVersion().equals(predecessor.configurationVersion()))
            throw rejected(MessageRecoveryV1.code("NOTICE_PREDECESSOR_SCOPE_CHANGED"));
        if(!task.taskId().equals(reservation.taskId())||!predecessor.observation().target().equals(reservation.targetId()))
            throw rejected(MessageRecoveryV1.code("NOTICE_CONTROL_TOPIC_REQUIRED"));
    }

    private static void requireFailure(MessageNoticeRecovery.Failure current,Observation observed){
        if(!current.generation().equals(observed.originalFailure().journalGeneration())
                ||!current.contentSha256().equals(observed.originalFailure().contentSha256())
                ||!Long.toString(current.epoch()).equals(observed.epoch())
                ||!Long.toString(current.sequence()).equals(observed.failedSequence())
                ||!Long.toString(current.sequence()-1).equals(observed.acknowledgedSequence()))
            throw rejected(MessageRecoveryV1.code("NOTICE_FAILURE_CHANGED"));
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

    public static MessageNoticeRecovery.WriterReview inspectWriter(PipelineConfig.Target target, Prepared plan,
            String clusterSha256, String topicId, List<String> endpoints, String username, String password)
            throws InterruptedException {
        String targetId = target == null || !target.physicalMessageTarget() || target.messaging == null
                ? null : target.id;
        var approved = plan == null || plan.catalogIdentity() == null ? null
                : new MessageNoticeRecovery.WriterApproval(plan.controlTopic().targetId(), topic(plan.controlTopic()),
                        plan.approvalSha256(), plan.catalogIdentity().businessTopicSha256(),
                        plan.catalogIdentity().controlTopicSha256());
        return operations().inspectWriter(targetId, approved, clusterSha256, topicId, endpoints, username, password,
                (scope, writer) -> operations().inspectTargetWriter(MessageConnectors.require(target.productId()).provider(),
                        BrokerMessageBindings.targetSettings(target), scope, writer));
    }

    static MessageNoticeRecovery operations() {
        return PublicationReceiptProtocol.require().notices();
    }

    static ConnectorProvider noticeProvider(PipelineConfig.Target target) {
        if (target == null || !target.physicalMessageTarget() || target.messaging == null)
            throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_TARGET_UNSUPPORTED"));
        var provider = MessageConnectors.require(target.productId()).provider();
        if (!operations().supportsTarget(provider))
            throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_TARGET_UNSUPPORTED"));
        return provider;
    }
}

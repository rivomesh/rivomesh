package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.PublicationReceiptProtocol;
import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import io.github.rivomesh.cdc.MessageNoticeRecovery;
import io.github.rivomesh.cdc.PublicationOwnership;
import io.github.rivomesh.platform.TaskService.Conflict;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

/** Current-owner verification and execution of the V1 recovery workflow. */
final class OwnerMessageRecovery {
    private final TaskService host;
    private final PlatformConfig config;
    private final TaskBackend backend;

    OwnerMessageRecovery(TaskService host, PlatformConfig config, TaskBackend backend) {
        this.host = host;
        this.config = config;
        this.backend = backend;
    }

    Map<String,Object> planMessageNotice(TaskRequest request,AccessControl.Principal actor)throws Exception{
        DurableMessageRecovery.MessageNoticePredecessor predecessor=request.noticePredecessor;
        TaskDefinition definition;
        String localRevision;
        MessageNoticePlanning.TopicReservation reservation;
        PipelineConfig.Target target;
        synchronized(host){
            var checked=noticeTask(request,actor);
            definition=checked.definition();
            localRevision=checked.revision();
            String targetId=predecessor.receipt().observation().target();
            target=definition.pipeline.targets.stream().filter(item->item.id.equals(targetId)
                            &&item.physicalMessageTarget()).findFirst()
                    .orElseThrow(()->new Conflict(MessageRecoveryV1.code("NOTICE_TARGET_UNSUPPORTED")));
            PipelineConfig.MessageNotice notice=target.messaging.recoveryNotice;
            if(notice==null)throw new Conflict(MessageRecoveryV1.code("NOTICE_CONTROL_TOPIC_REQUIRED"));
            reservation=new MessageNoticePlanning.TopicReservation(notice.reservationId,request.taskId,targetId,
                    notice.controlTopic,notice.clusterSha256,notice.topicId);
        }
        MessageNoticePlanning.Prepared plan;
        try{
            if(request.messageSkipReason==null)
                plan=backend.planMessageNotice(definition,predecessor.task(),predecessor.administrator(),predecessor.receipt(),reservation);
            else
                plan=MessageNoticePlanning.inspect(definition.pipeline,predecessor.task(),predecessor.administrator(),
                        predecessor.receipt(),reservation,request.messageSkipReason);
        }
        catch(IllegalArgumentException|IllegalStateException failed){
            String code=failed.getMessage();
            if(code!=null&&code.matches(MessageRecoveryV1.name("OWNER_NOTICE_ERROR_PATTERN")))
                throw new Conflict(code);
            throw failed;
        }
        if(plan==null||!predecessor.task().equals(plan.task())||!predecessor.administrator().equals(plan.administrator())
                ||!request.reference.equals(plan.predecessorRequestId())||!reservation.equals(plan.controlTopic()))
            throw new Conflict(MessageRecoveryV1.code("NOTICE_PLAN_CHANGED"));
        PlatformConfig.MessageNoticeWriter identity=config.messageNoticeWriters.stream()
                .filter(item->request.taskId.equals(item.taskId)&&target.id.equals(item.targetId)).findFirst().orElse(null);
        MessageNoticeRecovery.WriterReview writerEntitlement=identity==null
                ? MessageNoticeApproval.notConfigured() :
                MessageNoticePlanning.inspectWriter(target,plan,identity.clusterSha256,identity.topicId,identity.bootstrapServers,
                        identity.username,identity.password);
        synchronized(host){
            var checked=noticeTask(request,actor);
            if(checked.definition()!=definition||!localRevision.equals(checked.revision()))
                throw new Conflict("REVISION_CHANGED");
            AuditStore.Event event=new AuditStore.Event();
            event.kind=MessageRecoveryV1.code("NOTICE_PLAN_READ");event.action=MessageRecoveryV1.name("NOTICE_PLAN_READ_ACTION");event.taskId=request.taskId;
            event.subjectId=request.reference;event.actorId=actor.id;event.actorRole=actor.role.name();
            event.operationHash=plan.approvalSha256();event.status="RESPONSE_PREPARED";host.appendAudit(event);
            return Map.of("status",MessageRecoveryV1.code("NOTICE_PLAN_REVIEWED"),"plan",plan,"approvalSha256",plan.approvalSha256(),
                    "executionAuthorized",false,"publicationBlockCode",MessageRecoveryV1.code("NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED"),
                    "writerEntitlement",writerEntitlement);
        }
    }

    MessageNoticePlanning.DispatchReceipt dispatchMessageNotice(DurableMessageRecovery.MessageNoticePreflight retained,
                                                            AccessControl.Principal actor,MessageNoticePlanning.DispatchFence fence)throws Exception{
        var approved=retained.approval();
        var plan=approved.plan();
        TaskRequest request=TaskRequest.of(TaskRequest.Kind.MESSAGE_NOTICE_PLAN,plan.task().taskId());
        request.revision=plan.task().revision();request.reference=plan.predecessorRequestId();
        request.noticePredecessor=retained.predecessor();
        request.messageSkipReason=plan.skipReason();
        PlatformConfig.MessageNoticeWriter writer=config.messageNoticeWriters.stream()
                .filter(item->request.taskId.equals(item.taskId)&&plan.failure().targetId().equals(item.targetId))
                .findFirst().orElseThrow(()->new Conflict(MessageRecoveryV1.code("NOTICE_WRITER_NOT_CONFIGURED")));
        PipelineConfig pipeline;
        synchronized(host){
            var entry=noticeTask(request,actor);
            pipeline=host.parseTask(entry.definition().workerYaml,entry.path().getParent()).pipeline;
        }
        var completed=MessageNoticePlanning.completedTerminal(pipeline,plan,fence);
        if(completed!=null)return completed;
        var current=planMessageNotice(request,actor);
        if(!plan.equals(current.get("plan"))||!approved.writer().equals(current.get("writerEntitlement")))
            throw new Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        return MessageNoticePlanning.dispatch(pipeline,plan,writer.bootstrapServers,writer.username,writer.password,fence);
    }

    Map<String,Object> probeMessageNoticeCatalog(MessageNoticeCatalog.Selection selection,AccessControl.Principal actor)throws Exception{
        synchronized(host){
            host.requireRecoveryController(actor,selection.task());
            if(config.cluster==null||!config.cluster.sharedTasks||!config.cluster.executes()||!host.failureReviewEnabled())
                throw new Conflict("OWNER_QUERY_UNAVAILABLE");
            if(!Objects.equals(selection.owner(),host.nodeId())||!Objects.equals(selection.directory(),host.boundOwnerDirectoryIdentity()))
                throw new Conflict(MessageRecoveryV1.code("NOTICE_CATALOG_CHANGED"));
        }
        return MessageNoticeCatalog.observe(selection,yaml->{
            TaskDefinition definition=host.parseTask(yaml);
            if(!selection.task().equals(definition.jobId))
                throw new Conflict(MessageRecoveryV1.code("NOTICE_CATALOG_CHANGED"));
            return definition.pipeline;
        });
    }

    Map<String,Object> reviewPublicationReceipt(TaskRequest request,AccessControl.Principal actor,String authority,
                                                  ControlCipher cipher)throws Exception{
        var predecessor=request.noticePredecessor;
        TaskDefinition definition;
        TaskDefinition current;
        String localRevision;
        synchronized(host){
            var entry=noticeTask(request,actor);
            definition=entry.definition();
            localRevision=entry.revision();
            current=host.parseTask(definition.workerYaml,entry.path().getParent());
        }
        var scope=new PublicationOwnership.Scope(authority,request.taskId,predecessor.task().ownerDirectoryId(),
                predecessor.task().configurationVersion(),io.github.rivomesh.cdc.Codec.sha256(definition.workerYaml.getBytes(StandardCharsets.UTF_8)));
        Map<String,Object> result;
        try{
            var protocol = PublicationReceiptProtocol.require();
            result=backend.reviewPublicationReceipt(current,scope,predecessor.receipt(),cipher.signature(protocol.scopeDomain(scope)),
                    witness->cipher.matches(protocol.memberDomain(witness.member()),witness.signature()));
        }catch(IllegalStateException rejected){
            String code=rejected.getMessage();
            if(code!=null&&code.matches(MessageRecoveryV1.name("OWNER_RECEIPT_ERROR_PATTERN")))throw new Conflict(code);
            throw rejected;
        }
        synchronized(host){
            var checked=noticeTask(request,actor);
            if(checked.definition()!=definition||!localRevision.equals(checked.revision()))
                throw new Conflict("REVISION_CHANGED");
            AuditStore.Event event=new AuditStore.Event();
            event.kind=MessageRecoveryV1.code("PHYSICAL_RECEIPT_READ");event.action=MessageRecoveryV1.name("PHYSICAL_RECEIPT_READ_ACTION");event.taskId=request.taskId;
            event.subjectId=request.reference;event.actorId=actor.id;event.actorRole=actor.role.name();
            event.operationHash=(String)result.get("receiptSha256");event.status="RESPONSE_PREPARED";host.appendAudit(event);
        }
        return result;
    }

    TaskDefinition configuration(TaskRequest request, AccessControl.Principal actor) throws IOException {
        synchronized (host) {
            return noticeTask(request, actor).definition();
        }
    }

    private TaskService.RecoveryState noticeTask(TaskRequest request,AccessControl.Principal actor)throws IOException{
        host.requireRecoveryController(actor,request.taskId);
        boolean ratisPreview=(request.kind==TaskRequest.Kind.MESSAGE_NOTICE_PLAN
                ||request.kind==TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT)&&config.cluster!=null
                &&config.cluster.ratis!=null&&config.cluster.ratis.commandKey!=null;
        if(config.cluster==null||!config.cluster.sharedTasks&&!ratisPreview)throw new Conflict("GLOBAL_RECOVERY_RECEIPTS_REQUIRED");
        if(!host.failureReviewEnabled())throw new Conflict("FAILURE_REVIEW_DISABLED");
        DurableMessageRecovery.MessageNoticePredecessor predecessor=request.noticePredecessor;
        if(predecessor==null||!Objects.equals(host.nodeId(),predecessor.task().ownerNodeId())
                ||!Objects.equals(host.ownerDirectoryIdentity(),predecessor.task().ownerDirectoryId()))
            throw new Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_SCOPE_CHANGED"));
        if(!actor.id.equals(predecessor.administrator().actorId())
                ||!Objects.equals(actor.authorizationRevision,predecessor.administrator().authorizationRevision()))
            throw new SecurityException("FORBIDDEN");
        var state=host.recoveryState(request.taskId);
        if(ratisPreview){
            if(!request.revision.equals(state.revision()))throw new Conflict("REVISION_CHANGED");
            if(!predecessor.task().configurationVersion().equals(state.configurationVersion()))
                throw new Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_SCOPE_CHANGED"));
        }
        if(!"PAUSED".equals(state.desired()))throw new Conflict(MessageRecoveryV1.code("NOTICE_REQUIRES_PIPELINE_PAUSED"));
        if(state.operationPending())throw new Conflict("OPERATION_PENDING");
        return state;
    }

}

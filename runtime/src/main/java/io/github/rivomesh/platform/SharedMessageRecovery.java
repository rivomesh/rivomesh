package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** V1 notice orchestration at a shared SQL controller. */
final class SharedMessageRecovery {
    private final GlobalTaskStore tasks;
    private final DurableMessageRecovery commands;
    private final OwnerQueries queries;

    SharedMessageRecovery(GlobalTaskStore tasks, DurableMessageRecovery commands, OwnerQueries queries) {
        this.tasks = tasks;
        this.commands = commands;
        this.queries = queries;
    }

    boolean handles(TaskRequest.Kind kind) {
        return switch (kind) {
            case MESSAGE_NOTICE_PLAN, MESSAGE_NOTICE_APPROVAL, MESSAGE_NOTICE_PREFLIGHT,
                    MESSAGE_NOTICE_DISPATCH, MESSAGE_PUBLICATION_RECEIPT -> true;
            default -> false;
        };
    }

    static boolean controlAuthorityReceipt(Map<String, Object> retained) {
        return Set.of(MessageRecoveryV1.code("NOTICE_APPROVAL"), MessageRecoveryV1.code("NOTICE_DISPATCH")).contains(retained.get("kind"));
    }

    Map<String, Object> invoke(TaskRequest request, AccessControl.Principal actor) throws Exception {
        switch (request.kind) {
            case MESSAGE_NOTICE_PLAN:
                if(request.noticePredecessor!=null)throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_REQUEST_INVALID"));
                request.noticePredecessor=commands.noticePredecessor(request.taskId,request.reference,request.revision,actor);
                return noticePlan(request,actor).response();
            case MESSAGE_NOTICE_APPROVAL:return noticeApproval(request,actor);
            case MESSAGE_NOTICE_PREFLIGHT:return noticePreflight(request,actor);
            case MESSAGE_NOTICE_DISPATCH:return noticeDispatch(request,actor);
            case MESSAGE_PUBLICATION_RECEIPT:
                if(request.noticePredecessor!=null)throw new IllegalArgumentException(MessageRecoveryV1.code("PHYSICAL_RECEIPT_REQUEST_INVALID"));
                request.noticePredecessor=commands.noticePredecessor(request.taskId,request.reference,request.revision,actor);
                return publicationReceipt(request,actor);
            default: throw new IllegalArgumentException("OWNER_QUERY_READ_REQUIRED");
        }
    }

    private record NoticeReview(Map<String,Object> response,MessageNoticeApproval.Scope approval){}

    private Map<String,Object> noticePreflight(TaskRequest request,AccessControl.Principal actor)throws Exception{
        return verifyNoticeSender(request,actor,commands.noticePreflight(request,actor));
    }

    private Map<String,Object> noticeDispatch(TaskRequest request,AccessControl.Principal actor)throws Exception{
        Map<String,Object> replay=commands.replayNoticeDispatch(request,actor);
        if(replay!=null)return replay;
        TaskRequest preflight=TaskRequest.of(TaskRequest.Kind.MESSAGE_NOTICE_PREFLIGHT,request.taskId);
        preflight.reference=request.reference;preflight.revision=request.revision;preflight.identityHash=request.identityHash;
        var retained=commands.noticePreflight(preflight,actor);
        if(!"SENDER_READY".equals(verifyNoticeSender(preflight,actor,retained).get("status")))
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_SENDER_BLOCKED"));
        return commands.enqueueNoticeDispatch(request,actor,retained);
    }

    private Map<String,Object> verifyNoticeSender(TaskRequest request,AccessControl.Principal actor,
                                                DurableMessageRecovery.MessageNoticePreflight retained)throws Exception{
        var predecessor=retained.predecessor();
        TaskRequest check=TaskRequest.of(TaskRequest.Kind.MESSAGE_NOTICE_PLAN,request.taskId);
        check.revision=request.revision;check.reference=predecessor.receipt().requestId();check.noticePredecessor=predecessor;
        check.messageSkipReason=retained.approval().plan().skipReason();
        if(!retained.approval().equals(noticePlan(check,actor).approval()))
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREFLIGHT_REVIEW_CHANGED"));
        check.kind=TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT;
        check.messageSkipReason=null;
        var physical=publicationReceipt(check,actor);
        if(!retained.equals(commands.noticePreflight(request,actor)))
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREFLIGHT_REVIEW_CHANGED"));
        return MessageNoticeApproval.senderPreflight(request.reference,retained.approval(),physical);
    }

    private Map<String,Object> publicationReceipt(TaskRequest request,AccessControl.Principal actor)throws Exception{
        try{return queries.await(queries.submit(request,actor),actor);}
        catch(TaskService.Conflict unavailable){
            String code=unavailable.getMessage();
            if(code==null||!Set.of("OWNER_QUERY_UNAVAILABLE","OWNER_QUERY_FAILED","OWNER_QUERY_TIMEOUT","OWNER_QUERY_EXPIRED").contains(code))
                throw unavailable;
            return Map.of("status","UNREACHABLE","code",code);
        }
    }

    private Map<String,Object> noticeApproval(TaskRequest request,AccessControl.Principal actor)throws Exception{
        Map<String,Object> retained=commands.replayNoticeApproval(request,actor);
        if(retained!=null)return retained;
        TaskRequest review=TaskRequest.of(TaskRequest.Kind.MESSAGE_NOTICE_PLAN,request.taskId);
        review.revision=request.revision;review.reference=request.reference;
        review.messageSkipReason=request.messageSkipReason;
        review.noticePredecessor=commands.noticePredecessor(request.taskId,request.reference,request.revision,actor);
        MessageNoticeApproval.Scope approval=noticePlan(review,actor).approval();
        if(approval==null)throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CATALOG_UNVERIFIED"));
        return commands.recordNoticeApproval(request,actor,approval);
    }

    private NoticeReview noticePlan(TaskRequest request,AccessControl.Principal actor)throws Exception{
        Map<String,Object> response=queries.await(queries.submit(request,actor),actor);
        // The owner-query envelope already authenticates this response and fences the producing owner.
        var plan=Model.JSON.convertValue(response.get("plan"),MessageNoticePlanning.Prepared.class);
        var predecessor=request.noticePredecessor;
        if(plan==null||!predecessor.task().equals(plan.task())||!predecessor.administrator().equals(plan.administrator())
                ||!predecessor.receipt().requestId().equals(plan.predecessorRequestId())
                ||!Objects.equals(request.messageSkipReason,plan.skipReason())
                ||!Codec.sha256(Codec.encode(predecessor.receipt())).equals(plan.predecessorReceiptSha256())
                ||!plan.approvalSha256().equals(response.get("approvalSha256"))
                ||!Boolean.FALSE.equals(response.get("executionAuthorized")))
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PLAN_CHANGED"));
        Map<String,Object> coverage=tasks.transaction(request.taskId,actor,(c,task,current)->{
            if(!task.revision.equals(plan.task().revision())||!task.owner.equals(plan.task().ownerNodeId())
                    ||!task.directory.equals(plan.task().ownerDirectoryId())
                    ||!task.configurationVersion.equals(plan.task().configurationVersion())
                    ||!task.configurationVersion.equals(task.activeConfigurationVersion))
                throw new TaskService.Conflict("REVISION_CHANGED");
            var identity=plan.catalogIdentity();
            if(identity==null)return incompleteCatalog(MessageRecoveryV1.code("NOTICE_CATALOG_NATIVE_IDENTITY_MISSING"));
            if(!predecessor.receipt().observation().observedTopicIdentitySha256().equals(identity.businessTopicSha256()))
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_CATALOG_IDENTITY_CHANGED"));
            verifyNoticeReservation(tasks.activeYaml(c,task),plan.controlTopic());
            if(identity.businessTopicSha256().equals(identity.controlTopicSha256()))
                return Map.of("status","CONFLICT","code",MessageRecoveryV1.code("NOTICE_CATALOG_PHYSICAL_TOPIC_COLLISION"));
            return null;
        });
        if(coverage==null)coverage=MessageNoticeCatalog.coverage(tasks,queries,plan,actor);
        response.put("catalogCoverage",coverage);
        MessageNoticeApproval.Scope approval=MessageNoticeApproval.reviewed(plan,coverage,response.get("writerEntitlement"));
        if(approval!=null){
            response.put("approvalScopeSha256",approval.digest());
            response.put("approvalBlockers",approval.blockers());
            if(MessageNoticeApproval.READY.equals(MessageNoticeApproval.recordedCode(approval)))
                response.put("publicationBlockCode",MessageRecoveryV1.code("NOTICE_APPROVAL_REQUIRED"));
        }
        return new NoticeReview(response,approval);
    }

    private static Map<String,Object> incompleteCatalog(String code){return Map.of("status","INCOMPLETE","code",code);}

    private static void verifyNoticeReservation(String yaml,MessageNoticePlanning.TopicReservation reservation)throws Exception{
        JsonNode config=new ObjectMapper(new YAMLFactory()).readTree(yaml),targets=config.path("targets");
        if(!PipelineConfig.hasCurrentFormat(config)||!reservation.taskId().equals(config.path("pipelineId").asText())||!targets.isArray())
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_CATALOG_IDENTITY_CHANGED"));
        boolean declared=false;
        for(JsonNode target:targets){
            if(!BrokerMessageBindings.physicalTopic(target.path("product").asText().toUpperCase(java.util.Locale.ROOT)))continue;
            if(!reservation.targetId().equals(target.path("id").asText()))continue;
            JsonNode notice=target.path("messaging").path("recoveryNotice");
            declared=reservation.reservationId().equals(notice.path("reservationId").asText())
                    &&reservation.topicName().equals(notice.path("controlTopic").asText())
                    &&reservation.brokerClusterSha256().equals(notice.path("clusterSha256").asText())
                    &&reservation.topicId().equals(notice.path("topicId").asText());
        }
        if(!declared)throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_CATALOG_IDENTITY_CHANGED"));
    }

}

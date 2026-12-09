package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import io.github.rivomesh.cdc.MessageNoticeRecovery;
import io.github.rivomesh.cdc.MessageReceiptReview;
import io.github.rivomesh.platform.DurableCommands.Dispatch;
import io.github.rivomesh.platform.DurableCommands.Stored;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

/** Compatibility workflow for approval and publication stored in the shared SQL command log. */
final class DurableMessageRecovery {
    private final DurableCommands store;
    private final GlobalTaskStore tasks;
    private final SharedAccessStore access;
    private final JdbcControlStore db;
    private final String cluster;
    private final boolean recoveryReview;

    DurableMessageRecovery(DurableCommands store, GlobalTaskStore tasks, SharedAccessStore access,
                         JdbcControlStore db, String cluster, boolean recoveryReview) {
        this.store = store;
        this.tasks = tasks;
        this.access = access;
        this.db = db;
        this.cluster = cluster;
        this.recoveryReview = recoveryReview;
    }

    static boolean validMessageObservation(TaskRequest request,String phase,String code,MessageReceiptReview.Observation observation){
        if(!request.messageReceiptReview()||!"SUCCEEDED".equals(phase))return observation==null;
        return MessageReceiptReview.VERIFIED.equals(code)&&observation!=null&&observation.matches(request.subscriptionId,request.errorCount);
    }
    static boolean validApproval(Stored command){
        if(command.request.kind!=TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL)return command.noticeApproval==null;
        var scope=command.noticeApproval;
        if(scope==null||!"SUCCEEDED".equals(command.phase)||!MessageNoticeApproval.recordedCode(scope).equals(command.code)
                ||command.localRequest!=null||command.executionTemplate!=null||command.dispatchEpoch!=0||command.dispatchIncarnation!=null)
            return false;
        var plan=scope.plan();
        return Objects.equals(command.request.identityHash,scope.digest())&&Objects.equals(command.request.reference,plan.predecessorRequestId())
                &&Objects.equals(command.request.messageSkipReason,plan.skipReason())
                &&Objects.equals(command.task,plan.task().taskId())&&Objects.equals(command.owner,plan.task().ownerNodeId())
                &&Objects.equals(command.directory,plan.task().ownerDirectoryId())&&Objects.equals(command.actor,plan.administrator().actorId())
                &&Objects.equals(command.actorRevision,plan.administrator().authorizationRevision())&&"ADMIN".equals(command.actorRole)
                &&Objects.equals(command.configurationVersion,plan.task().configurationVersion())
                &&Objects.equals(command.acceptedRevision,plan.task().revision())&&Objects.equals(command.request.revision,command.acceptedRevision);
    }
    record MessageNoticePredecessor(MessageNoticePlanning.TaskScope task,MessageNoticePlanning.Administrator administrator,
                                  MessageNoticePlanning.Predecessor receipt) {}

    MessageNoticePredecessor noticePredecessor(String task,String requestId,String expectedRevision,
                                                  AccessControl.Principal actor)throws Exception{
        if(requestId==null||!requestId.matches("[A-Za-z0-9_-]{8,128}"))
            throw new IllegalArgumentException("RECOVERY_RECEIPT_ID_INVALID");
        return tasks.transaction(task,actor,(c,record,current)->noticePredecessor(c,record,current,requestId,expectedRevision));
    }

    private MessageNoticePredecessor noticePredecessor(Connection c,GlobalTaskStore.Record record,AccessControl.Principal current,
                                                         String requestId,String expectedRevision)throws Exception{
            if(!current.administers())throw new SecurityException("FORBIDDEN");
            if(!recoveryReview)throw new TaskService.Conflict("FAILURE_REVIEW_DISABLED");
            if(!Objects.equals(record.revision,expectedRevision))throw new TaskService.Conflict("REVISION_CHANGED");
            if(record.activeConfigurationVersion==null||!record.activeConfigurationVersion.equals(record.configurationVersion))
                throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
            store.root(c,false);
            Stored command=store.read(c,requestId);
            if(command==null||!record.id.equals(command.task)||!command.request.messageReceiptReview())
                throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
            if(!record.owner.equals(command.owner)||!record.directory.equals(command.directory)
                    ||!record.activeConfigurationVersion.equals(command.configurationVersion))
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_SCOPE_CHANGED"));
            if(!"SUCCEEDED".equals(command.phase)||!MessageReceiptReview.VERIFIED.equals(command.code)
                    ||!"ADMIN".equals(command.actorRole)||command.localRequest==null||command.messageReceiptReview==null)
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_NOT_VERIFIED"));
            if(command.messageReceiptReview.originalFailure()==null)
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_REFRESH_REQUIRED"));

            MessageNoticePlanning.TaskScope scope=new MessageNoticePlanning.TaskScope(record.id,record.owner,record.directory,
                    record.activeConfigurationVersion,record.revision);
            MessageNoticePlanning.Administrator administrator=new MessageNoticePlanning.Administrator(current.id,current.authorizationRevision);
            MessageNoticePlanning.Predecessor receipt=new MessageNoticePlanning.Predecessor(command.id,command.task,command.owner,
                    command.directory,command.configurationVersion,command.actor,command.messageReceiptReview);
            return new MessageNoticePredecessor(scope,administrator,receipt);
    }

    Map<String,Object> replayNoticeApproval(TaskRequest request,AccessControl.Principal actor)throws Exception{
        return tasks.transaction(request.taskId,actor,(c,task,current)->{
            DurableCommands.authorize(request,current);store.root(c,false);
            return replayApproval(c,task,request,current);
        });
    }

    record MessageNoticePreflight(MessageNoticeApproval.Scope approval,MessageNoticePredecessor predecessor){}

    MessageNoticePreflight noticePreflight(TaskRequest request,AccessControl.Principal actor)throws Exception{
        if(request.kind!=TaskRequest.Kind.MESSAGE_NOTICE_PREFLIGHT)throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_PREFLIGHT_REQUEST_INVALID"));
        return tasks.transaction(request.taskId,actor,(c,task,current)->{
            DurableCommands.authorize(request,current);store.root(c,false);
            var retained=requireNoticeApproval(c,task,current,request);
            if(store.hasUnresolved(c,task.id))throw new TaskService.Conflict("OPERATION_PENDING");
            return retained;
        });
    }

    private MessageNoticePreflight requireNoticeApproval(Connection c,GlobalTaskStore.Record task,
                                                        AccessControl.Principal current,TaskRequest request)throws Exception{
            if(!task.revision.equals(request.revision))throw new TaskService.Conflict("REVISION_CHANGED");
            var retained=store.read(c,request.reference);
            if(retained==null||!task.id.equals(retained.task)||retained.noticeApproval==null)
                throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
            if(!current.id.equals(retained.actor))throw new SecurityException("FORBIDDEN");
            if(!Objects.equals(current.authorizationRevision,retained.actorRevision))
                throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
            if(!request.revision.equals(retained.acceptedRevision))throw new TaskService.Conflict("REVISION_CHANGED");
            var scope=retained.noticeApproval;
            if(!request.identityHash.equals(scope.digest()))throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
            requireApprovalAudit(c,retained.id);
            return new MessageNoticePreflight(scope,requireApprovalCut(c,task,retained.request,current,scope));
    }

    Map<String,Object> replayNoticeDispatch(TaskRequest request,AccessControl.Principal actor)throws Exception{
        return tasks.transaction(request.taskId,actor,(c,task,current)->{
            DurableCommands.authorize(request,current);store.root(c,false);
            var previous=store.replay(c,request,current);
            if(previous==null)return null;
            if(!Objects.equals(previous.actorRevision,current.authorizationRevision))
                throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
            return noticeDispatchView(previous);
        });
    }

    Map<String,Object> enqueueNoticeDispatch(TaskRequest request,AccessControl.Principal actor,MessageNoticePreflight observed)throws Exception{
        return tasks.transaction(request.taskId,actor,(c,task,current)->{
            DurableCommands.authorize(request,current);store.root(c);
            var previous=store.replay(c,request,current);
            if(previous!=null){
                if(!Objects.equals(previous.actorRevision,current.authorizationRevision))
                    throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                return noticeDispatchView(previous);
            }
            var approval=requireNoticeApproval(c,task,current,request);
            if(!approval.equals(observed)||!MessageNoticeApproval.READY.equals(MessageNoticeApproval.recordedCode(approval.approval())))
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_SENDER_BLOCKED"));
            return noticeDispatchView(store.insert(c,task,request,current));
        });
    }

    MessageNoticePreflight verifyDispatch(Dispatch dispatch,AgentDirectory agents,ControlStore.Lease lease,
                                                   String directory,MessageNoticeRecovery.CommitAction commit)throws Exception{
        return tasks.service((c,accounts)->{
            var live=agents.require(c,lease,directory);
            store.root(c);
            Stored command=store.dispatched(c,dispatch,lease,directory);
            if(command.request.kind!=TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH||DurableCommands.terminal(command.phase))
                throw new TaskService.Conflict("COMMAND_PHASE_CHANGED");
            var current=DurableCommands.actor(accounts,command);
            if(current==null)throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
            var task=tasks.record(c,command.task);
            if(!lease.nodeId.equals(task.owner)||!directory.equals(task.directory)
                    ||!command.configurationVersion.equals(task.activeConfigurationVersion))throw new ControlStore.Fenced();
            var approval=requireNoticeApproval(c,task,current,command.request);
            if(!MessageNoticeApproval.READY.equals(MessageNoticeApproval.recordedCode(approval.approval())))
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_SENDER_BLOCKED"));
            if(commit!=null){
                live=agents.require(c,lease,directory);
                if(live.expiresUtcMillis()-live.observedUtcMillis()<8000)
                    throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_LEASE_WINDOW_REQUIRED"));
                commit.run();
                agents.require(c,lease,directory);
            }
            return approval;
        });
    }

    void completeNoticeDispatch(Dispatch dispatch,String phase,String code,MessageNoticePlanning.DispatchReceipt receipt,
                                      AgentDirectory agents,ControlStore.Lease lease,String directory)throws Exception{
        tasks.service((c,accounts)->{
            agents.require(c,lease,directory);store.root(c);
            var command=store.dispatched(c,dispatch,lease,directory);
            if(command.request.kind!=TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH||DurableCommands.terminal(command.phase))
                throw new TaskService.Conflict("COMMAND_PHASE_CHANGED");
            if(receipt!=null){
                var current=DurableCommands.actor(accounts,command);
                if(current==null)throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                var scope=requireNoticeApproval(c,tasks.record(c,command.task),current,command.request).approval();
                var plan=scope.plan();
                if(!plan.noticeId().equals(receipt.noticeId())||!plan.failure().targetId().equals(receipt.targetId())
                        ||!plan.controlTopic().topicId().equals(receipt.topicId())||!plan.payloadSha256().equals(receipt.payloadSha256())
                        ||!Objects.equals(receipt.skippedSequence(),plan.terminal()==null?null:plan.failure().failedSequence()))
                    throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_RECEIPT_INVALID"));
            }
            command.noticeReceipt=receipt;
            if(!validNoticeReceipt(command.request,phase,code,receipt))
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_RECEIPT_INVALID"));
            if(!phase.equals(command.phase)||!code.equals(command.code))store.outcome(c,command,phase,code);
            return null;
        });
    }

    static boolean validNoticeReceipt(Stored command){
        return validNoticeReceipt(command.request,command.phase,command.code,command.noticeReceipt);
    }
    static boolean validNoticeReceipt(TaskRequest request,String phase,String code,MessageNoticePlanning.DispatchReceipt receipt){
        if(request.kind!=TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH||!"SUCCEEDED".equals(phase))return receipt==null;
        return receipt!=null&&MessageNoticeApproval.dispatchCode(receipt).equals(code);
    }
    static Map<String,Object> noticeDispatchView(Stored command){
        Map<String,Object> result=DurableCommands.view(command);
        result.put("kind",MessageRecoveryV1.code("NOTICE_DISPATCH"));
        result.put("approvalRequestId",command.request.reference);
        result.put("approvalScopeSha256",command.request.identityHash);
        if(command.noticeReceipt!=null)result.put("nativeReceipt",command.noticeReceipt);
        return result;
    }

    Map<String,Object> recordNoticeApproval(TaskRequest request,AccessControl.Principal actor,
                                                MessageNoticeApproval.Scope approval)throws Exception{
        return tasks.transaction(request.taskId,actor,(c,task,current)->{
            DurableCommands.authorize(request,current);long accepted=store.root(c);
            Map<String,Object> previous=replayApproval(c,task,request,current);
            if(previous!=null)return previous;
            if(approval==null||!request.identityHash.equals(approval.digest()))
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
            requireApprovalCut(c,task,request,current,approval);
            if(store.hasUnresolved(c,task.id))throw new TaskService.Conflict("OPERATION_PENDING");
            try(PreparedStatement query=db.prepare(c,"SELECT request_id FROM "+db.table("task_request")
                    +" WHERE cluster_id=? AND request_id=?",cluster,request.requestId);ResultSet found=query.executeQuery()){
                if(found.next())throw new TaskService.Conflict("REQUEST_ID_REUSED");
            }
            var command=new Stored();
            command.id=request.requestId;command.task=task.id;command.owner=task.owner;command.directory=task.directory;
            command.actor=current.id;command.actorRole=current.role.name();command.actorRevision=current.authorizationRevision;
            command.inputHash=store.signature(request,current);command.acceptedRevision=task.revision;
            command.configurationVersion=task.activeConfigurationVersion;command.request=request;command.createdAt=db.now(c);
            command.phase="SUCCEEDED";command.code=MessageNoticeApproval.recordedCode(approval);command.noticeApproval=approval;
            if(!validApproval(command))throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_EVIDENCE_INVALID"));
            String eventId=approvalAuditId(command.id);
            if(access.containsReceipt(c,eventId))throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_RECORD_REQUIRED"));
            store.storeAccepted(c,command,accepted);
            AuditStore.Event audit=new AuditStore.Event();
            audit.id=eventId;audit.kind=MessageRecoveryV1.code("NOTICE_APPROVAL_RECORDED");audit.taskId=task.id;audit.action=request.kind.wireName();
            audit.actorId=current.id;audit.actorRole=current.role.name();audit.clientRequestHash=AuditStore.hash(command.id);
            audit.operationHash=approval.digest();audit.status=MessageNoticeApproval.READY.equals(command.code)?"RECORDED":"RECORDED_BLOCKED";
            audit.code=command.code;
            access.append(c,audit);
            return approvalView(command);
        });
    }

    private Map<String,Object> replayApproval(Connection c,GlobalTaskStore.Record task,TaskRequest request,
                                              AccessControl.Principal actor)throws Exception{
        Stored previous=store.replay(c,request,actor);
        if(previous==null)return null;
        if(previous.noticeApproval==null)throw new TaskService.Conflict("REQUEST_ID_REUSED");
        if(!Objects.equals(previous.actorRevision,actor.authorizationRevision))
            throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
        requireApprovalAudit(c,previous.id);
        requireApprovalCut(c,task,request,actor,previous.noticeApproval);
        return approvalView(previous);
    }

    private String approvalAuditId(String request){
        return UUID.nameUUIDFromBytes((MessageRecoveryV1.name("APPROVAL_REQUEST_DOMAIN")+tasks.identity+"/"+request)
                .getBytes(StandardCharsets.UTF_8)).toString();
    }

    void requireApprovalAudit(Connection c,String request)throws SQLException{
        if(!access.containsReceipt(c,approvalAuditId(request)))throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_AUDIT_REQUIRED"));
    }

    private MessageNoticePredecessor requireApprovalCut(Connection c,GlobalTaskStore.Record task,TaskRequest request,
                                    AccessControl.Principal actor,MessageNoticeApproval.Scope approval)throws Exception{
        var proof=noticePredecessor(c,task,actor,request.reference,request.revision);
        var plan=approval.plan();
        if(!proof.administrator().equals(plan.administrator()))
            throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
        var observed=proof.receipt().observation();
        var original=observed.originalFailure();
        var failed=plan.failure();
        if(!proof.task().equals(plan.task())||!proof.receipt().requestId().equals(plan.predecessorRequestId())
                ||!proof.receipt().actorId().equals(plan.predecessorActorId())
                ||!Codec.sha256(Codec.encode(proof.receipt())).equals(plan.predecessorReceiptSha256())
                ||!observed.target().equals(failed.targetId())||!observed.target().equals(plan.controlTopic().targetId())
                ||!observed.epoch().equals(failed.epoch())||!observed.errorGeneration().equals(failed.errorGeneration())
                ||!observed.acknowledgedSequence().equals(failed.acknowledgedSequence())
                ||!observed.failedSequence().equals(failed.failedSequence())||!original.journalGeneration().equals(failed.journalGeneration())
                ||!original.contentSha256().equals(failed.contentSha256())
                ||!original.brokerClusterSha256().equals(plan.controlTopic().brokerClusterSha256())
                ||!observed.observedTopicIdentitySha256().equals(plan.catalogIdentity().businessTopicSha256()))
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        if(plan.terminal()!=null&&(!"REJECTED_BEFORE_SEND".equals(observed.deliveryAttempt())
                ||!observed.observedAt().equals(plan.terminal().predecessorObservedAt())))
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PRE_SEND_REJECTION_REQUIRED"));
        MessageNoticeCatalog.requireConfigurationCut(tasks,c,task,plan,approval.configurationCutSha256(),approval.fixedHistory());
        return proof;
    }

    static Map<String,Object> approvalView(Stored command){
        Map<String,Object> result=DurableCommands.view(command);
        MessageNoticeApproval.Scope approval=command.noticeApproval;
        result.put("status",MessageNoticeApproval.READY.equals(command.code)?"RECORDED":"RECORDED_BLOCKED");
        result.put("kind",MessageRecoveryV1.code("NOTICE_APPROVAL"));
        result.put("executionAuthorized",false);
        result.put("approvalScopeSha256",approval.digest());
        result.put("plan",approval.plan());
        result.put("configurationCutSha256",approval.configurationCutSha256());
        result.put("physicalRoutesSha256",approval.physicalRoutesSha256());
        result.put("writerEntitlement",approval.writer());
        result.put("blockers",approval.blockers());
        return result;
    }

    void deliver(Dispatch dispatch,ControlStore.Lease lease,TaskService owner,
                 AgentDirectory agents,String directory)throws Exception{
        MessageNoticePlanning.DispatchReceipt receipt;
        try{
            var retained=verifyDispatch(dispatch,agents,lease,directory,null);
            var fence=new MessageNoticePlanning.DispatchFence(){
                @Override public void verify()throws Exception{
                    verifyDispatch(dispatch,agents,lease,directory,null);
                }
                @Override public void commit(MessageNoticeRecovery.CommitAction action)throws Exception{
                    verifyDispatch(dispatch,agents,lease,directory,action);
                }
            };
            receipt=owner.dispatchMessageNotice(retained,dispatch.actor,fence);
        }catch(ControlStore.Unavailable|ControlStore.Fenced|ControlStore.Expired unavailable){
            throw unavailable;
        }catch(Exception unconfirmed){
            String fallback=MessageRecoveryV1.code("NOTICE_NATIVE_DELIVERY_UNCONFIRMED");
            String code=unconfirmed.getMessage();
            if(code==null||!code.matches("[A-Z0-9_]{1,120}"))code=fallback;
            if(!code.startsWith(MessageRecoveryV1.code("NOTICE_"))&&!code.equals("AUTHORIZATION_CHANGED"))code=fallback;
            completeNoticeDispatch(dispatch,"UNKNOWN",code,null,agents,lease,directory);
            return;
        }
        completeNoticeDispatch(dispatch,receipt==null?"UNKNOWN":"SUCCEEDED",
                receipt==null?MessageRecoveryV1.code("NOTICE_NATIVE_RECEIPT_PENDING"):MessageNoticeApproval.dispatchCode(receipt),receipt,agents,lease,directory);
    }

}

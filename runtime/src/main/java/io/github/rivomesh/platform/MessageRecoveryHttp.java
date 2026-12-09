package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** Keeps the historical message recovery endpoints and audit actions. */
public final class MessageRecoveryHttp implements LegacyMessageTaskRoutes {
    private static final String AUDIT_PATH = "/api/tasks/[A-Za-z0-9][A-Za-z0-9._-]{0,127}/";
    private static final String APPROVAL_PATH = MessageRecoveryV1.name("APPROVAL_AUDIT_PATH");
    private static final Pattern PUBLIC_CODE = Pattern.compile(MessageRecoveryV1.name("HTTP_ERROR_PATTERN"));

    private enum Operation {
        PLAN(TaskRequest.Kind.MESSAGE_NOTICE_PLAN, MessageRecoveryV1.name("PLAN_ROUTE"), MessageRecoveryV1.code("NOTICE_REQUEST_INVALID")),
        APPROVE(TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL, MessageRecoveryV1.name("APPROVAL_ROUTE"), MessageRecoveryV1.code("NOTICE_APPROVAL_REQUEST_INVALID")),
        PREFLIGHT(TaskRequest.Kind.MESSAGE_NOTICE_PREFLIGHT, APPROVAL_PATH + "preflight", MessageRecoveryV1.code("NOTICE_PREFLIGHT_REQUEST_INVALID")),
        DISPATCH(TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH, APPROVAL_PATH + "dispatch", MessageRecoveryV1.code("NOTICE_DISPATCH_REQUEST_INVALID")),
        RECEIPT(TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT, MessageRecoveryV1.name("RECEIPT_ROUTE"), MessageRecoveryV1.code("PHYSICAL_RECEIPT_REQUEST_INVALID"));

        final TaskRequest.Kind kind;
        final Pattern auditPath;
        final String invalid;

        Operation(TaskRequest.Kind kind, String path, String invalid) {
            this.kind = kind;
            this.auditPath = Pattern.compile(AUDIT_PATH + path);
            this.invalid = invalid;
        }

        Map<String, Object> invoke(Host host, String[] path, JsonNode input, Supplier<String> requestId) throws Exception {
            var request = TaskRequest.of(kind, path[3]);
            request.revision = required(input, "expectedRevision");
            if (this == PREFLIGHT || this == DISPATCH) {
                if (input.size() != 2) throw new IllegalArgumentException(invalid);
                request.reference = path[5];
                request.identityHash = required(input, "approvalScopeSha256");
            } else {
                boolean skip = this != RECEIPT && input.has("skipReason");
                if (input.size() != (this == APPROVE ? 3 : 2) + (skip ? 1 : 0))
                    throw new IllegalArgumentException(invalid);
                request.reference = required(input, "predecessorRequestId");
                if (this == APPROVE) request.identityHash = required(input, "approvalScopeSha256");
                if (skip) request.messageSkipReason = required(input, "skipReason");
            }
            if (this == APPROVE || this == DISPATCH) request.requestId = requestId.get();

            if (this == PLAN || this == RECEIPT) return host.query(request);
            try {
                var routed = switch (this) {
                    case APPROVE -> routeNoticeApproval(host.nodes(), request, host.actor());
                    case PREFLIGHT -> routeNoticePreflight(host.nodes(), request, host.actor());
                    case DISPATCH -> routeNoticeDispatch(host.nodes(), request, host.actor());
                    default -> throw new IllegalStateException();
                };
                return host.localIfUnrouted(request, routed);
            } catch (IOException unavailable) {
                if (host.nodes().messageCommands() == null) throw unavailable;
                throw new ControlStore.Unavailable(unavailable);
            }
        }

        private String required(JsonNode input, String name) {
            if (!input.path(name).isTextual()) throw new IllegalArgumentException(invalid);
            return input.path(name).textValue();
        }
    }

    @Override public Route match(String method, String[] path) {
        if (!"POST".equals(method) || path.length < 5 || !"api".equals(path[1]) || !"tasks".equals(path[2])) return null;
        Operation operation = null;
        if (path.length == 5) {
            if (MessageRecoveryV1.name("PLAN_ROUTE").equals(path[4])) operation = Operation.PLAN;
            else if (MessageRecoveryV1.name("APPROVAL_ROUTE").equals(path[4])) operation = Operation.APPROVE;
            else if (MessageRecoveryV1.name("RECEIPT_ROUTE").equals(path[4])) operation = Operation.RECEIPT;
        }
        if (path.length == 7 && MessageRecoveryV1.name("APPROVAL_ROUTE").equals(path[4])) operation = switch (path[6]) {
            case "preflight" -> Operation.PREFLIGHT;
            case "dispatch" -> Operation.DISPATCH;
            default -> null;
        };
        if (operation == null) return null;
        var matched = operation;
        return (host, input, requestId) -> matched.invoke(host, path, input, requestId);
    }

    @Override public String auditAction(String method, String path) {
        if ("POST".equals(method)) {
            for (var operation : Operation.values())
                if (operation.auditPath.matcher(path).matches()) return "POST_" + operation.kind.wireName();
        }
        return null;
    }

    @Override public boolean publicCode(String code) {
        return code != null && PUBLIC_CODE.matcher(code).matches();
    }

    @Override public void validateAction(String action, JsonNode input) {
        if (TaskRequest.MESSAGE_RECEIPT_REVIEW_ACTION.equals(action) && (!input.path("subscriptionId").isTextual()
                || !input.path("errorCount").isIntegralNumber() || !input.path("errorCount").canConvertToLong()))
            throw new IllegalArgumentException(MessageRecoveryV1.code("RECOVERY_REQUEST_INVALID"));
    }

    @Override public void sessionCapabilities(NodeDirectory nodes, Map<String, Object> identity) {
        if (nodes.messageCommands() != null) identity.put(MessageRecoveryV1.name("NOTICE_SESSION_CAPABILITY"), true);
    }
    private static Map<String, Object> routeNoticeApproval(NodeDirectory nodes, TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        var commands = nodes.messageCommands();
        if (commands == null) return null;
        var request = supplied.snapshot();
        var previous = commands.messageRecovery().replayNoticeApproval(request, actor);
        if (previous != null) return previous;

        var review = TaskRequest.of(TaskRequest.Kind.MESSAGE_NOTICE_PLAN, request.taskId);
        review.reference = request.reference;
        review.revision = request.revision;
        review.messageSkipReason = request.messageSkipReason;
        var preview = nodes.routeOwnerQuery(review, actor);
        return commands.messageRecovery().recordNoticeApproval(request, actor, noticeScope(preview));
    }

    private static Map<String, Object> routeNoticePreflight(NodeDirectory nodes, TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        var commands = nodes.messageCommands();
        if (commands == null) return null;
        var request = supplied.snapshot();
        var retained = commands.messageRecovery().noticeApproval(request, actor);
        var approval = retained.approval();
        var plan = approval.plan();
        var check = TaskRequest.of(TaskRequest.Kind.MESSAGE_NOTICE_PLAN, request.taskId);
        check.reference = plan.predecessorRequestId();
        check.revision = request.revision;
        check.messageSkipReason = plan.skipReason();
        if (!approval.equals(noticeScope(nodes.routeOwnerQuery(check, actor)))) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        }
        check.kind = TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT;
        check.messageSkipReason = null;
        Map<String, Object> physical;
        try {
            physical = nodes.routeOwnerQuery(check, actor);
        } catch (TaskService.Conflict unavailable) {
            String code = unavailable.getMessage();
            if (!Set.of("OWNER_QUERY_UNAVAILABLE", "OWNER_QUERY_TIMEOUT", "OWNER_QUERY_EXPIRED", "OWNER_QUERY_FAILED")
                    .contains(code)) throw unavailable;
            physical = Map.of("status", "UNREACHABLE", "code", code);
        }
        if (physical == null) throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREFLIGHT_RECEIPT_CHANGED"));
        return MessageNoticeApproval.senderPreflight(request.reference, approval, physical);
    }

    private static Map<String, Object> routeNoticeDispatch(NodeDirectory nodes, TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        var commands = nodes.messageCommands();
        if (commands == null) return null;
        var request = supplied.snapshot();
        try {
            var previous = commands.messageRecovery().replayNoticeDispatch(request, actor);
            if (previous != null) return previous;
            var verify = TaskRequest.of(TaskRequest.Kind.MESSAGE_NOTICE_PREFLIGHT, request.taskId);
            verify.reference = request.reference;
            verify.revision = request.revision;
            verify.identityHash = request.identityHash;
            if (!"SENDER_READY".equals(routeNoticePreflight(nodes, verify, actor).get("status"))) {
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_SENDER_BLOCKED"));
            }
            return commands.route(request, actor);
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    private static MessageNoticeApproval.Scope noticeScope(Map<String, Object> preview) {
        if (preview == null || !(preview.get("catalogCoverage") instanceof Map<?, ?> catalog)) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CATALOG_UNVERIFIED"));
        }
        var plan = Model.JSON.convertValue(preview.get("plan"), MessageNoticePlanning.Prepared.class);
        var coverage = Model.JSON.convertValue(catalog, new TypeReference<Map<String, Object>>() {});
        return MessageNoticeApproval.reviewed(plan, coverage, preview.get("writerEntitlement"));
    }

    static void validateCommand(TaskRequest request) {
        if(request.kind==TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL&&(request.revision==null||!request.revision.matches("[a-f0-9-]{36}")
                ||request.reference==null||!request.reference.matches("[A-Za-z0-9_-]{8,128}")||request.reference.equals(request.requestId)
                ||request.identityHash==null||!request.identityHash.matches("[a-f0-9]{64}")||request.yaml!=null||request.document!=null))
            throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_APPROVAL_REQUEST_INVALID"));
        if(request.messageSkipReason!=null&&(request.kind!=TaskRequest.Kind.MESSAGE_NOTICE_PLAN&&request.kind!=TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL
                ||!io.github.rivomesh.cdc.MessageNoticePlanning.validSkipReason(request.messageSkipReason)))
            throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_TERMINAL_APPROVAL_INVALID"));
        if((request.kind==TaskRequest.Kind.MESSAGE_NOTICE_PREFLIGHT||request.kind==TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH)&&(request.reference==null||!request.reference.matches("[A-Za-z0-9_-]{8,128}")
                ||request.revision==null||!request.revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                ||request.identityHash==null||!request.identityHash.matches("[a-f0-9]{64}")||request.kind==TaskRequest.Kind.MESSAGE_NOTICE_PREFLIGHT&&request.requestId!=null||request.yaml!=null||request.document!=null))
            throw new IllegalArgumentException(request.kind==TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH
                    ?MessageRecoveryV1.code("NOTICE_DISPATCH_REQUEST_INVALID"):MessageRecoveryV1.code("NOTICE_PREFLIGHT_REQUEST_INVALID"));
        if(request.kind==TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH&&request.requestId.equals(request.reference))
            throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_DISPATCH_REQUEST_INVALID"));
        if(request.kind==TaskRequest.Kind.MESSAGE_NOTICE_CATALOG_PROBE&&(request.revision==null||!request.revision.matches("[a-f0-9-]{36}")
                ||request.identityHash==null||!request.identityHash.matches("[a-f0-9]{64}")||request.yaml!=null||request.document!=null))
            throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_CATALOG_PROBE_INVALID"));
        if(request.kind==TaskRequest.Kind.MESSAGE_NOTICE_PLAN||request.kind==TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT){
            String invalid=request.kind==TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT?MessageRecoveryV1.code("PHYSICAL_RECEIPT_REQUEST_INVALID"):MessageRecoveryV1.code("NOTICE_REQUEST_INVALID");
            if(request.kind==TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT&&(request.yaml!=null||request.document!=null)||request.reference==null||!request.reference.matches("[A-Za-z0-9_-]{8,128}")
                    ||request.revision==null||!request.revision.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
                throw new IllegalArgumentException(invalid);
            if(request.noticePredecessor!=null&&(request.noticePredecessor.task()==null||request.noticePredecessor.administrator()==null
                    ||request.noticePredecessor.receipt()==null||!request.taskId.equals(request.noticePredecessor.task().taskId())
                    ||!request.revision.equals(request.noticePredecessor.task().revision())
                    ||!request.reference.equals(request.noticePredecessor.receipt().requestId())))
                throw new IllegalArgumentException(invalid);
        }else if(request.noticePredecessor!=null)throw new IllegalArgumentException(MessageRecoveryV1.code("NOTICE_REQUEST_INVALID"));
    }
    static void validateNoticeWriters(List<PlatformConfig.MessageNoticeWriter> messageNoticeWriters){
        if(messageNoticeWriters==null||messageNoticeWriters.size()>200)
            throw new IllegalArgumentException(MessageRecoveryV1.NOTICE_WRITER_CONFIG_INVALID);
        Set<String> scopes=new HashSet<>();
        for(PlatformConfig.MessageNoticeWriter writer:messageNoticeWriters){
            if(writer==null||!validNoticeId(writer.taskId)||!validNoticeId(writer.targetId)
                    ||!scopes.add(writer.taskId+"/"+writer.targetId)
                    ||!io.github.rivomesh.cdc.PublicationReceiptProtocol.require().notices().validWriter(writer.clusterSha256,writer.topicId,
                            writer.bootstrapServers,writer.username,writer.password))
                throw new IllegalArgumentException(MessageRecoveryV1.NOTICE_WRITER_CONFIG_INVALID);
        }
    }
    private static boolean validNoticeId(String value){return value!=null&&value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");}

}

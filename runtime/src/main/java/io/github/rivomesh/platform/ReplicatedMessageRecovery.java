package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import io.github.rivomesh.cdc.MessageNoticeRecovery;
import io.github.rivomesh.cdc.PublicationOwnership;
import io.github.rivomesh.cdc.MessageReceiptReview;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Value;
import static io.github.rivomesh.platform.RatisTaskCommands.*;

final class ReplicatedMessageRecovery {
    private static final int MAX_RETRIES = 8;

    private record ApprovalRecord(String signature, String sealed) {}
    private record NoticeResult(MessageNoticePlanning.DispatchReceipt receipt) {}

    private final RatisTaskCommands host;
    private final TaskService tasks;
    private final LocalTaskPlane local;
    private final RatisNodeDirectory nodes;
    private final RatisControlStore store;
    private final Supplier<ControlStore.Lease> lease;
    private final ControlCipher cipher;
    private final String directory;
    private final boolean fixedMessageRoutes;
    private final RatisPublicationHistory publicationHistory;
    private final Map<String, Long> noticeRetryAt = new HashMap<>();

    ReplicatedMessageRecovery(RatisTaskCommands host, TaskService tasks, LocalTaskPlane local, RatisNodeDirectory nodes,
                       RatisControlStore store, Supplier<ControlStore.Lease> lease, ControlCipher cipher,
                       String directory, boolean fixedMessageRoutes) {
        this.host = host;
        this.tasks = tasks;
        this.local = local;
        this.nodes = nodes;
        this.store = store;
        this.lease = lease;
        this.cipher = cipher;
        this.directory = directory;
        this.fixedMessageRoutes = fixedMessageRoutes;
        this.publicationHistory = new RatisPublicationHistory(nodes, cipher);
    }

    DurableMessageRecovery.MessageNoticePredecessor noticePredecessor(TaskRequest request, RatisNodeDirectory.TaskOwner owner,
                                                                  AccessControl.Principal principal) throws Exception {
        String key = commandKey(request.reference);
        var command = decode(store.value(key), Command.class);
        if (command == null || !request.taskId.equals(command.taskId()) || !principal.node(command.node())
                || !host.verifiedPayload(key, command).request().messageReceiptReview()) {
            throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        }
        if (!owner.nodeId().equals(command.node()) || !owner.directoryId().equals(command.directory())) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_SCOPE_CHANGED"));
        }
        if (!"SUCCEEDED".equals(command.phase()) || !MessageReceiptReview.VERIFIED.equals(command.code())
                || !"ADMIN".equals(command.actorRole()) || command.messageReceiptReview() == null) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_NOT_VERIFIED"));
        }
        if (command.messageConfigurationVersion() == null || command.messageReceiptReview().originalFailure() == null) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_PREDECESSOR_REFRESH_REQUIRED"));
        }
        var scope = new MessageNoticePlanning.TaskScope(request.taskId, command.node(), command.directory(),
                command.messageConfigurationVersion(), request.revision);
        var administrator = new MessageNoticePlanning.Administrator(principal.id, principal.authorizationRevision);
        var receipt = new MessageNoticePlanning.Predecessor(command.requestId(), command.taskId(), command.node(),
                command.directory(), command.messageConfigurationVersion(), command.actorId(), command.messageReceiptReview());
        return new DurableMessageRecovery.MessageNoticePredecessor(scope, administrator, receipt);
    }

    PublicationOwnership.Grant publicationGrant(String task, String projection, ControlStore.Lease current) throws Exception {
        host.confirmPolicy();
        var input = tasks.publicationGrantInput(task, projection);
        var scope = new PublicationOwnership.Scope(nodes.authorityId(), task, directory, input.version(),
                Codec.sha256(projection.getBytes(StandardCharsets.UTF_8)));
        if (!input.pipeline().publicationHistoryFromFirstSend) return publicationHistory.grant(scope, current, null);
        return publicationHistory.prepare(scope, input.pipeline(), current, () -> {
            var initial = tasks.publicationHistoryInitial(task);
            String key = commandKey(initial.requestId());
            var creation = decode(store.value(key), Command.class);
            if (creation == null || !task.equals(creation.taskId()) || !current.nodeId.equals(creation.node())
                    || !directory.equals(creation.directory()) || !"CREATE".equals(creation.action())
                    || !"SUCCEEDED".equals(creation.phase())) {
                throw new TaskService.Conflict(MessageRecoveryV1.code("HISTORY_ORIGIN_CREATE_REQUIRED"));
            }
            var request = host.verifiedPayload(key, creation).request();
            if (!PublicationHistoryEnrollments.requested(request.yaml)
                    || !initial.routes().equals(PublicationHistoryEnrollments.fixedRoutes(request.yaml))) {
                throw new TaskService.Conflict(MessageRecoveryV1.code("HISTORY_ORIGIN_AUTHORITY_CHANGED"));
            }
            return initial.version();
        });
    }

    Map<String, Object> publicationReceipt(TaskRequest request, AccessControl.Principal actor) throws Exception {
        return local.ownerPublicationReceipt(request, actor, nodes.authorityId(), cipher);
    }

    Map<String, Object> qualifyMessageNotice(TaskRequest request, AccessControl.Principal actor, Map<String, Object> preview)
            throws Exception {
        if (!fixedMessageRoutes) return preview;
        var current = lease.get();
        var definition = tasks.noticeConfiguration(request, actor);
        var plan = Model.JSON.convertValue(preview.get("plan"), MessageNoticePlanning.Prepared.class);
        var authority = plan.task();
        var selected = definition.pipeline.targets.stream().filter(target -> target.id.equals(plan.controlTopic().targetId()))
                .findFirst().orElseThrow(() -> new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_TARGET_UNSUPPORTED")));
        var nativeTopic = selected.messaging.physicalTopic;
        var predecessor = request.noticePredecessor.receipt().observation();
        var scope = new PublicationOwnership.Scope(nodes.authorityId(), authority.taskId(), authority.ownerDirectoryId(),
                authority.configurationVersion(), Codec.sha256(definition.workerYaml.getBytes(StandardCharsets.UTF_8)));
        nodes.publicationMember(scope, current);
        if (nativeTopic == null || plan.catalogIdentity() == null
                || !nativeTopic.clusterSha256().equals(predecessor.originalFailure().brokerClusterSha256())
                || !predecessor.observedTopicIdentitySha256().equals(plan.catalogIdentity().businessTopicSha256())
                || plan.catalogIdentity().businessTopicSha256().equals(plan.catalogIdentity().controlTopicSha256())) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_CATALOG_IDENTITY_CHANGED"));
        }
        var resources = host.resources(definition);
        String digest = AuditStore.hash(encode(resources.claims()));
        if (!digest.equals(store.value("resources/task-plans/" + resources.taskHash()).value())) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_CATALOG_CHANGED"));
        }
        String historyProof = publicationHistory.fixedProof(scope, plan);
        String cut = Codec.sha256(Codec.encode(List.of(authority, digest, historyProof)));
        String routes = Codec.sha256(Codec.encode(List.of(cut, plan.catalogIdentity())));
        var coverage = Map.<String, Object>of("status", "VERIFIED_AT_REVIEW", "code", MessageRecoveryV1.code("NOTICE_CATALOG_FIXED_ROUTES_VERIFIED"),
                "configurationCutSha256", cut, "physicalRoutesSha256", routes, "fixedHistorySha256", historyProof);
        var approved = MessageNoticeApproval.reviewed(plan, coverage, preview.get("writerEntitlement"));
        var response = new LinkedHashMap<String, Object>(preview);
        response.put("catalogCoverage", coverage);
        response.put("approvalScopeSha256", approved.digest());
        response.put("approvalBlockers", approved.blockers());
        response.put("publicationBlockCode", MessageNoticeApproval.READY.equals(MessageNoticeApproval.recordedCode(approved))
                ? MessageRecoveryV1.code("NOTICE_APPROVAL_REQUIRED") : MessageRecoveryV1.code("NOTICE_WRITER_UNVERIFIED"));
        return response;
    }

    Map<String, Object> replayNoticeApproval(TaskRequest request, AccessControl.Principal actor) throws Exception {
        var principal = noticeAdministrator(request.taskId, actor);
        host.confirmPolicy();
        String content = encode(new Payload(request, Principal.from(principal),null));
        return replayNoticeApproval(request, principal, content, store.value(commandKey(request.requestId)));
    }

    private Map<String, Object> replayNoticeApproval(TaskRequest request, AccessControl.Principal principal,
                                                          String content, Value previous) throws Exception {
        if (previous.revision() == 0) return null;
        var command = decode(previous, Command.class);
        if (!TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL.wireName().equals(command.action()) || !principal.node(command.node())
                || !cipher.matches(content, command.signature())) {
            throw new TaskService.Conflict("REQUEST_ID_REUSED");
        }
        var approved = readNoticeApproval(command);
        var owner = nodes.ownership(request.taskId, lease.get()).owner();
        noticePredecessor(request, owner, principal);
        var configuration = store.value(configurationKey(request.taskId));
        requireApprovalRevision(approved, configuration);
        return noticeApprovalView(command, approved);
    }

    Map<String, Object> recordNoticeApproval(TaskRequest request, AccessControl.Principal actor,
                                                   MessageNoticeApproval.Scope approval) throws Exception {
        var principal = noticeAdministrator(request.taskId, actor);
        host.confirmPolicy();
        if (approval == null || !request.identityHash.equals(approval.digest())) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        }
        var plan = approval.plan();
        String key = commandKey(request.requestId);
        String content = encode(new Payload(request, Principal.from(principal),null));
        String signature = cipher.signature(content);
        String approvalKey = noticeApprovalKey(request.requestId);
        String approved = encode(approval);
        String proof = cipher.signature(approved);
        var retained = new ApprovalRecord(proof, host.stagePayload(approvalKey, proof, approved));
        String sealed = host.stagePayload(key, signature, content);
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            var existing = store.value(key);
            var earlier = replayNoticeApproval(request, principal, content, existing);
            if (earlier != null) return earlier;
            var ownership = nodes.ownership(request.taskId, lease.get());
            var owner = ownership.owner();
            var predecessor = noticePredecessor(request, owner, principal);
            if (!predecessor.task().equals(plan.task()) || !predecessor.administrator().equals(plan.administrator())
                    || !Codec.sha256(Codec.encode(predecessor.receipt())).equals(plan.predecessorReceiptSha256())
                    || !java.util.Objects.equals(request.messageSkipReason, plan.skipReason())
                    || owner.transfer() != null && !owner.transfer().complete()) {
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
            }
            String configurationKey = configurationKey(request.taskId);
            var configuration = store.value(configurationKey);
            requireApprovalRevision(approval, configuration);
            String activeKey = activeKey(request.taskId);
            var active = store.value(activeKey);
            if (active.value() != null && !active.value().isEmpty()) throw new TaskService.Conflict("OPERATION_PENDING");
            tasks.currentPrincipal(principal);
            var command = new Command(request.requestId, request.taskId, owner.nodeId(), owner.directoryId(),
                    request.kind.wireName(), signature, sealed, "SUCCEEDED", MessageNoticeApproval.recordedCode(approval),
                    principal.id, principal.role.name(), Instant.now().toString(), null, null, null);
            if (host.commitAudited(List.of(new Change(key, 0, encode(command)),
                    new Change(approvalKey, 0, encode(retained)), nodes.ownershipGuard(ownership),
                    new Change(configurationKey, configuration.revision(), configuration.value()),
                    new Change(activeKey, active.revision(), "")), command)) {
                return noticeApprovalView(command, approval);
            }
        }
        throw new ControlStore.Unavailable();
    }

    DurableMessageRecovery.MessageNoticePreflight noticeApproval(TaskRequest request, AccessControl.Principal actor) throws Exception {
        var principal = noticeAdministrator(request.taskId, actor);
        host.confirmPolicy();
        String key = commandKey(request.reference);
        var entry = decode(store.value(key), Command.class);
        if (entry == null || !request.taskId.equals(entry.taskId()) || !principal.node(entry.node())
                || !TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL.wireName().equals(entry.action())) {
            throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        }
        var saved = readNoticeApproval(entry);
        var original = host.verifiedPayload(key, entry);
        if (!request.revision.equals(saved.plan().task().revision()) || !request.identityHash.equals(saved.digest())) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        }
        if (!Principal.from(principal).equals(original.actor())) throw new SecurityException("FORBIDDEN");
        var owner = nodes.ownership(request.taskId, lease.get()).owner();
        var predecessor = noticePredecessor(original.request(), owner, principal);
        if (!predecessor.task().equals(saved.plan().task())
                || !Codec.sha256(Codec.encode(predecessor.receipt())).equals(saved.plan().predecessorReceiptSha256())) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_CHANGED"));
        }
        requireApprovalRevision(saved, store.value(configurationKey(request.taskId)));
        return new DurableMessageRecovery.MessageNoticePreflight(saved, predecessor);
    }

    private AccessControl.Principal noticeAdministrator(String task, AccessControl.Principal actor) {
        var principal = tasks.currentPrincipal(actor);
        if (!principal.administers()) throw new SecurityException("FORBIDDEN");
        if (!principal.task(task)) throw new NoSuchElementException("TASK_NOT_FOUND");
        return principal;
    }

    private void requireApprovalRevision(MessageNoticeApproval.Scope approval, Value stored) throws IOException {
        var scope = approval.plan().task();
        var configuration = decode(stored, ConfigurationView.class);
        if (configuration == null || !scope.revision().equals(configuration.revision())
                || !scope.ownerNodeId().equals(configuration.node()) || !scope.ownerDirectoryId().equals(configuration.directory())) {
            throw new TaskService.Conflict("REVISION_CHANGED");
        }
    }

    MessageNoticeApproval.Scope readNoticeApproval(Command command) throws IOException {
        String key = noticeApprovalKey(command.requestId());
        var saved = decode(store.value(key), ApprovalRecord.class);
        if (saved == null) throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_RECORD_REQUIRED"));
        var approval = Model.JSON.readValue(host.readVerifiedPayload(key, saved.signature(), saved.sealed()), MessageNoticeApproval.Scope.class);
        if (!command.code().equals(MessageNoticeApproval.recordedCode(approval))) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_APPROVAL_EVIDENCE_INVALID"));
        }
        return approval;
    }

    Map<String, Object> replayNoticeDispatch(TaskRequest request, AccessControl.Principal actor) throws Exception {
        var principal = noticeAdministrator(request.taskId, actor);
        host.confirmPolicy();
        var command = decode(store.value(commandKey(request.requestId)), Command.class);
        if (command == null) return null;
        if (!TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH.wireName().equals(command.action()) || !principal.node(command.node())
                || !cipher.matches(encode(new Payload(request, Principal.from(principal),
                        nodes.execution(request.taskId,command.node(),request.revision,null))), command.signature())) {
            throw new TaskService.Conflict("REQUEST_ID_REUSED");
        }
        return noticeDispatchView(command);
    }

    Map<String, Object> noticeDispatchView(Command command) throws Exception {
        var result = new LinkedHashMap<String, Object>(command.view());
        result.put("id", command.requestId());
        result.put("kind", MessageRecoveryV1.code("NOTICE_DISPATCH"));
        result.put("status", command.phase());
        var request = host.verifiedPayload(commandKey(command.requestId()), command).request();
        result.put("approvalRequestId", request.reference);
        result.put("approvalScopeSha256", request.identityHash);
        var receipt = decode(store.value(noticeDispatchKey(command.requestId())), NoticeResult.class);
        if (receipt != null) result.put("nativeReceipt", receipt.receipt());
        return result;
    }

    private static String noticeDispatchKey(String id) {
        return MessageRecoveryV1.name("DISPATCH_STORAGE_NAMESPACE") + AuditStore.hash(id);
    }

    private static String noticeApprovalKey(String id) {
        return MessageRecoveryV1.name("APPROVAL_STORAGE_NAMESPACE") + AuditStore.hash(id);
    }

    static Map<String, Object> noticeApprovalView(Command command, MessageNoticeApproval.Scope approval) {
        var response = new LinkedHashMap<String, Object>(command.view());
        response.put("id", command.requestId());
        response.put("kind", MessageRecoveryV1.code("NOTICE_APPROVAL"));
        response.put("status", MessageNoticeApproval.READY.equals(command.code()) ? "RECORDED" : "RECORDED_BLOCKED");
        response.put("executionAuthorized", false);
        response.put("approvalScopeSha256", approval.digest());
        response.put("plan", approval.plan());
        response.put("configurationCutSha256", approval.configurationCutSha256());
        response.put("physicalRoutesSha256", approval.physicalRoutesSha256());
        response.put("writerEntitlement", approval.writer());
        response.put("blockers", approval.blockers());
        return response;
    }

    void dispatchMessageNotice(Value entry, Command command, Payload payload, ControlStore.Lease current)
            throws Exception {
        if ("QUEUED".equals(command.phase())) {
            host.finish(entry, command, command.completed("ACCEPTED", "RATIS_COMMAND_ACCEPTED"));
            return;
        }
        var request = payload.request();
        var retryAt = noticeRetryAt.get(request.requestId);
        if (retryAt != null && System.nanoTime() - retryAt < 0) return;
        noticeRetryAt.remove(request.requestId);
        var fence = new MessageNoticePlanning.DispatchFence() {
            @Override public void verify() throws Exception {
                host.checkExecution(payload,current.nodeId);
                verifyNoticeDispatch(entry, request, payload.actor(), current, false);
            }

            @Override public void commit(MessageNoticeRecovery.CommitAction commit) throws Exception {
                host.checkExecution(payload,current.nodeId);
                verifyNoticeDispatch(entry, request, payload.actor(), current, true);
                commit.run();
                verify();
            }
        };

        MessageNoticePlanning.DispatchReceipt receipt;
        try {
            var principal = payload.actor().resolve(tasks);
            host.checkExecution(payload,current.nodeId);
            var approved = verifyNoticeDispatch(entry, request, payload.actor(), current, false);
            receipt = tasks.dispatchMessageNotice(approved, principal, fence);
            if (receipt != null && (!approved.approval().plan().noticeId().equals(receipt.noticeId())
                    || !approved.approval().plan().payloadSha256().equals(receipt.payloadSha256())
                    || !approved.approval().plan().failure().targetId().equals(receipt.targetId())
                    || !approved.approval().plan().controlTopic().topicId().equals(receipt.topicId())
                    || !java.util.Objects.equals(receipt.skippedSequence(), approved.approval().plan().terminal() == null
                            ? null : approved.approval().plan().failure().failedSequence()))) {
                throw new TaskService.Conflict(MessageRecoveryV1.code("NOTICE_RECEIPT_INVALID"));
            }
        } catch (IOException | ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired unavailable) {
            throw unavailable;
        } catch (Exception unconfirmed) {
            String reason = unconfirmed.getMessage();
            String code = reason != null && reason.matches(MessageRecoveryV1.name("REPLICATED_NOTICE_ERROR_PATTERN"))
                    ? reason : MessageRecoveryV1.code("NOTICE_NATIVE_DELIVERY_UNCONFIRMED");
            if (unconfirmed instanceof java.sql.SQLException) {
                retryNoticeDispatch(entry, command, current, code);
            } else {
                var owner = nodes.ownership(request.taskId, current);
                host.finish(entry, command, command.completed("UNKNOWN", code), nodes.ownershipGuard(owner));
            }
            return;
        }
        if (receipt == null) {
            retryNoticeDispatch(entry, command, current, MessageRecoveryV1.code("NOTICE_NATIVE_RECEIPT_PENDING"));
        } else {
            var owner = nodes.ownership(request.taskId, current);
            var result = command.completed("SUCCEEDED", MessageNoticeApproval.dispatchCode(receipt));
            var saved = new Change(noticeDispatchKey(command.requestId()), 0, encode(new NoticeResult(receipt)));
            host.finish(entry, command, result, nodes.ownershipGuard(owner), saved);
        }
    }

    private void retryNoticeDispatch(Value entry, Command command, ControlStore.Lease current, String code)
            throws IOException {
        var unknown = command.completed("UNKNOWN", code);
        if (!unknown.equals(command)) {
            var owner = nodes.ownership(command.taskId(), current);
            if (!host.commitAudited(List.of(new Change(commandKey(command.requestId()), entry.revision(), encode(unknown)),
                    nodes.ownershipGuard(owner)), unknown)) return;
        }
        // Keep the same durable command and active pointer. The native layer reads its journal and broker ledger on retry.
        noticeRetryAt.put(command.requestId(), System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
    }

    private DurableMessageRecovery.MessageNoticePreflight verifyNoticeDispatch(Value entry, TaskRequest request, Principal actor,
                                                                      ControlStore.Lease current, boolean commit)
            throws Exception {
        var live = lease.get();
        if (!current.nodeId.equals(live.nodeId) || !current.incarnation.equals(live.incarnation)
                || current.epoch != live.epoch
                || store.value(commandKey(request.requestId)).revision() != entry.revision()
                || !commandKey(request.requestId).equals(store.value(activeKey(request.taskId)).value())) {
            throw new ControlStore.Fenced();
        }
        var approved = noticeApproval(request, actor.resolve(tasks));
        var task = approved.approval().plan().task();
        if (!task.ownerNodeId().equals(live.nodeId) || !task.ownerDirectoryId().equals(directory)) {
            throw new ControlStore.Fenced();
        }
        if (commit) {
            nodes.requirePublicationCommitWindow(live);
        }
        return approved;
    }

}

package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.KafkaNoticePlanning;
import io.github.rivomesh.cdc.KafkaPhysicalReceipt;
import io.github.rivomesh.cdc.KafkaRecoveryReview;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Majority-committed task commands. Worker execution still uses the owner's existing durable local receipts. */
final class RatisTaskCommands implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(RatisTaskCommands.class.getName());
    private static final String BINDING = "commands/policy";
    private static final Set<String> TASK_ACTIONS = Set.of("CHECK", "START", "STOP", "PAUSE", "RESUME", "RESUME_TARGET");
    private static final int PART_BYTES = 64 * 1024;
    private static final int MAX_PARTS = 32;
    private static final int MAX_RETRIES = 8;
    private static final int PAGE = 32;

    record Principal(String id, PlatformConfig.Role role, String revision) {
        static Principal from(AccessControl.Principal principal) {
            return new Principal(principal.id, principal.role, principal.authorizationRevision);
        }

        AccessControl.Principal resolve(TaskService tasks) {
            var resolved = tasks.currentPrincipal(new AccessControl.Principal(id, role, null, revision));
            if (role != resolved.role) throw new SecurityException("FORBIDDEN");
            return resolved;
        }
    }

    record Payload(TaskRequest request, Principal actor) {}
    record Inbox(List<String> keys) {}
    record Binding(String keyProof, int limit,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   String bootstrapCodeSha256,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   String recoveryCodeSha256,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   Boolean fixedKafkaRoutes) {}
    record ConfigurationView(String node, String directory, String revision,
                             String signature, String sealed, String observedAt) {}
    record EvidenceSummary(String node, String signature, String sealed) {}
    record ApprovalRecord(String signature, String sealed) {}
    record NoticeResult(KafkaNoticePlanning.DispatchReceipt receipt) {}

    record Command(String requestId, String taskId, String node, String directory, String action, String signature,
                   String sealed, String phase, String code, String actorId, String actorRole,
                   String createdAt, String failureEvidenceId, KafkaRecoveryReview.Observation kafkaReview,
                   String kafkaConfigurationVersion) {
        Command completed(String state, String reason) {
            return new Command(requestId, taskId, node, directory, action, signature, sealed, state, reason,
                    actorId, actorRole, createdAt, failureEvidenceId, kafkaReview, kafkaConfigurationVersion);
        }

        Command withEvidence(String evidence) {
            return new Command(requestId, taskId, node, directory, action, signature, sealed, phase, code,
                    actorId, actorRole, createdAt, evidence, kafkaReview, kafkaConfigurationVersion);
        }

        Command withKafkaReview(KafkaRecoveryReview.Observation proof, String configurationVersion) {
            return new Command(requestId, taskId, node, directory, action, signature, sealed, phase, code,
                    actorId, actorRole, createdAt, failureEvidenceId, proof, configurationVersion);
        }

        Map<String, Object> view() {
            return Map.of("requestId", requestId, "taskId", taskId, "ownerNodeId", node, "phase", phase, "code", code, "action", action);
        }
    }

    private final TaskService tasks;
    private final LocalTaskPlane local;
    private final RatisNodeDirectory nodes;
    private final RatisControlStore store;
    private final Supplier<ControlStore.Lease> lease;
    private final ControlCipher cipher;
    private final RatisCommandAudit audit;
    private final RatisKafkaHistory kafkaHistory;
    private final int limit;
    private final String bootstrapCodeSha256, recoveryCodeSha256;
    private final boolean fixedKafkaRoutes;
    private final String directory;
    private final ScheduledExecutorService executor;
    private volatile boolean policyConfirmed;
    private int cursor;
    private int configurationCursor;
    private final Map<String, String> configurationRevisions = new ConcurrentHashMap<>();
    private final Map<String, Long> kafkaRetryAt = new java.util.HashMap<>();

    RatisTaskCommands(TaskService tasks, RatisNodeDirectory nodes, Supplier<ControlStore.Lease> lease,
                      ClusterConfig cluster, String directory) {
        this.tasks = tasks;
        local = new LocalTaskPlane(tasks);
        this.nodes = nodes;
        store = nodes.controlStore();
        this.lease = lease;
        this.directory = directory;
        cipher = new ControlCipher(cluster.ratis.commandKey, cluster.id, "ratis-task-commands");
        audit = new RatisCommandAudit(store, cluster.id);
        kafkaHistory = new RatisKafkaHistory(nodes, cipher);
        limit = cluster.maximumCommands;
        bootstrapCodeSha256 = cluster.ratis.bootstrapCodeSha256;
        recoveryCodeSha256 = cluster.ratis.recoveryCodeSha256;
        fixedKafkaRoutes = cluster.ratis.fixedKafkaRoutes;
        executor = Executors.newSingleThreadScheduledExecutor(action -> {
            var thread = new Thread(action, "rivomesh-ratis-task-commands");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::poll, 0, 250, TimeUnit.MILLISECONDS);
    }

    private static String operation(TaskRequest request) {
        return switch (request.kind) {
            case ACTION -> request.action != null && (TASK_ACTIONS.contains(request.action) || TaskRequest.archivalAction(request.action)
                    || RecoveryReceipts.supports(request))
                    ? request.action : null;
            case CONFIG_UPDATE, RESTORE, KAFKA_NOTICE_APPROVAL, KAFKA_NOTICE_DISPATCH -> request.kind.name();
            case CREATE -> request.ownerNodeId == null ? null : request.kind.name();
            default -> null;
        };
    }

    Map<String, Object> route(TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        String operation = operation(supplied);
        if (supplied.kind == TaskRequest.Kind.KAFKA_NOTICE_APPROVAL) {
            throw new TaskService.Conflict("KAFKA_NOTICE_APPROVAL_RECORD_REQUIRED");
        }
        if (operation == null) {
            if (supplied.ownerNodeId != null) throw new TaskService.Conflict("RATIS_COMMAND_NOT_SUPPORTED");
            return null;
        }
        var request = supplied.snapshot();
        boolean creating = request.kind == TaskRequest.Kind.CREATE;
        if (creating) request.taskId = TaskDefinition.yamlTaskId(request.yaml);
        var principal = tasks.currentPrincipal(actor);
        if (!principal.operates() || request.admin() && !principal.administers()) {
            throw new SecurityException("FORBIDDEN");
        }
        if (!principal.task(request.taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        try {
            confirmPolicy();
            String key = commandKey(request.requestId);
            var payload = new Payload(request, Principal.from(principal));
            String content = Model.JSON.writeValueAsString(payload);
            String signature = cipher.signature(content);
            String envelope = null;
            for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
                var existing = store.value(key);
                if (existing.revision() != 0) {
                    var saved = decode(existing, Command.class);
                    if (!principal.node(saved.node()) || !cipher.matches(content, saved.signature())) {
                        throw new TaskService.Conflict("REQUEST_ID_REUSED");
                    }
                    return request.kind == TaskRequest.Kind.KAFKA_NOTICE_DISPATCH ? kafkaDispatchView(saved) : saved.view();
                }

                RatisNodeDirectory.TaskOwner owner;
                RatisNodeDirectory.Ownership ownership = null;
                List<Change> guards;
                if (creating) {
                    if (!principal.node(request.ownerNodeId)) throw new NoSuchElementException("TASK_NOT_FOUND");
                    var placement = nodes.planPlacement(request.taskId, request.ownerNodeId, request.requestId, lease.get());
                    owner = placement.owner();
                    guards = placement.changes();
                } else {
                    try {
                        ownership = nodes.ownership(request.taskId, lease.get());
                    } catch (TaskService.Conflict missing) {
                        if ("HANDOFF_TASK_OWNER_REQUIRED".equals(missing.getMessage()) && request.ownerNodeId == null) return null;
                        throw missing;
                    }
                    owner = ownership.owner();
                    if (request.ownerNodeId != null && !request.ownerNodeId.equals(owner.nodeId())) {
                        throw new TaskService.Conflict("RATIS_TASK_OWNER_MISMATCH");
                    }
                    if (!principal.node(owner.nodeId())) throw new NoSuchElementException("TASK_NOT_FOUND");
                    if (owner.placement() != null) throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
                    if (owner.transfer() != null && !owner.transfer().complete()) {
                        throw new TaskService.Conflict("HANDOFF_IN_PROGRESS");
                    }
                    guards = List.of(nodes.ownershipGuard(ownership));
                    if (request.kind == TaskRequest.Kind.KAFKA_NOTICE_DISPATCH) {
                        var approved = kafkaNoticeApproval(request, principal);
                        if (!KafkaNoticeApproval.READY.equals(KafkaNoticeApproval.recordedCode(approved.approval()))) {
                            throw new TaskService.Conflict("KAFKA_NOTICE_SENDER_BLOCKED");
                        }
                    }
                }
                String inboxKey = inboxKey(owner.nodeId());
                var current = store.value(inboxKey);
                var pending = new ArrayList<>(inbox(current).keys());
                if (pending.size() >= limit) throw new TaskService.Conflict("CONTROL_COMMANDS_CAPACITY");
                boolean cancelling = cancellation(operation);
                String active = cancelling ? cancellationKey(request.taskId) : activeKey(request.taskId);
                String other = cancelling ? activeKey(request.taskId) : cancellationKey(request.taskId);
                var concurrent = store.value(other);
                if (concurrent.revision() != 0 && !concurrent.value().isEmpty()) {
                    if (ownership != null && retireMovedCommand(ownership, concurrent)) continue;
                    var parent = decode(store.value(concurrent.value()), Command.class);
                    if (!cancelling || !canCancel(request, owner, parent)) {
                        throw new TaskService.Conflict("OPERATION_PENDING");
                    }
                }
                if (!creating) {
                    guards = new ArrayList<>(guards);
                    guards.add(new Change(other, concurrent.revision(), concurrent.revision() == 0 ? "" : concurrent.value()));
                }
                var prior = store.value(active);
                if (prior.revision() != 0 && !prior.value().isEmpty()) {
                    if (ownership != null && retireMovedCommand(ownership, prior)) continue;
                    throw new TaskService.Conflict("OPERATION_PENDING");
                }
                if (envelope == null) envelope = stagePayload(key, signature, content);
                var command = new Command(request.requestId, request.taskId, owner.nodeId(), owner.directoryId(),
                        operation, signature, envelope, "QUEUED", "RATIS_COMMAND_QUEUED", principal.id,
                        principal.role.name(), Instant.now().toString(), null, null, null);
                pending.add(key);
                String latest = latestKey(request.taskId);
                var previous = store.value(latest);
                // A refresh can find the latest receipt without remembering a request ID in the browser.
                var changes = new ArrayList<>(List.of(new Change(key, 0, encode(command)),
                        new Change(inboxKey, current.revision(), encode(new Inbox(pending))),
                        new Change(active, prior.revision(), key), new Change(latest, previous.revision(), key)));
                changes.addAll(guards);
                if (commitAudited(changes, command)) {
                    return request.kind == TaskRequest.Kind.KAFKA_NOTICE_DISPATCH ? kafkaDispatchView(command) : command.view();
                }
            }
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
        throw new ControlStore.Unavailable();
    }

    boolean permitsWorkerStart(String taskId) {
        try {
            confirmPolicy();
            var pointer = store.value(activeKey(taskId));
            if (pointer.revision() == 0 || pointer.value().isEmpty()) return true;
            var request = decode(store.value(pointer.value()), Command.class);
            if (request == null) return false;
            if (!directory.equals(request.directory())) {
                return retireMovedCommand(nodes.ownership(taskId, lease.get()), pointer);
            }
            return !"STOP".equals(request.action()) && !"PAUSE".equals(request.action());
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    private boolean retireMovedCommand(RatisNodeDirectory.Ownership ownership, Value pointer) throws IOException {
        var owner = ownership.owner();
        if (owner.transfer() == null || !owner.transfer().complete()) return false;
        var entry = store.value(pointer.value());
        var command = decode(entry, Command.class);
        if (command == null || !owner.taskId().equals(command.taskId())
                || owner.nodeId().equals(command.node()) && owner.directoryId().equals(command.directory())) {
            return false;
        }
        return finish(entry, command, command.completed("UNKNOWN", "RATIS_COMMAND_AUTHORITY_MOVED"),
                nodes.ownershipGuard(ownership));
    }

    Map<String, Object> receipt(String taskId, String requestId, AccessControl.Principal actor) {
        var principal = tasks.currentPrincipal(actor);
        if (!principal.task(taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        try {
            confirmPolicy();
            String key = "latest".equals(requestId) ? store.value(latestKey(taskId)).value() : commandKey(requestId);
            if (key == null || key.isEmpty()) throw new NoSuchElementException("RATIS_COMMAND_RECEIPT_NOT_FOUND");
            var command = decode(store.value(key), Command.class);
            if (command == null || !taskId.equals(command.taskId()) || !principal.node(command.node())) {
                throw new NoSuchElementException("TASK_NOT_FOUND");
            }
            return command.view();
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    Map<String, Object> recoveryReceipt(String task, String id, AccessControl.Principal actor) throws Exception {
        var principal = tasks.currentPrincipal(actor);
        if (!principal.administers()) throw new SecurityException("FORBIDDEN");
        if (!principal.task(task)) throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        if (id == null || !id.matches("[A-Za-z0-9_-]{8,128}")) {
            throw new IllegalArgumentException("RECOVERY_RECEIPT_ID_INVALID");
        }
        try {
            confirmPolicy();
            String key = commandKey(id);
            var command = decode(store.value(key), Command.class);
            if (command == null || !task.equals(command.taskId()) || !id.equals(command.requestId())
                    || !principal.node(command.node())) {
                throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
            }
            var payload = verifiedPayload(key, command);
            var request = payload.request();
            if (request.kind == TaskRequest.Kind.KAFKA_NOTICE_APPROVAL) {
                return kafkaApprovalView(command, readKafkaApproval(command));
            }
            if (request.kind == TaskRequest.Kind.KAFKA_NOTICE_DISPATCH) return kafkaDispatchView(command);
            if (!RecoveryReceipts.supports(request)) throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
            var references = RecoveryReceipts.references(request);
            if (command.failureEvidenceId() != null) references.put("failureEvidenceId", command.failureEvidenceId());
            var view = new LinkedHashMap<String, Object>();
            view.put("kind", "CONTROL_OPERATION");
            view.put("id", id);
            view.put("taskId", task);
            view.put("ownerNodeId", command.node());
            view.put("action", command.action());
            view.put("status", command.phase());
            view.put("code", command.code());
            view.put("actorId", payload.actor().id());
            view.put("actorRole", payload.actor().role().name());
            view.put("createdAt", command.createdAt());
            view.put("subscriptionId", request.subscriptionId);
            if (request.recoveryCancel()) view.put("parentRequestId", request.reference);
            view.put("references", references);
            if (command.kafkaReview() != null) view.put("kafkaReview", command.kafkaReview());
            return view;
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    DurableCommands.KafkaNoticePredecessor kafkaNoticePredecessor(TaskRequest request, RatisNodeDirectory.TaskOwner owner,
                                                                  AccessControl.Principal principal) throws Exception {
        String key = commandKey(request.reference);
        var command = decode(store.value(key), Command.class);
        if (command == null || !request.taskId.equals(command.taskId()) || !principal.node(command.node())
                || !verifiedPayload(key, command).request().kafkaReview()) {
            throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        }
        if (!owner.nodeId().equals(command.node()) || !owner.directoryId().equals(command.directory())) {
            throw new TaskService.Conflict("KAFKA_NOTICE_PREDECESSOR_SCOPE_CHANGED");
        }
        if (!"SUCCEEDED".equals(command.phase()) || !KafkaRecoveryReview.VERIFIED.equals(command.code())
                || !"ADMIN".equals(command.actorRole()) || command.kafkaReview() == null) {
            throw new TaskService.Conflict("KAFKA_NOTICE_PREDECESSOR_NOT_VERIFIED");
        }
        if (command.kafkaConfigurationVersion() == null || command.kafkaReview().originalFailure() == null) {
            throw new TaskService.Conflict("KAFKA_NOTICE_PREDECESSOR_REFRESH_REQUIRED");
        }
        var scope = new KafkaNoticePlanning.TaskScope(request.taskId, command.node(), command.directory(),
                command.kafkaConfigurationVersion(), request.revision);
        var administrator = new KafkaNoticePlanning.Administrator(principal.id, principal.authorizationRevision);
        var receipt = new KafkaNoticePlanning.Predecessor(command.requestId(), command.taskId(), command.node(),
                command.directory(), command.kafkaConfigurationVersion(), command.actorId(), command.kafkaReview());
        return new DurableCommands.KafkaNoticePredecessor(scope, administrator, receipt);
    }

    KafkaPhysicalReceipt.Grant kafkaGrant(String task, String projection, ControlStore.Lease current) throws Exception {
        confirmPolicy();
        var input = tasks.kafkaGrantInput(task, projection);
        var scope = new KafkaPhysicalReceipt.Scope(nodes.authorityId(), task, directory, input.version(),
                Codec.sha256(projection.getBytes(StandardCharsets.UTF_8)));
        if (!input.pipeline().kafkaHistoryFromFirstSend) return kafkaHistory.grant(scope, current, null);
        return kafkaHistory.prepare(scope, input.pipeline(), current, () -> {
            var initial = tasks.kafkaHistoryInitial(task);
            String key = commandKey(initial.requestId());
            var creation = decode(store.value(key), Command.class);
            if (creation == null || !task.equals(creation.taskId()) || !current.nodeId.equals(creation.node())
                    || !directory.equals(creation.directory()) || !"CREATE".equals(creation.action())
                    || !"SUCCEEDED".equals(creation.phase())) {
                throw new TaskService.Conflict("KAFKA_HISTORY_ORIGIN_CREATE_REQUIRED");
            }
            var request = verifiedPayload(key, creation).request();
            if (!KafkaHistoryEnrollments.requested(request.yaml)
                    || !initial.routes().equals(KafkaHistoryEnrollments.fixedRoutes(request.yaml))) {
                throw new TaskService.Conflict("KAFKA_HISTORY_ORIGIN_AUTHORITY_CHANGED");
            }
            return initial.version();
        });
    }

    Map<String, Object> kafkaPhysicalReceipt(TaskRequest request, AccessControl.Principal actor) throws Exception {
        return local.ownerKafkaPhysicalReceipt(request, actor, nodes.authorityId(), cipher);
    }

    Map<String, Object> qualifyKafkaNotice(TaskRequest request, AccessControl.Principal actor, Map<String, Object> preview)
            throws Exception {
        if (!fixedKafkaRoutes) return preview;
        var current = lease.get();
        var definition = tasks.kafkaNoticeConfiguration(request, actor);
        var plan = Model.JSON.convertValue(preview.get("plan"), KafkaNoticePlanning.Prepared.class);
        var authority = plan.task();
        var selected = definition.pipeline.targets.stream().filter(target -> target.id.equals(plan.controlTopic().targetId()))
                .findFirst().orElseThrow(() -> new TaskService.Conflict("KAFKA_NOTICE_TARGET_UNSUPPORTED"));
        var nativeTopic = selected.messaging.physicalTopic;
        var predecessor = request.kafkaNoticePredecessor.receipt().observation();
        var scope = new KafkaPhysicalReceipt.Scope(nodes.authorityId(), authority.taskId(), authority.ownerDirectoryId(),
                authority.configurationVersion(), Codec.sha256(definition.workerYaml.getBytes(StandardCharsets.UTF_8)));
        nodes.kafkaMember(scope, current);
        if (nativeTopic == null || plan.catalogIdentity() == null
                || !nativeTopic.clusterSha256().equals(predecessor.originalFailure().kafkaClusterSha256())
                || !predecessor.observedTopicIdentitySha256().equals(plan.catalogIdentity().businessTopicSha256())
                || plan.catalogIdentity().businessTopicSha256().equals(plan.catalogIdentity().controlTopicSha256())) {
            throw new TaskService.Conflict("KAFKA_NOTICE_CATALOG_IDENTITY_CHANGED");
        }
        var resources = resources(definition);
        String digest = AuditStore.hash(encode(resources.claims()));
        if (!digest.equals(store.value("resources/task-plans/" + resources.taskHash()).value())) {
            throw new TaskService.Conflict("KAFKA_NOTICE_CATALOG_CHANGED");
        }
        String historyProof = kafkaHistory.fixedProof(scope, plan);
        String cut = Codec.sha256(Codec.encode(List.of(authority, digest, historyProof)));
        String routes = Codec.sha256(Codec.encode(List.of(cut, plan.catalogIdentity())));
        var coverage = Map.<String, Object>of("status", "VERIFIED_AT_REVIEW", "code", "KAFKA_NOTICE_CATALOG_FIXED_ROUTES_VERIFIED",
                "configurationCutSha256", cut, "physicalRoutesSha256", routes, "fixedHistorySha256", historyProof);
        var approved = KafkaNoticeApproval.reviewed(plan, coverage, preview.get("writerEntitlement"));
        var response = new LinkedHashMap<String, Object>(preview);
        response.put("catalogCoverage", coverage);
        response.put("approvalScopeSha256", approved.digest());
        response.put("approvalBlockers", approved.blockers());
        response.put("publicationBlockCode", KafkaNoticeApproval.READY.equals(KafkaNoticeApproval.recordedCode(approved))
                ? "KAFKA_NOTICE_APPROVAL_REQUIRED" : "KAFKA_NOTICE_WRITER_UNVERIFIED");
        return response;
    }

    Map<String, Object> replayKafkaNoticeApproval(TaskRequest request, AccessControl.Principal actor) throws Exception {
        var principal = kafkaAdministrator(request.taskId, actor);
        confirmPolicy();
        String content = encode(new Payload(request, Principal.from(principal)));
        return replayKafkaNoticeApproval(request, principal, content, store.value(commandKey(request.requestId)));
    }

    private Map<String, Object> replayKafkaNoticeApproval(TaskRequest request, AccessControl.Principal principal,
                                                          String content, Value previous) throws Exception {
        if (previous.revision() == 0) return null;
        var command = decode(previous, Command.class);
        if (!TaskRequest.Kind.KAFKA_NOTICE_APPROVAL.name().equals(command.action()) || !principal.node(command.node())
                || !cipher.matches(content, command.signature())) {
            throw new TaskService.Conflict("REQUEST_ID_REUSED");
        }
        var approved = readKafkaApproval(command);
        var owner = nodes.ownership(request.taskId, lease.get()).owner();
        kafkaNoticePredecessor(request, owner, principal);
        var configuration = store.value(configurationKey(request.taskId));
        requireApprovalRevision(approved, configuration);
        return kafkaApprovalView(command, approved);
    }

    Map<String, Object> recordKafkaNoticeApproval(TaskRequest request, AccessControl.Principal actor,
                                                   KafkaNoticeApproval.Scope approval) throws Exception {
        var principal = kafkaAdministrator(request.taskId, actor);
        confirmPolicy();
        if (approval == null || !request.identityHash.equals(approval.digest())) {
            throw new TaskService.Conflict("KAFKA_NOTICE_APPROVAL_CHANGED");
        }
        var plan = approval.plan();
        String key = commandKey(request.requestId);
        String content = encode(new Payload(request, Principal.from(principal)));
        String signature = cipher.signature(content);
        String approvalKey = kafkaApprovalKey(request.requestId);
        String approved = encode(approval);
        String proof = cipher.signature(approved);
        var retained = new ApprovalRecord(proof, stagePayload(approvalKey, proof, approved));
        String sealed = stagePayload(key, signature, content);
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            var existing = store.value(key);
            var earlier = replayKafkaNoticeApproval(request, principal, content, existing);
            if (earlier != null) return earlier;
            var ownership = nodes.ownership(request.taskId, lease.get());
            var owner = ownership.owner();
            var predecessor = kafkaNoticePredecessor(request, owner, principal);
            if (!predecessor.task().equals(plan.task()) || !predecessor.administrator().equals(plan.administrator())
                    || !Codec.sha256(Codec.encode(predecessor.receipt())).equals(plan.predecessorReceiptSha256())
                    || !java.util.Objects.equals(request.kafkaSkipReason, plan.skipReason())
                    || owner.transfer() != null && !owner.transfer().complete()) {
                throw new TaskService.Conflict("KAFKA_NOTICE_APPROVAL_CHANGED");
            }
            String configurationKey = configurationKey(request.taskId);
            var configuration = store.value(configurationKey);
            requireApprovalRevision(approval, configuration);
            String activeKey = activeKey(request.taskId);
            var active = store.value(activeKey);
            if (active.value() != null && !active.value().isEmpty()) throw new TaskService.Conflict("OPERATION_PENDING");
            tasks.currentPrincipal(principal);
            var command = new Command(request.requestId, request.taskId, owner.nodeId(), owner.directoryId(),
                    request.kind.name(), signature, sealed, "SUCCEEDED", KafkaNoticeApproval.recordedCode(approval),
                    principal.id, principal.role.name(), Instant.now().toString(), null, null, null);
            if (commitAudited(List.of(new Change(key, 0, encode(command)),
                    new Change(approvalKey, 0, encode(retained)), nodes.ownershipGuard(ownership),
                    new Change(configurationKey, configuration.revision(), configuration.value()),
                    new Change(activeKey, active.revision(), "")), command)) {
                return kafkaApprovalView(command, approval);
            }
        }
        throw new ControlStore.Unavailable();
    }

    DurableCommands.KafkaNoticePreflight kafkaNoticeApproval(TaskRequest request, AccessControl.Principal actor) throws Exception {
        var principal = kafkaAdministrator(request.taskId, actor);
        confirmPolicy();
        String key = commandKey(request.reference);
        var entry = decode(store.value(key), Command.class);
        if (entry == null || !request.taskId.equals(entry.taskId()) || !principal.node(entry.node())
                || !TaskRequest.Kind.KAFKA_NOTICE_APPROVAL.name().equals(entry.action())) {
            throw new NoSuchElementException("RECOVERY_RECEIPT_NOT_FOUND");
        }
        var saved = readKafkaApproval(entry);
        var original = verifiedPayload(key, entry);
        if (!request.revision.equals(saved.plan().task().revision()) || !request.identityHash.equals(saved.digest())) {
            throw new TaskService.Conflict("KAFKA_NOTICE_APPROVAL_CHANGED");
        }
        if (!Principal.from(principal).equals(original.actor())) throw new SecurityException("FORBIDDEN");
        var owner = nodes.ownership(request.taskId, lease.get()).owner();
        var predecessor = kafkaNoticePredecessor(original.request(), owner, principal);
        if (!predecessor.task().equals(saved.plan().task())
                || !Codec.sha256(Codec.encode(predecessor.receipt())).equals(saved.plan().predecessorReceiptSha256())) {
            throw new TaskService.Conflict("KAFKA_NOTICE_APPROVAL_CHANGED");
        }
        requireApprovalRevision(saved, store.value(configurationKey(request.taskId)));
        return new DurableCommands.KafkaNoticePreflight(saved, predecessor);
    }

    private AccessControl.Principal kafkaAdministrator(String task, AccessControl.Principal actor) {
        var principal = tasks.currentPrincipal(actor);
        if (!principal.administers()) throw new SecurityException("FORBIDDEN");
        if (!principal.task(task)) throw new NoSuchElementException("TASK_NOT_FOUND");
        return principal;
    }

    private void requireApprovalRevision(KafkaNoticeApproval.Scope approval, Value stored) throws IOException {
        var scope = approval.plan().task();
        var configuration = decode(stored, ConfigurationView.class);
        if (configuration == null || !scope.revision().equals(configuration.revision())
                || !scope.ownerNodeId().equals(configuration.node()) || !scope.ownerDirectoryId().equals(configuration.directory())) {
            throw new TaskService.Conflict("REVISION_CHANGED");
        }
    }

    private KafkaNoticeApproval.Scope readKafkaApproval(Command command) throws IOException {
        String key = kafkaApprovalKey(command.requestId());
        var saved = decode(store.value(key), ApprovalRecord.class);
        if (saved == null) throw new TaskService.Conflict("KAFKA_NOTICE_APPROVAL_RECORD_REQUIRED");
        var approval = Model.JSON.readValue(readVerifiedPayload(key, saved.signature(), saved.sealed()), KafkaNoticeApproval.Scope.class);
        if (!command.code().equals(KafkaNoticeApproval.recordedCode(approval))) {
            throw new TaskService.Conflict("KAFKA_NOTICE_APPROVAL_EVIDENCE_INVALID");
        }
        return approval;
    }

    Map<String, Object> replayKafkaDispatch(TaskRequest request, AccessControl.Principal actor) throws Exception {
        var principal = kafkaAdministrator(request.taskId, actor);
        confirmPolicy();
        var command = decode(store.value(commandKey(request.requestId)), Command.class);
        if (command == null) return null;
        if (!TaskRequest.Kind.KAFKA_NOTICE_DISPATCH.name().equals(command.action()) || !principal.node(command.node())
                || !cipher.matches(encode(new Payload(request, Principal.from(principal))), command.signature())) {
            throw new TaskService.Conflict("REQUEST_ID_REUSED");
        }
        return kafkaDispatchView(command);
    }

    private Map<String, Object> kafkaDispatchView(Command command) throws Exception {
        var result = new LinkedHashMap<String, Object>(command.view());
        result.put("id", command.requestId());
        result.put("kind", "KAFKA_NOTICE_DISPATCH");
        result.put("status", command.phase());
        var request = verifiedPayload(commandKey(command.requestId()), command).request();
        result.put("approvalRequestId", request.reference);
        result.put("approvalScopeSha256", request.identityHash);
        var receipt = decode(store.value(kafkaDispatchKey(command.requestId())), NoticeResult.class);
        if (receipt != null) result.put("nativeReceipt", receipt.receipt());
        return result;
    }

    private static String kafkaDispatchKey(String id) {
        return "kafka/dispatch/" + AuditStore.hash(id);
    }

    private static String kafkaApprovalKey(String id) {
        return "kafka/approvals/" + AuditStore.hash(id);
    }

    private static Map<String, Object> kafkaApprovalView(Command command, KafkaNoticeApproval.Scope approval) {
        var response = new LinkedHashMap<String, Object>(command.view());
        response.put("id", command.requestId());
        response.put("kind", "KAFKA_NOTICE_APPROVAL");
        response.put("status", KafkaNoticeApproval.READY.equals(command.code()) ? "RECORDED" : "RECORDED_BLOCKED");
        response.put("executionAuthorized", false);
        response.put("approvalScopeSha256", approval.digest());
        response.put("plan", approval.plan());
        response.put("configurationCutSha256", approval.configurationCutSha256());
        response.put("physicalRoutesSha256", approval.physicalRoutesSha256());
        response.put("writerEntitlement", approval.writer());
        response.put("blockers", approval.blockers());
        return response;
    }

    void invalidateConfiguration(String taskId) {
        configurationRevisions.remove(taskId);
    }

    RatisControlStore.ResourcePlan resources(TaskDefinition task) {
        return new RatisControlStore.ResourcePlan(AuditStore.hash(task.jobId), TaskResourceClaims.ratisPlan(task, cipher::signature));
    }

    Map<String, Object> taskCatalog(String cursor, int limit, AccessControl.Principal actor) {
        var principal = tasks.currentPrincipal(actor);
        String cursorScope = "tasks/catalog\n" + principal.id + "\n" + principal.authorizationRevision;
        String after = "";
        if (!cursor.isEmpty()) {
            try {
                after = cipher.open(cursorScope, cursor);
            } catch (TaskService.Conflict invalid) {
                throw new IllegalArgumentException("TASK_CURSOR_INVALID");
            }
        }
        try {
            confirmPolicy();
            var page = nodes.taskCatalog(after, limit, principal, lease.get());
            var result = new LinkedHashMap<String, Object>();
            result.put("tasks", page.tasks());
            result.put("next", page.next() == null ? null : cipher.seal(cursorScope, page.next()));
            return result;
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    Map<String, Object> auditPage(long after, long through, int limit, AccessControl.Principal actor) throws AuditStore.Unavailable {
        if (!tasks.currentPrincipal(actor).administers()) throw new SecurityException("FORBIDDEN");
        lease.get();
        try {
            confirmPolicy();
            return audit.page(after, through, limit);
        } catch (IOException failure) {
            throw new AuditStore.Unavailable(failure);
        }
    }

    Map<String, Object> failureSummary(String task, String evidence, AccessControl.Principal actor) throws IOException {
        String key = evidenceKey(task, evidence);
        var saved = decode(store.value(key), EvidenceSummary.class);
        if (saved == null) return null;
        if (!actor.administers() || !actor.task(task) || !actor.node(saved.node())) throw new NoSuchElementException("TASK_NOT_FOUND");
        String content = readVerifiedPayload(key, saved.signature(), saved.sealed());
        var view = Model.JSON.readValue(content, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {});
        if (!task.equals(view.get("taskId")) || !evidence.equals(view.get("id"))) throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        return view;
    }

    private Change archiveFailureSummary(Command command, Map<String, Object> summary) throws IOException {
        String key = evidenceKey(command.taskId(), (String) summary.get("id"));
        String content = encode(summary), signature = cipher.signature(content);
        var before = store.value(key);
        if (before.revision() != 0) {
            var saved = decode(before, EvidenceSummary.class);
            if (!command.node().equals(saved.node()) || !cipher.matches(content, saved.signature())) {
                throw new TaskService.Conflict("FAILURE_EVIDENCE_CONTENT_CHANGED");
            }
            return new Change(key, before.revision(), before.value());
        }
        var record = new EvidenceSummary(command.node(), signature, stagePayload(key, signature, content));
        return new Change(key, 0, encode(record));
    }

    private static String evidenceKey(String task, String evidence) {
        io.github.rivomesh.recovery.FailureEvidence.uuid(evidence);
        return "evidence/summaries/" + AuditStore.hash(task + "\n" + evidence);
    }

    Map<String, Object> configuration(String taskId, AccessControl.Principal actor) throws IOException {
        var principal = tasks.currentPrincipal(actor);
        if (!principal.administers()) throw new SecurityException("FORBIDDEN");
        if (!principal.task(taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        confirmPolicy();
        RatisNodeDirectory.TaskOwner owner;
        try {
            owner = nodes.ownership(taskId, lease.get()).owner();
        } catch (TaskService.Conflict unavailable) {
            if ("HANDOFF_TASK_OWNER_REQUIRED".equals(unavailable.getMessage())) return null;
            throw unavailable;
        }
        if (!principal.node(owner.nodeId())) throw new NoSuchElementException("TASK_NOT_FOUND");
        if (directory.equals(owner.directoryId()) && owner.nodeId().equals(lease.get().nodeId)) return null;
        String key = configurationKey(taskId);
        var view = decode(store.value(key), ConfigurationView.class);
        if (owner.placement() != null || view == null || !owner.nodeId().equals(view.node()) || !owner.directoryId().equals(view.directory())
                || owner.transfer() != null && !owner.transfer().complete()) {
            throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
        }
        String content = readPayload(key, view.signature(), view.sealed());
        if (!cipher.matches(content, view.signature())) {
            throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        }
        var projected = Model.JSON.readTree(content);
        if (!view.revision().equals(projected.path("revision").textValue()) || !projected.path("config").isObject()) {
            throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("revision", view.revision());
        result.put("configurationVersion", projected.get("configurationVersion"));
        result.put("config", projected.get("config"));
        result.put("ownerNodeId", view.node());
        result.put("observedAt", view.observedAt());
        return result;
    }

    private void publishConfigurations(ControlStore.Lease current) throws Exception {
        var observations = tasks.nodeObservations();
        if (observations.isEmpty()) return;
        int start = Math.floorMod(configurationCursor, observations.size());
        int count = Math.min(8, observations.size());
        configurationCursor = start + count;
        for (int offset = 0; offset < count; offset++) {
            var observed = observations.get((start + offset) % observations.size());
            if (observed.revision.equals(configurationRevisions.get(observed.id))) continue;
            RatisNodeDirectory.Ownership ownership;
            try {
                ownership = nodes.ownership(observed.id, current);
            } catch (NoSuchElementException deleted) {
                // An unregistered local copy may still exist after the owner committed a tombstone.
                continue;
            } catch (TaskService.Conflict missing) {
                if ("HANDOFF_TASK_OWNER_REQUIRED".equals(missing.getMessage())) continue;
                throw missing;
            }
            var owner = ownership.owner();
            if (owner.placement() != null || !owner.nodeId().equals(current.nodeId) || !owner.directoryId().equals(directory)
                    || owner.transfer() != null && !owner.transfer().complete()) continue;

            String key = configurationKey(observed.id);
            var projection = store.value(key);
            var previous = decode(projection, ConfigurationView.class);
            Map<String, Object> safe = tasks.configuration(observed.id);
            String revision = (String) safe.get("revision");
            if (previous != null && previous.directory().equals(directory) && previous.revision().equals(revision)) {
                configurationRevisions.put(observed.id, revision);
                continue;
            }
            if (commit(configurationChange(key, projection, current.nodeId, safe), nodes.ownershipGuard(ownership))) {
                configurationRevisions.put(observed.id, revision);
            }
        }
    }

    private Change configurationChange(String key, Value before, String node, Map<String, Object> safe) throws IOException {
        String content = encode(safe);
        String signature = cipher.signature(content);
        var view = new ConfigurationView(node, directory, (String) safe.get("revision"), signature,
                stagePayload(key, signature, content), Instant.now().toString());
        return new Change(key, before.revision(), encode(view));
    }

    private void poll() {
        try {
            ControlStore.Lease current = lease.get();
            confirmPolicy();
            var pending = inbox(store.value(inboxKey(current.nodeId))).keys();
            int begin = pending.isEmpty() ? 0 : Math.floorMod(cursor, pending.size());
            int count = Math.min(PAGE, pending.size());
            cursor = begin + count;
            for (int i = 0; i < count; i++) {
                if (Thread.currentThread().isInterrupted()) return;
                try {
                    step(pending.get((begin + i) % pending.size()), current);
                } catch (TaskService.Conflict conflict) {
                    LOG.log(Level.WARNING, "RATIS_TASK_COMMAND_RECONCILIATION_FAILED", conflict.getMessage());
                }
            }
            publishConfigurations(current);
        } catch (ControlStore.Fenced | ControlStore.Expired | ControlStore.Unavailable | IOException unavailable) {
            // Retry against the next available majority.
        } catch (Exception failure) {
            LOG.log(Level.WARNING, "RATIS_TASK_COMMAND_POLL_FAILED", failure);
        }
    }

    private void step(String key, ControlStore.Lease current) throws Exception {
        var value = store.value(key);
        var command = decode(value, Command.class);
        if (command == null || !current.nodeId.equals(command.node())) return;
        if (!directory.equals(command.directory())) return;
        Payload payload;
        try {
            payload = verifiedPayload(key, command);
        } catch (TaskService.Conflict invalid) {
            finish(value, command, command.completed("REJECTED", "CONTROL_PAYLOAD_INVALID"));
            return;
        }
        var request = payload.request();
        if (request.kind == TaskRequest.Kind.CREATE) {
            place(value, command, request, payload.actor(), current);
            return;
        }
        if (request.kind == TaskRequest.Kind.KAFKA_NOTICE_DISPATCH) {
            dispatchKafkaNotice(value, command, payload, current);
            return;
        }
        TaskService.OwnerReceipt receipt;
        try {
            receipt = tasks.ownerReceipt(request, payload.actor().id(), payload.actor().role().name());
        } catch (TaskService.Conflict mismatch) {
            finish(value, command, command.completed("UNKNOWN", mismatch.getMessage()));
            return;
        }
        if (receipt != null) {
            var result = command.completed(receipt.phase, receipt.code);
            if ("FAILURE_REVIEW".equals(command.action()) && "SUCCEEDED".equals(receipt.phase)) {
                var summary = tasks.ownerFailureSummary(command.taskId(), command.requestId());
                finish(value, command, result.withEvidence((String) summary.get("id")), archiveFailureSummary(command, summary));
            } else if (TaskRequest.KAFKA_REVIEW_ACTION.equals(command.action()) && "SUCCEEDED".equals(receipt.phase)) {
                if (receipt.kafkaReview == null || !receipt.kafkaReview.matches(request.subscriptionId, request.errorCount)) {
                    finish(value, command, command.completed("UNKNOWN", "KAFKA_RECOVERY_OBSERVATION_INVALID"));
                } else {
                    var ownership = nodes.ownership(command.taskId(), current);
                    var owner = ownership.owner();
                    if (!command.node().equals(owner.nodeId()) || !command.directory().equals(owner.directoryId())
                            || owner.transfer() != null && !owner.transfer().complete()) return;
                    String version = (String) tasks.configuration(command.taskId()).get("configurationVersion");
                    finish(value, command, result.withKafkaReview(receipt.kafkaReview, version), nodes.ownershipGuard(ownership));
                }
            } else if ("SUCCEEDED".equals(receipt.phase) && TaskRequest.DELETE_ARCHIVED_TASK.equals(command.action())) {
                var ownership = nodes.ownership(command.taskId(), current);
                var owner = ownership.owner();
                if (!command.node().equals(owner.nodeId()) || !command.directory().equals(owner.directoryId())
                        || owner.transfer() != null && !owner.transfer().complete()) return;
                finish(value, command, result, nodes.finishDeletion(ownership));
            } else if ("SUCCEEDED".equals(receipt.phase) && Set.of("CONFIG_UPDATE", "RESTORE").contains(command.action())) {
                var ownership = nodes.ownership(command.taskId(), current);
                var owner = ownership.owner();
                if (command.node().equals(owner.nodeId()) && command.directory().equals(owner.directoryId())
                        && (owner.transfer() == null || owner.transfer().complete())) {
                    finish(value, command, result, nodes.ownershipGuard(ownership), completedConfiguration(command));
                } else {
                    finish(value, command, result);
                }
            } else {
                finish(value, command, result);
            }
            return;
        }
        var owner = nodes.ownership(command.taskId(), current).owner();
        if (!current.nodeId.equals(owner.nodeId()) || !directory.equals(owner.directoryId())
                || owner.transfer() != null && !owner.transfer().complete()) {
            finish(value, command, command.completed("REJECTED", "RATIS_TASK_OWNER_MISMATCH"));
            return;
        }
        try {
            tasks.pinOwnerRequest(request.requestId);
            local.invoke(request, payload.actor().resolve(tasks));
        } catch (IllegalArgumentException invalid) {
            finish(value, command, command.completed("REJECTED", TaskService.safeCode(invalid)));
        } catch (NoSuchElementException missing) {
            finish(value, command, command.completed("REJECTED", "TASK_NOT_FOUND"));
        } catch (SecurityException revoked) {
            finish(value, command, command.completed("REJECTED", "AUTHORIZATION_CHANGED"));
        } catch (TaskService.Conflict rejected) {
            if (!Set.of("TASK_BUSY", "OPERATION_PENDING", "OWNER_RECEIPT_CAPACITY").contains(rejected.getMessage())) {
                finish(value, command, command.completed("REJECTED", rejected.getMessage()));
            }
        }
    }

    private Payload verifiedPayload(String key, Command command) throws Exception {
        String content = readVerifiedPayload(key, command.signature(), command.sealed());
        var payload = Model.JSON.readValue(content, Payload.class);
        var request = payload.request().snapshot();
        if (!commandKey(request.requestId).equals(key) || !command.taskId().equals(request.taskId)
                || !command.requestId().equals(request.requestId) || !command.action().equals(operation(request))) {
            throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        }
        return new Payload(request, payload.actor());
    }

    private void place(Value value, Command command, TaskRequest request, Principal actor,
                       ControlStore.Lease current) throws Exception {
        var ownership = nodes.ownership(command.taskId(), current);
        var owner = ownership.owner();
        if (!command.requestId().equals(owner.placement()) || !directory.equals(owner.directoryId())
                || !current.nodeId.equals(owner.nodeId())) return;
        TaskService.OwnerReceipt receipt;
        try {
            receipt = tasks.ownerReceipt(request, actor.id(), actor.role().name());
        } catch (TaskService.Conflict mismatch) {
            // Retain the reserved assignment when the original owner's outcome cannot be established.
            finish(value, command, command.completed("UNKNOWN", mismatch.getMessage()));
            return;
        }
        if (receipt != null) {
            finish(value, command, command.completed(receipt.phase, receipt.code), nodes.finishPlacement(ownership, true),
                    completedConfiguration(command));
            return;
        }
        try {
            tasks.pinOwnerRequest(request.requestId);
            tasks.createWithReservation(request.yaml, request.requestId, actor.resolve(tasks),
                    task -> nodes.admitTask(task.jobId, directory, current, resources(task), request.requestId));
        } catch (SecurityException denied) {
            finish(value, command, command.completed("REJECTED", "AUTHORIZATION_CHANGED"), nodes.finishPlacement(ownership, false));
        } catch (IllegalArgumentException invalid) {
            finish(value, command, command.completed("REJECTED", TaskService.safeCode(invalid)), nodes.finishPlacement(ownership, false));
        } catch (TaskService.Conflict rejected) {
            if (!"OWNER_RECEIPT_CAPACITY".equals(rejected.getMessage())) {
                finish(value, command, command.completed("REJECTED", rejected.getMessage()), nodes.finishPlacement(ownership, false));
            }
        }
    }

    private void dispatchKafkaNotice(Value entry, Command command, Payload payload, ControlStore.Lease current)
            throws Exception {
        if ("QUEUED".equals(command.phase())) {
            finish(entry, command, command.completed("ACCEPTED", "RATIS_COMMAND_ACCEPTED"));
            return;
        }
        var request = payload.request();
        var retryAt = kafkaRetryAt.get(request.requestId);
        if (retryAt != null && System.nanoTime() - retryAt < 0) return;
        kafkaRetryAt.remove(request.requestId);
        var fence = new KafkaNoticePlanning.DispatchFence() {
            @Override public void verify() throws Exception {
                verifyKafkaDispatch(entry, request, payload.actor(), current, false);
            }

            @Override public void commit(KafkaNoticePlanning.CommitAction commit) throws Exception {
                verifyKafkaDispatch(entry, request, payload.actor(), current, true);
                commit.run();
                verify();
            }
        };

        KafkaNoticePlanning.DispatchReceipt receipt;
        try {
            var principal = payload.actor().resolve(tasks);
            var approved = verifyKafkaDispatch(entry, request, payload.actor(), current, false);
            receipt = tasks.dispatchKafkaNotice(approved, principal, fence);
            if (receipt != null && (!approved.approval().plan().noticeId().equals(receipt.noticeId())
                    || !approved.approval().plan().payloadSha256().equals(receipt.payloadSha256())
                    || !approved.approval().plan().failure().targetId().equals(receipt.targetId())
                    || !approved.approval().plan().controlTopic().topicId().equals(receipt.topicId())
                    || !java.util.Objects.equals(receipt.skippedSequence(), approved.approval().plan().terminal() == null
                            ? null : approved.approval().plan().failure().failedSequence()))) {
                throw new TaskService.Conflict("KAFKA_NOTICE_RECEIPT_INVALID");
            }
        } catch (IOException | ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired unavailable) {
            throw unavailable;
        } catch (Exception unconfirmed) {
            String reason = unconfirmed.getMessage();
            String code = reason != null && reason.matches("KAFKA_NOTICE_[A-Z_]{1,80}")
                    ? reason : "KAFKA_NOTICE_NATIVE_DELIVERY_UNCONFIRMED";
            if (unconfirmed instanceof java.sql.SQLException) {
                retryKafkaDispatch(entry, command, current, code);
            } else {
                var owner = nodes.ownership(request.taskId, current);
                finish(entry, command, command.completed("UNKNOWN", code), nodes.ownershipGuard(owner));
            }
            return;
        }
        if (receipt == null) {
            retryKafkaDispatch(entry, command, current, "KAFKA_NOTICE_NATIVE_RECEIPT_PENDING");
        } else {
            var owner = nodes.ownership(request.taskId, current);
            var result = command.completed("SUCCEEDED", KafkaNoticeApproval.dispatchCode(receipt));
            var saved = new Change(kafkaDispatchKey(command.requestId()), 0, encode(new NoticeResult(receipt)));
            finish(entry, command, result, nodes.ownershipGuard(owner), saved);
        }
    }

    private void retryKafkaDispatch(Value entry, Command command, ControlStore.Lease current, String code)
            throws IOException {
        var unknown = command.completed("UNKNOWN", code);
        if (!unknown.equals(command)) {
            var owner = nodes.ownership(command.taskId(), current);
            if (!commitAudited(List.of(new Change(commandKey(command.requestId()), entry.revision(), encode(unknown)),
                    nodes.ownershipGuard(owner)), unknown)) return;
        }
        // Keep the same durable command and active pointer. The native layer reads its journal and broker ledger on retry.
        kafkaRetryAt.put(command.requestId(), System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
    }

    private DurableCommands.KafkaNoticePreflight verifyKafkaDispatch(Value entry, TaskRequest request, Principal actor,
                                                                      ControlStore.Lease current, boolean commit)
            throws Exception {
        var live = lease.get();
        if (!current.nodeId.equals(live.nodeId) || !current.incarnation.equals(live.incarnation)
                || current.epoch != live.epoch
                || store.value(commandKey(request.requestId)).revision() != entry.revision()
                || !commandKey(request.requestId).equals(store.value(activeKey(request.taskId)).value())) {
            throw new ControlStore.Fenced();
        }
        var approved = kafkaNoticeApproval(request, actor.resolve(tasks));
        var task = approved.approval().plan().task();
        if (!task.ownerNodeId().equals(live.nodeId) || !task.ownerDirectoryId().equals(directory)) {
            throw new ControlStore.Fenced();
        }
        if (commit) {
            nodes.requireKafkaCommitWindow(live);
        }
        return approved;
    }

    private Change completedConfiguration(Command command) throws Exception {
        String key = configurationKey(command.taskId());
        return configurationChange(key, store.value(key), command.node(), tasks.configuration(command.taskId()));
    }

    private boolean finish(Value entry, Command prior, Command next, Change... guards) throws IOException {
        String key = commandKey(prior.requestId());
        if ("ACCEPTED".equals(next.phase())) {
            return prior.equals(next) || commitAudited(List.of(new Change(key, entry.revision(), encode(next))), next);
        }
        String inboxKey = inboxKey(prior.node());
        var current = store.value(inboxKey);
        var pending = new ArrayList<>(inbox(current).keys());
        if (!pending.remove(key)) return false;
        String active = cancellation(prior.action()) ? cancellationKey(prior.taskId()) : activeKey(prior.taskId());
        var pointer = store.value(active);
        if (!key.equals(pointer.value()) && cancellation(prior.action())) {
            active = activeKey(prior.taskId());
            pointer = store.value(active);
        }
        if (!key.equals(pointer.value())) return false;
        var changes = new ArrayList<>(List.of(new Change(key, entry.revision(), encode(next)),
                new Change(inboxKey, current.revision(), encode(new Inbox(pending))),
                new Change(active, pointer.revision(), "")));
        changes.addAll(List.of(guards));
        if (!commitAudited(changes, next)) return false;
        tasks.releaseOwnerRequest(prior.requestId());
        return true;
    }

    private boolean commitAudited(List<Change> changes, Command command) throws IOException {
        var event = new AuditStore.Event();
        event.kind = switch (command.phase()) {
            case "QUEUED" -> "RATIS_COMMAND_ADMITTED";
            case "ACCEPTED" -> "RATIS_COMMAND_ACCEPTED";
            default -> "RATIS_COMMAND_FINISHED";
        };
        event.actorId = command.actorId();
        event.actorRole = command.actorRole();
        event.taskId = command.taskId();
        event.subjectId = command.node();
        event.action = command.action();
        event.code = command.code();
        event.status = command.phase();
        event.clientRequestHash = AuditStore.hash(command.requestId());
        event.operationHash = event.clientRequestHash;
        var audited = new ArrayList<>(changes);
        audited.addAll(audit.append(event));
        return commit(audited.toArray(Change[]::new));
    }

    String payloadSignature(String content) {
        return cipher.signature(content);
    }

    String readVerifiedPayload(String key, String signature, String envelope) throws IOException {
        String content = readPayload(key, signature, envelope);
        if (!cipher.matches(content, signature)) throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        return content;
    }

    String stagePayload(String key, String signature, String content) throws IOException {
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= PART_BYTES) return cipher.seal(key, content);
        if (bytes.length > MAX_PARTS * PART_BYTES) {
            throw new IllegalArgumentException("CONTROL_PAYLOAD_LIMIT");
        }
        int size = Math.ceilDiv(bytes.length, PART_BYTES);
        for (int index = 0; index < size; index++) {
            String partKey = partKey(key, signature, index);
            int start = index * PART_BYTES;
            var slice = Arrays.copyOfRange(bytes, start, Math.min(bytes.length, start + PART_BYTES));
            String encoded = Base64.getEncoder().encodeToString(slice);
            var current = store.value(partKey);
            if (current.revision() == 0) {
                commit(new Change(partKey, 0, cipher.seal(partKey, encoded)));
                current = store.value(partKey);
            }
            if (!encoded.equals(cipher.open(partKey, current.value()))) {
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            }
        }
        return "parts." + size;
    }

    private String readPayload(String key, String signature, String envelope) throws IOException {
        if (!envelope.startsWith("parts.")) return cipher.open(key, envelope);
        if (!envelope.matches("parts\\.[0-9]{1,2}")) {
            throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        }
        int size = Integer.parseInt(envelope.substring("parts.".length()));
        if (size < 2 || size > MAX_PARTS) throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        var bytes = new ByteArrayOutputStream();
        for (int index = 0; index < size; index++) {
            String partKey = partKey(key, signature, index);
            String value = cipher.open(partKey, store.value(partKey).value());
            var part = Base64.getDecoder().decode(value);
            if (part.length > PART_BYTES) throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            bytes.writeBytes(part);
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }

    private static String partKey(String key, String signature, int index) {
        return "commands/payloads/" + AuditStore.hash(key + "\n" + signature) + "/" + index;
    }

    static void requireDisabled(RatisControlStore store) throws IOException {
        if (store.value(BINDING).revision() != 0) {
            throw new TaskService.Conflict("RATIS_COMMAND_KEY_REQUIRED");
        }
    }

    synchronized void confirmPolicy() throws IOException {
        if (policyConfirmed) return;
        var expected = new Binding(cipher.signature(BINDING), limit, bootstrapCodeSha256, recoveryCodeSha256,
                fixedKafkaRoutes ? Boolean.TRUE : null);
        var current = store.value(BINDING);
        if (current.revision() == 0) {
            commit(new Change(BINDING, 0, encode(expected)));
            current = store.value(BINDING);
        }
        if (!expected.equals(decode(current, Binding.class))) {
            throw new TaskService.Conflict("RATIS_COMMAND_POLICY_MISMATCH");
        }
        policyConfirmed = true;
    }

    private boolean commit(Change... changes) throws IOException {
        return store.mutate(new Mutation(UUID.randomUUID(), List.of(changes))).status() == Status.APPLIED;
    }

    private static String commandKey(String id) {
        if (id == null || !id.matches("[A-Za-z0-9_-]{8,128}")) {
            throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
        }
        return "commands/entries/" + AuditStore.hash(id);
    }

    private static String inboxKey(String node) {
        return "commands/inbox/" + node;
    }

    private static String configurationKey(String task) {
        return "commands/configurations/" + AuditStore.hash(task);
    }

    private static String activeKey(String task) {
        return "commands/active/" + AuditStore.hash(task);
    }

    private static String cancellationKey(String task) {
        return "commands/cancellations/" + AuditStore.hash(task);
    }

    private static boolean cancellation(String action) {
        return Set.of("VALIDATE_CANCEL", "REPAIR_CANCEL", "GAP_VERIFY_CANCEL", "RECOVERY_CANCEL").contains(action);
    }

    private static boolean canCancel(TaskRequest request, RatisNodeDirectory.TaskOwner owner, Command parent) {
        if (parent == null || !"ACCEPTED".equals(parent.phase()) || !request.taskId.equals(parent.taskId())
                || !owner.nodeId().equals(parent.node()) || !owner.directoryId().equals(parent.directory())) {
            return false;
        }
        return switch (request.action) {
            case "VALIDATE_CANCEL" -> Set.of("VALIDATE", "VALIDATE_RETRY").contains(parent.action());
            case "REPAIR_CANCEL" -> Set.of("REPAIR_PLAN", "REPAIR_EXECUTE").contains(parent.action());
            case "GAP_VERIFY_CANCEL" -> Set.of("GAP_VERIFY_PLAN", "GAP_VERIFY_EXECUTE").contains(parent.action());
            case "RECOVERY_CANCEL" -> request.reference.equals(parent.requestId()) && TaskRequest.cancellableRecovery(parent.action());
            default -> false;
        };
    }

    private static String latestKey(String task) {
        return "commands/latest/" + AuditStore.hash(task);
    }

    private static String encode(Object value) throws IOException {
        return Model.JSON.writeValueAsString(value);
    }

    private static <T> T decode(Value value, Class<T> type) throws IOException {
        return value.revision() == 0 ? null : Model.JSON.readValue(value.value(), type);
    }

    private static Inbox inbox(Value value) throws IOException {
        return value.revision() == 0 ? new Inbox(List.of()) : decode(value, Inbox.class);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}

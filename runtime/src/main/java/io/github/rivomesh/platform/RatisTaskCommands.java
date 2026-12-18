package io.github.rivomesh.platform;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.SourceCaptureRecovery;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.MessageConnectorV1;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.PublicationOwnership;
import io.github.rivomesh.cdc.MessageReceiptReview;
import io.github.rivomesh.cdc.CrossDatabaseRouteExecution;
import io.github.rivomesh.cdc.CrossDatabaseRoutePlan;
import io.github.rivomesh.cdc.BucketExpansion;
import com.fasterxml.jackson.databind.JsonNode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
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
    private static final String CONFIGURATION_PREFIX = "commands/configurations/";
    private static final String AUTOMATIC_PLACEMENT = "automatic/";
    private static final String ROUTE_DECISIONS_PREFIX = "commands/route-decisions/";
    private static final String ROUTE_RECOVERY_PLACEMENT = "route-recovery/";
    private static final int PART_BYTES = 64 * 1024;
    private static final int MAX_PARTS = 32;
    private static final int MAX_RETRIES = 8;
    private static final int PAGE = 32;
    private static final int MESSAGE_REVIEW_CONFIG_LIMIT = 16;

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

    record Payload(TaskRequest request, Principal actor,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   TenantExecution execution,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   TenantDirectory.SessionScope tenantScope) {
        Payload(TaskRequest request, Principal actor, TenantExecution execution) {
            this(request,actor,execution,null);
        }
    }
    record Inbox(List<String> keys) {}
    @com.fasterxml.jackson.databind.annotation.JsonNaming(MessageRecoveryV1.PropertyNames.class)
    record Binding(String keyProof, int limit,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   String bootstrapCodeSha256,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   String recoveryCodeSha256,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   Boolean fixedMessageRoutes,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                   Boolean bootstrapTenant) {}
    record RecoveryYaml(String signature, String sealed) {}
    record RouteRecovery(String taskId,String requestId,RecoveryYaml configuration,
                         @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                         String rekeyApprovalSha256,
                         @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                         String bucketExpansionApprovalSha256) {
        RouteRecovery(String taskId,String requestId,RecoveryYaml configuration,String rekeyApprovalSha256){
            this(taskId,requestId,configuration,rekeyApprovalSha256,null);
        }
        TaskRequest.Kind kind(){return rekeyApprovalSha256==null?TaskRequest.Kind.ROUTE_CUTOVER:TaskRequest.Kind.MANAGED_REKEY;}
        boolean matches(TaskRequest request){
            return request.kind==kind() && taskId.equals(request.taskId) && requestId.equals(request.requestId)
                    && (rekeyApprovalSha256!=null ? request.managedRekeyApproval!=null
                            &&rekeyApprovalSha256.equals(request.managedRekeyApproval.approval().sha256())
                        : request.crossDatabaseRouteApproval!=null
                            &&(BucketExpansion.managedProfile(request.crossDatabaseRouteApproval)
                                ? request.crossDatabaseRouteApproval.documentSha256().equals(bucketExpansionApprovalSha256)
                                : bucketExpansionApprovalSha256==null));
        }
    }
    record AutomaticFailover(String taskId, String realm, String desired) {}
    record ConfigurationView(String node, String directory, String revision,
                             String signature, String sealed, String observedAt,
                             @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                             RecoveryYaml recovery,
                             @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                             AutomaticFailover automaticFailover) {}
    record EvidenceSummary(String node, String signature, String sealed) {}

    @com.fasterxml.jackson.databind.annotation.JsonNaming(MessageRecoveryV1.PropertyNames.class)
    record Command(String requestId, String taskId, String node, String directory, String action, String signature,
                   String sealed, String phase, String code, String actorId, String actorRole,
                   String createdAt, String failureEvidenceId, MessageReceiptReview.Observation messageReceiptReview,
                   String messageConfigurationVersion) {
        Command completed(String state, String reason) {
            return new Command(requestId, taskId, node, directory, action, signature, sealed, state, reason,
                    actorId, actorRole, createdAt, failureEvidenceId, messageReceiptReview, messageConfigurationVersion);
        }

        Command placed(String nextNode,String nextDirectory) {
            return new Command(requestId, taskId, nextNode, nextDirectory, action, signature, sealed, phase, code,
                    actorId, actorRole, createdAt, failureEvidenceId, messageReceiptReview, messageConfigurationVersion);
        }

        Command withEvidence(String evidence) {
            return new Command(requestId, taskId, node, directory, action, signature, sealed, phase, code,
                    actorId, actorRole, createdAt, evidence, messageReceiptReview, messageConfigurationVersion);
        }

        Command withMessageReceiptReview(MessageReceiptReview.Observation proof, String configurationVersion) {
            return new Command(requestId, taskId, node, directory, action, signature, sealed, phase, code,
                    actorId, actorRole, createdAt, failureEvidenceId, proof, configurationVersion);
        }

        Map<String, Object> view() {
            return Map.of("requestId", requestId, "taskId", taskId, "ownerNodeId", node, "phase", phase, "code", code, "action", action);
        }
    }

    private final TaskService tasks;
    private volatile ConnectionRegistry delegatedConnections;
    private volatile RatisTaskCreatorAccess taskCreators;
    private final LocalTaskPlane local;
    private final RatisNodeDirectory nodes;
    private final RatisControlStore store;
    private final Supplier<ControlStore.Lease> lease;
    private final ControlCipher cipher;
    private final RatisCommandAudit audit;
    private final ReplicatedMessageRecovery recovery;
    private final int limit;
    private final String bootstrapCodeSha256, recoveryCodeSha256;
    private final boolean fixedMessageRoutes, tenantSlots, bootstrapTenant;
    private final String directory;
    private final ScheduledExecutorService executor;
    private final ScheduledExecutorService failoverExecutor;
    private final RatisExecutionPolicy executionPolicy;
    private String failoverCursor = "";
    private volatile boolean policyConfirmed;
    private int cursor;
    private int configurationCursor;
    private long nextMajorityInboxPoll = System.nanoTime();
    private final boolean canRecoverRoutes;
    private long nextRouteRecoveryPoll;
    private String routeRecoveryCursor="";
    private final Map<String, String> configurationRevisions = new ConcurrentHashMap<>();


    ReplicatedMessageRecovery messageRecovery() { return recovery; }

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
        limit = cluster.maximumCommands;
        bootstrapCodeSha256 = cluster.ratis.bootstrapCodeSha256;
        bootstrapTenant = cluster.ratis.bootstrapTenant;
        recoveryCodeSha256 = cluster.ratis.recoveryCodeSha256;
        fixedMessageRoutes = cluster.ratis.fixedMessageRoutes;
        tenantSlots = !cluster.tenantNodes.isEmpty();
        recovery = new ReplicatedMessageRecovery(this, tasks, local, nodes, store, lease, cipher, directory, fixedMessageRoutes);
        executor = Executors.newSingleThreadScheduledExecutor(action -> {
            var thread = new Thread(action, "rivomesh-ratis-task-commands");
            thread.setDaemon(true);
            return thread;
        });
        canRecoverRoutes = cluster.executes() && cluster.leaseMillis > cluster.heartbeatMillis + 6000;
        executionPolicy = new RatisExecutionPolicy(store, cluster.id);
        executor.scheduleWithFixedDelay(this::poll, 0, 250, TimeUnit.MILLISECONDS);
        failoverExecutor = tasks.dataReplicaWorker() == null ? null : Executors.newSingleThreadScheduledExecutor(action -> {
            var thread = new Thread(action, "rivomesh-ratis-task-failover");
            thread.setDaemon(true);
            return thread;
        });
        if (failoverExecutor != null) failoverExecutor.scheduleWithFixedDelay(this::pollFailover, 0, 2, TimeUnit.SECONDS);
    }

    void bindDelegatedCreation(ConnectionRegistry connections, RatisTaskCreatorAccess taskCreators) {
        this.taskCreators = taskCreators;
        delegatedConnections = connections;
    }

    private static String operation(TaskRequest request) {
        return switch (request.kind) {
            case ACTION -> request.action != null && (request.routineControl()
                    || SourceCaptureRecovery.topologyAction(request.action) != null || TaskRequest.archivalAction(request.action)
                    || TaskRequest.journalMigration(request.action) || RecoveryReceipts.supports(request))
                    ? request.action : null;
            case CONFIG_UPDATE -> request.tuning() ? "TASK_TUNING" : request.kind.wireName();
            case ROUTE_CUTOVER, MANAGED_REKEY, TARGET_ADDITION, RESTORE, MESSAGE_NOTICE_APPROVAL, MESSAGE_NOTICE_DISPATCH -> request.kind.wireName();
            case CREATE -> request.ownerNodeId == null ? null
                    : request.delegatedCreation == null ? request.kind.wireName() : "DELEGATED_CREATE";
            default -> null;
        };
    }

    Map<String, Object> route(TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        String operation = operation(supplied);
        if (supplied.kind == TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL) {
            throw new TaskService.Conflict(MessageRecoveryV1.NOTICE_APPROVAL_RECORD_REQUIRED);
        }
        if (operation == null) {
            if (supplied.ownerNodeId != null || supplied.kind == TaskRequest.Kind.ACTION && tasks.automaticFailover(supplied.taskId))
                throw new TaskService.Conflict("RATIS_COMMAND_NOT_SUPPORTED");
            return null;
        }
        var request = supplied.snapshot();
        boolean creating = request.kind == TaskRequest.Kind.CREATE;
        boolean delegated = request.delegatedCreation != null;
        if (creating && !delegated) request.taskId = TaskDefinition.yamlTaskId(request.yaml);
        var principal = tasks.currentPrincipal(actor);
        var scope = principal.tenantScope;
        if (scope != null && (!bootstrapTenant || !request.tenantCommand() || delegatedConnections == null))
            throw new SecurityException("FORBIDDEN");
        if (delegated) {
            if (delegatedConnections == null || !principal.grants.allows(AccountGrants.Permission.TASK_CREATE)
                    || !principal.node(request.ownerNodeId))
                throw new SecurityException("FORBIDDEN");
        } else {
            if (scope != null && (request.tenantArchival() || request.tenantValidationCommand() || request.ddlApproval() || request.kind == TaskRequest.Kind.TARGET_ADDITION || request.kind == TaskRequest.Kind.CONFIG_UPDATE && !request.tuning()))
                tasks.requireSharedTaskAdmin(principal,request.taskId);
            else if (!principal.operates() || request.admin() && !principal.administers())
                throw new SecurityException("FORBIDDEN");
            if (!principal.task(request.taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        }
        if ((request.kind == TaskRequest.Kind.ACTION || request.tuning()) && !principal.operatesTask(request.taskId))
            throw new SecurityException("FORBIDDEN");
        try {
            confirmPolicy();
            String key = commandKey(request.requestId);
            var legacyActor = Principal.from(principal);
            String stagedSignature = null;
            String envelope = null;
            for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
                var existing = store.value(key);
                if (existing.revision() != 0) {
                    var saved = decode(existing, Command.class);
                    if (!principal.node(saved.node()) || !matchesRetry(key, saved, request, legacyActor,scope)) {
                        throw new TaskService.Conflict("REQUEST_ID_REUSED");
                    }
                    return request.kind == TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH ? recovery.noticeDispatchView(saved) : saved.view();
                }

                RatisNodeDirectory.TaskOwner owner;
                RatisNodeDirectory.Ownership ownership = null;
                List<Change> guards;
                if (creating) {
                    if (!principal.node(request.ownerNodeId)) throw new NoSuchElementException("TASK_NOT_FOUND");
                    if (delegated) request.delegatedCreation.materialize(delegatedConnections,
                            principal.grants.scope(AccountGrants.Permission.CONNECTION_USE));
                    var placement = nodes.planPlacement(request.taskId, request.ownerNodeId, request.requestId, lease.get(),
                            delegated ? NodeDirectory.artifact() : null);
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
                    if (request.kind == TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH) {
                        var approved = recovery.noticeApproval(request, principal);
                        if (!MessageNoticeApproval.READY.equals(MessageNoticeApproval.recordedCode(approved.approval()))) {
                            throw new TaskService.Conflict(MessageRecoveryV1.NOTICE_SENDER_BLOCKED);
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
                var commandActor = scope == null && TaskCommandAuthorization.supports(request) && delegatedConnections != null
                        && nodes.ownerHasArtifact(owner, NodeDirectory.artifact())
                        ? new Principal(principal.id, principal.role, TaskCommandAuthorization.issue(principal))
                        : legacyActor;
                var admission = new ArrayList<>(guards);
                var execution = nodes.execution(request.taskId,owner.nodeId(),request.revision,admission);
                if (execution != null && !execution.authorization().equals(principal.authorizationRevision))
                    throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                if (scope != null && (execution == null || !scope.tenant().equals(execution.tenant())))
                    throw new SecurityException("FORBIDDEN");
                String content = Model.JSON.writeValueAsString(new Payload(request, commandActor, execution,scope));
                String signature = cipher.signature(content);
                if (!signature.equals(stagedSignature)) {
                    envelope = stagePayload(key, signature, content);
                    stagedSignature = signature;
                }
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
                changes.addAll(admission);
                TenantTaskSlots.ratis(store,changes,execution,operation,request.requestId,"QUEUED");
                if (commitAudited(changes, command)) {
                    return request.kind == TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH ? recovery.noticeDispatchView(command) : command.view();
                }
            }
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
        throw new ControlStore.Unavailable();
    }

    private boolean matchesRetry(String key, Command saved, TaskRequest request, Principal current,
                                 TenantDirectory.SessionScope scope) throws Exception {
        var original = current;
        if (TaskCommandAuthorization.supports(request)) {
            if (!current.id().equals(saved.actorId()) || !current.role().name().equals(saved.actorRole())) return false;
            original = verifiedPayload(key, saved).actor();
        }
        return cipher.matches(Model.JSON.writeValueAsString(new Payload(request, original, nodes.execution(request.taskId,saved.node(),request.revision,null),scope)), saved.signature());
    }

    boolean permitsWorkerStart(String taskId) {
        try {
            confirmPolicy();
            var current = lease.get();
            if (tasks.automaticFailover(taskId)) {
                var projection = decode(store.value(configurationKey(taskId)), ConfigurationView.class);
                if (projection == null || projection.automaticFailover() == null
                        || !directory.equals(projection.directory())
                        || !"RUNNING".equals(projection.automaticFailover().desired())) return false;
            }
            var pointer = store.value(activeKey(taskId));
            if (pointer.revision() != 0 && !pointer.value().isEmpty()) {
                var request = decode(store.value(pointer.value()), Command.class);
                if (request == null) return false;
                if (!directory.equals(request.directory())) {
                    if (!retireMovedCommand(nodes.ownership(taskId,current),pointer)) return false;
                    pointer = store.value(activeKey(taskId));
                    if (!empty(pointer)) return false;
                } else if ("STOP".equals(request.action()) || "PAUSE".equals(request.action())
                        || TaskRequest.Kind.TARGET_ADDITION.name().equals(request.action())) return false;
            }
            var guards = new ArrayList<Change>();
            var scope = nodes.execution(taskId,current.nodeId,null,guards);
            if (scope == null) return true;
            var ownership = nodes.ownership(taskId,current);
            var owner = ownership.owner();
            if (!current.nodeId.equals(owner.nodeId()) || !directory.equals(owner.directoryId())) return false;
            int before = guards.size();
            TenantTaskSlots.ratis(store,guards,scope,"START",null,"SUCCEEDED");
            if (guards.size() == before) return true;
            guards.add(nodes.registrationGuard(current));
            guards.add(nodes.ownershipGuard(ownership));
            guards.add(new Change(activeKey(taskId),pointer.revision(),empty(pointer) ? "" : pointer.value()));
            return commit(guards.toArray(Change[]::new));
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

    Map<String, Object> receipt(String taskId, String requestId, AccessControl.Principal actor) throws Exception {
        var principal = tasks.currentPrincipal(actor);
        if ("latest".equals(requestId) && !principal.task(taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        try {
            confirmPolicy();
            String key = "latest".equals(requestId) ? store.value(latestKey(taskId)).value() : commandKey(requestId);
            if (key == null || key.isEmpty()) throw new NoSuchElementException("RATIS_COMMAND_RECEIPT_NOT_FOUND");
            var command = decode(store.value(key), Command.class);
            if (command == null || !taskId.equals(command.taskId()) || !principal.node(command.node())) {
                throw new NoSuchElementException("TASK_NOT_FOUND");
            }
            if (actor.tenantScope != null) {
                if (!actor.tenantScope.equals(principal.tenantScope) || !principal.id.equals(command.actorId()))
                    throw new SecurityException("FORBIDDEN");
                var payload = verifiedPayload(key,command);
                if (payload.tenantScope() == null || !principal.tenantScope.tenant().equals(payload.tenantScope().tenant())
                        || !payload.request().tenantCommand()) throw new SecurityException("FORBIDDEN");
            }
            if (!principal.task(taskId) && !("DELEGATED_CREATE".equals(command.action())
                    && principal.id.equals(command.actorId()) && !"latest".equals(requestId)))
                throw new NoSuchElementException("TASK_NOT_FOUND");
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
            if (request.kind == TaskRequest.Kind.MESSAGE_NOTICE_APPROVAL) {
                return ReplicatedMessageRecovery.noticeApprovalView(command, recovery.readNoticeApproval(command));
            }
            if (request.kind == TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH) return recovery.noticeDispatchView(command);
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
            if (command.messageReceiptReview() != null) view.put(MessageRecoveryV1.REVIEW_PROPERTY, command.messageReceiptReview());
            return view;
        } catch (IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
    }

    void invalidateConfiguration(String taskId) {
        configurationRevisions.remove(taskId);
    }

    Map<String,Object> qualifyFixedMessageTopic(TaskRequest request,Map<String,Object> preview,long deadline)
            throws InterruptedException {
        var targets = request.document.path("targets");
        if (targets.isEmpty()) return preview;
        var selected = targets.get(targets.size() - 1);
        var profile = BrokerMessageBindings.physicalTopicProfile(selected);
        if (profile == null || !(preview.get(profile.previewKey()) instanceof Map<?,?> reviewed)
                || !(reviewed.get("sourceCutSha256") instanceof String cut)) return preview;
        var result=new LinkedHashMap<String,Object>();
        reviewed.forEach((key,value)->result.put(key.toString(),value));
        var ownerApproval=result.remove("ownerApproval");
        String brokerCode=(String)result.get("code");
        try {
            confirmPolicy();
            var identity=Model.JSON.treeToValue(selected.path("messaging").path(profile.identityField()),PublicationOwnership.Topic.class);
            var resource=cipher.signature(profile.reservation(identity.clusterSha256(),identity.topicId()));
            boolean claimed=store.physicalClaimOccupied(new RatisControlStore.PhysicalClaim(resource,AuditStore.hash(request.taskId)),deadline);
            result.put("authorityClaim",claimed?"OCCUPIED":"NO_CONFLICT_OBSERVED");
            if(claimed&&!profile.codes().replaced().equals(brokerCode)){
                result.put("code",profile.codes().occupied());
                result.put("nextAction",profile.action(profile.codes().occupied()));
            }else if(!claimed&&profile.codes().observed().equals(brokerCode)){
                result.put("status","OBSERVED");
                result.put("readinessSha256",Codec.sha256(Codec.encode(List.of(request.taskId,request.revision,cut,
                        selected.path("id").asText(),selected.path("messaging").path("topic").asText(),identity,0,0))));
                if(ownerApproval instanceof String approval){
                    var addition=new LinkedHashMap<String,Object>(result);
                    addition.put("status","READY");
                    addition.put("code","TARGET_ADDITION_REVIEW_READY");
                    addition.put("nextAction","Keep the task stopped and the physical topic exclusive to its producer.");
                    addition.put("clusterApproval",approval);
                    return Map.of("targetAdditionReview",addition);
                }
            }
        } catch(IOException|TaskService.Conflict unavailable){
            result.put("authorityClaim","UNAVAILABLE");
            if(profile.codes().observed().equals(brokerCode)){
                result.put("code",profile.codes().unavailable());
                result.put("nextAction",profile.action(profile.codes().unavailable()));
            }
        }
        return Map.of(profile.previewKey(),result);
    }

    /** A locally applied projection can identify a conflict, but cannot establish exclusive admission. */
    Map<String,Object> qualifyMessageAddition(TaskRequest request,Map<String,Object> preview,long deadline) throws InterruptedException {
        if (!(preview.get("targetAdditionReview") instanceof Map<?,?> reviewed)
                || !"READY".equals(reviewed.get("status"))) return preview;
        var targets = request.document.path("targets");
        var target = targets.path(targets.size() - 1);
        String product = target.path("product").asText();
        var policy = MessageConnectorV1.destinationReview(product);
        if (policy == null || !target.path("id").asText().equals(reviewed.get("targetId"))) return preview;

        String proposedStream = target.path("messaging").path("stream").textValue();
        if (io.github.rivomesh.cdc.MessageDestinationReservations.reservedDestination(product, proposedStream) && reviewed.containsKey("clusterApproval")) {
            String code = reservedMessageConflict(request.taskId, product, target, proposedStream, deadline);
            if (code == null) return preview;
            var denied = new LinkedHashMap<String,Object>();
            reviewed.forEach((key, value) -> denied.put(key.toString(), value));
            denied.remove("clusterApproval");
            denied.put("status", "BLOCKED");
            denied.put("code", code);
            denied.put("nextAction", io.github.rivomesh.cdc.MessageDestinationReservations.action(product, code));
            var result = new LinkedHashMap<>(preview);
            result.put("targetAdditionReview", denied);
            return result;
        }

        var scope = MessageScope.read(target, policy);
        String unconfirmed = policy.code("ISOLATION_UNCONFIRMED");
        var code = scope == null ? unconfirmed : observedMessageOverlap(request.taskId, product, policy, scope, deadline);
        boolean collision = !code.equals(unconfirmed);
        var details = new LinkedHashMap<String,Object>();
        reviewed.forEach((key, value) -> details.put(key.toString(), value));
        details.put("status", collision ? "BLOCKED" : "UNSUPPORTED");
        details.put("code", code);
        details.put("nextAction", io.github.rivomesh.cdc.MessageDestinationReservations.action(product, code));
        var qualified = new LinkedHashMap<>(preview);
        qualified.put("targetAdditionReview", details);
        return qualified;
    }

    private String reservedMessageConflict(String task, String product, JsonNode target, String proposedStream, long deadline)
            throws InterruptedException {
        var namespaces = new HashSet<String>();
        target.path("mappings").forEach(namespace -> namespaces.add(namespace.textValue()));
        try {
            var route = io.github.rivomesh.cdc.MessageDestinationReservations.reservation(product, proposedStream, namespaces);
            String taskHash = AuditStore.hash(task);
            if (store.physicalClaimOccupied(new RatisControlStore.PhysicalClaim(cipher.signature(route.destinationClaim()), taskHash), deadline))
                return io.github.rivomesh.cdc.MessageDestinationReservations.code(product, "STREAM_OWNED");
            for (String subject : route.namespaceClaims()) {
                if (store.physicalClaimOccupied(new RatisControlStore.PhysicalClaim(cipher.signature(subject), taskHash), deadline))
                    return io.github.rivomesh.cdc.MessageDestinationReservations.code(product, "SUBJECT_OWNED");
            }
            return null;
        } catch (IOException | IllegalArgumentException unavailable) {
            return io.github.rivomesh.cdc.MessageDestinationReservations.code(product, "CLAIMS_UNAVAILABLE");
        }
    }

    private String observedMessageOverlap(String task, String product, MessageConnectorV1.DestinationReview policy,
                                          MessageScope proposed, long deadline) {
        boolean subjectOverlap = false;
        try {
            for (var item : store.appliedPageHint(CONFIGURATION_PREFIX, "", MESSAGE_REVIEW_CONFIG_LIMIT)) {
                if (System.nanoTime() >= deadline) break;
                var view = decode(item.value(), ConfigurationView.class);
                if (view == null || view.sealed().startsWith("parts.")) continue;
                var config = Model.JSON.readTree(readVerifiedPayload(item.key(), view.signature(), view.sealed()));
                var document = config.path("config");
                String existing = document.path("pipelineId").textValue();
                if (existing == null || task.equals(existing) || !item.key().equals(configurationKey(existing))
                        || !view.revision().equals(config.path("revision").textValue())) continue;
                var owner = nodes.appliedTaskOwner(existing);
                if (owner == null || Boolean.TRUE.equals(owner.deleted()) || owner.placement() != null
                        || owner.transfer() != null && !owner.transfer().complete()
                        || !view.node().equals(owner.nodeId()) || !view.directory().equals(owner.directoryId())) continue;
                for (var target : document.path("targets")) {
                    if (!product.equals(target.path("product").asText())) continue;
                    var known = MessageScope.read(target, policy);
                    if (known == null) continue;
                    if (proposed.stream().equals(known.stream())) return policy.code("STREAM_OBSERVED");
                    if (!java.util.Collections.disjoint(proposed.namespaces(), known.namespaces())) subjectOverlap = true;
                }
            }
        } catch (IOException | TaskService.Conflict unavailable) {
            // A stale, partial, or unavailable inventory cannot authorize application.
        }
        return subjectOverlap ? policy.code("SUBJECT_OBSERVED") : policy.code("ISOLATION_UNCONFIRMED");
    }

    private record MessageScope(String stream,Set<String> namespaces) {
        static MessageScope read(JsonNode target, MessageConnectorV1.DestinationReview policy) {
            var stream = target.path("messaging").path("stream").textValue();
            var mappings = target.path("mappings");
            if (stream == null || !stream.matches(policy.destinationName())
                    || !mappings.isObject() || mappings.isEmpty()) return null;
            var namespaces = new HashSet<String>();
            for (var namespace : mappings) {
                if (!namespace.isTextual() || !namespace.textValue().matches(policy.namespaceName())) return null;
                namespaces.add(namespace.textValue());
            }
            return new MessageScope(stream, namespaces);
        }
    }

    RatisControlStore.ResourcePlan resources(TaskDefinition task) {
        return resources(task, null, null);
    }

    RatisControlStore.ResourcePlan resources(TaskDefinition task, TaskDefinition proposed, String requestId) {
        var claims = TaskResourceClaims.ratisPlan(task, cipher::signature);
        if (proposed != null) {
            if (!task.jobId.equals(proposed.jobId)) throw new IllegalArgumentException("RESOURCE_PLAN_INVALID");
            TaskResourceClaims.ratisPlan(proposed, cipher::signature)
                    .forEach((key, value) -> claims.merge(key, value, (current, next) -> current | next));
        }
        var maintenance = requestId == null ? null
                : new RatisControlStore.MaintenanceClaims(AuditStore.hash(requestId), proposed == null);
        return new RatisControlStore.ResourcePlan(AuditStore.hash(task.jobId), claims, maintenance);
    }

    void admitTargetAddition(TaskDefinition original,TaskDefinition candidate,String requestId,ControlStore.Lease expected) {
        admitOwnerMaintenance(original,candidate,requestId,expected,TaskRequest.Kind.TARGET_ADDITION,2000,List.of());
    }

    void admitCrossDatabaseRoute(TaskDefinition original,TaskDefinition candidate,String requestId,ControlStore.Lease expected) {
        admitOwnerMaintenance(original,candidate,requestId,expected,TaskRequest.Kind.ROUTE_CUTOVER,6000,List.of());
    }

    boolean supportsManagedRekey(){return canRecoverRoutes;}

    void admitManagedRekey(TaskDefinition original,TaskDefinition candidate,String requestId,ControlStore.Lease expected) {
        try {
            String key=crossDatabaseDecisionKey(requestId);
            var value=store.value(key);
            var recovery=routeRecovery(crossDatabaseDecisions(key,value));
            if(recovery==null||recovery.kind()!=TaskRequest.Kind.MANAGED_REKEY||!original.jobId.equals(recovery.taskId())
                    ||!requestId.equals(recovery.requestId()))throw new ControlStore.Fenced();
            admitOwnerMaintenance(original,candidate,requestId,expected,TaskRequest.Kind.MANAGED_REKEY,6000,
                    List.of(new Change(key,value.revision(),value.value())));
        }catch(IOException failure){throw new ControlStore.Unavailable(failure);}
    }

    void retainManagedRekey(TaskDefinition original,TaskDefinition candidate,TaskRequest request,String actorRevision,
                            ControlStore.Lease lease)throws IOException {
        if(!canRecoverRoutes||request.kind!=TaskRequest.Kind.MANAGED_REKEY)throw new ControlStore.Fenced();
        String requestId=request.requestId,key=crossDatabaseDecisionKey(request.requestId);
        var value=store.value(key);
        var decisions=crossDatabaseDecisions(key,value);
        String configured=encode(new TaskService.CrossDatabaseRouteRecoveryConfiguration(original.workerYaml,candidate.workerYaml,actorRevision));
        var known=routeRecovery(decisions);
        if(known!=null){
            if(!known.matches(request)||!cipher.matches(configured,known.configuration().signature()))throw new ControlStore.Fenced();
            return;
        }
        if(!decisions.isEmpty())throw new ControlStore.Fenced();
        String signature=cipher.signature(configured);
        var retained=new RecoveryYaml(signature,stagePayload(key+"/configuration",signature,configured));
        decisions.set("recovery",Model.JSON.valueToTree(new RouteRecovery(original.jobId,requestId,retained,
                request.managedRekeyApproval.approval().sha256())));
        retainCrossDatabaseRecovery(original.jobId,requestId,lease,TaskRequest.Kind.MANAGED_REKEY,
                new Change(key,value.revision(),cipher.seal(key,encode(decisions))));
    }

    CrossDatabaseRouteExecution.Coordinator crossDatabaseRouteCoordinator(
            TaskDefinition original,TaskDefinition candidate,String requestId,String actorRevision,
            CrossDatabaseRoutePlan.Approval approval,ControlStore.Lease expected) throws IOException {
        boolean expansion=BucketExpansion.managedProfile(approval);
        if(expansion&&!canRecoverRoutes)throw new ControlStore.Fenced();
        String expansionDigest=expansion?approval.documentSha256():null;
        String key = crossDatabaseDecisionKey(requestId);
        var stored = store.value(key);
        var decisions = crossDatabaseDecisions(key, stored);
        var recovery = routeRecovery(decisions);
        String configurations = encode(new TaskService.CrossDatabaseRouteRecoveryConfiguration(
                original.workerYaml,candidate.workerYaml,actorRevision));
        String signature = cipher.signature(configurations);
        if (recovery == null) {
            if (!decisions.isEmpty()) throw new TaskService.Conflict("CROSS_DATABASE_ROUTE_COORDINATOR_STATE_INVALID");
            var retained = new RecoveryYaml(signature,stagePayload(key+"/configuration",signature,configurations));
            decisions.set("recovery",Model.JSON.valueToTree(new RouteRecovery(original.jobId,requestId,retained,null,expansionDigest)));
            retainCrossDatabaseRecovery(original.jobId,requestId,expected,TaskRequest.Kind.ROUTE_CUTOVER,
                    new Change(key,stored.revision(),cipher.seal(key,encode(decisions))));
        } else if (!original.jobId.equals(recovery.taskId()) || !requestId.equals(recovery.requestId())
                || recovery.kind()!=TaskRequest.Kind.ROUTE_CUTOVER
                || !java.util.Objects.equals(expansionDigest,recovery.bucketExpansionApprovalSha256())
                || !cipher.matches(configurations,recovery.configuration().signature())) {
            throw new TaskService.Conflict("CROSS_DATABASE_ROUTE_RECOVERY_IDENTITY_CHANGED");
        }
        return new CrossDatabaseRouteExecution.Coordinator() {
            @Override public byte[] read(String slot) throws IOException {
                return readSlot(crossDatabaseDecisions(key, store.value(key)), slot,expansion);
            }

            @Override public void write(String slot, byte[] expectedBytes, byte[] value) throws IOException {
                var stored = store.value(key);
                var decisions = crossDatabaseDecisions(key, stored);
                if (!Arrays.equals(expectedBytes, readSlot(decisions, slot,expansion))) throw new ControlStore.Fenced();
                if (!decisions.has("recovery")) throw new ControlStore.Fenced();
                decisions.put(slot, Base64.getEncoder().encodeToString(value));
                var update = new Change(key, stored.revision(), cipher.seal(key, encode(decisions)));
                admitOwnerMaintenance(original,candidate,requestId,expected,TaskRequest.Kind.ROUTE_CUTOVER,6000,List.of(update));
            }
        };
    }

    private com.fasterxml.jackson.databind.node.ObjectNode crossDatabaseDecisions(String key, Value value) throws IOException {
        if (empty(value)) return Model.JSON.createObjectNode();
        var stored = Model.JSON.readTree(cipher.open(key, value.value()));
        if (!(stored instanceof com.fasterxml.jackson.databind.node.ObjectNode records))
            throw new TaskService.Conflict("CROSS_DATABASE_ROUTE_COORDINATOR_STATE_INVALID");
        return records;
    }

    private static RouteRecovery routeRecovery(JsonNode decisions) throws IOException {
        return decisions.has("recovery") ? Model.JSON.treeToValue(decisions.get("recovery"),RouteRecovery.class) : null;
    }

    private static byte[] readSlot(JsonNode decisions, String slot, boolean expansion) {
        if (!Set.of("intent", "decision", "settled").contains(slot)
                && !(expansion ? slot.matches("expansion-(native-)?[0-3]") : Set.of("original","candidate").contains(slot)))
            throw new IllegalArgumentException("CROSS_DATABASE_ROUTE_COORDINATOR_STATE_INVALID");
        if (!decisions.has(slot)) return null;
        String encoded = decisions.path(slot).textValue();
        if (encoded == null) throw new TaskService.Conflict("CROSS_DATABASE_ROUTE_COORDINATOR_STATE_INVALID");
        return Base64.getDecoder().decode(encoded);
    }

    private static String crossDatabaseDecisionKey(String requestId) {
        return ROUTE_DECISIONS_PREFIX + AuditStore.hash(requestId);
    }

    private void retainCrossDatabaseRecovery(String task,String request,ControlStore.Lease expected,TaskRequest.Kind kind,Change update)
            throws IOException {
        var current=maintenanceLease(expected);
        var ownership=nodes.ownership(task,current);
        var owner=ownership.owner();
        if(!current.nodeId.equals(owner.nodeId())||!directory.equals(owner.directoryId())||owner.placement()!=null
                ||owner.transfer()!=null&&!owner.transfer().complete())throw new ControlStore.Fenced();
        nodes.requireCommitWindow(current,6000);
        var changes=new ArrayList<>(maintenanceCommandGuards(task,request,current,kind));
        changes.add(nodes.ownershipGuard(ownership));
        changes.add(nodes.registrationGuard(current));
        changes.add(update);
        if(!commit(changes.toArray(Change[]::new)))throw new ControlStore.Unavailable();
    }

    private ControlStore.Lease maintenanceLease(ControlStore.Lease expected) {
        var current=lease.get();
        if(!expected.nodeId.equals(current.nodeId)||!expected.incarnation.equals(current.incarnation)||expected.epoch!=current.epoch)
            throw new ControlStore.Fenced();
        return current;
    }

    private List<Change> maintenanceCommandGuards(String task,String requestId,ControlStore.Lease current,TaskRequest.Kind kind)
            throws IOException {
        String commandKey=commandKey(requestId),activeKey=activeKey(task);
        var active=store.value(activeKey);
        var pending=store.value(commandKey);
        var command=decode(pending,Command.class);
        if(!commandKey.equals(active.value())||command==null||!task.equals(command.taskId())
                ||!requestId.equals(command.requestId())||!kind.wireName().equals(command.action())
                ||!current.nodeId.equals(command.node())||!directory.equals(command.directory())
                ||!Set.of("QUEUED","ACCEPTED").contains(command.phase()))throw new ControlStore.Fenced();
        return List.of(new Change(activeKey,active.revision(),active.value()),new Change(commandKey,pending.revision(),pending.value()));
    }

    private void admitOwnerMaintenance(TaskDefinition original,TaskDefinition candidate,String requestId,
                                       ControlStore.Lease expected,TaskRequest.Kind kind,long commitWindowMillis,
                                       List<Change> updates) {
        try {
            var current=maintenanceLease(expected);
            nodes.requireCommitWindow(current,commitWindowMillis);
            var guards=new ArrayList<>(updates);
            guards.addAll(maintenanceCommandGuards(original.jobId,requestId,current,kind));
            nodes.admitTask(original.jobId,directory,current,resources(original,candidate,requestId),null,guards);
            nodes.requireCommitWindow(current,commitWindowMillis);
        } catch(IOException failure) {
            throw new ControlStore.Unavailable(failure);
        }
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

    Map<String,Object> auditTimeline(String before, int limit, Map<String,String> filters,
                                     AccessControl.Principal actor) throws AuditStore.Unavailable {
        if (!tasks.currentPrincipal(actor).audits()) throw new SecurityException("FORBIDDEN");
        lease.get();
        try {
            confirmPolicy();
            return audit.auditTimeline(before, limit, filters);
        } catch (TaskService.Conflict | IllegalArgumentException rejection) {
            throw rejection;
        } catch (Exception failure) {
            throw new AuditStore.Unavailable(failure);
        }
    }

    WorkspaceSqlDetail.Origin workspaceSqlOrigin(long sequence, AccessControl.Principal actor)
            throws AuditStore.Unavailable {
        var scope = tasks.sqlDetailScope(actor);
        lease.get();
        try {
            confirmPolicy();
            return audit.workspaceSqlOrigin(sequence,scope);
        } catch (IOException failure) {
            throw new AuditStore.Unavailable(failure);
        }
    }

    Map<String, Object> auditPage(long after, long through, int limit, AccessControl.Principal actor) throws AuditStore.Unavailable {
        if (!tasks.currentPrincipal(actor).audits()) throw new SecurityException("FORBIDDEN");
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
        if(projected.path(LegacyJdbcOperations.property("managedRekeyAvailable")).booleanValue())result.put(LegacyJdbcOperations.property("managedRekeyAvailable"),true);
        result.put("config", projected.get("config"));
        result.put("ownerNodeId", view.node());
        result.put("observedAt", view.observedAt());
        return result;
    }

    Map<String,Object> offlineConfigurationBackup(TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        var request = supplied.snapshot();
        var principal = tasks.currentPrincipal(actor);
        if (!principal.administers() || !principal.task(request.taskId)) throw new SecurityException("FORBIDDEN");
        confirmPolicy();
        var current = lease.get();
        RatisNodeDirectory.Ownership ownership;
        try {
            ownership = nodes.ownership(request.taskId, current);
        } catch (TaskService.Conflict unavailable) {
            if ("HANDOFF_TASK_OWNER_REQUIRED".equals(unavailable.getMessage())) return null;
            throw unavailable;
        }
        var owner = ownership.owner();
        if (!principal.node(owner.nodeId())) throw new NoSuchElementException("TASK_NOT_FOUND");
        if (nodes.registered(owner)) return null;
        String key = configurationKey(request.taskId);
        var stored = store.value(key);
        var view = decode(stored, ConfigurationView.class);
        if (view == null || view.recovery() == null) return null;
        if (owner.placement() != null || owner.transfer() != null && !owner.transfer().complete()
                || !owner.nodeId().equals(view.node()) || !owner.directoryId().equals(view.directory())) {
            throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
        }
        if (!request.revision.equals(view.revision())) throw new TaskService.Conflict("REVISION_CHANGED");
        String operationKey = activeKey(request.taskId);
        var active = store.value(operationKey);
        if (active.value() != null && !active.value().isEmpty()) throw new TaskService.Conflict("OPERATION_PENDING");
        tasks.requireIndependentBackupKey(request.backupKey);
        var retained = view.recovery();
        String yaml = readVerifiedPayload(key + "/recovery", retained.signature(), retained.sealed());
        var backup = TaskConfigurationBackup.create(request.taskId, yaml, request.backupKey);

        var event = new AuditStore.Event();
        event.kind = "CONFIGURATION_BACKUP";
        event.action = "EXPORT_OFFLINE_TASK_CONFIGURATION";
        event.actor(principal);
        event.taskId = request.taskId;
        event.subjectId = owner.nodeId();
        event.status = "RESPONSE_PREPARED";
        var changes = new ArrayList<>(List.of(nodes.ownershipGuard(ownership),
                new Change(key, stored.revision(), stored.value()),
                new Change(operationKey, active.revision(), active.value() == null ? "" : active.value())));
        changes.addAll(audit.append(event));
        tasks.currentPrincipal(principal);
        if (!commit(changes.toArray(Change[]::new))) throw new ControlStore.Unavailable();
        return backup;
    }

    void verifyStoppedOwner(TenantDrain.Proof proof, RatisNodeDirectory.Registration registration,
                            String configurationVersion, String desired) throws Exception {
        var current = lease.get();
        var task = tasks.recoveryState(proof.task());
        if (!current.nodeId.equals(proof.node()) || current.epoch != proof.epoch()
                || !current.incarnation.equals(proof.incarnation())
                || !directory.equals(registration.node().ownerDirectoryId)
                || task.operationPending() || !desired.equals(task.desired())
                || !proof.revision().equals(task.revision()) || !proof.fingerprint().equals(task.definition().fingerprint())
                || !configurationVersion.equals(task.configurationVersion()))
            throw new TaskService.Conflict("TENANT_REMOTE_DRAIN_REQUIRED");
    }

    void publishConfigurations(ControlStore.Lease current) throws Exception {
        var observations = tasks.nodeObservations();
        if (observations.isEmpty()) return;
        int start = Math.floorMod(configurationCursor, observations.size());
        int count = Math.min(8, observations.size());
        configurationCursor = start + count;
        for (int offset = 0; offset < count; offset++) {
            var observed = observations.get((start + offset) % observations.size());
            if (observed.revision.equals(configurationRevisions.get(observed.id))) continue;
            var active=store.value(activeKey(observed.id));
            if(!empty(active)){
                var command=decode(store.value(active.value()),Command.class);
                if(command!=null&&TaskRequest.Kind.TARGET_ADDITION.name().equals(command.action()))continue;
            }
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
            var configuration = tasks.ratisConfiguration(observed.id);
            String revision = (String) configuration.view().get("revision");
            if (previous != null && previous.directory().equals(directory) && previous.revision().equals(revision)
                    && (previous.recovery() != null) == (configuration.recoveryYaml() != null)) {
                configurationRevisions.put(observed.id, revision);
                continue;
            }
            if (commit(configurationChange(key, projection, current.nodeId, configuration), nodes.ownershipGuard(ownership))) {
                configurationRevisions.put(observed.id, revision);
            }
        }
    }

    private Change configurationChange(String key, Value before, String node, TaskService.RatisConfiguration configuration) throws IOException {
        String content = encode(configuration.view());
        String signature = cipher.signature(content);
        RecoveryYaml recovery = null;
        if (configuration.recoveryYaml() != null) {
            String yaml = configuration.recoveryYaml();
            String authentication = cipher.signature(yaml);
            recovery = new RecoveryYaml(authentication, stagePayload(key + "/recovery", authentication, yaml));
        }
        var automatic = configuration.realm() == null ? null : new AutomaticFailover(
                configuration.taskId(), configuration.realm(), configuration.desired());
        var view = new ConfigurationView(node, directory, (String) configuration.view().get("revision"), signature,
                stagePayload(key, signature, content), Instant.now().toString(), recovery, automatic);
        return new Change(key, before.revision(), encode(view));
    }

    private void poll() {
        try {
            ControlStore.Lease current = lease.get();
            confirmPolicy();
            String inboxKey = inboxKey(current.nodeId);
            long now = System.nanoTime();
            List<String> pending = List.of();
            // An idle local inbox avoids a network round trip. Periodic quorum reads still find
            // work when replication to this node falls behind its client connection to the leader.
            if (now - nextMajorityInboxPoll >= 0 || !inbox(store.appliedValueHint(inboxKey)).keys().isEmpty()) {
                nextMajorityInboxPoll = now + TimeUnit.SECONDS.toNanos(2);
                pending = inbox(store.value(inboxKey)).keys();
            }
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
            if (canRecoverRoutes && now - nextRouteRecoveryPoll >= 0) {
                nextRouteRecoveryPoll = now + TimeUnit.SECONDS.toNanos(2);
                pollRouteRecovery(current);
            }
            publishConfigurations(current);
        } catch (ControlStore.Fenced | ControlStore.Expired | ControlStore.Unavailable | IOException unavailable) {
            // Retry against the next available majority.
        } catch (Exception failure) {
            LOG.log(Level.WARNING, "RATIS_TASK_COMMAND_POLL_FAILED", failure);
        }
    }

    private void pollFailover() {
        try {
            var current = lease.get();
            confirmPolicy();
            var page = store.scan(CONFIGURATION_PREFIX, failoverCursor, 16);
            if (page.isEmpty()) {
                failoverCursor = "";
                return;
            }
            for (var item : page) {
                if (Thread.currentThread().isInterrupted()) return;
                var view = decode(item.value(), ConfigurationView.class);
                if (view == null || view.automaticFailover() == null || view.recovery() == null) continue;
                try {
                    advanceFailover(item.key(), item.value(), view, current);
                } catch (TaskService.Conflict | NoSuchElementException unavailable) {
                    // The owner or candidate can change between observations.
                }
            }
            failoverCursor = page.size() < 16 ? "" : page.getLast().key();
        } catch (ControlStore.Fenced | ControlStore.Expired | ControlStore.Unavailable | IOException unavailable) {
            // A failed control or data majority check leaves the reservation unchanged for the next pass.
        } catch (Exception invalid) {
            LOG.log(Level.WARNING, "RATIS_AUTOMATIC_FAILOVER_RETRY", TaskService.safeCode(invalid));
        }
    }

    private void advanceFailover(String key, Value value, ConfigurationView view, ControlStore.Lease current) throws Exception {
        var seed = view.automaticFailover();
        var data = tasks.dataReplicaWorker();
        if (!"RUNNING".equals(seed.desired()) || !data.realm().equals(seed.realm())
                || !key.equals(configurationKey(seed.taskId()))) return;
        var ownership = nodes.ownership(seed.taskId(), current);
        var owner = ownership.owner();
        boolean pending = owner.placement() != null && owner.placement().startsWith(AUTOMATIC_PLACEMENT);
        boolean local = owner.nodeId().equals(current.nodeId) && owner.directoryId().equals(directory);
        if (!pending && (local || owner.placement() != null || !owner.nodeId().equals(view.node())
                || !owner.directoryId().equals(view.directory()))) return;
        if (!local && nodes.registered(owner)) return;
        var hold = executionPolicy.transferGuard(owner.nodeId(), current.nodeId);
        if (hold == null) return;
        var receiptKey = activeKey(seed.taskId());
        var active = store.value(receiptKey);
        var cancellation = store.value(cancellationKey(seed.taskId()));
        if (!empty(active) || !empty(cancellation)) return;

        var tenantGuard = new ArrayList<Change>();
        nodes.execution(seed.taskId(),current.nodeId,null,tenantGuard);
        var recovered = readVerifiedPayload(key + "/recovery", view.recovery().signature(), view.recovery().sealed());
        var candidate = tasks.recoveryCandidate(seed.taskId(), recovered, local ? owner.placement() : null);
        if (candidate == null || !data.recoverable(candidate.pipeline)) return;
        if (local) {
            var config = tasks.recoverAutomaticTask(candidate, owner.placement());
            var event = new AuditStore.Event();
            event.kind = "TASK_OWNERSHIP";
            event.action = "AUTOMATIC_TASK_FAILOVER";
            event.actorId = "system";
            event.taskId = seed.taskId();
            event.subjectId = current.nodeId;
            event.status = "COMMITTED";
            var changes = new ArrayList<>(List.of(nodes.finishPlacement(ownership, true),
                    nodes.registrationGuard(current), hold, configurationChange(key, value, current.nodeId, config)));
            changes.addAll(tenantGuard);
            changes.addAll(audit.append(event));
            commit(changes.toArray(Change[]::new));
        } else {
            var placement = nodes.automaticPlacement(ownership, current, AUTOMATIC_PLACEMENT + UUID.randomUUID());
            if (placement.isEmpty()) return;
            var changes = new ArrayList<>(placement);
            changes.add(new Change(key, value.revision(), value.value()));
            changes.add(new Change(receiptKey, active.revision(), ""));
            changes.add(new Change(cancellationKey(seed.taskId()), cancellation.revision(), ""));
            changes.add(hold);
            commit(changes.toArray(Change[]::new));
        }
    }

    private static boolean empty(Value value) {
        return value.value() == null || value.value().isEmpty();
    }

    private void pollRouteRecovery(ControlStore.Lease current) throws Exception {
        var page = store.scan(ROUTE_DECISIONS_PREFIX,routeRecoveryCursor,8);
        routeRecoveryCursor=page.size()<8?"":page.getLast().key();
        for (var item : page) {
            try {
                var decisions = crossDatabaseDecisions(item.key(),item.value());
                var recovery = routeRecovery(decisions);
                if (recovery != null && item.key().equals(crossDatabaseDecisionKey(recovery.requestId()))) {
                    if (recovery.bucketExpansionApprovalSha256()!=null && dropCompletedBucketExpansion(item,recovery)) continue;
                    moveFailedRouteOwner(item.key(),recovery,current);
                }
            } catch (TaskService.Conflict | NoSuchElementException changed) {
                // Ownership, availability or command state can change after enumeration.
            }
        }
    }

    private boolean dropCompletedBucketExpansion(RatisControlStore.Item item,RouteRecovery recovery)throws Exception {
        String key=commandKey(recovery.requestId());
        var receipt=store.value(key);
        var command=decode(receipt,Command.class);
        if(command==null||!Set.of("SUCCEEDED","FAILED").contains(command.phase())
                ||!recovery.matches(verifiedPayload(key,command).request()))return false;
        String activeKey=activeKey(recovery.taskId());
        var active=store.value(activeKey);
        if(key.equals(active.value()))return false;
        return commit(new Change(item.key(),item.value().revision(),""),
                new Change(key,receipt.revision(),receipt.value()),new Change(activeKey,active.revision(),active.value()));
    }

    private void moveFailedRouteOwner(String decisionKey,RouteRecovery recovery,ControlStore.Lease current)
            throws Exception {
        var ownership = nodes.ownership(recovery.taskId(),current);
        var owner = ownership.owner();
        String placement = ROUTE_RECOVERY_PLACEMENT + recovery.requestId();
        if (owner.nodeId().equals(current.nodeId) || nodes.registered(owner)
                || owner.placement()!=null&&!placement.equals(owner.placement())) return;
        String key=commandKey(recovery.requestId()),activeKey=activeKey(recovery.taskId());
        var active=store.value(activeKey);
        if (!key.equals(active.value())) return;
        var value=store.value(key);
        var command=decode(value,Command.class);
        if (command==null||!command.taskId().equals(recovery.taskId())||!command.requestId().equals(recovery.requestId())
                ||!recovery.kind().wireName().equals(command.action())||!Set.of("QUEUED","ACCEPTED").contains(command.phase())
                ||!owner.nodeId().equals(command.node())||!owner.directoryId().equals(command.directory())) return;
        var payload=verifiedPayload(key,command);
        if(!recovery.matches(payload.request()))return;
        checkRecoveryExecution(payload,current.nodeId,null);
        var retained=readRouteRecoveryConfiguration(decisionKey,recovery);
        boolean eligible=recovery.kind()==TaskRequest.Kind.MANAGED_REKEY
                ?tasks.canRecoverManagedRekey(payload.request(),retained,payload.actor().role())
                :tasks.canRecoverCrossDatabaseRoute(payload.request(),retained,payload.actor().role());
        if(!eligible)return;
        var hold=executionPolicy.transferGuard(owner.nodeId(),current.nodeId);
        if (hold==null) return;
        var transfer=nodes.routeRecoveryPlacement(ownership,current,placement);
        if (transfer.isEmpty()) return;
        String oldKey=inboxKey(owner.nodeId()),nextKey=inboxKey(current.nodeId);
        var old=store.value(oldKey);
        var next=store.value(nextKey);
        var priorPending=new ArrayList<>(inbox(old).keys());
        var nextPending=new ArrayList<>(inbox(next).keys());
        if(!priorPending.remove(key)||nextPending.contains(key)||nextPending.size()>=limit) return;
        nextPending.add(key);
        var changes=new ArrayList<>(transfer);
        changes.add(new Change(activeKey,active.revision(),active.value()));
        changes.add(new Change(key,value.revision(),encode(command.placed(current.nodeId,directory))));
        changes.add(new Change(oldKey,old.revision(),encode(new Inbox(priorPending))));
        changes.add(new Change(nextKey,next.revision(),encode(new Inbox(nextPending))));
        changes.add(hold);
        commit(changes.toArray(Change[]::new));
    }

    private boolean restoreMaintenanceRoute(String key,Value commandValue,Command command,Payload payload,
                                             ControlStore.Lease current) throws Exception {
        var ownership=nodes.ownership(command.taskId(),current);
        var owner=ownership.owner();
        if (!(ROUTE_RECOVERY_PLACEMENT+command.requestId()).equals(owner.placement())) return false;
        if (!current.nodeId.equals(owner.nodeId())||!directory.equals(owner.directoryId())) throw new ControlStore.Fenced();
        String decisionKey=crossDatabaseDecisionKey(command.requestId());
        var decision=store.value(decisionKey);
        var recovery=routeRecovery(crossDatabaseDecisions(decisionKey,decision));
        if (recovery==null||!recovery.matches(payload.request()))
            throw new TaskService.Conflict("CROSS_DATABASE_ROUTE_COORDINATOR_STATE_INVALID");
        String activeKey=activeKey(command.taskId());
        var active=store.value(activeKey);
        if (!key.equals(active.value())) throw new ControlStore.Fenced();
        var guard = new ArrayList<Change>();
        checkRecoveryExecution(payload,current.nodeId,guard);
        var definition=readRouteRecoveryConfiguration(decisionKey,recovery);
        boolean rekey=recovery.kind()==TaskRequest.Kind.MANAGED_REKEY;
        if(rekey)tasks.recoverManagedRekey(payload.request(),definition,payload.actor().id(),payload.actor().role());
        else tasks.recoverCrossDatabaseRoute(payload.request(),definition,payload.actor().id(),payload.actor().role());
        String configurationKey=configurationKey(command.taskId());
        var configuration=store.value(configurationKey);
        var changes=new ArrayList<>(List.of(nodes.finishPlacement(ownership,true),nodes.registrationGuard(current),
                new Change(key,commandValue.revision(),commandValue.value()),new Change(activeKey,active.revision(),active.value()),
                configurationChange(configurationKey,configuration,current.nodeId,tasks.ratisConfiguration(command.taskId()))));
        changes.addAll(guard);
        if(rekey)changes.add(new Change(decisionKey,decision.revision(),decision.value()));
        var event=new AuditStore.Event();
        event.kind="TASK_OWNERSHIP";event.action=rekey?LegacyJdbcOperations.name("managedRekeyRecovery", "MANAGED_REKEY_RECOVERY"):"CROSS_DATABASE_ROUTE_RECOVERY";event.actorId="system";
        event.taskId=command.taskId();event.subjectId=current.nodeId;event.status="COMMITTED";
        changes.addAll(audit.append(event));
        commit(changes.toArray(Change[]::new));
        return true;
    }

    private TaskService.CrossDatabaseRouteRecoveryConfiguration readRouteRecoveryConfiguration(String key,RouteRecovery recovery)
            throws IOException {
        var retained=recovery.configuration();
        return Model.JSON.readValue(readVerifiedPayload(key+"/configuration",retained.signature(),retained.sealed()),
                TaskService.CrossDatabaseRouteRecoveryConfiguration.class);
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
        if (((request.kind==TaskRequest.Kind.ROUTE_CUTOVER&&request.crossDatabaseRouteApproval!=null)
                ||request.kind==TaskRequest.Kind.MANAGED_REKEY)&&restoreMaintenanceRoute(key,value,command,payload,current))return;
        if (request.kind == TaskRequest.Kind.CREATE) {
            place(value, command, request, payload, current);
            return;
        }
        if (request.kind == TaskRequest.Kind.MESSAGE_NOTICE_DISPATCH) {
            recovery.dispatchMessageNotice(value, command, payload, current);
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
            } else if (TaskRequest.MESSAGE_RECEIPT_REVIEW_ACTION.equals(command.action()) && "SUCCEEDED".equals(receipt.phase)) {
                if (receipt.messageReceiptReview == null || !receipt.messageReceiptReview.matches(request.subscriptionId, request.errorCount)) {
                    finish(value, command, command.completed("UNKNOWN", MessageRecoveryV1.RECOVERY_OBSERVATION_INVALID));
                } else {
                    var ownership = nodes.ownership(command.taskId(), current);
                    var owner = ownership.owner();
                    if (!command.node().equals(owner.nodeId()) || !command.directory().equals(owner.directoryId())
                            || owner.transfer() != null && !owner.transfer().complete()) return;
                    String version = (String) tasks.configuration(command.taskId()).get("configurationVersion");
                    finish(value, command, result.withMessageReceiptReview(receipt.messageReceiptReview, version), nodes.ownershipGuard(ownership));
                }
            } else if ("SUCCEEDED".equals(receipt.phase) && TaskRequest.DELETE_ARCHIVED_TASK.equals(command.action())) {
                var ownership = nodes.ownership(command.taskId(), current);
                var owner = ownership.owner();
                if (!command.node().equals(owner.nodeId()) || !command.directory().equals(owner.directoryId())
                        || owner.transfer() != null && !owner.transfer().complete()) return;
                var guards = new ArrayList<>(List.of(nodes.finishDeletion(ownership)));
                if (taskCreators != null) guards.addAll(taskCreators.remove(command.taskId(), null));
                finish(value, command, result, guards.toArray(Change[]::new));
            } else if (request.kind == TaskRequest.Kind.ACTION && !TaskRequest.DELETE_ARCHIVED_TASK.equals(request.action)
                    && !"ACCEPTED".equals(receipt.phase) && tasks.automaticFailover(command.taskId())) {
                var ownership = nodes.ownership(command.taskId(), current);
                finish(value, command, result, nodes.ownershipGuard(ownership), completedConfiguration(command));
            } else if (request.kind == TaskRequest.Kind.TARGET_ADDITION && !"ACCEPTED".equals(receipt.phase)) {
                finishTargetAddition(value,command,result,current);
            } else if(request.kind==TaskRequest.Kind.MANAGED_REKEY&&!"ACCEPTED".equals(receipt.phase)){
                finishApprovedJdbcMaintenance(value,command,result,request,current);
            } else if (request.kind == TaskRequest.Kind.ROUTE_CUTOVER && !"ACCEPTED".equals(receipt.phase)) {
                if(BucketExpansion.managedProfile(request.crossDatabaseRouteApproval)){
                    finishApprovedJdbcMaintenance(value,command,result,request,current);
                    return;
                }
                if (request.crossDatabaseRouteApproval == null && "SUCCEEDED".equals(receipt.phase)
                        && appliedHashReshape(command)) {
                    finishHashReshape(value, command, result, current);
                    return;
                }
                nodes.admitTask(command.taskId(), directory, current, resources(tasks.currentResourceDefinition(command.taskId()), null, command.requestId()));
                var ownership = nodes.ownership(command.taskId(), current);
                var guards = new ArrayList<>(List.of(nodes.ownershipGuard(ownership)));
                if (request.crossDatabaseRouteApproval != null) {
                    String decisionKey = crossDatabaseDecisionKey(command.requestId());
                    var decisions = store.value(decisionKey);
                    if (!empty(decisions)) guards.add(new Change(decisionKey, decisions.revision(), ""));
                }
                if ("SUCCEEDED".equals(receipt.phase)) guards.add(completedConfiguration(command));
                finish(value, command, result, guards.toArray(Change[]::new));
            } else if ("SUCCEEDED".equals(receipt.phase) && Set.of("CONFIG_UPDATE", "RESTORE", "TASK_TUNING").contains(command.action())) {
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
            checkExecution(payload,current.nodeId);
            var proof = payload.actor();
            var actor = TaskCommandAuthorization.scoped(proof.revision())
                    ? tasks.taskCommandPrincipal(proof.id(), proof.role().name(), proof.revision(), request)
                    : proof.resolve(tasks);
            if (payload.tenantScope() != null) {
                var scope = payload.tenantScope();
                if (!bootstrapTenant || !request.tenantCommand() || payload.execution() == null
                        || !scope.tenant().equals(payload.execution().tenant()) || delegatedConnections == null)
                    throw new SecurityException("FORBIDDEN");
                var member = tasks.tenantActor(actor,scope.tenant(),scope.login());
                if (request.tuning()) tasks.tenantTaskTuning(member,scope,request,delegatedConnections);
                else if (request.kind == TaskRequest.Kind.CONFIG_UPDATE)
                    tasks.sharedTenantConfiguration(member,request,delegatedConnections);
                else if (request.kind == TaskRequest.Kind.TARGET_ADDITION)
                    tasks.sharedTenantTopology(member,request,delegatedConnections,0);
                else if (request.ddlApproval()) tasks.tenantRecovery(member,scope,request,delegatedConnections);
                else tasks.tenantTaskAction(member,scope,request,delegatedConnections);
            } else if(request.kind==TaskRequest.Kind.TARGET_ADDITION)tasks.stageRatisTargetAddition(request,actor);
            else local.invoke(request,actor);
        } catch (IllegalArgumentException invalid) {
            finish(value, command, command.completed("REJECTED", TaskService.safeCode(invalid)));
        } catch (NoSuchElementException missing) {
            finish(value, command, command.completed("REJECTED", "TASK_NOT_FOUND"));
        } catch (SecurityException revoked) {
            finish(value, command, command.completed("REJECTED", "AUTHORIZATION_CHANGED"));
        } catch (TaskService.Conflict rejected) {
            if (TaskCommandAuthorization.scoped(payload.actor().revision()) && "AUTHORIZATION_CHANGED".equals(rejected.getMessage()))
                return;
            if (!Set.of("TASK_BUSY", "OPERATION_PENDING", "OWNER_RECEIPT_CAPACITY").contains(rejected.getMessage())) {
                finish(value, command, command.completed("REJECTED", rejected.getMessage()));
            }
        }
    }

    private void finishApprovedJdbcMaintenance(Value value,Command command,Command result,TaskRequest request,
                                      ControlStore.Lease current)throws Exception {
        var ownership=nodes.ownership(command.taskId(),current);
        var owner=ownership.owner();
        if(!command.node().equals(owner.nodeId())||!command.directory().equals(owner.directoryId())||owner.placement()!=null
                ||owner.transfer()!=null&&!owner.transfer().complete())throw new ControlStore.Fenced();
        String decisionKey=crossDatabaseDecisionKey(command.requestId());
        var stored=store.value(decisionKey);
        var recovery=routeRecovery(crossDatabaseDecisions(decisionKey,stored));
        if(recovery==null||!recovery.matches(request))throw new ControlStore.Fenced();
        var plan=resources(tasks.currentResourceDefinition(command.taskId()),null,command.requestId());
        var guards=new ArrayList<>(List.of(nodes.ownershipGuard(ownership),nodes.registrationGuard(current)));
        if(recovery.bucketExpansionApprovalSha256()!=null){
            String planKey="resources/task-plans/"+plan.taskHash();
            var previous=store.value(planKey);
            // Keep the terminal change within nine keys. The recovery poll clears sealed state after publication.
            guards.add(new Change(planKey,previous.revision(),AuditStore.hash(encode(plan.claims()))));
        }else guards.add(new Change(decisionKey,stored.revision(),""));
        if("SUCCEEDED".equals(result.phase()))guards.add(completedConfiguration(command));
        finish(value,command,result,plan,guards.toArray(Change[]::new));
    }

    private boolean appliedHashReshape(Command command) {
        var operations = (JsonNode) tasks.view(command.taskId()).get("operations");
        for (var operation : operations) {
            if (command.requestId().equals(operation.path("id").asText())) {
                return "SUCCEEDED".equals(operation.path("status").asText())
                        && operation.path("result").path("hashReshape").isObject();
            }
        }
        return false;
    }

    private void finishHashReshape(Value value, Command command, Command result, ControlStore.Lease current) throws Exception {
        var ownership = nodes.ownership(command.taskId(), current);
        var owner = ownership.owner();
        if (!command.node().equals(owner.nodeId()) || !command.directory().equals(owner.directoryId())
                || owner.transfer() != null && !owner.transfer().complete()) throw new ControlStore.Fenced();
        var active = resources(tasks.currentResourceDefinition(command.taskId()));
        var plan = new RatisControlStore.ResourcePlan(active.taskHash(), active.claims(),
                new RatisControlStore.MaintenanceClaims(AuditStore.hash(command.requestId()), true, true));
        String planKey = "resources/task-plans/" + plan.taskHash();
        var previous = store.value(planKey);
        finish(value, command, result, plan, nodes.ownershipGuard(ownership), nodes.registrationGuard(current),
                new Change(planKey, previous.revision(), AuditStore.hash(encode(plan.claims()))), completedConfiguration(command));
    }

    private void finishTargetAddition(Value value,Command command,Command result,ControlStore.Lease current)throws Exception{
        var ownership=nodes.ownership(command.taskId(),current);
        var owner=ownership.owner();
        if(!command.node().equals(owner.nodeId())||!command.directory().equals(owner.directoryId())
                ||owner.transfer()!=null&&!owner.transfer().complete())throw new ControlStore.Fenced();
        var plan=resources(tasks.currentResourceDefinition(command.taskId()),null,command.requestId());
        String planKey="resources/task-plans/"+plan.taskHash();
        var previous=store.value(planKey);
        var guards=new ArrayList<>(List.of(nodes.ownershipGuard(ownership),nodes.registrationGuard(current),
                new Change(planKey,previous.revision(),AuditStore.hash(encode(plan.claims())))));
        if("SUCCEEDED".equals(result.phase()))guards.add(completedConfiguration(command));
        finish(value,command,result,plan,guards.toArray(Change[]::new));
    }

    // Only a reserved recovery can move the executor. The approved tenant and revisions stay fixed.
    private void checkRecoveryExecution(Payload payload, String target, List<Change> guards) throws IOException {
        var request = payload.request();
        var current = nodes.execution(request.taskId,target,request.revision,guards);
        var approved = payload.execution();
        if (approved != null)
            approved = new TenantExecution(approved.tenant(),approved.version(),approved.authorization(),
                    approved.task(),target,approved.operation(),approved.concurrentLimit());
        if (!java.util.Objects.equals(current,approved)) throw new TaskService.Conflict("TENANT_EXECUTION_CHANGED");
    }

    void checkExecution(Payload payload, String node) throws IOException {
        var request = payload.request();
        if (!java.util.Objects.equals(payload.execution(),nodes.execution(request.taskId,node,request.revision,null)))
            throw new TaskService.Conflict("TENANT_EXECUTION_CHANGED");
    }

    private Payload authenticatedPayload(String key, Command command) throws IOException {
        return Model.JSON.readValue(readVerifiedPayload(key,command.signature(),command.sealed()),Payload.class);
    }

    Payload verifiedPayload(String key, Command command) throws Exception {
        var payload = authenticatedPayload(key,command);
        var request = payload.request().snapshot();
        if (!commandKey(request.requestId).equals(key) || !command.taskId().equals(request.taskId)
                || !command.requestId().equals(request.requestId) || !command.action().equals(operation(request))) {
            throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        }
        return new Payload(request, payload.actor(),payload.execution(),payload.tenantScope());
    }

    private void place(Value value, Command command, TaskRequest request, Payload payload,
                       ControlStore.Lease current) throws Exception {
        var actor = payload.actor();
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
            var guards = new ArrayList<>(List.of(nodes.finishPlacement(ownership, true), completedConfiguration(command)));
            if (request.delegatedCreation != null) {
                String creator = tasks.appliedTaskCreator(request.taskId);
                if (creator == null || taskCreators == null)
                    throw new TaskService.Conflict("TASK_CREATOR_ACCESS_UNAVAILABLE");
                guards.addAll(taskCreators.open(request.taskId, creator, request.requestId));
            }
            finish(value, command, command.completed(receipt.phase, receipt.code), guards.toArray(Change[]::new));
            return;
        }
        try {
            tasks.pinOwnerRequest(request.requestId);
            checkExecution(payload,current.nodeId);
            var principal = actor.resolve(tasks);
            if (request.delegatedCreation == null) {
                tasks.createWithReservation(request.yaml, request.requestId, principal,
                        task -> nodes.admitTask(task.jobId, directory, current, resources(task), request.requestId));
            } else {
                var input = request.delegatedCreation;
                var connectionGuards = new ArrayList<Change>();
                connectionGuards.add(tasks.guardManagedAccess(principal));
                connectionGuards.add(delegatedConnections.delegatedBindingGuard(input.source()));
                if (!input.source().id().equals(input.target().id()))
                    connectionGuards.add(delegatedConnections.delegatedBindingGuard(input.target()));
                tasks.createDelegatedWithReservation(input, request.requestId, principal, delegatedConnections,
                        task -> nodes.admitTask(task.jobId, directory, current, resources(task),
                                request.requestId, connectionGuards));
            }
        } catch (SecurityException denied) {
            finish(value, command, command.completed("REJECTED", "AUTHORIZATION_CHANGED"), nodes.finishPlacement(ownership, false));
        } catch (IllegalArgumentException invalid) {
            finish(value, command, command.completed("REJECTED", TaskService.safeCode(invalid)), nodes.finishPlacement(ownership, false));
        } catch (TaskService.Conflict rejected) {
            if (!"OWNER_RECEIPT_CAPACITY".equals(rejected.getMessage())) {
                finish(value, command, command.completed("REJECTED", rejected.getMessage()), nodes.finishPlacement(ownership, false));
            }
        } catch (IllegalStateException invalid) {
            if (request.delegatedCreation == null) throw invalid;
            String code = TaskService.safeCode(invalid);
            if ("CONTROL_FAILED".equals(code)) throw invalid;
            finish(value, command, command.completed("REJECTED", code), nodes.finishPlacement(ownership, false));
        }
    }

    private Change completedConfiguration(Command command) throws Exception {
        String key = configurationKey(command.taskId());
        return configurationChange(key, store.value(key), command.node(), tasks.ratisConfiguration(command.taskId()));
    }

    boolean finish(Value entry, Command prior, Command next, Change... guards) throws IOException {
        return finish(entry,prior,next,null,guards);
    }

    boolean finish(Value entry,Command prior,Command next,RatisControlStore.ResourcePlan resources,Change... guards)throws IOException{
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
        if (tenantSlots && TenantTaskSlots.tracked(prior.action()) && !"CONTROL_PAYLOAD_INVALID".equals(next.code())) {
            var scope = authenticatedPayload(key,prior).execution();
            var action = TenantTaskSlots.settlement(tasks,scope,prior.action(),next.phase());
            TenantTaskSlots.ratis(store,changes,scope,action,prior.requestId(),next.phase());
        }
        if (!commitAudited(changes, next,resources)) return false;
        tasks.releaseOwnerRequest(prior.requestId());
        return true;
    }

    boolean commitAudited(List<Change> changes, Command command) throws IOException {
        return commitAudited(changes,command,null);
    }

    boolean commitAudited(List<Change> changes,Command command,RatisControlStore.ResourcePlan resources)throws IOException{
        var event = new AuditStore.Event();
        event.kind = switch (command.phase()) {
            case "QUEUED" -> "RATIS_COMMAND_ADMITTED";
            case "ACCEPTED" -> "RATIS_COMMAND_ACCEPTED";
            default -> "RATIS_COMMAND_FINISHED";
        };
        event.actorId = command.actorId();
        event.actorRole = command.actorRole();
        event.rememberActorName(tasks.auditActorName(command.actorId()));
        event.taskId = command.taskId();
        event.subjectId = command.node();
        event.action = command.action();
        event.code = command.code();
        event.status = command.phase();
        event.clientRequestHash = AuditStore.hash(command.requestId());
        event.operationHash = event.clientRequestHash;
        var audited = new ArrayList<>(changes);
        audited.addAll(audit.append(event));
        if(resources==null)return commit(audited.toArray(Change[]::new));
        return store.mutate(new Mutation(UUID.randomUUID(),audited,resources)).status()==Status.APPLIED;
    }

    String payloadSignature(String content) {
        return cipher.signature(content);
    }

    String readVerifiedPayload(String key, String signature, String envelope) throws IOException {
        String content = readPayload(key, signature, envelope);
        if (!cipher.matches(content, signature)) throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        return content;
    }

    void requireIdleWorkspaceMetrics(String task) throws IOException {
        if (!empty(store.value(activeKey(task))) || !empty(store.value(cancellationKey(task)))) {
            throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
        }
    }

    String sealWorkspaceMetricsReply(String key, String content) {
        // A full month of hourly gauges fits inline after base64 encoding, under the 256 KiB slot value cap.
        if (content.getBytes(StandardCharsets.UTF_8).length > 160 * 1024) {
            throw new TaskService.Conflict("WORKSPACE_METRICS_UNAVAILABLE");
        }
        return cipher.seal(key, content);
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
                fixedMessageRoutes ? Boolean.TRUE : null, bootstrapTenant ? Boolean.TRUE : null);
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

    static String commandKey(String id) {
        if (id == null || !id.matches("[A-Za-z0-9_-]{8,128}")) {
            throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
        }
        return "commands/entries/" + AuditStore.hash(id);
    }

    private static String inboxKey(String node) {
        return "commands/inbox/" + node;
    }

    static String configurationKey(String task) {
        return CONFIGURATION_PREFIX + AuditStore.hash(task);
    }

    static String activeKey(String task) {
        return "commands/active/" + AuditStore.hash(task);
    }

    static String cancellationKey(String task) {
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

    static String encode(Object value) throws IOException {
        return Model.JSON.writeValueAsString(value);
    }

    static <T> T decode(Value value, Class<T> type) throws IOException {
        return value.revision() == 0 ? null : Model.JSON.readValue(value.value(), type);
    }

    private static Inbox inbox(Value value) throws IOException {
        return value.revision() == 0 ? new Inbox(List.of()) : decode(value, Inbox.class);
    }

    @Override
    public void close() {
        if (failoverExecutor != null) failoverExecutor.shutdownNow();
        executor.shutdownNow();
    }
}

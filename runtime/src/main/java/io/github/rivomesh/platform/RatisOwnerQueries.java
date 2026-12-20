package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.PreparedMessageTargets;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Logger;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Short-lived owner requests and fenced workspace writes run outside the task command queue. */
final class RatisOwnerQueries implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(RatisOwnerQueries.class.getName());
    private static final long TIMEOUT_MILLIS = 8_000;
    private static final long MESSAGE_EVIDENCE_TIMEOUT_MILLIS = 25_000;
    static final long CONNECTION_PROBE_TIMEOUT_MILLIS = 16_000;
    private static final long CONFIG_PREVIEW_DATABASE_MILLIS = 4_000;
    private static final long CONFIG_PREVIEW_REPLY_RESERVE_MILLIS = 1_500;
    private static final int CATALOG_REPLY_BYTES = 56 * 1024;
    private static final long MAJORITY_POLL_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final int PAGE = 12;

    record Result(String outcome, String signature, String sealed) {}
    @FunctionalInterface
    interface ConnectionProbe {
        Map<String, Object> run(String id, String revision, ConnectionRegistry.Role role, String executor,
                                AccessControl.Principal actor, ConnectionRegistry.ProbeGuard guard) throws IOException;
    }
    @FunctionalInterface
    interface ConnectionBrowse {
        ConnectionExplorer.Page run(String id, String revision, ConnectionRegistry.Role role, String executor,
                                    ConnectionExplorer.BrowseSelection selection,
                                    ConnectionRegistry.ProbeGuard guard) throws IOException;
    }
    @FunctionalInterface
    interface DraftPreflight {
        Map<String, Object> run(com.fasterxml.jackson.databind.JsonNode document, AccessControl.Principal actor,
                                String executor) throws Exception;
    }
    @FunctionalInterface
    interface FilePreview {
        NativeSqlWorkspace.Tabular run(String id, String revision, String sql,
                                       ConnectionRegistry.ProbeGuard guard) throws IOException;
    }
    record Slot(String id, String task, String directory, long expiresAt, String signature, String sealed, Result result) {
        boolean pending(long now) {
            return result == null && expiresAt > now;
        }

        Slot completed(Result reply) {
            return new Slot(id, task, directory, expiresAt, signature, sealed, reply);
        }
    }

    private final TaskService tasks;
    private final LocalTaskPlane local;
    private final RatisNodeDirectory nodes;
    private final RatisTaskCommands commands;
    private final RatisControlStore store;
    private final String directory;
    private final Supplier<ControlStore.Lease> lease;
    private final Semaphore waitSlot = new Semaphore(1);
    private final Semaphore connectionWaitSlot = new Semaphore(1);
    // Background inbox refreshes must never occupy the interactive connection slot.
    private final Semaphore noticeWaitSlot = new Semaphore(1, true);
    private final ConnectionProbe connectionProbe;
    private final ConnectionBrowse connectionBrowse;
    private final DraftPreflight draftPreflight;
    private final FilePreview filePreview;
    private final WorkspaceWrites workspaceWrites;
    private final RatisWorkspaceWriteRoutes workspaceWriteRoutes;
    private final ThreadPoolExecutor probeExecutor = new ThreadPoolExecutor(0, 1, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), work -> {
                var thread = new Thread(work, "rivomesh-ratis-connection-probe");
                thread.setDaemon(true);
                return thread;
            });
    private final ThreadPoolExecutor configurationPreviews = new ThreadPoolExecutor(0, 1, 15, TimeUnit.SECONDS,
            new SynchronousQueue<>(), work -> {
                var thread = new Thread(work, "rivomesh-ratis-configuration-preview");
                thread.setDaemon(true);
                return thread;
            });
    private final ScheduledExecutorService executor;
    private String cursor = "";
    private String majorityCursor = "";
    private long nextMajorityPoll = System.nanoTime();

    private final ConnectionRegistry tenantConnections;

    RatisOwnerQueries(TaskService tasks, RatisNodeDirectory nodes, RatisTaskCommands commands,
                      String directory, Supplier<ControlStore.Lease> lease, ConnectionProbe connectionProbe,
                      ConnectionBrowse connectionBrowse, DraftPreflight draftPreflight,
                      FilePreview filePreview, ConnectionRegistry tenantConnections, WorkspaceWrites workspaceWrites, RatisWorkspaceWriteRoutes workspaceWriteRoutes) {
        this.tasks = tasks;
        this.tenantConnections = tenantConnections;
        local = new LocalTaskPlane(tasks);
        this.nodes = nodes;
        this.commands = commands;
        store = nodes.controlStore();
        this.directory = directory;
        this.lease = lease;
        this.connectionProbe = connectionProbe;
        this.connectionBrowse = connectionBrowse;
        this.draftPreflight = draftPreflight;
        this.filePreview = filePreview;
        this.workspaceWrites = workspaceWrites;
        this.workspaceWriteRoutes = workspaceWriteRoutes;
        executor = Executors.newSingleThreadScheduledExecutor(work -> {
            var thread = new Thread(work, "rivomesh-ratis-owner-query");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::poll, 0, 200, TimeUnit.MILLISECONDS);
    }

    Map<String, Object> probeConnection(String id, ConnectionRegistry.ProbeRequest probe,
                                         AccessControl.Principal actor) throws Exception {
        var request = TaskRequest.of(TaskRequest.Kind.CONNECTION_PROBE, id);
        request.revision = probe.revision();
        request.connectionProbeRole = probe.role();
        return nodeReview(request, probe.executorNodeId(), actor);
    }

    Map<String, Object> browseConnection(String id, String revision, ConnectionRegistry.Role role, String target,
                                          ConnectionExplorer.BrowseSelection selection,
                                          AccessControl.Principal actor) throws Exception {
        var request = TaskRequest.of(TaskRequest.Kind.CONNECTION_BROWSE, id);
        request.revision = revision;
        request.connectionProbeRole = role;
        request.connectionBrowse = selection;
        return nodeReview(request, target, actor);
    }

    Map<String, Object> previewDraft(com.fasterxml.jackson.databind.JsonNode document, String executor,
                                     AccessControl.Principal actor) throws Exception {
        String id = document.path("config").path("pipelineId").textValue();
        if (id == null) throw new IllegalArgumentException("DRAFT_PREFLIGHT_INVALID");
        if (!tasks.currentPrincipal(actor).task(id)) throw new SecurityException("FORBIDDEN");
        var request = TaskRequest.of(TaskRequest.Kind.DRAFT_CONFIG_PREVIEW, id);
        request.document = document;
        return nodeReview(request, executor, actor);
    }

    Optional<WorkspaceSqlDetail> auditSqlDetail(WorkspaceSqlDetail.Origin origin, AccessControl.Principal actor)
            throws AuditStore.Unavailable {
        String target = origin.nodeId();
        var principal = nodeReviewPrincipal(actor, target, TaskRequest.Kind.AUDIT_SQL_DETAIL, origin.eventId());
        if (target.equals(lease.get().nodeId)) return tasks.workspaceSqlDetail(origin, principal);

        try {
            var recipient = RatisReplyRecipient.create();
            var request = TaskRequest.of(TaskRequest.Kind.AUDIT_SQL_DETAIL, origin.eventId());
            request.workspaceSqlOrigin = origin;
            request.workspaceSqlRecipient = RatisReplyRecipient.encode(recipient);
            var value = nodeReview(request, target, principal);
            if (value.isEmpty()) return Optional.empty();
            return Optional.of(Model.JSON.convertValue(value, RatisAuditSqlReply.class).open(origin, recipient));
        } catch (SecurityException | TaskService.Conflict rejected) {
            throw rejected;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new TaskService.Conflict("AUDIT_SQL_ORIGIN_UNAVAILABLE");
        } catch (IllegalArgumentException incompatible) {
            throw new TaskService.Conflict("AUDIT_SQL_ORIGIN_UNAVAILABLE");
        } catch (Exception failed) {
            throw new AuditStore.Unavailable(failed);
        }
    }

    com.fasterxml.jackson.databind.JsonNode workspaceWrite(String connection, WorkspaceWriteRequest operation,
                                                          AccessControl.Principal actor) throws Exception {
        var owner = workspaceWriteRoutes.owner(connection);
        if (owner == null) throw new TaskService.Conflict("WORKSPACE_WRITE_OWNER_REQUIRED");
        if (operation.grid()) workspaceWriteRoutes.planRoute(connection);
        var request = TaskRequest.of(TaskRequest.Kind.WORKSPACE_WRITE, connection);
        var recipient = RatisReplyRecipient.create();
        request.workspaceWrite = operation;
        request.workspaceWriteRecipient = RatisReplyRecipient.encode(recipient);
        var result = nodeReview(request, owner.nodeId(), actor);
        var reply = Model.JSON.convertValue(result, RatisReplyRecipient.Sealed.class);
        return Model.JSON.readTree(reply.open("ratis-workspace-write", workspaceReplyBinding(request), recipient));
    }

    com.fasterxml.jackson.databind.JsonNode filePreview(String connection, String revision, String sql, String target,
                                                        AccessControl.Principal actor) throws Exception {
        return filePreview(connection, revision, sql, target, actor, 0);
    }

    com.fasterxml.jackson.databind.JsonNode filePreview(String connection, String revision, String sql, String target,
                                                        AccessControl.Principal actor, long queuedMillis) throws Exception {
        var request = TaskRequest.of(TaskRequest.Kind.WORKSPACE_FILE_PREVIEW, connection);
        request.revision = revision;
        var recipient = RatisReplyRecipient.create();
        request.filePreview = new TaskRequest.FilePreview(sql, RatisReplyRecipient.encode(recipient));
        var result = nodeReview(request, target, actor, queuedMillis);
        var reply = Model.JSON.convertValue(result, RatisReplyRecipient.Sealed.class);
        return Model.JSON.readTree(reply.open("ratis-workspace-file-preview", workspaceReplyBinding(request), recipient));
    }

    private static String workspaceReplyBinding(TaskRequest request) throws IOException {
        return AuditStore.hash(Model.JSON.writeValueAsString(request));
    }

    private RatisNodeDirectory.ProbeExecutor reviewExecutor(TaskRequest request, String target) throws IOException {
        return switch (request.kind) {
            case AUDIT_SQL_DETAIL -> nodes.auditDetailExecutor(target);
            case WORKSPACE_FILE_PREVIEW -> nodes.filePreviewExecutor(target);
            case WORKSPACE_WRITE -> {
                if (workspaceWriteRoutes == null) throw new TaskService.Conflict("WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE");
                var current = workspaceWriteRoutes.executor(request.taskId);
                if (!target.equals(current.nodeId())) throw new TaskService.Conflict("WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE");
                yield current;
            }
            default -> nodes.connectionProbeExecutor(target);
        };
    }

    private static String nodeReviewUnavailable(TaskRequest request) {
        return switch (request.kind) {
            case AUDIT_SQL_DETAIL -> "AUDIT_SQL_ORIGIN_UNAVAILABLE";
            case WORKSPACE_WRITE -> "WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE";
            case WORKSPACE_FILE_PREVIEW -> "FILE_PREVIEW_EXECUTOR_UNAVAILABLE";
            default -> "CONNECTION_EXECUTOR_UNAVAILABLE";
        };
    }

    private static String nodeReviewTimeout(TaskRequest request) {
        return switch (request.kind) {
            case AUDIT_SQL_DETAIL -> "AUDIT_SQL_ORIGIN_TIMEOUT";
            case WORKSPACE_WRITE -> "WORKSPACE_WRITE_ROUTING_TIMEOUT";
            case WORKSPACE_FILE_PREVIEW -> "FILE_PREVIEW_EXECUTOR_TIMEOUT";
            default -> "CONNECTION_EXECUTOR_TIMEOUT";
        };
    }

    private Map<String, Object> nodeReview(TaskRequest request, String target, AccessControl.Principal actor)
            throws Exception {
        return nodeReview(request, target, actor, 0);
    }

    private Map<String, Object> nodeReview(TaskRequest request, String target, AccessControl.Principal actor,
                                           long queuedMillis) throws Exception {
        var principal = nodeReviewPrincipal(actor, target, request.kind, request.taskId);
        commands.confirmPolicy();
        request.connectionProbeExecutor = reviewExecutor(request, target);
        request.validate();
        var scope = request.connectionProbeExecutor;
        boolean notices = request.kind == TaskRequest.Kind.WORKSPACE_WRITE
                && request.workspaceWrite.kind() == WorkspaceWriteRequest.Kind.NOTICES;
        var slot = notices ? noticeWaitSlot : connectionWaitSlot;
        if (!(notices ? slot.tryAcquire(4, TimeUnit.SECONDS) : slot.tryAcquire()))
            throw new TaskService.Conflict(nodeReviewCapacity(request));
        try {
            if (queuedMillis == 0 && target.equals(lease.get().nodeId)) {
                return executeNodeReview(request, principal, System.currentTimeMillis() + CONNECTION_PROBE_TIMEOUT_MILLIS);
            }
            var result = submitAndAwait(target, scope.directory(), request, principal,
                    queuedMillis == 0 ? CONNECTION_PROBE_TIMEOUT_MILLIS : queuedMillis);
            nodeReviewPrincipal(principal, target, request.kind, request.taskId);
            requireReviewRegistration(request, scope);
            return verifyNodeReviewResult(request, result);
        } finally {
            slot.release();
        }
    }

    private static boolean isNodeReview(TaskRequest request) {
        return request.kind == TaskRequest.Kind.CONNECTION_PROBE || request.kind == TaskRequest.Kind.CONNECTION_BROWSE
                || request.kind == TaskRequest.Kind.DRAFT_CONFIG_PREVIEW || request.kind == TaskRequest.Kind.AUDIT_SQL_DETAIL
                || request.kind == TaskRequest.Kind.WORKSPACE_WRITE || request.kind == TaskRequest.Kind.WORKSPACE_FILE_PREVIEW;
    }

    private static String nodeReviewCapacity(TaskRequest request) {
        return switch (request.kind) {
            case CONNECTION_BROWSE -> "CONNECTION_EXPLORER_BUSY";
            case DRAFT_CONFIG_PREVIEW -> "MAPPING_PREVIEW_BUSY";
            case AUDIT_SQL_DETAIL -> "AUDIT_SQL_DETAIL_BUSY";
            case WORKSPACE_WRITE -> "WORKSPACE_WRITE_BUSY";
            case WORKSPACE_FILE_PREVIEW -> "FILE_PREVIEW_BUSY";
            default -> "CONNECTION_PROBE_BUSY";
        };
    }

    private AccessControl.Principal nodeReviewPrincipal(AccessControl.Principal actor, String target, TaskRequest.Kind kind,
                                                        String subject) {
        var current = tasks.currentPrincipal(actor);
        boolean allowed = switch (kind) {
            // The saved-connection probe checks explicit grants and creator access against the registry.
            case CONNECTION_PROBE -> true;
            case AUDIT_SQL_DETAIL -> {
                tasks.sqlDetailScope(current);
                yield true;
            }
            case WORKSPACE_WRITE -> current.administers() || current.workspaceWriteScope().contains(subject);
            case WORKSPACE_FILE_PREVIEW -> current.administers() || current.readableConnections.contains(subject);
            default -> current.administers();
        };
        if (!allowed || target == null || !current.node(target)) throw new SecurityException("FORBIDDEN");
        return current;
    }

    private void requireReviewRegistration(TaskRequest request, RatisNodeDirectory.ProbeExecutor expected) throws IOException {
        if (!expected.equals(reviewExecutor(request, expected.nodeId())))
            throw new TaskService.Conflict(nodeReviewUnavailable(request));
    }

    private Map<String, Object> executeNodeReview(TaskRequest request, AccessControl.Principal actor,
                                                       long expiresAt) throws Exception {
        boolean browse = request.kind == TaskRequest.Kind.CONNECTION_BROWSE;
        boolean draft = request.kind == TaskRequest.Kind.DRAFT_CONFIG_PREVIEW;
        boolean auditDetail = request.kind == TaskRequest.Kind.AUDIT_SQL_DETAIL;
        boolean write = request.kind == TaskRequest.Kind.WORKSPACE_WRITE;
        boolean file = request.kind == TaskRequest.Kind.WORKSPACE_FILE_PREVIEW;
        boolean available = switch (request.kind) {
            case WORKSPACE_WRITE -> workspaceWrites != null && workspaceWriteRoutes != null;
            case WORKSPACE_FILE_PREVIEW -> filePreview != null;
            case AUDIT_SQL_DETAIL -> true;
            case DRAFT_CONFIG_PREVIEW -> draftPreflight != null;
            case CONNECTION_BROWSE -> connectionBrowse != null;
            default -> connectionProbe != null;
        };
        if (!available)
            throw new TaskService.Conflict(nodeReviewUnavailable(request));
        var scope = request.connectionProbeExecutor;
        ConnectionRegistry.ProbeGuard guard = () -> {
            if (System.currentTimeMillis() >= expiresAt) throw new TaskService.Conflict(nodeReviewTimeout(request));
            nodeReviewPrincipal(actor, scope.nodeId(), request.kind, request.taskId);
            var current = lease.get();
            if (!scope.nodeId().equals(current.nodeId) || !scope.directory().equals(directory)
                    || !scope.incarnation().equals(current.incarnation) || scope.epoch() != current.epoch)
                throw new TaskService.Conflict(nodeReviewUnavailable(request));
            requireReviewRegistration(request, scope);
        };
        Map<String, Object> result;
        if (write) {
            var operation = request.workspaceWrite;
            ConnectionRegistry.ProbeGuard executionGuard = guard;
            if (operation.grid()) {
                var proof = workspaceWriteRoutes.planRoute(request.taskId);
                executionGuard = () -> {
                    workspaceWriteRoutes.checkPlanRoute(request.taskId,proof);
                    guard.check();
                };
            } else if (operation.kind()==WorkspaceWriteRequest.Kind.DECIDE
                    && ("APPROVE".equals(operation.input().path("action").asText())
                        || "EXECUTE".equals(operation.input().path("action").asText()))) {
                guard.check();
                var receipt = workspaceWrites.intent(request.taskId,operation.reference(),actor);
                if (receipt.plan()!=null) {
                    var proof = workspaceWriteRoutes.planRoute(request.taskId);
                    executionGuard = () -> {
                        workspaceWriteRoutes.checkPlanRoute(request.taskId,proof);
                        guard.check();
                    };
                }
            }
            var value = operation.run(workspaceWrites,request.taskId,actor,executionGuard);
            result = Model.JSON.convertValue(RatisReplyRecipient.Sealed.seal("ratis-workspace-write",
                    workspaceReplyBinding(request), Model.JSON.writeValueAsString(value), request.workspaceWriteRecipient),
                    new com.fasterxml.jackson.core.type.TypeReference<>() {});
        } else if (file) {
            var value = filePreview.run(request.taskId, request.revision, request.filePreview.sql(), guard);
            result = Model.JSON.convertValue(RatisReplyRecipient.Sealed.seal("ratis-workspace-file-preview",
                    workspaceReplyBinding(request), Model.JSON.writeValueAsString(value), request.filePreview.recipient()),
                    new com.fasterxml.jackson.core.type.TypeReference<>() {});
        } else if (auditDetail) {
            guard.check();
            var detail = tasks.workspaceSqlDetail(request.workspaceSqlOrigin, actor);
            result = detail.isEmpty() ? Map.of() : Model.JSON.convertValue(
                    RatisAuditSqlReply.seal(detail.get(), request.workspaceSqlOrigin, request.workspaceSqlRecipient),
                    new com.fasterxml.jackson.core.type.TypeReference<>() {});
        } else if (draft) {
            guard.check();
            result = draftPreflight.run(request.document, actor, scope.nodeId());
        } else if (browse) {
            var page = connectionBrowse.run(request.taskId, request.revision, request.connectionProbeRole,
                    scope.nodeId(), request.connectionBrowse, guard);
            result = Model.JSON.convertValue(page, new com.fasterxml.jackson.core.type.TypeReference<>() {});
        } else {
            result = connectionProbe.run(request.taskId, request.revision, request.connectionProbeRole, scope.nodeId(), actor, guard);
        }
        guard.check();
        return verifyNodeReviewResult(request, result);
    }

    private static Map<String, Object> verifyNodeReviewResult(TaskRequest request, Map<String, Object> value) {
        if (request.kind == TaskRequest.Kind.AUDIT_SQL_DETAIL || request.kind == TaskRequest.Kind.WORKSPACE_WRITE
                || request.kind == TaskRequest.Kind.WORKSPACE_FILE_PREVIEW) return value;
        if (request.kind == TaskRequest.Kind.DRAFT_CONFIG_PREVIEW) {
            if (!request.connectionProbeExecutor.nodeId().equals(value.get("nodeId")) || !value.containsKey("projectionPreview"))
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            return value;
        }
        if (request.kind == TaskRequest.Kind.CONNECTION_BROWSE) {
            var page = Model.JSON.convertValue(value, ConnectionExplorer.Page.class);
            if (!request.revision.equals(page.revision()) || !request.connectionProbeExecutor.nodeId().equals(page.nodeId())
                    || page.kind() == null || page.items() == null || page.items().size() > request.connectionBrowse.limit())
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            var selection = request.connectionBrowse;
            var relation = page.relation();
            if (selection.format() == null ? relation != null
                    : relation == null || relation.format() != selection.format() || !page.items().isEmpty()
                    || !Objects.equals(relation.catalog(), selection.catalog())
                    || !Objects.equals(relation.nativeSchema(), selection.schema())
                    || !Objects.equals(relation.table(), selection.table()))
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            // Rebuild the response from the catalogue type, which has no row payload.
            return Model.JSON.convertValue(page, new com.fasterxml.jackson.core.type.TypeReference<>() {});
        }
        var result = Model.JSON.valueToTree(value);
        var observed = result.path("lastTest");
        var role = request.connectionProbeRole;
        if (!request.taskId.equals(result.path("id").asText()) || !request.revision.equals(result.path("revision").asText())
                || !request.revision.equals(observed.path("revision").asText())
                || !request.connectionProbeExecutor.nodeId().equals(observed.path("nodeId").asText())
                || (role == null ? observed.hasNonNull("role") : !role.name().equals(observed.path("role").asText())))
            throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        return value;
    }

    private static boolean supported(TaskRequest request) {
        return switch (request.kind) {
            case VIEW, CONFIG_HISTORY, CONFIG_PREVIEW, CONFIG_BACKUP, NODE_RECOVERY_BUNDLE, RESTORE_PREVIEW, DIAGNOSTICS, DIAGNOSTIC_BUNDLE, STRUCTURE,
                    FAILURE_EVIDENCE_SUMMARY, FAILURE_EVIDENCE_EVENTS, SKIP_PLAN, SKIP_PLANS, GAPS, GAP_VERIFICATION,
                    CORRECTION_SCHEMA, CORRECTION_PREVIEW, CAPTURE_RECOVERY, CAPTURE_EXCLUSIONS,
                    VALIDATION_REPORTS, VALIDATION_REPORT, VALIDATION_STORAGE, VALIDATION_DIFFERENCES, REPAIR_PLAN,
                    SOURCE_DDL_REVIEW, DESTINATION_RECEIPT,
                    MESSAGE_NOTICE_PLAN, MESSAGE_PUBLICATION_RECEIPT, TASK_METRICS, NODE_METRICS, TASK_METRICS_FRAGMENT,
                    NODE_DIAGNOSTICS, NODE_DIAGNOSTICS_CLEANUP, DIAGNOSTICS_CLEANUP -> true;
            default -> false;
        };
    }

    private static boolean tenantObservation(TaskRequest request) {
        return switch (request.kind) {
            case VIEW, TASK_METRICS, DIAGNOSTICS, CONFIGURATION, CONFIG_HISTORY, CONFIG_PREVIEW,
                    STRUCTURE, CAPTURE_RECOVERY, CAPTURE_EXCLUSIONS, SOURCE_DDL_REVIEW,
                    VALIDATION_REPORTS, VALIDATION_REPORT, VALIDATION_DIFFERENCES, REPAIR_PLAN,
                    FAILURE_EVIDENCE_SUMMARY, FAILURE_EVIDENCE_EVENTS, SKIP_PLAN, SKIP_PLANS, GAPS, GAP_VERIFICATION -> true;
            default -> false;
        };
    }

    private Map<String,Object> observeTenant(TaskRequest request,AccessControl.Principal actor) throws Exception {
        var scope = actor.tenantScope;
        if (!tenantObservation(request) || scope == null || request.workspacePriorAssignment != null)
            throw new SecurityException("FORBIDDEN");
        request.validate();
        if (request.kind == TaskRequest.Kind.VIEW)
            return new java.util.LinkedHashMap<>(tasks.tenantTasks(actor,scope.login(),scope.tenant(),scope.revision(),request.taskId));
        return switch (request.kind) {
            case STRUCTURE, CAPTURE_RECOVERY, CAPTURE_EXCLUSIONS, SOURCE_DDL_REVIEW ->
                    tasks.tenantRecovery(actor,scope,request,tenantConnections,request.quickReview);
            case CONFIGURATION -> tasks.tenantBindingEditor(actor,scope,request.taskId);
            case CONFIG_HISTORY -> tasks.tenantConfiguration(actor,scope,request.taskId,request.cursor,tenantConnections);
            case VALIDATION_REPORTS, VALIDATION_REPORT, VALIDATION_DIFFERENCES, REPAIR_PLAN ->
                    tasks.tenantValidation(actor,scope,request,tenantConnections);
            case TASK_METRICS, DIAGNOSTICS -> tasks.tenantTaskTelemetry(actor,scope,request,tenantConnections);
            default -> tasks.tenantRecoveryRead(actor,scope,request,tenantConnections);
        };
    }

    Map<String, Object> query(TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        if (supplied.kind==TaskRequest.Kind.CONFIGURATION ? actor.tenantScope==null : !supported(supplied)) return null;
        if (supplied.kind == TaskRequest.Kind.TASK_METRICS_FRAGMENT) throw new IllegalArgumentException("REQUEST_INVALID");
        var request = supplied.snapshot();
        var principal = tasks.currentPrincipal(actor);
        if (principal.tenantScope != null && (!tenantObservation(request) || request.workspacePriorAssignment != null))
            throw new SecurityException("FORBIDDEN");
        if (principal.tenantScope == null && request.admin() && !principal.administers()) throw new SecurityException("FORBIDDEN");
        if (request.kind != TaskRequest.Kind.NODE_RECOVERY_BUNDLE && request.kind != TaskRequest.Kind.NODE_METRICS
                && !request.nodeDiagnostics() && !principal.task(request.taskId)) {
            throw new NoSuchElementException("TASK_NOT_FOUND");
        }
        var current = lease.get();
        try {
            commands.confirmPolicy();
            if (request.kind == TaskRequest.Kind.NODE_METRICS || request.nodeDiagnostics())
                return nodeObservation(request, principal, current);
            if (request.kind == TaskRequest.Kind.NODE_RECOVERY_BUNDLE) {
                if (!principal.node(request.taskId) || request.backupKey == null) throw new SecurityException("FORBIDDEN");
                String backupKey = request.backupKey;
                tasks.requireIndependentBackupKey(backupKey);
                var destination = nodes.liveRecoveryDirectory(request.taskId);
                if (request.taskId.equals(current.nodeId)) return exportNode(request, principal, current);
                if (!waitSlot.tryAcquire()) throw new TaskService.Conflict("OWNER_QUERY_CAPACITY");
                try {
                    var recipient = RatisNodeRecoveryBundle.newRecipient();
                    request.nodeRecoveryRecipient = java.util.Base64.getEncoder().encodeToString(recipient.getPublic().getEncoded());
                    request.backupKey = null;
                    var archive = submitAndAwait(request.taskId, destination, request, principal);
                    if (!destination.equals(nodes.liveRecoveryDirectory(request.taskId))) throw new ControlStore.Fenced();
                    return RatisNodeRecoveryBundle.sealForUser(archive, recipient, backupKey, request.taskId, destination);
                } finally {
                    waitSlot.release();
                }
            }
            if (principal.tenantScope == null && request.kind == TaskRequest.Kind.FAILURE_EVIDENCE_SUMMARY) {
                var saved = commands.failureSummary(request.taskId, request.reference, principal);
                if (saved != null) return saved;
            }
            var ownership = ownership(request.taskId, current);
            boolean metrics = request.kind == TaskRequest.Kind.TASK_METRICS;
            if (ownership == null) {
                if (metrics) throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
                return null;
            }
            var owner = ownership.owner();
            if (!principal.node(owner.nodeId())) throw new NoSuchElementException("TASK_NOT_FOUND");
            if (owner.placement() != null) throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
            if (metrics) {
                request.workspaceOwnerRevision = ownership.revision();
                commands.requireIdleWorkspaceMetrics(request.taskId);
                if (request.workspacePriorAssignment != null) return priorMetrics(request, principal, current, ownership);
            }
            boolean messageEvidence = messageEvidence(request);
            if (messageEvidence) {
                if (request.noticePredecessor != null) throw new IllegalArgumentException(MessageRecoveryV1.NOTICE_REQUEST_INVALID);
                if (owner.transfer() != null && !owner.transfer().complete()) {
                    throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                }
                request.noticePredecessor = commands.messageRecovery().noticePredecessor(request, owner, principal);
            }
            if (owner.nodeId().equals(current.nodeId) && owner.directoryId().equals(directory)) {
                if (principal.tenantScope != null) {
                    nodes.execution(request.taskId,current.nodeId,request.revision,null);
                    if (request.kind == TaskRequest.Kind.CONFIG_PREVIEW)
                        return executeConfigurationPreview(request,principal,ownership,System.currentTimeMillis()+previewTimeout(request));
                    var result = observeTenant(request,principal);
                    if (metrics) return checkedWorkspaceMetrics(request,principal,result);
                    return result;
                }
                if (messageEvidence) return checkedMessageEvidence(request, principal);
                if (request.kind == TaskRequest.Kind.CONFIG_PREVIEW)
                    return executeConfigurationPreview(request, principal, ownership,
                            System.currentTimeMillis() + previewTimeout(request));
                if (metrics) {
                    requireMetricsOwnership(request, ownership);
                    return describePriorAssignments(checkedWorkspaceMetrics(request, principal, local.invoke(request, principal)),
                            ownership.owner(), tasks.currentPrincipal(principal));
                }
                return request.kind == TaskRequest.Kind.VIEW ? withOwner(local.invoke(request, principal), owner) : null;
            }
            if ((owner.transfer() != null && !owner.transfer().complete()) || !nodes.registered(owner)) {
                throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
            }
            if (!waitSlot.tryAcquire()) throw new TaskService.Conflict("OWNER_QUERY_CAPACITY");
            try {
                var response = submitAndAwait(owner.nodeId(), owner.directoryId(), request, principal);
                if (metrics) return describePriorAssignments(checkedWorkspaceMetrics(request, principal, response),
                        ownership.owner(), tasks.currentPrincipal(principal));
                if (request.kind == TaskRequest.Kind.CONFIG_PREVIEW) requirePreviewOwnership(request, ownership);
                return request.kind == TaskRequest.Kind.VIEW ? withOwner(response, owner) : response;
            } finally {
                waitSlot.release();
            }
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    private Map<String, Object> executeConfigurationPreview(TaskRequest request, AccessControl.Principal principal,
                                                              RatisNodeDirectory.Ownership ownership,long expiresAt) throws Exception {
        requirePreviewOwnership(request, ownership);
        long remaining = Math.max(0, expiresAt - System.currentTimeMillis() - CONFIG_PREVIEW_REPLY_RESERVE_MILLIS);
        long productWindow = preparedReviewWindow(request);
        long budget = Math.min(remaining, productWindow > 0
                ? productWindow - CONFIG_PREVIEW_REPLY_RESERVE_MILLIS : CONFIG_PREVIEW_DATABASE_MILLIS);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budget);
        Map<String,Object> preview;
        if (principal.tenantScope == null) preview = local.invoke(request,principal,deadline);
        else if (request.document.has("targets") && request.document.path("targets").isArray())
            preview = tasks.sharedTenantTopology(principal,request,tenantConnections,deadline);
        else preview = tasks.sharedTenantConfiguration(principal,request,tenantConnections);
        var result = commands.qualifyMessageAddition(request, preview, deadline);
        result = commands.qualifyFixedMessageTopic(request, result, deadline);
        tasks.currentPrincipal(principal);
        requirePreviewOwnership(request, ownership);
        return result;
    }

    private void requirePreviewOwnership(TaskRequest request,RatisNodeDirectory.Ownership expected) throws IOException {
        var current = ownership(request.taskId, lease.get());
        if (current == null || expected.revision() != current.revision() || !expected.owner().equals(current.owner())
                || current.owner().placement() != null || current.owner().transfer() != null && !current.owner().transfer().complete()
                || !nodes.registered(current.owner())) throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
    }

    private static Map<String, Object> withOwner(Map<String, Object> view, RatisNodeDirectory.TaskOwner owner) {
        view.put("ownerNodeId", owner.nodeId());
        view.put("ownerState", "HEALTHY");
        return view;
    }

    private Map<String, Object> nodeObservation(TaskRequest request, AccessControl.Principal principal,
                                             ControlStore.Lease current) throws Exception {
        if (!principal.node(request.taskId)) throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
        var collector = nodes.nodeMetricsCollector(request.taskId);
        request.workspaceNodeCollector = collector;
        if (request.taskId.equals(current.nodeId)) return executeNodeObservation(request, principal, current);
        if (!waitSlot.tryAcquire()) throw new TaskService.Conflict("OWNER_QUERY_CAPACITY");
        try {
            var result = submitAndAwait(request.taskId, collector.directory(), request, principal);
            verifyNodeMetricsCollector(collector);
            if (!request.taskId.equals(result.get("nodeId")) || !"NODE_LOCAL".equals(result.get("coverage")))
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            return result;
        } finally {
            waitSlot.release();
        }
    }

    private Map<String, Object> executeNodeObservation(TaskRequest request, AccessControl.Principal principal,
                                                    ControlStore.Lease current) throws IOException {
        var collector = request.workspaceNodeCollector;
        if (collector == null || !collector.nodeId().equals(current.nodeId) || !collector.directory().equals(directory)
                || !collector.incarnation().equals(current.incarnation) || collector.epoch() != current.epoch)
            throw new TaskService.Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
        verifyNodeMetricsCollector(collector);
        var result = request.nodeDiagnostics() ? tasks.nodeDiagnostics(request, principal)
                : tasks.nodeWorkspaceHistory(request, principal);
        verifyNodeMetricsCollector(collector);
        return result;
    }

    private void verifyNodeMetricsCollector(WorkspaceMetrics.Collector collector) throws IOException {
        if (!collector.equals(nodes.nodeMetricsCollector(collector.nodeId())))
            throw new TaskService.Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
    }

    private static List<WorkspaceOwnership.Assignment> priorAssignments(RatisNodeDirectory.TaskOwner owner) {
        if (owner.workspaceOwnership() == null) return List.of();
        var assignments = owner.workspaceOwnership().assignments();
        return assignments.subList(0, assignments.size() - 1).reversed();
    }

    private static Map<String, Object> describePriorAssignments(Map<String, Object> response,
                                                                 RatisNodeDirectory.TaskOwner owner, AccessControl.Principal actor) {
        if (owner.workspaceOwnership() == null || !"OWNER_ASSIGNMENT".equals(response.get("seriesProvenance"))) return response;
        var view = new LinkedHashMap<>(response);
        var prior = priorAssignments(owner).stream().filter(item -> actor.node(item.nodeId()))
                .map(item -> Map.of("id", item.id().toString(), "nodeId", item.nodeId())).toList();
        view.put("priorAssignments", prior);
        view.put("earlierAssignmentsOmitted", actor.nodeIds == null && owner.workspaceOwnership().earlierAssignmentsOmitted());
        return view;
    }

    private WorkspaceOwnership.Assignment requirePriorAssignment(TaskRequest request, AccessControl.Principal supplied,
                                                                  ControlStore.Lease current) throws IOException {
        var actor = tasks.currentPrincipal(supplied);
        var ownership = ownership(request.taskId, current);
        requireMetricsOwnership(request, ownership);
        commands.requireIdleWorkspaceMetrics(request.taskId);
        var owner = ownership.owner();
        if (!actor.task(request.taskId) || !actor.node(owner.nodeId())) throw new NoSuchElementException("TASK_NOT_FOUND");
        return priorAssignments(owner).stream().filter(item -> item.id().equals(request.workspacePriorAssignment)
                        && actor.node(item.nodeId())).findFirst()
                .orElseThrow(() -> new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES"));
    }

    private WorkspaceMetrics.Collector priorMetricsCollector(WorkspaceOwnership.Assignment assignment) throws IOException {
        try {
            var collector = nodes.nodeMetricsCollector(assignment.nodeId());
            if (assignment.matches(collector.nodeId(), collector.directory())) return collector;
        } catch (NoSuchElementException missing) {
            // The lineage is authoritative. The old directory may be unavailable or retired.
        }
        throw new TaskService.Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
    }

    private Map<String, Object> priorMetrics(TaskRequest request, AccessControl.Principal principal, ControlStore.Lease current,
                                             RatisNodeDirectory.Ownership ownership) throws Exception {
        var assignment = requirePriorAssignment(request, principal, current);
        var collector = priorMetricsCollector(assignment);
        if (!waitSlot.tryAcquire()) throw new TaskService.Conflict("OWNER_QUERY_CAPACITY");
        try {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS);
            var owner = ownership.owner();
            String partition = resolvePriorMetricsPartition(request, principal, current, owner, deadline);
            var fragment = request.snapshot();
            fragment.kind = TaskRequest.Kind.TASK_METRICS_FRAGMENT;
            fragment.workspaceNodeCollector = collector;
            fragment.workspacePartition = partition;
            var result = collector.nodeId().equals(current.nodeId) ? executePriorMetrics(fragment, principal, current)
                    : submitAndAwait(collector.nodeId(), collector.directory(), fragment, principal, remainingMetricsTime(deadline));
            if (!collector.nodeId().equals(result.get("nodeId")) || !"PRIOR_ASSIGNMENT".equals(result.get("coverage"))
                    || !assignment.id().toString().equals(result.get("assignmentId")))
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            if (!partition.equals(resolvePriorMetricsPartition(request, principal, current, owner, deadline)))
                throw new TaskService.Conflict("REVISION_CHANGED");
            requirePriorAssignment(request, principal, current);
            if (!collector.equals(priorMetricsCollector(assignment)))
                throw new TaskService.Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
            remainingMetricsTime(deadline);
            return result;
        } finally {
            waitSlot.release();
        }
    }

    private String resolvePriorMetricsPartition(TaskRequest request, AccessControl.Principal principal, ControlStore.Lease current,
                                                RatisNodeDirectory.TaskOwner owner, long deadline) throws Exception {
        long time = remainingMetricsTime(deadline);
        var result = owner.nodeId().equals(current.nodeId) && owner.directoryId().equals(directory)
                ? local.invoke(request, principal) : submitAndAwait(owner.nodeId(), owner.directoryId(), request, principal, time);
        var checked = checkedWorkspaceMetrics(request, principal, result);
        if (!(checked.get("priorPartition") instanceof String partition) || !partition.matches("[a-f0-9]{64}"))
            throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        return partition;
    }

    private Map<String, Object> executePriorMetrics(TaskRequest request, AccessControl.Principal principal,
                                                     ControlStore.Lease current) throws IOException {
        request.validate();
        var assignment = requirePriorAssignment(request, principal, current);
        var collector = request.workspaceNodeCollector;
        if (!assignment.matches(current.nodeId, directory) || !collector.incarnation().equals(current.incarnation)
                || collector.epoch() != current.epoch || !collector.equals(priorMetricsCollector(assignment)))
            throw new TaskService.Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
        var result = tasks.priorTaskWorkspaceHistory(request, principal);
        requirePriorAssignment(request, principal, current);
        if (!collector.equals(priorMetricsCollector(assignment)))
            throw new TaskService.Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
        return result;
    }

    private static long remainingMetricsTime(long deadline) {
        long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        if (remaining < 1) throw new TaskService.Conflict("OWNER_QUERY_TIMEOUT");
        return remaining;
    }

    private Map<String, Object> submitAndAwait(String node, String targetDirectory, TaskRequest request,
                                              AccessControl.Principal principal) throws Exception {
        return submitAndAwait(node, targetDirectory, request, principal, Long.MAX_VALUE);
    }

    private Map<String, Object> submitAndAwait(String node, String targetDirectory, TaskRequest request,
                                              AccessControl.Principal principal, long timeLimit) throws Exception {
        boolean probe = isNodeReview(request);
        String subject = switch (request.kind) {
            case NODE_RECOVERY_BUNDLE -> "node/" + request.taskId;
            case TASK_METRICS -> (request.workspacePriorAssignment == null ? "metrics/" : "metrics/scope/") + request.taskId;
            case TASK_METRICS_FRAGMENT -> "metrics/prior/" + request.taskId;
            case NODE_METRICS -> "metrics/node/" + request.taskId;
            case NODE_DIAGNOSTICS, NODE_DIAGNOSTICS_CLEANUP -> "diagnostics/node/" + request.taskId;
            default -> request.taskId;
        };
        String key = probe ? connectionProbeKey(node) : request.kind == TaskRequest.Kind.CONFIG_PREVIEW
                ? configurationPreviewPrefix(node) + AuditStore.hash(subject) : prefix(node) + AuditStore.hash(subject);
        String capacity = probe ? nodeReviewCapacity(request) : "OWNER_QUERY_CAPACITY";
        Value before = store.value(key);
        var previous = slot(before);
        if (previous != null && previous.expiresAt() > System.currentTimeMillis()) {
            throw new TaskService.Conflict(capacity);
        }
        var binding = taskReview(request) ? nodes.execution(request.taskId,node,request.revision,null) : null;
        String content = Model.JSON.writeValueAsString(new RatisTaskCommands.Payload(request,
                RatisTaskCommands.Principal.from(principal),binding,
                request.kind == TaskRequest.Kind.AUDIT_SQL_DETAIL || tenantObservation(request) ? principal.tenantScope : principal.writeScope));
        String signature = commands.payloadSignature(content);
        String sealed = commands.stagePayload(key, signature, content);
        long timeout = probe ? CONNECTION_PROBE_TIMEOUT_MILLIS
                : messageEvidence(request) ? MESSAGE_EVIDENCE_TIMEOUT_MILLIS
                : previewTimeout(request);
        timeout = Math.min(timeout, timeLimit);
        long started = System.nanoTime();
        var query = new Slot(UUID.randomUUID().toString(), request.taskId, targetDirectory,
                System.currentTimeMillis() + timeout, signature, sealed, null);
        if (!commit(key, before, query)) throw new TaskService.Conflict(capacity);
        long deadline = (probe ? started : System.nanoTime()) + TimeUnit.MILLISECONDS.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            Value current = store.value(key);
            var observed = slot(current);
            if (observed == null || !query.id().equals(observed.id())) break;
            if (observed.result() != null) {
                try {
                    if (probe && System.nanoTime() >= deadline)
                        throw new TaskService.Conflict(nodeReviewTimeout(request));
                    tasks.currentPrincipal(principal);
                    var reply = observed.result();
                    checkOutcome(reply.outcome());
                    String json = commands.readVerifiedPayload(replyKey(key, query, request), reply.signature(), reply.sealed());
                    return Model.JSON.readValue(json, new com.fasterxml.jackson.core.type.TypeReference<>() {});
                } finally {
                    commit(key, current, null);
                }
            }
            Thread.sleep(150);
        }
        throw new TaskService.Conflict(probe ? nodeReviewTimeout(request) : "OWNER_QUERY_TIMEOUT");
    }

    private static void checkOutcome(String outcome) {
        switch (outcome) {
            case "OK" -> { }
            case "FORBIDDEN" -> throw new SecurityException(outcome);
            case "TASK_NOT_FOUND", "WORKSPACE_METRICS_NO_LOCAL_SERIES" -> throw new NoSuchElementException(outcome);
            case "CONNECTION_NOT_FOUND", "WORKSPACE_WRITE_INTENT_NOT_FOUND" -> throw new NoSuchElementException(outcome);
            case "REQUEST_INVALID", "CONNECTION_EXPLORER_SELECTION_INVALID", "WORKSPACE_WRITE_REQUEST_INVALID",
                 "CONNECTION_QUERY_INVALID", "REQUEST_ID_REQUIRED"
                    -> throw new IllegalArgumentException(outcome);
            default -> throw new TaskService.Conflict(outcome);
        }
    }

    private void poll() {
        try {
            var current = lease.get();
            String prefix = prefix(current.nodeId);
            long now = System.nanoTime();
            boolean majority = now - nextMajorityPoll >= 0;
            List<RatisControlStore.Item> entries;
            if (majority) {
                nextMajorityPoll = now + MAJORITY_POLL_INTERVAL_NANOS;
                entries = store.scan(prefix, majorityCursor, PAGE + 1);
            } else {
                entries = store.appliedPageHint(prefix, cursor, PAGE + 1);
            }
            int count = Math.min(PAGE, entries.size());
            String next = entries.size() > PAGE ? entries.get(count - 1).key() : "";
            if (majority) majorityCursor = next;
            else cursor = next;
            for (var entry : entries.subList(0, count)) {
                if (majority) {
                    dispatchReview(entry, current);
                } else {
                    var candidate = slot(entry.value());
                    if (candidate == null || !candidate.pending(System.currentTimeMillis())
                            || !directory.equals(candidate.directory())) continue;
                    Value confirmed = store.value(entry.key());
                    if (confirmed.revision() == entry.value().revision()) dispatchReview(entry, current);
                }
            }
        } catch (IOException | ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired unavailable) {
            // An outstanding query can be delivered when the owner confirms its lease again.
        } catch (RuntimeException problem) {
            LOG.warning("RATIS_OWNER_QUERY_FAILED:" + TaskService.safeCode(problem));
        }
    }

    private void dispatchReview(RatisControlStore.Item entry, ControlStore.Lease current) throws IOException {
        boolean connection = connectionProbeKey(current.nodeId).equals(entry.key());
        boolean configuration = entry.key().startsWith(configurationPreviewPrefix(current.nodeId));
        if (!connection && !configuration) {
            review(entry, current);
            return;
        }
        var pending = slot(entry.value());
        if (pending == null || !pending.pending(System.currentTimeMillis()) || !directory.equals(pending.directory())) return;
        try {
            (connection ? probeExecutor : configurationPreviews).execute(() -> {
                try {
                    var confirmed = store.value(entry.key());
                    if (confirmed.revision() == entry.value().revision()) review(entry, lease.get());
                } catch (IOException | ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired unavailable) {
                    // The signed probe remains pending until the executor regains its lease or the deadline expires.
                } catch (RuntimeException problem) {
                    LOG.warning((connection ? "RATIS_CONNECTION_PROBE_FAILED:" : "RATIS_CONFIG_PREVIEW_FAILED:")
                            + TaskService.safeCode(problem));
                }
            });
        } catch (RejectedExecutionException busy) {
            // The same slot is already being handled or this node is stopping.
        }
    }

    private static boolean taskReview(TaskRequest request) {
        return !isNodeReview(request) && request.kind != TaskRequest.Kind.NODE_METRICS
                && request.kind != TaskRequest.Kind.NODE_RECOVERY_BUNDLE && !request.nodeDiagnostics();
    }

    private void review(RatisControlStore.Item entry, ControlStore.Lease current) throws IOException {
        var query = slot(entry.value());
        if (query == null || !query.pending(System.currentTimeMillis()) || !directory.equals(query.directory())) return;
        Result result;
        boolean connection = connectionProbeKey(current.nodeId).equals(entry.key());
        boolean configuration = entry.key().startsWith(configurationPreviewPrefix(current.nodeId));
        TaskRequest.Kind operation = null;
        try {
            String content = commands.readVerifiedPayload(entry.key(), query.signature(), query.sealed());
            var payload = Model.JSON.readValue(content, RatisTaskCommands.Payload.class);
            var request = payload.request();
            operation = request.kind;
            if (connection != isNodeReview(request)
                    || configuration && request.kind != TaskRequest.Kind.CONFIG_PREVIEW
                    || !connection && !supported(request) && !(request.kind==TaskRequest.Kind.CONFIGURATION && payload.tenantScope()!=null) || !query.task().equals(request.taskId)) {
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            }
            if (taskReview(request)) commands.checkExecution(payload,current.nodeId);
            var principal = payload.actor().resolve(tasks);
            if (payload.tenantScope() != null) {
                var scope = payload.tenantScope();
                if (!tenantObservation(request) && request.kind != TaskRequest.Kind.AUDIT_SQL_DETAIL && request.kind != TaskRequest.Kind.WORKSPACE_WRITE)
                    throw new SecurityException("FORBIDDEN");
                principal = tasks.tenantActor(principal,scope.tenant(),scope.login());
                if (!scope.equals(principal.tenantScope)) throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
                if (request.kind == TaskRequest.Kind.WORKSPACE_WRITE) principal = tasks.workspaceActor(principal,scope);
            }
            boolean metrics = request.kind == TaskRequest.Kind.TASK_METRICS;
            Map<String, Object> value;
            if (connection) {
                request.validate();
                value = executeNodeReview(request, principal, query.expiresAt());
            } else if (request.kind == TaskRequest.Kind.NODE_METRICS || request.nodeDiagnostics()) {
                request.validate();
                value = executeNodeObservation(request, principal, current);
            } else if (request.kind == TaskRequest.Kind.TASK_METRICS_FRAGMENT) {
                value = executePriorMetrics(request, principal, current);
            } else if (request.kind == TaskRequest.Kind.NODE_RECOVERY_BUNDLE) {
                request.validate();
                if (request.nodeRecoveryRecipient == null) throw new SecurityException("FORBIDDEN");
                value = exportNode(request, principal, current);
            } else {
                var ownership = ownership(query.task(), current);
                var owner = ownership == null ? null : ownership.owner();
                if (owner == null || owner.placement() != null || !owner.nodeId().equals(current.nodeId)
                        || !owner.directoryId().equals(directory) || owner.transfer() != null && !owner.transfer().complete()) {
                    throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                }
                if (metrics) {
                    commands.requireIdleWorkspaceMetrics(request.taskId);
                    requireMetricsOwnership(request, ownership);
                }
                value = configuration ? executeConfigurationPreview(request, principal, ownership, query.expiresAt())
                        : payload.tenantScope() != null ? observeTenant(request,principal)
                        : messageEvidence(request) ? checkedMessageEvidence(request, principal) : local.invoke(request, principal);
                if (metrics) value = checkedWorkspaceMetrics(request, principal, value);
            }
            String response = Model.JSON.writeValueAsString(value);
            if (request.kind == TaskRequest.Kind.CONNECTION_BROWSE
                    && response.getBytes(StandardCharsets.UTF_8).length > CATALOG_REPLY_BYTES)
                throw new TaskService.Conflict("CONNECTION_EXPLORER_RESPONSE_TOO_LARGE");
            String signature = commands.payloadSignature(response);
            String reply = replyKey(entry.key(), query, request);
            String sealed = metricsRequest(request) ? commands.sealWorkspaceMetricsReply(reply, response)
                    : commands.stagePayload(reply, signature, response);
            result = new Result("OK", signature, sealed);
        } catch (ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired unavailable) {
            throw unavailable;
        } catch (SecurityException denied) {
            result = new Result("FORBIDDEN", null, null);
        } catch (NoSuchElementException missing) {
            String outcome = operation == TaskRequest.Kind.WORKSPACE_WRITE && "WORKSPACE_WRITE_INTENT_NOT_FOUND".equals(missing.getMessage())
                    ? "WORKSPACE_WRITE_INTENT_NOT_FOUND" : connection ? "CONNECTION_NOT_FOUND"
                    : "WORKSPACE_METRICS_NO_LOCAL_SERIES".equals(missing.getMessage()) ? "WORKSPACE_METRICS_NO_LOCAL_SERIES" : "TASK_NOT_FOUND";
            result = new Result(outcome, null, null);
        } catch (IllegalArgumentException invalid) {
            String outcome = "CONNECTION_EXPLORER_SELECTION_INVALID".equals(invalid.getMessage())
                    || operation == TaskRequest.Kind.WORKSPACE_WRITE && "WORKSPACE_WRITE_REQUEST_INVALID".equals(invalid.getMessage())
                    || operation == TaskRequest.Kind.WORKSPACE_FILE_PREVIEW && (MountedFileWorkspace.errorCode(invalid.getMessage())
                    || "CONNECTION_QUERY_INVALID".equals(invalid.getMessage()))
                    ? invalid.getMessage() : "REQUEST_INVALID";
            result = new Result(outcome, null, null);
        } catch (Exception error) {
            result = new Result(TaskService.safeCode(error), null, null);
        }
        if (query.expiresAt() > System.currentTimeMillis()) commit(entry.key(), entry.value(), query.completed(result));
    }

    private Map<String, Object> exportNode(TaskRequest request, AccessControl.Principal principal,
                                           ControlStore.Lease current) throws IOException {
        if (!tasks.currentPrincipal(principal).administers() || !principal.node(current.nodeId)
                || !request.taskId.equals(current.nodeId)) {
            throw new SecurityException("FORBIDDEN");
        }
        nodes.registrationGuard(current);
        var archive = tasks.backupRatisNode(directory, store.appliedIndex(), request);
        nodes.registrationGuard(current);
        return archive;
    }

    private static boolean messageEvidence(TaskRequest request) {
        return request.kind == TaskRequest.Kind.MESSAGE_NOTICE_PLAN || request.kind == TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT;
    }

    private static long previewTimeout(TaskRequest request) {
        long configured = preparedReviewWindow(request);
        return configured > 0 ? configured : TIMEOUT_MILLIS;
    }

    private static long preparedReviewWindow(TaskRequest request) {
        if (request.kind != TaskRequest.Kind.CONFIG_PREVIEW || request.document == null) return 0;
        var targets = request.document.path("targets");
        return targets.isArray() && !targets.isEmpty()
                ? PreparedMessageTargets.reviewWindowMillis(targets.get(targets.size() - 1)) : 0;
    }

    private Map<String, Object> checkedMessageEvidence(TaskRequest request, AccessControl.Principal principal) throws Exception {
        var evidence = request.kind == TaskRequest.Kind.MESSAGE_PUBLICATION_RECEIPT
                ? commands.messageRecovery().publicationReceipt(request, principal)
                : commands.messageRecovery().qualifyMessageNotice(request, principal, local.ownerQuery(request, principal));
        var scope = request.noticePredecessor.task();
        var ownership = ownership(request.taskId, lease.get());
        var electedOwner = ownership == null ? null : ownership.owner();
        if (electedOwner == null || !scope.ownerNodeId().equals(electedOwner.nodeId())
                || !scope.ownerDirectoryId().equals(electedOwner.directoryId())
                || electedOwner.placement() != null || electedOwner.transfer() != null && !electedOwner.transfer().complete()
                || !nodes.registered(electedOwner)) {
            throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
        }
        tasks.currentPrincipal(principal);
        return evidence;
    }

    private Map<String, Object> checkedWorkspaceMetrics(TaskRequest request, AccessControl.Principal principal,
                                                        Map<String, Object> value) throws IOException {
        var actor = tasks.currentPrincipal(principal);
        if (!actor.task(request.taskId)) throw new NoSuchElementException("TASK_NOT_FOUND");
        commands.requireIdleWorkspaceMetrics(request.taskId);
        var ownership = ownership(request.taskId, lease.get());
        requireMetricsOwnership(request, ownership);
        var owner = ownership.owner();
        if (!actor.node(owner.nodeId())) throw new NoSuchElementException("TASK_NOT_FOUND");
        if (!owner.nodeId().equals(value.get("nodeId")) || !"OWNER_LOCAL".equals(value.get("coverage"))
                || !(value.get("taskRevision") instanceof String)) throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
        return value;
    }

    private void requireMetricsOwnership(TaskRequest request, RatisNodeDirectory.Ownership ownership) throws IOException {
        if (ownership == null || request.workspaceOwnerRevision == null || request.workspaceOwnerRevision != ownership.revision()) {
            throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
        }
        var owner = ownership.owner();
        if (owner.placement() != null || owner.transfer() != null && !owner.transfer().complete() || !nodes.registered(owner)) {
            throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
        }
    }

    private static String replyKey(String key, Slot slot, TaskRequest request) {
        String reply = "query-reply/" + key;
        return metricsRequest(request) || request.nodeDiagnostics() || isNodeReview(request) || request.kind == TaskRequest.Kind.CONFIG_PREVIEW
                ? reply + "/" + slot.id() : reply;
    }

    private static boolean metricsRequest(TaskRequest request) {
        return request.kind == TaskRequest.Kind.TASK_METRICS || request.kind == TaskRequest.Kind.NODE_METRICS
                || request.kind == TaskRequest.Kind.TASK_METRICS_FRAGMENT;
    }

    private RatisNodeDirectory.Ownership ownership(String task, ControlStore.Lease current) {
        try {
            return nodes.ownership(task, current);
        } catch (TaskService.Conflict missing) {
            if ("HANDOFF_TASK_OWNER_REQUIRED".equals(missing.getMessage())) return null;
            throw missing;
        }
    }

    private static Slot slot(Value value) throws IOException {
        return value.revision() == 0 || value.value().isEmpty() ? null : Model.JSON.readValue(value.value(), Slot.class);
    }

    private boolean commit(String key, Value previous, Slot next) throws IOException {
        String value = next == null ? "" : Model.JSON.writeValueAsString(next);
        return store.mutate(new Mutation(UUID.randomUUID(), List.of(new Change(key, previous.revision(), value)))).status() == Status.APPLIED;
    }

    private static String prefix(String node) {
        return "review/" + AuditStore.hash(node).substring(0, 40) + "/";
    }

    private static String connectionProbeKey(String node) {
        return prefix(node) + "connection-probe";
    }

    private static String configurationPreviewPrefix(String node) {
        return prefix(node) + "config-preview/";
    }

    @Override
    public void close() {
        probeExecutor.shutdownNow();
        configurationPreviews.shutdownNow();
        executor.shutdownNow();
    }
}

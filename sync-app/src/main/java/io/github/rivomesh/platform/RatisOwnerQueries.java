package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Logger;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Short-lived read requests use their own slots so reviews cannot occupy a task's write queue. */
final class RatisOwnerQueries implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(RatisOwnerQueries.class.getName());
    private static final long TIMEOUT_MILLIS = 8_000;
    private static final long KAFKA_EVIDENCE_TIMEOUT_MILLIS = 25_000;
    private static final int PAGE = 12;

    record Result(String outcome, String signature, String sealed) {}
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
    private final ScheduledExecutorService executor;
    private String cursor = "";

    RatisOwnerQueries(TaskService tasks, RatisNodeDirectory nodes, RatisTaskCommands commands,
                      String directory, Supplier<ControlStore.Lease> lease) {
        this.tasks = tasks;
        local = new LocalTaskPlane(tasks);
        this.nodes = nodes;
        this.commands = commands;
        store = nodes.controlStore();
        this.directory = directory;
        this.lease = lease;
        executor = Executors.newSingleThreadScheduledExecutor(work -> {
            var thread = new Thread(work, "rivomesh-ratis-owner-query");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::poll, 0, 200, TimeUnit.MILLISECONDS);
    }

    private static boolean supported(TaskRequest request) {
        return switch (request.kind) {
            case VIEW, CONFIG_HISTORY, CONFIG_PREVIEW, CONFIG_BACKUP, NODE_RECOVERY_BUNDLE, RESTORE_PREVIEW, DIAGNOSTICS,
                    FAILURE_EVIDENCE_SUMMARY, FAILURE_EVIDENCE_EVENTS, SKIP_PLAN, SKIP_PLANS, GAPS, GAP_VERIFICATION,
                    CORRECTION_SCHEMA, CORRECTION_PREVIEW, CAPTURE_RECOVERY, CAPTURE_EXCLUSIONS,
                    VALIDATION_REPORTS, VALIDATION_REPORT, VALIDATION_STORAGE, VALIDATION_DIFFERENCES, REPAIR_PLAN,
                    MYSQL_DDL_REVIEW, POSTGRES_TRUNCATE_REVIEW, ORACLE_COLUMN_REVIEW, DESTINATION_RECEIPT,
                    KAFKA_NOTICE_PLAN, KAFKA_PHYSICAL_RECEIPT -> true;
            default -> false;
        };
    }

    Map<String, Object> query(TaskRequest supplied, AccessControl.Principal actor) throws Exception {
        if (!supported(supplied)) return null;
        var request = supplied.snapshot();
        var principal = tasks.currentPrincipal(actor);
        if (request.admin() && !principal.administers()) throw new SecurityException("FORBIDDEN");
        if (request.kind != TaskRequest.Kind.NODE_RECOVERY_BUNDLE && !principal.task(request.taskId)) {
            throw new NoSuchElementException("TASK_NOT_FOUND");
        }
        var current = lease.get();
        try {
            commands.confirmPolicy();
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
            if (request.kind == TaskRequest.Kind.FAILURE_EVIDENCE_SUMMARY) {
                var saved = commands.failureSummary(request.taskId, request.reference, principal);
                if (saved != null) return saved;
            }
            var owner = owner(request.taskId, current);
            if (owner == null) return null;
            if (!principal.node(owner.nodeId())) throw new NoSuchElementException("TASK_NOT_FOUND");
            if (owner.placement() != null) throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
            boolean kafkaEvidence = kafkaEvidence(request);
            if (kafkaEvidence) {
                if (request.kafkaNoticePredecessor != null) throw new IllegalArgumentException("KAFKA_NOTICE_REQUEST_INVALID");
                if (owner.transfer() != null && !owner.transfer().complete()) {
                    throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                }
                request.kafkaNoticePredecessor = commands.kafkaNoticePredecessor(request, owner, principal);
            }
            if (owner.nodeId().equals(current.nodeId) && owner.directoryId().equals(directory)) {
                if (kafkaEvidence) return checkedKafkaEvidence(request, principal);
                return request.kind == TaskRequest.Kind.VIEW ? withOwner(local.invoke(request, principal), owner) : null;
            }
            if ((owner.transfer() != null && !owner.transfer().complete()) || !nodes.registered(owner)) {
                throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
            }
            if (!waitSlot.tryAcquire()) throw new TaskService.Conflict("OWNER_QUERY_CAPACITY");
            try {
                var response = submitAndAwait(owner.nodeId(), owner.directoryId(), request, principal);
                return request.kind == TaskRequest.Kind.VIEW ? withOwner(response, owner) : response;
            } finally {
                waitSlot.release();
            }
        } catch (IOException error) {
            throw new ControlStore.Unavailable(error);
        }
    }

    private static Map<String, Object> withOwner(Map<String, Object> view, RatisNodeDirectory.TaskOwner owner) {
        view.put("ownerNodeId", owner.nodeId());
        view.put("ownerState", "HEALTHY");
        return view;
    }

    private Map<String, Object> submitAndAwait(String node, String targetDirectory, TaskRequest request,
                                              AccessControl.Principal principal) throws Exception {
        String subject = request.kind == TaskRequest.Kind.NODE_RECOVERY_BUNDLE ? "node/" + request.taskId : request.taskId;
        String key = prefix(node) + AuditStore.hash(subject);
        Value before = store.value(key);
        var previous = slot(before);
        if (previous != null && previous.expiresAt() > System.currentTimeMillis()) {
            throw new TaskService.Conflict("OWNER_QUERY_CAPACITY");
        }
        String content = Model.JSON.writeValueAsString(new RatisTaskCommands.Payload(request, RatisTaskCommands.Principal.from(principal)));
        String signature = commands.payloadSignature(content);
        String sealed = commands.stagePayload(key, signature, content);
        long timeout = kafkaEvidence(request) ? KAFKA_EVIDENCE_TIMEOUT_MILLIS : TIMEOUT_MILLIS;
        var query = new Slot(UUID.randomUUID().toString(), request.taskId, targetDirectory,
                System.currentTimeMillis() + timeout, signature, sealed, null);
        if (!commit(key, before, query)) throw new TaskService.Conflict("OWNER_QUERY_CAPACITY");
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            Value current = store.value(key);
            var observed = slot(current);
            if (observed == null || !query.id().equals(observed.id())) break;
            if (observed.result() != null) {
                try {
                    tasks.currentPrincipal(principal);
                    var reply = observed.result();
                    checkOutcome(reply.outcome());
                    String json = commands.readVerifiedPayload("query-reply/" + key, reply.signature(), reply.sealed());
                    return Model.JSON.readValue(json, new com.fasterxml.jackson.core.type.TypeReference<>() {});
                } finally {
                    commit(key, current, null);
                }
            }
            Thread.sleep(75);
        }
        throw new TaskService.Conflict("OWNER_QUERY_TIMEOUT");
    }

    private static void checkOutcome(String outcome) {
        switch (outcome) {
            case "OK" -> { }
            case "FORBIDDEN" -> throw new SecurityException(outcome);
            case "TASK_NOT_FOUND" -> throw new NoSuchElementException(outcome);
            case "REQUEST_INVALID" -> throw new IllegalArgumentException(outcome);
            default -> throw new TaskService.Conflict(outcome);
        }
    }

    private void poll() {
        try {
            var current = lease.get();
            String prefix = prefix(current.nodeId);
            var entries = store.scan(prefix, cursor, PAGE + 1);
            int count = Math.min(PAGE, entries.size());
            cursor = entries.size() > PAGE ? entries.get(count - 1).key() : "";
            for (var entry : entries.subList(0, count)) review(entry, current);
        } catch (IOException | ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired unavailable) {
            // An outstanding query can be delivered when the owner confirms its lease again.
        } catch (RuntimeException problem) {
            LOG.warning("RATIS_OWNER_QUERY_FAILED:" + TaskService.safeCode(problem));
        }
    }

    private void review(RatisControlStore.Item entry, ControlStore.Lease current) throws IOException {
        var query = slot(entry.value());
        if (query == null || !query.pending(System.currentTimeMillis()) || !directory.equals(query.directory())) return;
        Result result;
        try {
            String content = commands.readVerifiedPayload(entry.key(), query.signature(), query.sealed());
            var payload = Model.JSON.readValue(content, RatisTaskCommands.Payload.class);
            if (!supported(payload.request()) || !query.task().equals(payload.request().taskId)) {
                throw new TaskService.Conflict("CONTROL_PAYLOAD_INVALID");
            }
            var principal = payload.actor().resolve(tasks);
            var request = payload.request();
            Map<String, Object> value;
            if (request.kind == TaskRequest.Kind.NODE_RECOVERY_BUNDLE) {
                request.validate();
                if (request.nodeRecoveryRecipient == null) throw new SecurityException("FORBIDDEN");
                value = exportNode(request, principal, current);
            } else {
                var owner = owner(query.task(), current);
                if (owner == null || owner.placement() != null || !owner.nodeId().equals(current.nodeId)
                        || !owner.directoryId().equals(directory) || owner.transfer() != null && !owner.transfer().complete()) {
                    throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
                }
                value = kafkaEvidence(request) ? checkedKafkaEvidence(request, principal) : local.invoke(request, principal);
            }
            String response = Model.JSON.writeValueAsString(value);
            String signature = commands.payloadSignature(response);
            result = new Result("OK", signature, commands.stagePayload("query-reply/" + entry.key(), signature, response));
        } catch (ControlStore.Unavailable | ControlStore.Fenced | ControlStore.Expired unavailable) {
            throw unavailable;
        } catch (SecurityException denied) {
            result = new Result("FORBIDDEN", null, null);
        } catch (NoSuchElementException missing) {
            result = new Result("TASK_NOT_FOUND", null, null);
        } catch (IllegalArgumentException invalid) {
            result = new Result("REQUEST_INVALID", null, null);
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

    private static boolean kafkaEvidence(TaskRequest request) {
        return request.kind == TaskRequest.Kind.KAFKA_NOTICE_PLAN || request.kind == TaskRequest.Kind.KAFKA_PHYSICAL_RECEIPT;
    }

    private Map<String, Object> checkedKafkaEvidence(TaskRequest request, AccessControl.Principal principal) throws Exception {
        var evidence = request.kind == TaskRequest.Kind.KAFKA_PHYSICAL_RECEIPT
                ? commands.kafkaPhysicalReceipt(request, principal)
                : commands.qualifyKafkaNotice(request, principal, local.ownerQuery(request, principal));
        var scope = request.kafkaNoticePredecessor.task();
        var electedOwner = owner(request.taskId, lease.get());
        if (electedOwner == null || !scope.ownerNodeId().equals(electedOwner.nodeId())
                || !scope.ownerDirectoryId().equals(electedOwner.directoryId())
                || electedOwner.placement() != null || electedOwner.transfer() != null && !electedOwner.transfer().complete()
                || !nodes.registered(electedOwner)) {
            throw new TaskService.Conflict("OWNER_QUERY_UNAVAILABLE");
        }
        tasks.currentPrincipal(principal);
        return evidence;
    }

    private RatisNodeDirectory.TaskOwner owner(String task, ControlStore.Lease current) {
        try {
            return nodes.ownership(task, current).owner();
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

    @Override
    public void close() {
        executor.shutdownNow();
    }
}

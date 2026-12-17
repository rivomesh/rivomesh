package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JournalWriterAssignment;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.function.Supplier;

import static io.github.rivomesh.cdc.JournalWriterAssignment.CutProof;
import static io.github.rivomesh.cdc.JournalWriterAssignment.ManagedCut;
import static io.github.rivomesh.cdc.JournalWriterAssignment.TargetFence;
import static io.github.rivomesh.platform.RatisNodeDirectory.Ownership;
import static io.github.rivomesh.platform.RatisNodeDirectory.TaskOwner;

/** Replays the same approved cut across Ratis, the external journal and native SQL targets. */
final class RatisTaskHandoff {
    record Request(String originalNode, String previousAssignment, String approval) {
        Request {
            if (originalNode == null || !originalNode.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                    || !JournalWriterAssignment.validId(previousAssignment)
                    || approval != null && !approval.matches("[a-f0-9]{64}")) {
                throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
            }
        }
    }

    record Plan(String taskId, String originalNode, String originalDirectory, String recipientNode,
                String recipientDirectory, String previousAssignment, String nextAssignment,
                String configurationSha256, CutProof cut) {
        String approval() throws IOException {
            return AuditStore.hash(Model.JSON.writeValueAsString(this));
        }

        CutProof recipientCut() {
            ManagedCut original = cut.managedWriter();
            var recipient = new ManagedCut(recipientNode, AuditStore.hash(nextAssignment),
                    Math.addExact(original.epoch(), 1), original.sequence(), original.checkpointSha256());
            return new CutProof(cut.journalGenerationSha256(), cut.nativeEvidenceSha256(),
                    cut.destinations(), cut.writerPlacementEnrolled(), recipient);
        }
    }

    record Transfer(String requestId, Plan plan, TargetFence fence, boolean complete) {}

    private final TaskService tasks;
    private final RatisNodeDirectory store;
    private final Supplier<ControlStore.Lease> leases;
    private final String directory;
    private final Path tasksDirectory;

    RatisTaskHandoff(TaskService tasks, RatisNodeDirectory store, Supplier<ControlStore.Lease> leases,
                    String directory, Path tasksDirectory) {
        this.tasks = tasks;
        this.store = store;
        this.leases = leases;
        this.directory = directory;
        this.tasksDirectory = tasksDirectory;
    }

    Map<String, Object> status(String id, AccessControl.Principal actor) throws Exception {
        tasks.requireRatisHandoffActor(id, actor);
        var lease = leases.get();
        TaskOwner owner;
        try {
            owner = store.ownership(id, lease).owner();
        } catch (TaskService.Conflict missing) {
            if (!"HANDOFF_TASK_OWNER_REQUIRED".equals(missing.getMessage())) throw missing;
            return Map.of("state", "NONE");
        }
        var transfer = owner.transfer();
        if (transfer == null || !transfer.plan().recipientNode().equals(lease.nodeId)
                || !transfer.plan().recipientDirectory().equals(directory)) {
            return Map.of("state", "NONE", "ownerNodeId", owner.nodeId());
        }
        if (transfer.complete()) return completed(transfer);
        var plan = transfer.plan();
        return Map.of("state", transfer.fence() == null ? "RESERVED" : "FENCED", "plan", planView(plan),
                "requestId", transfer.requestId(), "previousAssignment", plan.previousAssignment());
    }

    private static Map<String, Object> planView(Plan plan) throws IOException {
        return Map.of("approval", plan.approval(), "originalNode", plan.originalNode(),
                "recipientNode", plan.recipientNode(), "epoch", Long.toString(plan.cut().managedWriter().epoch()),
                "sequence", Long.toString(plan.cut().managedWriter().sequence()), "targets", plan.cut().destinations());
    }

    Map<String, Object> plan(String id, Request request, AccessControl.Principal actor) throws Exception {
        if (request.approval() != null) throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        return tasks.withStoppedRatisTask(id, actor, definition -> {
            var lease = leases.get();
            var owner = store.ownership(id, lease).owner();
            store.execution(id,lease.nodeId,null,null);
            requireNewTransfer(owner, request, lease);
            Plan plan = inspect(owner, request, definition, lease);
            return planView(plan);
        });
    }

    Map<String, Object> execute(String id, Request request, String requestId, AccessControl.Principal actor)
            throws Exception {
        if (request.approval() == null || requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")) {
            throw new IllegalArgumentException("HANDOFF_REQUEST_INVALID");
        }
        return tasks.withStoppedRatisTask(id, actor, definition -> {
            var lease = leases.get();
            var current = store.ownership(id, lease);
            var owner = current.owner();
            var transfer = owner.transfer();
            if (transfer != null && (!transfer.complete() || transfer.requestId().equals(requestId))) {
                requireReplay(transfer, request, requestId, definition, lease);
                if (transfer.complete()) return completed(transfer);
            } else {
                requireNewTransfer(owner, request, lease);
                var plan = inspect(owner, request, definition, lease);
                if (!plan.approval().equals(request.approval())) {
                    throw new TaskService.Conflict("HANDOFF_REVIEWED_CUT_CHANGED");
                }
                transfer = new Transfer(requestId, plan, null, false);
                verifyAuthority(current, actor, lease);
                current = store.updateOwnership(current, withTransfer(owner, transfer), lease);
            }
            return handoff(current, transfer, definition, actor, lease);
        });
    }

    private Map<String, Object> handoff(Ownership current, Transfer transfer, TaskDefinition definition,
                                        AccessControl.Principal actor, ControlStore.Lease lease) throws Exception {
        var plan = transfer.plan();
        var original = current.owner();
        var candidate = definition.pipeline;
        var writer = candidateWriter(definition, lease);
        var parked = plan.recipientCut();
        if (transfer.fence() == null) {
            var reserved = current;
            verifyAuthority(reserved, actor, lease);
            writer.journalTransaction(definition.workerYaml, tasks.workerEnvironment()::get, journal -> {
                var placement = JournalWriterAssignment.parkExternalRecipient(journal, writer.writerStore(), writer.namespace(), plan.taskId(),
                        plan.previousAssignment(), plan.cut(), plan.nextAssignment(), plan.recipientNode());
                if (placement.epoch() != parked.managedWriter().epoch()) {
                    throw new TaskService.Conflict("HANDOFF_RECIPIENT_NATIVE_HISTORY_CHANGED");
                }
                verifyAuthority(reserved, actor, lease);
                return null;
            });
            // Retire the old assignment durably before any target can advance its epoch.
            verifyAuthority(reserved, actor, lease);
            var fence = writer.journalTransaction(definition.workerYaml, tasks.workerEnvironment()::get, journal ->
                    candidate.fenceParkedHandoff(journal, plan.previousAssignment(), parked,
                            () -> verifyAuthority(reserved, actor, lease)));
            if (!fence.destinations().keySet().equals(new TreeSet<>(parked.destinations()))) {
                throw new TaskService.Conflict("HANDOFF_TARGET_FENCE_CHANGED");
            }
            transfer = new Transfer(transfer.requestId(), plan, fence, false);
            verifyAuthority(current, actor, lease);
            current = store.updateOwnership(current, withTransfer(original, transfer), lease);
        }

        var fenced = current;
        var evidence = transfer.fence();
        verifyAuthority(fenced, actor, lease);
        writer.journalTransaction(definition.workerYaml, tasks.workerEnvironment()::get, journal -> {
            candidate.admitParkedHandoff(journal, plan.previousAssignment(), parked,
                    () -> verifyAuthority(fenced, actor, lease), evidence, true);
            return null;
        });
        verifyAuthority(fenced, actor, lease);
        var done = new Transfer(transfer.requestId(), plan, evidence, true);
        store.updateOwnership(fenced, new TaskOwner(plan.taskId(), plan.recipientNode(), directory, done), lease);
        return completed(done);
    }

    private Plan inspect(TaskOwner original, Request request, TaskDefinition definition, ControlStore.Lease lease)
            throws Exception {
        var writer = candidateWriter(definition, lease);
        String originalYaml = ManagedWriterDeclaration.successorYaml(definition.workerYaml, lease.nodeId,
                request.originalNode(), request.previousAssignment());
        var previous = PipelineConfig.parse(originalYaml, tasksDirectory);
        CutProof cut;
        try {
            cut = previous.inspectManagedHandoffCut();
        } catch (JdbcJournal.Busy busy) {
            throw new TaskService.Conflict("HANDOFF_ORIGINAL_WRITER_ACTIVE");
        }
        ManagedCut managed = cut.managedWriter();
        if (!cut.writerPlacementEnrolled() || managed == null || !original.nodeId().equals(managed.originalNode())
                || managed.epoch() >= Long.MAX_VALUE - 1) {
            throw new TaskService.Conflict("HANDOFF_MANAGED_CONTROL_CUT_CHANGED");
        }
        return new Plan(original.taskId(), original.nodeId(), original.directoryId(), lease.nodeId, directory,
                request.previousAssignment(), writer.assignment(), AuditStore.hash(definition.workerYaml), cut);
    }

    private void requireNewTransfer(TaskOwner owner, Request request, ControlStore.Lease lease) {
        if (owner.placement() != null) throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
        if (owner.transfer() != null && !owner.transfer().complete()) {
            throw new TaskService.Conflict("HANDOFF_IN_PROGRESS");
        }
        if (lease.nodeId.equals(request.originalNode()) || !owner.nodeId().equals(request.originalNode())) {
            throw new TaskService.Conflict("HANDOFF_ORIGINAL_OWNER_CHANGED");
        }
    }

    private void requireReplay(Transfer transfer, Request request, String requestId, TaskDefinition definition,
                               ControlStore.Lease lease) throws IOException {
        Plan plan = transfer.plan();
        if (!transfer.requestId().equals(requestId) || !plan.approval().equals(request.approval())
                || !plan.originalNode().equals(request.originalNode())
                || !plan.previousAssignment().equals(request.previousAssignment())
                || !plan.recipientNode().equals(lease.nodeId) || !plan.recipientDirectory().equals(directory)
                || !plan.configurationSha256().equals(AuditStore.hash(definition.workerYaml))) {
            throw new TaskService.Conflict("HANDOFF_CONTROL_CHANGED");
        }
    }

    private ManagedWriterDeclaration candidateWriter(TaskDefinition definition, ControlStore.Lease lease) throws Exception {
        var writer = ManagedWriterDeclaration.read(definition.workerYaml);
        if (writer == null || !writer.splitStoreHandoff()) {
            throw new TaskService.Conflict("HANDOFF_SPLIT_PROFILE_INVALID");
        }
        writer.requireOwner(lease.nodeId);
        return writer;
    }

    private void verifyAuthority(Ownership expected, AccessControl.Principal actor, ControlStore.Lease lease)
            throws Exception {
        tasks.requireRatisHandoffActor(expected.owner().taskId(), actor);
        store.execution(expected.owner().taskId(),lease.nodeId,null,null);
        var current = leases.get();
        if (current.epoch != lease.epoch || !current.incarnation.equals(lease.incarnation)
                || !Objects.equals(expected, store.ownership(expected.owner().taskId(), lease))) {
            throw new ControlStore.Fenced();
        }
    }

    private static TaskOwner withTransfer(TaskOwner owner, Transfer transfer) {
        return new TaskOwner(owner.taskId(), owner.nodeId(), owner.directoryId(), transfer);
    }

    private static Map<String, Object> completed(Transfer transfer) {
        return Map.of("state", "COMPLETED", "ownerNodeId", transfer.plan().recipientNode(),
                "epoch", Long.toString(transfer.fence().epoch()), "fencedTargets", transfer.fence().destinations().keySet());
    }
}

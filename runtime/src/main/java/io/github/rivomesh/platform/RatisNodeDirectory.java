package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.ResourcePlan;
import static io.github.rivomesh.platform.RatisControlStore.Status;

/** Fixed loopback membership for the initial replicated node directory. */
final class RatisNodeDirectory implements ControlStore {
    private static final Logger LOG = Logger.getLogger(RatisNodeDirectory.class.getName());
    static final String PREFIX = "registry/nodes/";
    private static final String COUNT = "registry/node-count";
    private static final String POLICY = "registry/policy";
    private static final String TASK_OWNERS = "tasks/owners/";
    private static final int MAX_ATTEMPTS = 8;
    private static final int SNAPSHOT_THRESHOLD = 1000;

    record Policy(Map<String, Integer> peers, long observationMillis, int maximumNodes,
                  Map<String, String> peerAddresses, String trustFingerprint,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  Map<String, String> peerCertificateSha256,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  Boolean dynamicVoters,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  String tenantNodePolicy) {}
    record Registration(Node node, List<Task> tasks, long epoch, long observedAt, long expiresAt, boolean stopped) {
        boolean live(long now) {
            return !stopped && expiresAt > now;
        }
    }

    record TaskOwner(String taskId, String nodeId, String directoryId,
                     @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                     RatisTaskHandoff.Transfer transfer,
                     @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                     String placement,
                     @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                     Boolean deleted,
                     @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                     WorkspaceOwnership workspaceOwnership) {
        TaskOwner {
            if (workspaceOwnership != null && !workspaceOwnership.assignments().getLast().matches(nodeId, directoryId)) {
                throw new IllegalArgumentException("WORKSPACE_OWNERSHIP_INVALID");
            }
        }

        TaskOwner(String taskId, String nodeId, String directoryId, RatisTaskHandoff.Transfer transfer) {
            this(taskId, nodeId, directoryId, transfer, null, null, null);
        }
        TaskOwner(String taskId, String nodeId, String directoryId, RatisTaskHandoff.Transfer transfer, String placement) {
            this(taskId, nodeId, directoryId, transfer, placement, null, null);
        }

        TaskOwner withWorkspaceOwnership(WorkspaceOwnership history) {
            return new TaskOwner(taskId, nodeId, directoryId, transfer, placement, deleted, history);
        }
    }

    private final ClusterConfig config;
    private final Policy policy;
    private final RatisControlStore store;
    private final String authorityId;
    private final RatisVoterMembership membership;
    private boolean policyConfirmed;
    private volatile RatisManagedAccess managedAccess;

    void bindManagedAccess(RatisManagedAccess authority) {
        managedAccess = authority;
    }

    TenantExecution execution(String task, String node, String operation, List<Change> guards) throws IOException {
        if (!config.ratis.managedAccess) return null;
        var authority = managedAccess;
        if (authority == null) throw new ControlStore.Unavailable();
        return authority.execution(task,node,operation,config,guards);
    }

    RatisNodeDirectory(ClusterConfig config, Path data) throws IOException {
        this(config,data,SNAPSHOT_THRESHOLD);
    }

    RatisNodeDirectory(ClusterConfig config, Path data, long snapshotThreshold) throws IOException {
        this.config = config;
        config.validate();
        var tls = config.ratis.tls;
        Map<String, Integer> loopback = config.ratis.peers == null ? null : new TreeMap<>(config.ratis.peers);
        Map<String, String> network = config.ratis.peerAddresses == null ? null : new TreeMap<>(config.ratis.peerAddresses);
        String trustFingerprint = tls == null ? null : io.github.rivomesh.cdc.Codec.sha256(
                PrivateFiles.read(Path.of(tls.caCertificate), 256 * 1024));
        Map<String, String> certificates = tls == null || tls.peerCertificateSha256 == null ? null
                : new TreeMap<>(tls.peerCertificateSha256);
        if (certificates != null && config.ratis.joinAddress != null) certificates.remove(config.nodeId);
        boolean dynamic = config.ratis.dynamicVoters;
        policy = new Policy(loopback, config.leaseMillis, config.maximumNodes, dynamic ? null : network, trustFingerprint,
                dynamic ? null : certificates, dynamic ? Boolean.TRUE : null, config.tenantNodes.isEmpty() ? null : config.tenantNodePolicy());
        var addresses = new TreeMap<String, String>();
        if (network != null) addresses.putAll(network);
        else loopback.forEach((node, port) -> addresses.put(node, "127.0.0.1:" + port));
        var members = addresses.entrySet().stream()
                .map(peer -> RaftPeer.newBuilder().setId(peer.getKey()).setAddress(peer.getValue()).build())
                .toList();
        var joining = config.ratis.joinAddress != null;
        var local = joining ? RaftPeer.newBuilder().setId(config.nodeId).setAddress(config.ratis.joinAddress).build()
                : members.stream().filter(peer -> peer.getId().toString().equals(config.nodeId)).findFirst().orElseThrow();
        var groupId = RaftGroupId.valueOf(UUID.nameUUIDFromBytes(
                ("rivomesh-control/" + config.id).getBytes(StandardCharsets.UTF_8)));
        authorityId = groupId.getUuid().toString();
        config.ratis.runtimeCredentials = RatisDeploymentCredentials.active(config.ratis);
        store = new RatisControlStore(data.resolve("ratis-control"), RaftGroup.valueOf(groupId, members),
                local, snapshotThreshold, tls, joining, config.ratis.dynamicVoters ? config : null);
        membership = config.ratis.dynamicVoters ? new RatisVoterMembership(store, config.id) : null;
    }

    RatisVoterMembership membership() {
        if (membership == null) throw new java.util.NoSuchElementException("NOT_FOUND");
        return membership;
    }

    void requireDrained(String node) throws IOException {
        String after = "";
        for (;;) {
            var owners = store.scan(TASK_OWNERS, after, 50);
            for (var owner : owners) {
                if (owner.value().value().isEmpty()) continue;
                var claimed = Model.JSON.readValue(owner.value().value(), TaskOwner.class);
                if (Boolean.TRUE.equals(claimed.deleted())) continue;
                if (node.equals(claimed.nodeId()) || claimed.transfer() != null && !claimed.transfer().complete()
                        && (node.equals(claimed.transfer().plan().originalNode()) || node.equals(claimed.transfer().plan().recipientNode()))) {
                    throw new TaskService.Conflict("CONTROL_VOTER_TASKS_REMAIN");
                }
            }
            if (owners.size() != 50) return;
            after = owners.getLast().key();
        }
    }

    void reconcileMembership() throws IOException {
        if (membership == null || !store.leader()) return;
        var version = membership.read();
        if (version != null && version.state().pending() != null) {
            var pending = version.state().pending();
            if (pending.joining() == null) requireDrained(pending.voterId());
            membership.reconcile();
        }
    }

    void requireVoter() throws IOException {
        if (membership == null) return;
        confirmPolicy();
        var known = membership.read();
        if (known == null && config.ratis.joinAddress == null) {
            var bootstrap = new TreeMap<String, RatisVoterMembership.Voter>();
            config.ratis.peerAddresses.forEach((node, address) -> bootstrap.put(node,
                    new RatisVoterMembership.Voter(node, address, config.ratis.tls.peerCertificateSha256.get(node))));
            known = membership.initialize(bootstrap);
        }
        var local = known == null ? null : known.state().voters().get(config.nodeId);
        var required = config.ratis.tls.peerCertificateSha256.get(config.nodeId);
        if (local == null || !local.certificateSha256().equals(required)) throw new TaskService.Conflict("CONTROL_VOTER_NOT_ADMITTED");
    }

    @Override
    public Lease register(Node node, List<Task> tasks) {
        ControlStore.validateObservations(config, node, tasks);
        try {
            confirmPolicy();
            requireVoter();
            String key = PREFIX + node.id;
            var observations = ordered(tasks);
            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
                var current = store.value(key);
                var previous = registration(current);
                long now = observedAt(previous);
                boolean live = previous != null && previous.live(now);
                if (live && !node.incarnation.equals(previous.node().incarnation)) {
                    throw new TaskService.Conflict("NODE_ID_IN_USE");
                }
                long epoch = previous == null ? 1 : previous.epoch() + (live ? 0 : 1);
                var next = new Registration(node, observations, epoch, now, now + config.leaseMillis, false);
                var update = new Change(key, current.revision(), Model.JSON.writeValueAsString(next));
                var changes = previous == null ? firstRegistration(update) : List.of(update);
                if (commit(changes)) {
                    return new Lease(node.id, node.incarnation, epoch);
                }
            }
        } catch (IOException failure) {
            throw new Unavailable(failure);
        }
        throw new Unavailable();
    }

    private List<Change> firstRegistration(Change registration) throws IOException {
        var count = store.value(COUNT);
        int size = count.revision() == 0 ? 0 : Model.JSON.readValue(count.value(), Integer.class);
        if (size >= config.maximumNodes) {
            // A concurrent registration of this ID may have used the last slot. Retry it as an update.
            if (store.value(registration.key()).revision() != 0) {
                return List.of(registration);
            }
            throw new TaskService.Conflict("NODE_CAPACITY_REACHED");
        }
        return List.of(registration, new Change(COUNT, count.revision(), Integer.toString(size + 1)));
    }

    private synchronized void confirmPolicy() throws IOException {
        if (policyConfirmed) {
            return;
        }
        var current = store.value(POLICY);
        if (current.revision() == 0) {
            commit(List.of(new Change(POLICY, 0, Model.JSON.writeValueAsString(policy))));
            current = store.value(POLICY);
        }
        var applied = Model.JSON.readValue(current.value(), Policy.class);
        if (!policy.equals(applied)) {
            throw new TaskService.Conflict("CONTROL_RATIS_REGISTRY_POLICY_MISMATCH");
        }
        policyConfirmed = true;
    }

    void admitTask(String taskId, String directoryId, Lease lease) {
        admitTask(taskId, directoryId, lease, null);
    }

    void admitTask(String taskId, String directoryId, Lease lease, ResourcePlan resources) {
        admitTask(taskId, directoryId, lease, resources, null);
    }

    void admitTask(String taskId, String directoryId, Lease lease, ResourcePlan resources, String placement) {
        admitTask(taskId,directoryId,lease,resources,placement,List.of());
    }

    void admitTask(String taskId,String directoryId,Lease lease,ResourcePlan resources,String placement,List<Change> operationGuards) {
        admitTask(taskId,directoryId,lease,resources,placement,operationGuards,null);
    }

    void admitTask(String taskId,String directoryId,Lease lease,ResourcePlan resources,String placement,
                   List<Change> operationGuards,AccessControl.Principal creator) {
        if (!config.nodeId.equals(lease.nodeId)) throw new Fenced();
        if (creator != null && (managedAccess == null || creator.tenantScope == null || !config.executes()
                || !config.servesTenant(lease.nodeId,creator.tenantScope.tenant()))) throw new SecurityException("FORBIDDEN");
        final String ownerKey = ownerKey(taskId);
        final String nodeKey = PREFIX + lease.nodeId;
        final var requested = new TaskOwner(taskId, lease.nodeId, directoryId, null);
        if (resources != null && !AuditStore.hash(taskId).equals(resources.taskHash())) {
            throw new IllegalArgumentException("RESOURCE_PLAN_INVALID");
        }
        try {
            String planKey = resources == null ? null : "resources/task-plans/" + resources.taskHash();
            String planDigest = resources == null ? null : AuditStore.hash(Model.JSON.writeValueAsString(
                    resources.maintenance() == null ? resources.claims() : resources));
            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
                var owner = store.value(ownerKey);
                var member = store.value(nodeKey);
                var node = requireRegistration(lease, member);
                if (!node.live(observedAt(node))) {
                    throw new Expired();
                }
                if (node.node().ownerDirectoryId != null && !directoryId.equals(node.node().ownerDirectoryId)) {
                    throw new Fenced();
                }
                boolean assigned = owner.value() != null && !owner.value().isEmpty();
                if (assigned && creator != null) throw new TaskService.Conflict("TASK_EXISTS");
                if (assigned) {
                    var existing = Model.JSON.readValue(owner.value(), TaskOwner.class);
                    if (Boolean.TRUE.equals(existing.deleted())) throw new TaskService.Conflict("TASK_EXISTS");
                    if (existing.transfer() != null && !existing.transfer().complete()) {
                        throw new TaskService.Conflict("HANDOFF_IN_PROGRESS");
                    }
                    if (!requested.nodeId().equals(existing.nodeId()) || !requested.directoryId().equals(existing.directoryId())
                            || !taskId.equals(existing.taskId())) {
                        throw new TaskService.Conflict("RATIS_TASK_OWNER_MISMATCH");
                    }
                    if (!java.util.Objects.equals(placement, existing.placement())) {
                        throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
                    }
                    if (resources == null) {
                        execution(taskId,lease.nodeId,null,null);
                        return;
                    }
                } else if (placement != null) {
                    throw new TaskService.Conflict("TASK_CONFIGURATION_NOT_APPLIED");
                }
                String ownerValue = owner.value();
                if (!assigned) {
                    var history = WorkspaceOwnership.initial(lease.nodeId, node.node().ownerDirectoryId);
                    ownerValue = Model.JSON.writeValueAsString(requested.withWorkspaceOwnership(history));
                }
                // Compare the registration without changing its deadline, even when refreshing claims.
                var claim = new Change(ownerKey, owner.revision(), ownerValue);
                var guard = new Change(nodeKey, member.revision(), member.value());
                var guards = new ArrayList<>(List.of(claim, guard));
                if (!assigned && membership != null) guards.add(membership.placementGuard(lease.nodeId));
                if (resources != null) {
                    var plan = store.value(planKey);
                    if (assigned && planDigest.equals(plan.value()) && operationGuards.isEmpty()) return;
                    guards.add(new Change(planKey, plan.revision(), planDigest));
                }
                guards.addAll(operationGuards);
                if (creator == null) execution(taskId,lease.nodeId,null,guards);
                else managedAccess.stageTask(creator,taskId,guards);
                if (commit(guards, resources)) return;
                for (var guardCheck : operationGuards) {
                    if (store.value(guardCheck.key()).revision() != guardCheck.expectedRevision())
                        throw new TaskService.Conflict("TASK_ADMISSION_CHANGED");
                }
            }
        } catch (IOException failure) {
            throw new Unavailable(failure);
        }
        throw new Unavailable();
    }

    record Ownership(TaskOwner owner, long revision) {}
    record Placement(TaskOwner owner, List<Change> changes) {}

    RatisControlStore controlStore() {
        return store;
    }

    Ownership ownership(String taskId, Lease lease) {
        try {
            var current = store.value(ownerKey(taskId));
            liveRegistration(lease);
            if (current.value() == null || current.value().isEmpty()) throw new TaskService.Conflict("HANDOFF_TASK_OWNER_REQUIRED");
            var owner = Model.JSON.readValue(current.value(), TaskOwner.class);
            if (!taskId.equals(owner.taskId())) throw new Fenced();
            if (Boolean.TRUE.equals(owner.deleted())) throw new NoSuchElementException("TASK_NOT_FOUND");
            return new Ownership(owner, current.revision());
        } catch (IOException failure) {
            throw new Unavailable(failure);
        }
    }

    Placement planPlacement(String task, String node, String requestId, Lease lease, String requiredArtifact) throws IOException {
        liveRegistration(lease);
        String key = ownerKey(task);
        var prior = store.value(key);
        if (prior.value() != null && !prior.value().isEmpty()) throw new TaskService.Conflict("TASK_EXISTS");
        String nodeKey = PREFIX + node;
        var candidate = store.value(nodeKey);
        var registration = registration(candidate);
        if (registration == null || !registration.live(observedAt(registration))
                || registration.node().ownerDirectoryId == null) throw new TaskService.Conflict("AGENT_NOT_REGISTERED");
        if (!registration.node().executes()) throw new TaskService.Conflict("OWNER_ROLE_REQUIRED");
        if (requiredArtifact != null && !requiredArtifact.equals(registration.node().artifactSha256))
            throw new TaskService.Conflict("DELEGATED_TASK_OWNER_VERSION_MISMATCH");
        var directoryId = registration.node().ownerDirectoryId;
        var assigned = new TaskOwner(task, node, directoryId, null, requestId)
                .withWorkspaceOwnership(WorkspaceOwnership.initial(node, directoryId));
        var guards = new ArrayList<>(List.of(new Change(key, prior.revision(), Model.JSON.writeValueAsString(assigned)),
                new Change(nodeKey, candidate.revision(), candidate.value())));
        if (membership != null) guards.add(membership.placementGuard(node));
        return new Placement(assigned, guards);
    }

    List<Change> automaticPlacement(Ownership ownership, Lease lease, String reservation) throws IOException {
        return recoveryPlacement(ownership,lease,reservation,false);
    }

    List<Change> routeRecoveryPlacement(Ownership ownership, Lease lease, String reservation) throws IOException {
        return recoveryPlacement(ownership,lease,reservation,true);
    }

    private List<Change> recoveryPlacement(Ownership ownership,Lease lease,String reservation,boolean allowReplacedDirectory)
            throws IOException {
        var owner = ownership.owner();
        if (owner.nodeId().equals(lease.nodeId) || owner.transfer() != null) return List.of();
        String previousKey = PREFIX + owner.nodeId();
        var previousValue = store.value(previousKey);
        var previous = registration(previousValue);
        if (previous == null || previous.node().ownerDirectoryId == null) return List.of();
        boolean originalDirectory=owner.directoryId().equals(previous.node().ownerDirectoryId);
        if (originalDirectory ? previous.live(observedAt(previous)) : !allowReplacedDirectory) return List.of();
        var current = liveRegistration(lease);
        var candidate = registration(current);
        if (!candidate.node().executes() || candidate.node().ownerDirectoryId == null
                || candidate.node().runningCapacity == 0) return List.of();
        var directoryId = candidate.node().ownerDirectoryId;
        var replacement = new TaskOwner(owner.taskId(), lease.nodeId, directoryId, null, reservation)
                .withWorkspaceOwnership(WorkspaceOwnership.move(owner.workspaceOwnership(), owner.placement() != null,
                        lease.nodeId, directoryId));
        var changes = new ArrayList<>(List.of(new Change(ownerKey(owner.taskId()), ownership.revision(),
                        Model.JSON.writeValueAsString(replacement)),
                new Change(previousKey, previousValue.revision(), previousValue.value()),
                new Change(PREFIX + lease.nodeId, current.revision(), current.value())));
        execution(owner.taskId(),lease.nodeId,null,changes);
        if (membership != null) changes.add(membership.placementGuard(lease.nodeId));
        return changes;
    }

    Change finishPlacement(Ownership ownership, boolean applied) throws IOException {
        var owner = ownership.owner();
        var ready = new TaskOwner(owner.taskId(), owner.nodeId(), owner.directoryId(), null)
                .withWorkspaceOwnership(owner.workspaceOwnership());
        return new Change(ownerKey(owner.taskId()), ownership.revision(), applied ? Model.JSON.writeValueAsString(ready) : "");
    }

    Change finishDeletion(Ownership ownership) throws IOException {
        var owner = ownership.owner();
        var deleted = new TaskOwner(owner.taskId(), owner.nodeId(), owner.directoryId(), owner.transfer(), null, true, null);
        return new Change(ownerKey(owner.taskId()), ownership.revision(), Model.JSON.writeValueAsString(deleted));
    }

    Ownership updateOwnership(Ownership current, TaskOwner update, Lease lease) {
        try {
            String key = ownerKey(update.taskId());
            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
                if (store.value(key).revision() != current.revision()) {
                    throw new TaskService.Conflict("HANDOFF_CONTROL_CHANGED");
                }
                var member = liveRegistration(lease);
                var guard = new Change(PREFIX + lease.nodeId, member.revision(), member.value());
                var guards = new ArrayList<>(List.of(guard));
                execution(update.taskId(),lease.nodeId,null,guards);
                if (membership != null && update.transfer() != null) {
                    guards.add(membership.placementGuard(update.transfer().plan().recipientNode()));
                }
                var history = handoffWorkspaceOwnership(current.owner(), update, registration(member));
                var retained = update.withWorkspaceOwnership(history);
                String encoded = Model.JSON.writeValueAsString(retained);
                if (history != null && !fitsOwnershipMutation(encoded, guards)) {
                    retained = update.withWorkspaceOwnership(null);
                    encoded = Model.JSON.writeValueAsString(retained);
                }
                guards.addFirst(new Change(key, current.revision(), encoded));
                var result = store.mutate(new Mutation(UUID.randomUUID(), guards));
                if (result.status() == Status.APPLIED) return new Ownership(retained, result.revision());
            }
            throw new Unavailable();
        } catch (IOException failure) {
            throw new Unavailable(failure);
        }
    }

    private static WorkspaceOwnership handoffWorkspaceOwnership(TaskOwner previous, TaskOwner next, Registration member) {
        if (previous.nodeId().equals(next.nodeId()) && previous.directoryId().equals(next.directoryId())) {
            return previous.workspaceOwnership();
        }
        if (!member.node().executes() || !next.nodeId().equals(member.node().id)
                || !next.directoryId().equals(member.node().ownerDirectoryId)) {
            return null;
        }
        return WorkspaceOwnership.move(previous.workspaceOwnership(), previous.placement() != null,
                next.nodeId(), next.directoryId());
    }

    private static boolean fitsOwnershipMutation(String value, List<Change> guards) {
        int bytes = value.getBytes(StandardCharsets.UTF_8).length;
        for (var guard : guards) bytes += guard.value().getBytes(StandardCharsets.UTF_8).length;
        // Optional telemetry placement evidence cannot push an otherwise valid transfer over the mutation limit.
        return bytes <= RatisControlStore.MAX_VALUE_BYTES;
    }

    private RatisControlStore.Value liveRegistration(Lease lease) throws IOException {
        if (!config.nodeId.equals(lease.nodeId)) throw new Fenced();
        requireVoter();
        var member = store.value(PREFIX + lease.nodeId);
        var registered = requireRegistration(lease, member);
        if (!registered.live(observedAt(registered))) throw new Expired();
        return member;
    }

    String authorityId() {
        return authorityId;
    }

    io.github.rivomesh.cdc.PublicationOwnership.Member publicationMember(
            io.github.rivomesh.cdc.PublicationOwnership.Scope scope, Lease lease) throws IOException {
        var before = ownership(scope.task(), lease);
        var owner = before.owner();
        if (!owner.nodeId().equals(lease.nodeId) || !owner.directoryId().equals(scope.ownerDirectory())
                || owner.placement() != null || owner.transfer() != null && !owner.transfer().complete()) {
            throw new Fenced();
        }
        var member = registration(liveRegistration(lease));
        if (!scope.ownerDirectory().equals(member.node().ownerDirectoryId)
                || ownership(scope.task(), lease).revision() != before.revision()) {
            throw new Fenced();
        }
        return new io.github.rivomesh.cdc.PublicationOwnership.Member(scope, lease.nodeId, lease.incarnation,
                lease.epoch, member.observedAt(), member.expiresAt());
    }

    void requirePublicationCommitWindow(Lease lease) throws IOException {
        requireCommitWindow(lease,8000);
    }

    void requireCommitWindow(Lease lease,long millis) throws IOException {
        var member = registration(liveRegistration(lease));
        if (member.expiresAt() - observedAt(member) < millis) {
            throw new Expired();
        }
    }

    Change registrationGuard(Lease lease) throws IOException {
        var value = liveRegistration(lease);
        return new Change(PREFIX + lease.nodeId, value.revision(), value.value());
    }

    String liveRecoveryDirectory(String nodeId) throws IOException {
        return liveRecoveryNode(nodeId).ownerDirectoryId;
    }

    record ProbeExecutor(String nodeId, String directory, String incarnation, long epoch) {}

    boolean ownerHasArtifact(TaskOwner owner, String artifact) throws IOException {
        var registered = registration(store.value(PREFIX + owner.nodeId()));
        return registered != null && owner.directoryId().equals(registered.node().ownerDirectoryId)
                && artifact.equals(registered.node().artifactSha256);
    }

    ProbeExecutor connectionProbeExecutor(String nodeId) throws IOException {
        return reviewExecutor(nodeId, true, "CONNECTION_EXECUTOR_UNAVAILABLE");
    }

    ProbeExecutor filePreviewExecutor(String nodeId) throws IOException {
        return reviewExecutor(nodeId, true, "FILE_PREVIEW_EXECUTOR_UNAVAILABLE");
    }

    ProbeExecutor auditDetailExecutor(String nodeId) throws IOException {
        return reviewExecutor(nodeId, false, "AUDIT_SQL_ORIGIN_UNAVAILABLE");
    }

    ProbeExecutor workspaceWriteExecutor(String nodeId) throws IOException {
        return reviewExecutor(nodeId, false, "WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE");
    }

    private ProbeExecutor reviewExecutor(String nodeId, boolean workerRequired, String unavailable) throws IOException {
        var registered = registration(store.value(PREFIX + nodeId));
        if (registered == null || !registered.live(observedAt(registered))
                || registered.node().ownerDirectoryId == null || workerRequired && !registered.node().executes()) {
            throw new TaskService.Conflict(unavailable);
        }
        var node = registered.node();
        return new ProbeExecutor(node.id, node.ownerDirectoryId, node.incarnation, registered.epoch());
    }

    Node liveRecoveryNode(String nodeId) throws IOException {
        return liveNode(nodeId).node();
    }

    WorkspaceMetrics.Collector nodeMetricsCollector(String nodeId) throws IOException {
        var registered = registration(store.value(PREFIX + nodeId));
        if (registered == null) throw new NoSuchElementException("WORKSPACE_METRICS_NO_LOCAL_SERIES");
        if (!registered.live(observedAt(registered)) || registered.node().ownerDirectoryId == null)
            throw new TaskService.Conflict("WORKSPACE_METRICS_NODE_UNAVAILABLE");
        var node = registered.node();
        return new WorkspaceMetrics.Collector(node.id, node.ownerDirectoryId, node.incarnation, registered.epoch());
    }

    Change settingCapacityGuard(Node node, int maxTasks) throws IOException {
        var value = store.value(PREFIX + node.id);
        var registered = requireLiveNode(value);
        if (!node.incarnation.equals(registered.node().incarnation)
                || !node.ownerDirectoryId.equals(registered.node().ownerDirectoryId)) throw new Fenced();
        if (registered.tasks().size() > maxTasks) throw new TaskService.Conflict("RATIS_SETTINGS_TASK_LIMIT");
        return new Change(PREFIX + node.id, value.revision(), value.value());
    }

    private Registration liveNode(String nodeId) throws IOException {
        return requireLiveNode(store.value(PREFIX + nodeId));
    }

    private Registration requireLiveNode(RatisControlStore.Value value) throws IOException {
        var registered = registration(value);
        if (registered == null || !registered.live(observedAt(registered)) || registered.node().ownerDirectoryId == null) {
            throw new TaskService.Conflict("RATIS_RECOVERY_NODE_UNAVAILABLE");
        }
        return registered;
    }

    boolean registered(TaskOwner owner) throws IOException {
        var registered = registration(store.value(PREFIX + owner.nodeId()));
        return registered != null && registered.live(observedAt(registered))
                && owner.directoryId().equals(registered.node().ownerDirectoryId);
    }

    Change ownershipGuard(Ownership ownership) throws IOException {
        return new Change(ownerKey(ownership.owner().taskId()), ownership.revision(),
                Model.JSON.writeValueAsString(ownership.owner()));
    }

    static String ownerKey(String taskId) {
        return TASK_OWNERS + AuditStore.hash(taskId);
    }

    TaskOwner appliedTaskOwner(String taskId) throws IOException {
        var value = store.appliedValueHint(ownerKey(taskId));
        return value.revision() == 0 || value.value().isEmpty()
                ? null : Model.JSON.readValue(value.value(), TaskOwner.class);
    }

    record TaskCatalogPage(List<Map<String, Object>> tasks, String next) {}

    TaskCatalogPage taskCatalog(String after, int limit, AccessControl.Principal actor, Lease lease) throws IOException {
        if (!after.isEmpty() && !after.matches("[a-f0-9]{64}") || limit < 1 || limit > 50) {
            throw new IllegalArgumentException("TASK_CURSOR_INVALID");
        }
        liveRegistration(lease);
        var items = store.scan(TASK_OWNERS, after.isEmpty() ? "" : TASK_OWNERS + after, limit + 1);
        var observations = new HashMap<String, Registration>();
        var rows = new ArrayList<Map<String, Object>>();
        int count = Math.min(limit, items.size());
        long now = System.currentTimeMillis();
        for (var item : items.subList(0, count)) {
            if (item.value().value().isEmpty()) continue;
            var owner = Model.JSON.readValue(item.value().value(), TaskOwner.class);
            if (Boolean.TRUE.equals(owner.deleted()) || !actor.task(owner.taskId()) || !actor.node(owner.nodeId())) continue;
            rows.add(taskOverview(owner, observations, now));
        }
        String next = items.size() > limit ? items.get(count - 1).key().substring(TASK_OWNERS.length()) : null;
        return new TaskCatalogPage(rows, next);
    }

    List<Map<String,Object>> taskOverviews(List<String> ids, AccessControl.Principal actor, Lease lease,
            java.util.function.Predicate<String> tenantNode) throws IOException {
        liveRegistration(lease);
        var rows = new ArrayList<Map<String,Object>>();
        var observations = new HashMap<String, Registration>();
        long now = System.currentTimeMillis();
        for (String id : ids) {
            var stored = store.value(ownerKey(id));
            if (stored.value() == null || stored.value().isEmpty()) continue;
            var owner = Model.JSON.readValue(stored.value(), TaskOwner.class);
            if (!id.equals(owner.taskId()) || Boolean.TRUE.equals(owner.deleted())
                    || !actor.node(owner.nodeId()) || !actor.task(id)) continue;
            if (tenantNode == null ? lease.nodeId.equals(owner.nodeId()) : !tenantNode.test(owner.nodeId())) continue;
            var row = taskOverview(owner, observations, now);
            if (tenantNode == null) row.put("ratisRemote", true);
            else {
                if (!"HEALTHY".equals(row.get("ownerState")) || Boolean.TRUE.equals(row.get("placementPending"))
                        || Boolean.TRUE.equals(row.get("handoffPending"))) row.put("workerState","UNKNOWN");
                row.put("actions",List.of());
                row.put("canDiagnose",false);
                row.put("canTune",false);
                row.put("statusAvailable",false);
            }
            row.put("status", Map.of());
            rows.add(row);
        }
        return rows;
    }

    private Map<String,Object> taskOverview(TaskOwner owner, Map<String,Registration> observations, long now)
            throws IOException {
        if (!observations.containsKey(owner.nodeId())) {
            observations.put(owner.nodeId(), registration(store.value(PREFIX + owner.nodeId())));
        }
        var node = observations.get(owner.nodeId());
        boolean matchesDirectory = node != null && owner.directoryId().equals(node.node().ownerDirectoryId);
        var task = !matchesDirectory ? null : node.tasks().stream().filter(value -> owner.taskId().equals(value.id))
                .findFirst().orElse(null);
        boolean live = matchesDirectory && node.live(now);
        var row = new LinkedHashMap<String, Object>();
        row.put("id", owner.taskId());
        row.put("ownerNodeId", owner.nodeId());
        row.put("ownerState", live ? "HEALTHY" : matchesDirectory && node.stopped() ? "STOPPED" : "STALE");
        row.put("handoffPending", owner.transfer() != null && !owner.transfer().complete());
        row.put("placementPending", owner.placement() != null);
        row.put("revision", task == null ? null : task.revision);
        row.put("desired", task == null ? null : task.desired);
        row.put("workerState", task == null ? "UNKNOWN" : task.workerState);
        row.put("observedAt", task == null ? null : task.observedAt);
        return row;
    }

    private static Registration requireRegistration(Lease lease, RatisControlStore.Value current) throws IOException {
        return requireRegistration(lease, registration(current));
    }

    private static Registration requireRegistration(Lease lease, Registration registration) {
        if (registration == null || registration.stopped() || registration.epoch() != lease.epoch
                || !registration.node().incarnation.equals(lease.incarnation)) {
            throw new Fenced();
        }
        return registration;
    }

    @Override
    public void heartbeat(Lease lease, Node node, List<Task> tasks) {
        ControlStore.validateObservations(config, node, tasks);
        if (!node.id.equals(lease.nodeId) || !node.incarnation.equals(lease.incarnation)) {
            throw new Fenced();
        }
        updateRegistration(lease, node, ordered(tasks));
    }

    @Override
    public void stopped(Lease lease) {
        updateRegistration(lease, null, List.of());
    }

    private void updateRegistration(Lease lease, Node node, List<Task> tasks) {
        if (!config.nodeId.equals(lease.nodeId)) {
            throw new Fenced();
        }
        try {
            String key = PREFIX + lease.nodeId;
            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
                var current = store.value(key);
                var applied = registration(current);
                if (node != null && applied != null && !applied.stopped() && applied.epoch() > lease.epoch
                        && lease.incarnation.equals(applied.node().incarnation)
                        && node.id.equals(applied.node().id)
                        && java.util.Objects.equals(node.ownerDirectoryId, applied.node().ownerDirectoryId)) {
                    // A registration may have been applied before its reply was lost. Renew through the normal
                    // majority-confirmed register path. The old epoch cannot admit tasks or stop the registration.
                    throw new Expired();
                }
                var previous = requireRegistration(lease, applied);
                long now = observedAt(previous);
                boolean stopping = node == null;
                if (!stopping && !previous.live(now)) {
                    throw new Expired();
                }
                var next = stopping
                        ? new Registration(previous.node(), previous.tasks(), lease.epoch, now, now, true)
                        : new Registration(node, tasks, lease.epoch, now, now + config.leaseMillis, false);
                var update = new Change(key, current.revision(), Model.JSON.writeValueAsString(next));
                var request = stopping ? new Mutation(UUID.randomUUID(), List.of(update)) : Mutation.heartbeat(update);
                if (commit(request)) return;
            }
        } catch (IOException failure) {
            throw new Unavailable(failure);
        }
        throw new Unavailable();
    }

    private boolean commit(List<Change> changes) throws IOException {
        return commit(changes, null);
    }

    private boolean commit(List<Change> changes, ResourcePlan resources) throws IOException {
        return commit(new Mutation(UUID.randomUUID(), changes, resources));
    }

    private boolean commit(Mutation request) throws IOException {
        var result = store.mutate(request);
        return switch (result.status()) {
            case APPLIED -> true;
            case REVISION_MISMATCH -> false;
            case REQUEST_ID_CONFLICT -> throw new IOException("CONTROL_REQUEST_ID_CONFLICT");
            case RESOURCE_CAPACITY, DESTINATION_OVERLAP -> throw new TaskService.Conflict(result.status().name());
            case SOURCE_SERVER_ID_IN_USE -> throw new TaskService.Conflict(TaskResourceClaims.Collision.SOURCE_SERVER_ID_IN_USE.code);
        };
    }

    private static Registration registration(RatisControlStore.Value current) throws IOException {
        return current.revision() == 0 ? null : Model.JSON.readValue(current.value(), Registration.class);
    }

    private static List<Task> ordered(List<Task> tasks) {
        return tasks.stream().sorted(Comparator.comparing(task -> task.id)).toList();
    }

    private static long observedAt(Registration previous) {
        long now = System.currentTimeMillis();
        // Wall-clock deadlines are for registry views only. Execution fencing has a separate authority.
        return previous == null ? now : Math.max(now, previous.observedAt());
    }

    @Override
    public Map<String, Object> page(String after, int limit) {
        if (after == null || !after.isEmpty() && !after.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
                || limit < 1 || limit > 50) {
            throw new IllegalArgumentException("NODE_CURSOR_INVALID");
        }
        try {
            confirmPolicy();
            var items = store.scan(PREFIX, after.isEmpty() ? "" : PREFIX + after, limit + 1);
            var nodes = new ArrayList<Map<String, Object>>();
            long now = System.currentTimeMillis();
            for (var item : items.subList(0, Math.min(limit, items.size()))) {
                nodes.add(nodeView(registration(item.value()), now));
            }
            var page = new LinkedHashMap<String, Object>();
            page.put("clusterId", config.id);
            page.put("mode", "SHARED_REGISTRY");
            page.put("controlBackend", "RATIS");
            boolean secure = config.ratis.peerAddresses != null;
            var configuration = awaitVoters(store::voterConfiguration);
            int voters = configuration.voters().size();
            page.put("raft", Map.of("voters", voters, "requiredQuorum", voters / 2 + 1,
                    "transport", secure ? "MTLS" : "LOOPBACK"));
            page.put("voterConfiguration", Map.of("index", Long.toString(configuration.index()),
                    "members", configuration.voters().stream().map(peer -> peer.getId().toString()).sorted().toList(),
                    "certificatePins", secure && config.ratis.tls.peerCertificateSha256 != null));
            page.put("observedAt", Instant.ofEpochMilli(now).toString());
            page.put("nodes", nodes);
            page.put("next", items.size() > limit ? nodes.getLast().get("id") : null);
            page.put("taskControlScope", "LOCAL");
            return page;
        } catch (IOException failure) {
            throw new Unavailable(failure);
        }
    }

    private static Map<String, Object> nodeView(Registration registration, long now) {
        Node node = registration.node();
        var row = new LinkedHashMap<String, Object>();
        row.put("id", node.id);
        row.put("epoch", registration.epoch());
        row.put("lastHeartbeat", Instant.ofEpochMilli(registration.observedAt()).toString());
        row.put("leaseExpiresAt", Instant.ofEpochMilli(registration.expiresAt()).toString());
        row.put("state", registration.stopped() ? "STOPPED" : registration.live(now) ? "HEALTHY" : "STALE");
        row.put("version", node.version);
        row.put("artifactSha256", node.artifactSha256);
        row.put("jvm", node.jvm);
        row.put("architecture", node.architecture);
        row.put("processors", node.processors);
        row.put("heapBytes", node.heapBytes);
        row.put("taskCapacity", node.taskCapacity);
        row.put("runningCapacity", node.runningCapacity);
        row.put("role", node.roleName());
        row.put("executionHold", node.executionHold);
        row.put("executionQuiescent", node.executionQuiescent);
        row.put("advertiseUrl", node.advertiseUrl);
        row.put("tasks", registration.tasks().stream().filter(task -> !"DELETED".equals(task.desired)).toList());
        return row;
    }

    @Override
    public void close() {
        try {
            store.close();
        } catch (IOException failure) {
            LOG.log(Level.WARNING, "CONTROL_RAFT_CLOSE_FAILED", failure);
        }
    }

    @FunctionalInterface
    interface VoterRead {
        RatisControlStore.VoterConfiguration read() throws IOException;
    }

    // A rejoining peer can serve a quorum read before it applies the current voter configuration.
    // Only retry the local observation, never an account mutation or a membership change.
    static RatisControlStore.VoterConfiguration awaitVoters(VoterRead read) throws IOException {
        long deadline = System.nanoTime() + 1_000_000_000L;
        for (int delay = 10; ; delay = Math.min(100, delay * 2)) {
            try {
                return read.read();
            } catch (RatisControlStore.VoterConfigurationPending pending) {
                if (deadline - System.nanoTime() < delay * 1_000_000L) throw pending;
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("CONTROL_VOTER_CONFIGURATION_INTERRUPTED", interrupted);
                }
            }
        }
    }

}

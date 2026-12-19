package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.UUID;

/** Pins a connection ledger to one node and its persistent directory for the lifetime of the binding. */
final class RatisWorkspaceWriteRoutes {
    record Owner(String nodeId, String directory) {
        Owner {
            if (!AccountDirectory.id(nodeId) || directory == null || !directory.matches("[a-f0-9-]{36}"))
                throw new IllegalArgumentException("WORKSPACE_WRITE_OWNER_INVALID");
        }
    }

    // Only new result plans require homogeneous binaries. Legacy SQL and history keep their existing route.
    record PlanRoute(int protocol, RatisNodeDirectory.ProbeExecutor owner, String artifact, long membership) {
        void check(RatisNodeDirectory.ProbeExecutor live, long index, java.util.Set<String> voters,
                   java.util.Map<String,String> artifacts) {
            if (protocol!=1 || artifact==null || !artifact.matches("[a-f0-9]{64}") || membership!=index
                    || owner==null || !owner.equals(live) || voters.isEmpty()
                    || !artifacts.keySet().containsAll(voters) || !artifacts.containsKey(owner.nodeId())
                    || artifacts.values().stream().anyMatch(value->!artifact.equals(value))) throw unavailable();
        }
    }

    PlanRoute planRoute(String connection) throws Exception {
        var current = executor(connection);
        var configuration = RatisNodeDirectory.awaitVoters(store::voterConfiguration);
        var proof = new PlanRoute(1,current,NodeDirectory.artifact(),configuration.index());
        checkPlanRoute(connection,proof);
        return proof;
    }

    void checkPlanRoute(String connection, PlanRoute proof) throws IOException {
        var configuration = RatisNodeDirectory.awaitVoters(store::voterConfiguration);
        var voters = new java.util.HashSet<String>();
        for (var peer : configuration.voters()) voters.add(peer.getId().toString());
        var artifacts = new java.util.HashMap<String,String>();
        for (var id : voters) artifacts.put(id,nodes.liveRecoveryNode(id).artifactSha256);
        var live = executor(connection);
        artifacts.put(live.nodeId(),nodes.liveRecoveryNode(live.nodeId()).artifactSha256);
        proof.check(live,configuration.index(),voters,artifacts);
    }

    private final RatisNodeDirectory nodes;
    private final RatisControlStore store;

    RatisWorkspaceWriteRoutes(RatisNodeDirectory nodes) {
        this.nodes = nodes;
        this.store = nodes.controlStore();
    }

    Owner owner(String id) throws IOException {
        return decode(store.value(key(id)));
    }

    Owner bind(String id, ControlStore.Lease lease) throws IOException {
        var registration = nodes.workspaceWriteExecutor(lease.nodeId);
        if (!registration.incarnation().equals(lease.incarnation) || registration.epoch() != lease.epoch)
            throw unavailable();
        return bind(id, registration);
    }

    Owner bind(String id, RatisNodeDirectory.ProbeExecutor registration) throws IOException {
        if (!registration.equals(nodes.workspaceWriteExecutor(registration.nodeId()))) throw unavailable();
        var candidate = new Owner(registration.nodeId(), registration.directory());
        String key = key(id);
        var current = store.value(key);
        if (current.revision() == 0 || current.value().isEmpty()) {
            var result = store.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), key,
                    current.revision(), Model.JSON.writeValueAsString(candidate)));
            if (result.status() == RatisControlStore.Status.APPLIED) return candidate;
            current = store.value(key);
        }
        if (!candidate.equals(decode(current))) throw new TaskService.Conflict("WORKSPACE_WRITE_OWNER_ALREADY_BOUND");
        return candidate;
    }

    RatisNodeDirectory.ProbeExecutor executor(String id) throws IOException {
        var route = owner(id);
        if (route == null) throw new TaskService.Conflict("WORKSPACE_WRITE_OWNER_REQUIRED");
        var live = nodes.workspaceWriteExecutor(route.nodeId());
        if (!route.directory().equals(live.directory())) throw unavailable();
        return live;
    }

    private static Owner decode(RatisControlStore.Value value) throws IOException {
        return value.revision() == 0 || value.value().isEmpty() ? null : Model.JSON.readValue(value.value(), Owner.class);
    }

    private static String key(String id) {
        WorkspaceWrites.connectionId(id);
        return "workspace-write/owners/" + AuditStore.hash(id);
    }

    private static TaskService.Conflict unavailable() {
        return new TaskService.Conflict("WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE");
    }
}

package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;

/** Majority-committed execution holds. Per-task desired states retain their meaning while held. */
final class RatisExecutionPolicy {
    private static final String KEY = "execution/policy";
    static final String CLUSTER_STOPPED = "CLUSTER_EXECUTION_STOPPED";
    static final String NODE_PAUSED = "NODE_EXECUTION_PAUSED";
    static final String UNKNOWN = "EXECUTION_POLICY_UNCONFIRMED";

    record Policy(boolean stopped, List<String> pausedNodes) {
        String hold(String node) { return stopped ? CLUSTER_STOPPED : pausedNodes.contains(node) ? NODE_PAUSED : null; }
    }
    record Version(long revision, Policy policy) {
        Map<String,Object> view(AccessControl.Principal principal) {
            return Map.of("revision", Long.toString(revision), "stopped", policy.stopped(),
                    "pausedNodes", policy.pausedNodes().stream().filter(principal::node).toList(),
                    "clusterActionsAllowed", !principal.scoped(), "nodeActionsAllowed", principal.taskIds == null);
        }
    }
    record Receipt(String signature, String action, String nodeId) {}

    private final RatisControlStore store;
    private final RatisCommandAudit audit;

    RatisExecutionPolicy(RatisControlStore store, String cluster) {
        this.store = store;
        this.audit = new RatisCommandAudit(store, cluster);
    }

    Version read() throws IOException {
        var value = store.value(KEY);
        Policy policy = value.revision() == 0 ? new Policy(false, List.of())
                : Model.JSON.readValue(value.value(), Policy.class);
        return new Version(value.revision(), policy);
    }

    Change transferGuard(String source, String candidate) throws IOException {
        var current = read();
        if (current.policy().hold(source) != null || current.policy().hold(candidate) != null) return null;
        return new Change(KEY, current.revision(), Model.JSON.writeValueAsString(current.policy()));
    }

    Map<String,Object> change(JsonNode input, String request, AccessControl.Principal actor) throws IOException {
        String action = input.path("action").asText("");
        String revision = input.path("expectedRevision").asText("");
        String node = input.path("nodeId").textValue();
        boolean perNode = "PAUSE_NODE".equals(action) || "RESUME_NODE".equals(action);
        if ((!perNode && !"STOP_ALL".equals(action) && !"RESUME_ALL".equals(action))
                || input.size() != (perNode ? 3 : 2)
                || perNode && (node == null || !node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"))
                || !input.path("expectedRevision").isTextual() || !revision.matches("0|[1-9][0-9]{0,18}")
                || request == null || !request.matches("[A-Za-z0-9_-]{8,128}")) {
            throw new IllegalArgumentException("EXECUTION_POLICY_REQUEST_INVALID");
        }
        if (!actor.administers() || actor.taskIds != null || (perNode ? !actor.node(node) : actor.scoped())) {
            throw new SecurityException("FORBIDDEN");
        }
        String signature = AuditStore.hash(actor.id + "\n" + actor.authorizationRevision + "\n" + action + "\n" + node + "\n" + revision);
        String receiptKey = "execution/receipts/" + AuditStore.hash(request);
        var receipt = new Receipt(signature, action, node);
        for (int attempt = 0; attempt < 8; attempt++) {
            var previous = store.value(receiptKey);
            if (previous.revision() != 0) {
                Receipt saved = Model.JSON.readValue(previous.value(), Receipt.class);
                if (!receipt.equals(saved)) throw new TaskService.Conflict("REQUEST_ID_REUSED");
                return accepted(request, saved, previous.revision());
            }
            var current = read();
            if (!revision.equals(Long.toString(current.revision())))
                throw new TaskService.Conflict("EXECUTION_POLICY_REVISION_CHANGED");
            if (perNode && store.voterConfiguration().voters().stream().noneMatch(peer -> node.equals(peer.getId().toString()))) {
                throw new TaskService.Conflict("EXECUTION_POLICY_NODE_NOT_MEMBER");
            }
            var paused = new TreeSet<>(current.policy().pausedNodes());
            if ("PAUSE_NODE".equals(action)) paused.add(node);
            if ("RESUME_NODE".equals(action)) paused.remove(node);
            var next = new Policy(perNode ? current.policy().stopped() : "STOP_ALL".equals(action), List.copyOf(paused));
            var changes = new ArrayList<>(List.of(new Change(KEY, current.revision(), Model.JSON.writeValueAsString(next)),
                    new Change(receiptKey, 0, Model.JSON.writeValueAsString(receipt))));
            var event = new AuditStore.Event();
            event.kind = "EXECUTION_POLICY"; event.actorId = actor.id; event.actorRole = actor.role.name();
            event.action = action; event.status = "COMMITTED"; event.subjectId = node;
            event.clientRequestHash = AuditStore.hash(request);
            changes.addAll(audit.append(event));
            var result = store.mutate(new Mutation(UUID.randomUUID(), changes));
            if (result.status() == RatisControlStore.Status.APPLIED) return accepted(request, receipt, result.revision());
        }
        throw new ControlStore.Unavailable();
    }

    private static Map<String,Object> accepted(String request, Receipt receipt, long revision) {
        return Map.of("requestId", request, "action", receipt.action(), "revision", Long.toString(revision), "status", "COMMITTED");
    }
}

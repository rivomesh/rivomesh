package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import java.io.IOException;
import java.time.Instant;
import java.util.*;

/** Audit revisions invalidate the view. Only the owner can decide which notices are visible. */
record RatisInbox(NodeDirectory nodes, ConnectionRegistry connections, RatisControlStore store,
                  ControlCipher cipher, TaskService tasks) {
    static final String SIGNAL = "workspace-write/notice-signal";

    private String key(AccessControl.Principal actor) {
        String scope = actor.writeScope == null ? actor.id : "tenant:"+actor.writeScope.tenant()+"\n"+actor.id;
        return "workspace-write/reads/" + AccountDirectory.hash(scope);
    }

    long revision(AccessControl.Principal actor) throws IOException {
        return Math.max(store.appliedValueHint(SIGNAL).revision(), store.appliedValueHint(key(actor)).revision());
    }

    List<WorkspaceWrites.Notice> notifications(AccessControl.Principal actor) throws Exception {
        var items = new ArrayList<WorkspaceWrites.Notice>();
        String cursor = "";
        do {
            var page = connections.workspaceWriteConnections(cursor, 50, actor,
                    id -> nodes.workspaceWriteVisible(id, actor), null, false);
            for (var row : page.connections()) {
                String id = (String) row.get("id");
                if (nodes.workspaceWriteOwner(id) == null) continue;
                var operation = new WorkspaceWriteRequest(WorkspaceWriteRequest.Kind.NOTICES, null, 0, null, null);
                var result = nodes.routedWorkspaceWrite(id, operation, actor);
                Collections.addAll(items, Model.JSON.treeToValue(result, WorkspaceWrites.Notice[].class));
            }
            cursor = page.next();
        } while (cursor != null && !cursor.isEmpty());
        tasks.currentPrincipal(actor);
        return items.stream().sorted(Comparator.comparing((WorkspaceWrites.Notice n) -> Instant.parse(n.proposedAt()))
                .reversed().thenComparing(WorkspaceWrites.Notice::id)).limit(100).toList();
    }

    private WorkspaceWrites.Reads decode(String key, RatisControlStore.Value value) throws IOException {
        return value.revision() == 0 ? null : Model.JSON.readValue(cipher.open(key, value.value()), WorkspaceWrites.Reads.class);
    }

    Set<String> seen(AccessControl.Principal actor, List<WorkspaceWrites.Notice> items) throws IOException {
        String key = key(actor);
        return WorkspaceWrites.visibleReads(decode(key, store.value(key)), items);
    }

    Set<String> markRead(AccessControl.Principal actor, JsonNode input) throws Exception {
        var items = notifications(actor);
        String key = key(actor);
        for (int attempt = 0; attempt < 3; attempt++) {
            var prior = store.value(key);
            var previous = WorkspaceWrites.visibleReads(decode(key, prior), items);
            var seen = WorkspaceWrites.mergeReads(previous, input, items);
            if (seen.equals(previous)) return seen;
            var changes = new ArrayList<RatisControlStore.Change>();
            String data = Model.JSON.writeValueAsString(new WorkspaceWrites.Reads(seen));
            changes.add(new RatisControlStore.Change(key, prior.revision(), cipher.seal(key, data)));
            var guard = tasks.guardManagedAccess(actor);
            if (guard != null) changes.add(guard);
            var result = store.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), changes));
            if (result.status() == RatisControlStore.Status.APPLIED) return seen;
            if (result.status() != RatisControlStore.Status.REVISION_MISMATCH) break;
        }
        throw new IOException("NOTIFICATION_READ_UNAVAILABLE");
    }
}

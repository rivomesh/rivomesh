package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;

/** Authoritative creator grants, independent of the node that currently owns the task. */
final class RatisTaskCreatorAccess {
    private static final int PAGE_SIZE = 50;

    record Grant(String taskId, String accountKey, String receipt) {
        String revision() { return AuditStore.hash(taskId + "\n" + accountKey + "\n" + receipt); }
    }

    private final RatisControlStore store;
    private final RatisCommandAudit audit;

    RatisTaskCreatorAccess(RatisControlStore store, String cluster) {
        this.store = store;
        audit = new RatisCommandAudit(store, cluster);
    }

    List<String> tasks(String account) throws IOException {
        String prefix = accountPrefix(account);
        var ids = new ArrayList<String>();
        String after = "";
        while (true) {
            var items = store.scan(prefix, after, PAGE_SIZE);
            for (var item : items) {
                if (!item.value().value().isEmpty()) ids.add(item.value().value());
            }
            if (items.size() < PAGE_SIZE) return ids;
            after = items.getLast().key();
        }
    }

    Grant grant(String taskId) throws IOException {
        var stored = store.value(taskKey(taskId));
        return (stored.revision() == 0 || stored.value().isEmpty()) ? null : Model.JSON.readValue(stored.value(), Grant.class);
    }

    List<Change> open(String taskId, String account, String request) throws IOException {
        var grant = new Grant(taskId, account, request);
        String key = taskKey(taskId);
        String index = accountPrefix(account) + compact(AuditStore.hash(taskId));
        return List.of(new Change(key, store.value(key).revision(), Model.JSON.writeValueAsString(grant)),
                new Change(index, store.value(index).revision(), taskId));
    }

    List<Change> remove(String taskId, String expected) throws IOException {
        String key = taskKey(taskId);
        var stored = store.value(key);
        if ((stored.revision() == 0 || stored.value().isEmpty())) return List.of();
        var grant = Model.JSON.readValue(stored.value(), Grant.class);
        if (expected != null && !grant.revision().equals(expected))
            throw new TaskService.Conflict("TASK_REVISION_CHANGED");
        String index = accountPrefix(grant.accountKey()) + compact(AuditStore.hash(taskId));
        return List.of(new Change(key, stored.revision(), ""), new Change(index, store.value(index).revision(), ""));
    }

    Map<String, Object> revoke(String taskId, String expected, AccessControl.Principal actor, Change authority)
            throws IOException {
        for (int attempt = 0; attempt < 8; attempt++) {
            var changes = new ArrayList<>(remove(taskId, expected));
            if (changes.isEmpty()) throw new NoSuchElementException("TASK_CREATOR_ACCESS_NOT_FOUND");
            changes.add(authority);
            var event = new AuditStore.Event();
            event.kind = "COMMAND";
            event.actorId = actor.id;
            event.actorRole = actor.role.name();
            event.taskId = taskId;
            event.action = "DELETE_TASK_CREATOR_ACCESS";
            event.status = "COMMITTED";
            changes.addAll(audit.append(event));
            if (store.mutate(new Mutation(UUID.randomUUID(), changes)).status() == Status.APPLIED)
                return Map.of("id", taskId, "creatorAccessActive", false);
            if (store.value(authority.key()).revision() != authority.expectedRevision())
                throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
        }
        throw new ControlStore.Unavailable();
    }

    private static String taskKey(String task) { return "task-creator/by-task/" + AuditStore.hash(task); }
    private static String compact(String hex) {
        return java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(java.util.HexFormat.of().parseHex(hex));
    }

    private static String accountPrefix(String account) { return "task-creator/by-account/" + compact(account) + "/"; }
}

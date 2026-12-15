package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.Logger;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;

/** Replays locally committed security and workspace execution events into the shared audit chain. */
final class RatisSecurityAudit implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(RatisSecurityAudit.class.getName());
    private static final Set<String> SESSION_ACTIONS = Set.of("POST_SESSION", "POST_SESSION_LOGIN", "POST_SESSION_LOGOUT",
            "GET_OIDC_START", "GET_OIDC_CALLBACK", "POST_OIDC_CALLBACK", "POST_OIDC_BACKCHANNEL_LOGOUT", "POST_RATIS_CLAIM", "POST_PASSWORD_SESSION");
    private static final Set<String> DENIAL_CODES = Set.of("UNAUTHORIZED", "FORBIDDEN", "AUTHENTICATION_CONFLICT",
            "CSRF_REJECTED", "ORIGIN_REJECTED", "SESSION_BEARER_REQUIRED", "SESSION_COOKIE_REQUIRED");

    record Cursor(String storeId, String node, long sequence, String hash) {}

    private final RatisControlStore store;
    private final RatisCommandAudit audit;
    private final TaskService tasks;
    private final RatisTaskCommands commands;
    private final Supplier<ControlStore.Lease> lease;
    private final String cursorKey;
    private final ScheduledExecutorService executor;

    RatisSecurityAudit(RatisControlStore store, TaskService tasks, RatisTaskCommands commands,
                       Supplier<ControlStore.Lease> lease, String cluster, String directory) {
        this.store = store;
        audit = new RatisCommandAudit(store, cluster);
        this.tasks = tasks;
        this.commands = commands;
        this.lease = lease;
        cursorKey = "audit/security-cursors/" + AuditStore.hash(directory);
        executor = Executors.newSingleThreadScheduledExecutor(work -> {
            var thread = new Thread(work, "rivomesh-ratis-security-audit");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::poll, 0, 500, TimeUnit.MILLISECONDS);
    }

    private void poll() {
        try {
            var current = lease.get();
            commands.confirmPolicy();
            replicate(current.nodeId);
        } catch (ControlStore.Fenced | ControlStore.Expired | ControlStore.Unavailable | IOException unavailable) {
            // The local audit retains the committed events until quorum can confirm the cursor.
        } catch (Exception invalid) {
            LOG.warning("RATIS_SECURITY_AUDIT_FAILED " + TaskService.safeCode(invalid));
        }
    }

    private void replicate(String node) throws IOException {
        var value = store.value(cursorKey);
        Cursor cursor = value.revision() == 0 ? null : Model.JSON.readValue(value.value(), Cursor.class);
        long after = cursor == null ? 0 : cursor.sequence();
        var page = localPage(after);
        String origin = (String) page.get("storeId");
        if (cursor != null && (!cursor.storeId().equals(origin) || !cursor.node().equals(node))) {
            throw new TaskService.Conflict("AUDIT_ORIGIN_CHANGED");
        }
        long retained = ((Number) page.get("after")).longValue();
        String previous = (String) page.get("previousHash");
        AuditStore.Event saved = null;
        long next = retained;
        if (retained > after) {
            saved = new AuditStore.Event();
            saved.kind = "RATIS_SECURITY_AUDIT_GAP";
            saved.status = "HISTORY_EXPIRED";
            saved.migrationAnchor = Map.of("previousSequence", after, "retainedAnchor", retained);
        } else {
            if (cursor != null && !cursor.hash().equals(previous)) {
                throw new TaskService.Conflict("AUDIT_CHAIN_INVALID");
            }
            JsonNode events = Model.JSON.valueToTree(page.get("events"));
            for (JsonNode row : events) {
                next = row.path("sequence").longValue();
                previous = row.path("hash").asText();
                if (!securityEvent(row)) continue;
                ObjectNode event = row.deepCopy();
                event.remove(java.util.List.of("hash", "previousHash"));
                saved = Model.JSON.treeToValue(event, AuditStore.Event.class);
                break;
            }
        }
        if (next == after) return;
        var update = new Cursor(origin, node, next, previous);
        var changes = new ArrayList<Change>();
        changes.add(new Change(cursorKey, value.revision(), Model.JSON.writeValueAsString(update)));
        if (saved != null) {
            saved.originNodeId = node;
            saved.originStoreId = origin;
            saved.originSequence = next;
            saved.originHash = previous;
            changes.addAll(audit.append(saved));
            if ("WORKSPACE_WRITE_FINISHED".equals(saved.kind)) {
                var signal = store.value(RatisInbox.SIGNAL);
                changes.add(new Change(RatisInbox.SIGNAL, signal.revision(), "changed"));
            }
        }
        // A concurrent append or cursor change leaves both the event and cursor unapplied.
        store.mutate(new Mutation(UUID.randomUUID(), changes));
    }

    private Map<String, Object> localPage(long after) throws AuditStore.Unavailable {
        try {
            return tasks.localAuditPage(after, 50);
        } catch (TaskService.Conflict expired) {
            if (!"AUDIT_HISTORY_EXPIRED".equals(expired.getMessage())) throw expired;
            return tasks.localAuditPage(0, 50);
        }
    }

    private static boolean securityEvent(JsonNode event) {
        String kind = event.path("kind").asText();
        String action = event.path("action").asText();
        if ("ACCOUNT_COMMITTED".equals(kind) || "WORKSPACE_WRITE_FINISHED".equals(kind)) return true;
        if ("HTTP_END".equals(kind) && ("GET_AUDIT_SQL_DETAIL".equals(action)
                || "PUT_WORKSPACE_WRITE_OWNER".equals(action))) return true;
        if (event.path("sql").isObject() && switch (kind) {
            case "HTTP_END" -> "EXECUTE_NATIVE_SQL".equals(action);
            case "CONNECTION_QUERY_FINISHED" -> "EXECUTE_CONNECTION_QUERY".equals(action);
            default -> false;
        }) return true;
        if (!"HTTP_BEGIN".equals(kind) && !"HTTP_END".equals(kind)) return false;
        return SESSION_ACTIONS.contains(action) || action.endsWith("_ACCOUNTS") && !action.startsWith("GET_")
                || DENIAL_CODES.contains(event.path("code").asText());
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}

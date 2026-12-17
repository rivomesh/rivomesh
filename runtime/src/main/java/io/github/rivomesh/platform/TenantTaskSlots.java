package io.github.rivomesh.platform;

import io.github.rivomesh.SourceCaptureRecovery;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import static io.github.rivomesh.platform.RatisControlStore.Change;

/** A slot belongs to the task across lease changes. An uncertain outcome keeps the reservation. */
final class TenantTaskSlots {
    private static final String PREFIX = "tenant/runs/";
    private static final String RUNNING = "running";

    private TenantTaskSlots() {}

    static boolean tracked(String action) {
        return starts(action) || validates(action) || "STOP".equals(action) || "PAUSE".equals(action)
                || TaskRequest.DELETE_ARCHIVED_TASK.equals(action);
    }

    private static boolean validates(String action) {
        return "VALIDATE".equals(action) || "VALIDATE_RETRY".equals(action) || "REPAIR_EXECUTE".equals(action);
    }

    static boolean starts(String action) {
        return action != null && ("START".equals(action) || "RESUME".equals(action)
                || SourceCaptureRecovery.topologyAction(action) != null || conditionalStart(action));
    }

    private static boolean conditionalStart(String action) {
        return "RESUME_TARGET".equals(action) || "CAPTURE_EXCLUDE".equals(action)
                || SourceDdlRoutes.forAction(action) != null;
    }

    // A successful recovery may leave the pipeline paused. Read the owner's committed
    // decision before entering JDBC so that no database lock is held across TaskService.
    static String settlement(TaskService tasks, TenantExecution scope, String action, String phase) {
        if (scope != null && "SUCCEEDED".equals(phase) && conditionalStart(action)
                && !"RUNNING".equals(tasks.recoveryState(scope.task()).desired())) return "PAUSE";
        return action;
    }

    // Empty means free. A rejected retry must not release an earlier successful START.
    private static String transition(String held, String action, String request, String phase) {
        // Validation always commits PAUSED, including a completed validation that found errors.
        if (validates(action) && "FAILED".equals(phase)) return "";
        if (!starts(action)) return "SUCCEEDED".equals(phase) ? "" : held;
        if ("QUEUED".equals(phase) || "PENDING".equals(phase))
            return held.isEmpty() ? AuditStore.hash(request) : held;
        if (request == null && !held.isEmpty()) return held;
        if ("SUCCEEDED".equals(phase)) return RUNNING;
        if (("FAILED".equals(phase) || "REJECTED".equals(phase) || "CANCELLED".equals(phase))
                && held.equals(AuditStore.hash(request))) return "";
        return held;
    }

    // The caller already holds the shared access root lock through command admission / settlement.
    static void jdbc(JdbcControlStore db, Connection c, String cluster, TenantExecution scope,
                     String action, String request, String phase) throws SQLException {
        if (scope == null || !tracked(action)) return;
        String tenant = scope.tenant(), task = scope.task(), table = db.table("tenant_run");
        String held;
        try (var q = db.prepare(c,"SELECT token FROM "+table+" WHERE cluster_id=? AND tenant_id=? AND task_id=?",
                cluster,tenant,task); var row = q.executeQuery()) {
            held = row.next() ? row.getString(1) : "";
        }
        String next = transition(held,action,request,phase);
        if (held.equals(next)) return;
        if (held.isEmpty()) {
            try (var q = db.prepare(c,"SELECT COUNT(*) FROM "+table+" WHERE cluster_id=? AND tenant_id=?",
                    cluster,tenant); var count = q.executeQuery()) {
                count.next();
                TenantDirectory.Quota.CONCURRENT_TASKS.check(scope.concurrentLimit(),count.getLong(1)+1);
            }
            db.update(c,"INSERT INTO "+table+" (cluster_id,tenant_id,task_id,token) VALUES (?,?,?,?)",cluster,tenant,task,next);
        } else if (next.isEmpty()) {
            db.update(c,"DELETE FROM "+table+" WHERE cluster_id=? AND tenant_id=? AND task_id=?",cluster,tenant,task);
        } else {
            db.update(c,"UPDATE "+table+" SET token=? WHERE cluster_id=? AND tenant_id=? AND task_id=?",next,cluster,tenant,task);
        }
    }

    static boolean slotKey(String key) {
        return key.startsWith(PREFIX);
    }

    static void ratis(RatisControlStore store, List<Change> changes, TenantExecution scope,
                      String action, String request, String phase) throws IOException {
        if (scope == null || !tracked(action)) return;
        String key = PREFIX+"task/"+AuditStore.hash(scope.tenant()+"/"+scope.task());
        var prior = store.value(key);
        String held = prior.value() == null ? "" : prior.value();
        String next = transition(held,action,request,phase);
        if (held.equals(next)) return;
        if (held.isEmpty() || next.isEmpty()) {
            String counter = PREFIX+"count/"+scope.tenant();
            var total = store.value(counter);
            long count = total.revision() == 0 ? 0 : Long.parseLong(total.value());
            long updated = Math.addExact(count,held.isEmpty() ? 1 : -1);
            if (updated < 0) throw new TaskService.Conflict("TENANT_RUN_COUNT_INVALID");
            if (held.isEmpty()) TenantDirectory.Quota.CONCURRENT_TASKS.check(scope.concurrentLimit(),updated);
            changes.add(new Change(counter,total.revision(),Long.toString(updated)));
        }
        changes.add(new Change(key,prior.revision(),next));
    }
}

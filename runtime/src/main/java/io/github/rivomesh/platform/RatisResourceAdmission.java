package io.github.rivomesh.platform;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static io.github.rivomesh.platform.RatisControlStore.ResourcePlan;
import static io.github.rivomesh.platform.RatisControlStore.Status;

/** Logical task reservations in the same applied transaction as Raft ownership. */
final class RatisResourceAdmission {
    private static final int BATCH = 200;

    private RatisResourceAdmission() {}

    static boolean physicalClaimOccupied(Connection db,RatisControlStore.PhysicalClaim claim) throws SQLException {
        try(var query=db.prepareStatement("""
                SELECT 1 FROM control_resources WHERE resource_hash=? AND task_hash<>? AND BITAND(kind, CAST(? AS INT))<>0
                UNION ALL
                SELECT 1 FROM control_maintenance_resources WHERE resource_hash=? AND task_hash<>? AND BITAND(kind, CAST(? AS INT))<>0
                FETCH FIRST ROW ONLY
                """)){
            for(int from:new int[]{1,4}){
                query.setString(from,claim.resourceHash());
                query.setString(from+1,claim.taskHash());
                query.setInt(from+2,TaskResourceClaims.businessConflictMask());
            }
            try(var rows=query.executeQuery()){
                return rows.next();
            }
        }
    }

    static void create(Connection db) throws SQLException {
        try (var ddl = db.createStatement()) {
            ddl.execute("CREATE TABLE IF NOT EXISTS control_resources (resource_hash VARCHAR(43) NOT NULL, "
                    + "task_hash VARCHAR(64) NOT NULL, kind INT NOT NULL, PRIMARY KEY (resource_hash, task_hash))");
            ddl.execute("CREATE TABLE IF NOT EXISTS control_maintenance_resources (resource_hash VARCHAR(43) NOT NULL, "
                    + "task_hash VARCHAR(64) NOT NULL, operation_hash VARCHAR(64) NOT NULL, kind INT NOT NULL, "
                    + "PRIMARY KEY (resource_hash, task_hash, operation_hash))");
            ddl.execute("CREATE INDEX IF NOT EXISTS control_maintenance_by_operation "
                    + "ON control_maintenance_resources (task_hash, operation_hash)");
        }
    }

    static Status reserve(Connection db, ResourcePlan plan) throws SQLException {
        var maintenance = plan.maintenance();
        boolean temporary = maintenance != null && !maintenance.settle();
        if (plan.claims().isEmpty() && maintenance == null) return Status.APPLIED;
        var keys = new ArrayList<>(plan.claims().keySet());
        var previous = new HashMap<String,Integer>();
        for (int from = 0; from < keys.size(); from += BATCH) {
            var page = keys.subList(from, Math.min(from + BATCH, keys.size()));
            String markers = String.join(",", Collections.nCopies(page.size(), "?"));
            try (var query = db.prepareStatement("SELECT resource_hash, task_hash, kind, operation_hash FROM ("
                    + "SELECT resource_hash, task_hash, kind, CAST(NULL AS VARCHAR(64)) AS operation_hash FROM control_resources "
                    + "WHERE resource_hash IN (" + markers + ") UNION ALL "
                    + "SELECT resource_hash, task_hash, kind, operation_hash FROM control_maintenance_resources "
                    + "WHERE resource_hash IN (" + markers + ")) AS active_resources ORDER BY resource_hash, task_hash")) {
                for (int i = 0; i < page.size(); i++) {
                    query.setString(i + 1, page.get(i));
                    query.setString(i + 1 + page.size(), page.get(i));
                }
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        String hash = rows.getString(1);
                        int kind = rows.getInt(3);
                        if (plan.taskHash().equals(rows.getString(2))) {
                            String source = rows.getString(4);
                            if (temporary ? maintenance.requestHash().equals(source) : source == null) previous.put(hash, kind);
                        } else {
                            var conflict = TaskResourceClaims.conflict(plan.claims().get(hash), kind);
                            if (conflict != null) return Status.valueOf(conflict.name());
                        }
                    }
                }
            }
        }
        long finishing = maintenance != null && maintenance.settle() ? pendingCount(db, plan) : 0;
        var retired = maintenance != null && maintenance.pruneRetiredBusiness()
                ? retiredBusiness(db, plan) : Collections.<String>emptyList();
        try (var count = db.createStatement(); var rows = count.executeQuery(
                "SELECT (SELECT COUNT(*) FROM control_resources) + (SELECT COUNT(*) FROM control_maintenance_resources)")) {
            rows.next();
            if (rows.getLong(1) + keys.size() - previous.size() - finishing - retired.size() > TaskResourceClaims.MAX_CLAIMS) {
                return Status.RESOURCE_CAPACITY;
            }
        }
        reserveChecked(db, plan, previous, temporary);
        if (!retired.isEmpty()) {
            try (var remove = db.prepareStatement("DELETE FROM control_resources WHERE task_hash=? AND resource_hash=?")) {
                remove.setString(1, plan.taskHash());
                for (String hash : retired) {
                    remove.setString(2, hash);
                    remove.addBatch();
                }
                remove.executeBatch();
            }
        }
        if (maintenance != null && maintenance.settle()) {
            try (var remove = db.prepareStatement("DELETE FROM control_maintenance_resources WHERE task_hash=? AND operation_hash=?")) {
                remove.setString(1, plan.taskHash());
                remove.setString(2, maintenance.requestHash());
                remove.executeUpdate();
            }
        }
        return Status.APPLIED;
    }

    private static java.util.List<String> retiredBusiness(Connection db, ResourcePlan plan) throws SQLException {
        var retired = new ArrayList<String>();
        try (var query = db.prepareStatement("""
                SELECT resource.resource_hash FROM control_resources resource
                JOIN control_maintenance_resources pending ON pending.task_hash=resource.task_hash
                    AND pending.resource_hash=resource.resource_hash
                WHERE resource.task_hash=? AND pending.operation_hash=? AND resource.kind=? AND pending.kind=?
                """)) {
            query.setString(1, plan.taskHash());
            query.setString(2, plan.maintenance().requestHash());
            query.setInt(3, TaskResourceClaims.BUSINESS);
            query.setInt(4, TaskResourceClaims.BUSINESS);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String hash = rows.getString(1);
                    if (!plan.claims().containsKey(hash)) retired.add(hash);
                }
            }
        }
        return retired;
    }

    private static long pendingCount(Connection db, ResourcePlan plan) throws SQLException {
        try (var query = db.prepareStatement("SELECT COUNT(*) FROM control_maintenance_resources WHERE task_hash=? AND operation_hash=?")) {
            query.setString(1, plan.taskHash());
            query.setString(2, plan.maintenance().requestHash());
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    private static void reserveChecked(Connection db, ResourcePlan plan, Map<String,Integer> previous, boolean temporary)
            throws SQLException {
        String statement = temporary
                ? "MERGE INTO control_maintenance_resources (resource_hash, task_hash, operation_hash, kind) "
                    + "KEY(resource_hash, task_hash, operation_hash) VALUES (?, ?, ?, ?)"
                : "MERGE INTO control_resources (resource_hash, task_hash, kind) KEY(resource_hash, task_hash) VALUES (?, ?, ?)";
        try (var upsert = db.prepareStatement(statement)) {
            for (var entry : plan.claims().entrySet()) {
                int before = previous.getOrDefault(entry.getKey(), 0);
                int after = entry.getValue() | before;
                if (before == after) continue;
                upsert.setString(1, entry.getKey());
                upsert.setString(2, plan.taskHash());
                if (temporary) upsert.setString(3, plan.maintenance().requestHash());
                upsert.setInt(temporary ? 4 : 3, after);
                upsert.addBatch();
            }
            upsert.executeBatch();
        }
    }
}

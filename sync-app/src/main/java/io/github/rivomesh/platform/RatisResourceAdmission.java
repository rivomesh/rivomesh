package io.github.rivomesh.platform;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;

import static io.github.rivomesh.platform.RatisControlStore.ResourcePlan;
import static io.github.rivomesh.platform.RatisControlStore.Status;

/** Logical task reservations in the same applied transaction as Raft ownership. */
final class RatisResourceAdmission {
    private static final int BATCH = 200;

    private RatisResourceAdmission() {}

    static void create(Connection db) throws SQLException {
        try (var ddl = db.createStatement()) {
            ddl.execute("CREATE TABLE IF NOT EXISTS control_resources (resource_hash VARCHAR(43) NOT NULL, "
                    + "task_hash VARCHAR(64) NOT NULL, kind INT NOT NULL, PRIMARY KEY (resource_hash, task_hash))");
        }
    }

    static Status reserve(Connection db, ResourcePlan plan) throws SQLException {
        if (plan.claims().isEmpty()) return Status.APPLIED;
        var keys = new ArrayList<>(plan.claims().keySet());
        var previous = new HashMap<String, Integer>();
        for (int from = 0; from < keys.size(); from += BATCH) {
            var page = keys.subList(from, Math.min(from + BATCH, keys.size()));
            String markers = String.join(",", Collections.nCopies(page.size(), "?"));
            try (var query = db.prepareStatement("SELECT resource_hash, task_hash, kind FROM control_resources "
                    + "WHERE resource_hash IN (" + markers + ") ORDER BY resource_hash, task_hash")) {
                for (int i = 0; i < page.size(); i++) query.setString(i + 1, page.get(i));
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        String hash = rows.getString(1);
                        int kind = rows.getInt(3);
                        if (plan.taskHash().equals(rows.getString(2))) {
                            previous.put(hash, kind);
                        } else {
                            var conflict = TaskResourceClaims.conflict(plan.claims().get(hash), kind);
                            if (conflict != null) return Status.valueOf(conflict.name());
                        }
                    }
                }
            }
        }
        try (var count = db.createStatement(); var rows = count.executeQuery("SELECT COUNT(*) FROM control_resources")) {
            rows.next();
            if (rows.getLong(1) + keys.size() - previous.size() > TaskResourceClaims.MAX_CLAIMS) {
                return Status.RESOURCE_CAPACITY;
            }
        }
        try (var upsert = db.prepareStatement("MERGE INTO control_resources (resource_hash, task_hash, kind) "
                + "KEY(resource_hash, task_hash) VALUES (?, ?, ?)")) {
            for (var entry : plan.claims().entrySet()) {
                int before = previous.getOrDefault(entry.getKey(), 0);
                int after = entry.getValue() | before;
                if (before == after) continue;
                upsert.setString(1, entry.getKey());
                upsert.setString(2, plan.taskHash());
                upsert.setInt(3, after);
                upsert.addBatch();
            }
            upsert.executeBatch();
        }
        return Status.APPLIED;
    }
}

package io.github.rivomesh.cdc;

import java.util.Map;
import java.util.TreeMap;

/** Uses the existing journal job row to hold admission closed across process restarts. */
final class ClickHouseDataMaintenance {
    private static final String STATE = "MAINTENANCE";
    private static final String CODE = "CLICKHOUSE_DATA_MAINTENANCE";

    private ClickHouseDataMaintenance() {}

    static boolean active(Map<String, Object> job) {
        return STATE.equals(job.get("state"));
    }

    static void requireInactive(Map<String, Object> job) {
        if (active(job)) throw new IllegalStateException(CODE + "_ACTIVE");
    }

    static TargetMigrationJournals.Cut originalCut(TargetMigrationJournals.Cut cut, String intentDigest) {
        var job = cut.task();
        if (!active(job)) return cut;
        requireReleased(job);
        if (!(CODE + "_" + intentDigest).equals(job.get("errorCode")) || (long) job.get("errorGeneration") < 1)
            throw new IllegalStateException(CODE + "_INTENT_MISMATCH");
        var original = new TreeMap<>(job);
        original.put("state", "RUNNING");
        original.put("errorCode", null);
        original.put("errorGeneration", (long) job.get("errorGeneration") - 1);
        return new TargetMigrationJournals.Cut(cut.key(), original, cut.subscriber());
    }

    static void change(TargetMigrationJournals.LockedCut locked, String intentDigest, boolean reserve) throws Exception {
        var cut = locked.cut();
        var job = cut.task();
        requireReleased(job);
        boolean active = active(job);
        if (active) originalCut(cut, intentDigest);
        if (reserve && active) return;
        if (!reserve && !active) throw new IllegalStateException(CODE + "_NOT_ACTIVE");
        if (reserve && (!"RUNNING".equals(job.get("state")) || job.get("errorCode") != null))
            throw new IllegalStateException(CODE + "_CLEAN_STOP_REQUIRED");

        var journal = locked.journal();
        var connection = locked.connection();
        if (!journal.localH2()) throw new IllegalArgumentException(CODE + "_PROFILE_UNSUPPORTED");
        if (reserve && JdbcJournal.hasTargetGaps((int) job.get("format")))
            JdbcSkipJournal.requireNoPending(journal, connection, null);
        String code = CODE + "_" + intentDigest;
        long previousErrorGeneration = (long) job.get("errorGeneration");
        String sql = "UPDATE " + journal.table("job") + " SET run_state=?,error_code=?,error_generation=?"
                + " WHERE pipeline_id=? AND generation=? AND epoch=? AND error_generation=? AND run_state=?"
                + " AND owner IS NULL AND lease_until=0 AND error_code IS NOT DISTINCT FROM ?";
        if (JdbcJournal.execute(connection, sql, reserve ? STATE : "RUNNING", reserve ? code : null,
                reserve ? Math.addExact(previousErrorGeneration, 1) : previousErrorGeneration,
                cut.key().pipelineId(), job.get("generation"), job.get("epoch"), previousErrorGeneration,
                job.get("state"), reserve ? null : code) != 1)
            throw new IllegalStateException(CODE + "_CUT_CHANGED");
        connection.commit();
    }

    private static void requireReleased(Map<String, Object> job) {
        if (job.get("owner") != null || (long) job.get("lease") != 0)
            throw new IllegalStateException(CODE + "_CLEAN_STOP_REQUIRED");
    }
}

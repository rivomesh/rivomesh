package io.github.rivomesh.cdc;

import java.util.Map;
import java.util.TreeMap;

/** Uses the existing journal job row to hold admission closed across process restarts. */
public final class TargetDataMaintenance {
    private static final String STATE = "MAINTENANCE";

    public static final class Active extends IllegalStateException {
        private Active(String code) { super(code); }
    }

    private TargetDataMaintenance() {}

    static boolean active(Map<String, Object> job) {
        return STATE.equals(job.get("state"));
    }

    static void requireInactive(Map<String, Object> job) {
        String error = activeError(job.get("state"), job.get("errorCode"));
        if (error != null) throw new Active(error);
    }

    public static String activeError(Object state, Object storedCode) {
        return STATE.equals(state) ? TargetRecoveryCompatibility.activeMaintenanceCode(storedCode) : null;
    }

    static TargetMigrationJournals.Cut originalCut(TargetMigrationJournals.Cut cut, String intentDigest,
                                                    String maintenanceCode) {
        var job = cut.task();
        if (!active(job)) return cut;
        requireReleased(job, maintenanceCode);
        if (!(maintenanceCode + "_" + intentDigest).equals(job.get("errorCode"))
                || (long) job.get("errorGeneration") < 1)
            throw new IllegalStateException(maintenanceCode + "_INTENT_MISMATCH");
        var original = new TreeMap<>(job);
        original.put("state", "RUNNING");
        original.put("errorCode", null);
        original.put("errorGeneration", (long) job.get("errorGeneration") - 1);
        return new TargetMigrationJournals.Cut(cut.key(), original, cut.subscriber());
    }

    static void change(TargetMigrationJournals.LockedCut locked, String intentDigest, boolean reserve,
                       String maintenanceCode) throws Exception {
        var cut = locked.cut();
        var job = cut.task();
        requireReleased(job, maintenanceCode);
        boolean active = active(job);
        if (active) originalCut(cut, intentDigest, maintenanceCode);
        if (reserve && active) return;
        if (!reserve && !active) throw new IllegalStateException(maintenanceCode + "_NOT_ACTIVE");
        if (reserve && (!"RUNNING".equals(job.get("state")) || job.get("errorCode") != null))
            throw new IllegalStateException(maintenanceCode + "_CLEAN_STOP_REQUIRED");

        var journal = locked.journal();
        var connection = locked.connection();
        if (!journal.embeddedJournal()) throw new IllegalArgumentException(maintenanceCode + "_PROFILE_UNSUPPORTED");
        if (reserve && JdbcJournal.hasTargetGaps((int) job.get("format")))
            JdbcSkipJournal.requireNoPending(journal, connection, null);
        String code = maintenanceCode + "_" + intentDigest;
        long previousErrorGeneration = (long) job.get("errorGeneration");
        String sql = "UPDATE " + journal.table("job") + " SET run_state=?,error_code=?,error_generation=?"
                + " WHERE pipeline_id=? AND generation=? AND epoch=? AND error_generation=? AND run_state=?"
                + " AND owner IS NULL AND lease_until=0 AND error_code IS NOT DISTINCT FROM ?";
        if (JdbcJournal.execute(connection, sql, reserve ? STATE : "RUNNING", reserve ? code : null,
                reserve ? Math.addExact(previousErrorGeneration, 1) : previousErrorGeneration,
                cut.key().pipelineId(), job.get("generation"), job.get("epoch"), previousErrorGeneration,
                job.get("state"), reserve ? null : code) != 1)
            throw new IllegalStateException(maintenanceCode + "_CUT_CHANGED");
        connection.commit();
    }

    private static void requireReleased(Map<String, Object> job, String maintenanceCode) {
        if (job.get("owner") != null || (long) job.get("lease") != 0)
            throw new IllegalStateException(maintenanceCode + "_CLEAN_STOP_REQUIRED");
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcOwnershipLayout;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;

/** The current Dameng writer must not initialize legacy names beside renamed state. */
final class DmTargetLayoutAdmission {
    static final List<String> RECEIPTS = List.of("job", "table", "skip", "repair", "compensation");
    static final List<String> RECEIPT_NAMES = RECEIPTS.stream()
            .flatMap(suffix -> java.util.stream.Stream.of("rm3_sink_" + suffix, "rm_sink_" + suffix)).toList();
    private static final List<String> CURRENT_RECEIPTS = RECEIPTS.stream().map(suffix -> "rm_sink_" + suffix).toList();
    private static final List<String> CURRENT_OWNERSHIP = List.of(JdbcOwnershipLayout.CURRENT_TABLE);
    private static final int INSUFFICIENT_PRIVILEGE = -5504;

    private DmTargetLayoutAdmission() {}

    static void requireWriterLayout(Connection db, String metadata, Iterable<String> destinations) {
        refuseObservedCurrent(db, metadata, CURRENT_RECEIPTS);
        for (String destination : destinations) requireOwnershipLayout(db, destination);
    }

    static void requireOwnershipLayout(Connection db, String schema) {
        refuseObservedCurrent(db, schema, CURRENT_OWNERSHIP);
    }

    static boolean markerVisible(Connection db, String schema, String name) throws SQLException {
        return observed(db, schema, List.of(name), false);
    }

    private static void refuseObservedCurrent(Connection db, String schema, List<String> names) {
        try {
            if (observed(db, schema, names, true)) throw reviewRequired();
        } catch (SQLException unavailable) {
            if (unavailable.getErrorCode() != INSUFFICIENT_PRIVILEGE) throw catalogUnavailable(unavailable);
            try {
                if (observed(db, schema, names, false)) throw reviewRequired();
            } catch (SQLException filteredUnavailable) {
                throw catalogUnavailable(filteredUnavailable);
            }
        }
    }

    private static boolean observed(Connection db, String schema, List<String> names, boolean unfiltered)
            throws SQLException {
        String dictionary = unfiltered ? "SYS.SYSOBJECTS" : "SYS.VSYSOBJECTS";
        String values = String.join(",", Collections.nCopies(names.size(), "?"));
        // A filtered result can reveal a conflict. It cannot certify absence in a delegated schema.
        try (var query = db.prepareStatement("""
                SELECT 1
                FROM %1$s namespace
                JOIN %1$s obj ON obj.SCHID=namespace.ID AND obj.TYPE$='SCHOBJ'
                WHERE namespace.TYPE$='SCH' AND namespace.NAME=? AND obj.NAME IN (%2$s)
                """.formatted(dictionary, values))) {
            query.setQueryTimeout(5);
            query.setMaxRows(1);
            query.setString(1, schema);
            for (int index = 0; index < names.size(); index++) query.setString(index + 2, names.get(index));
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static IllegalStateException reviewRequired() {
        return new IllegalStateException("DM_TARGET_LAYOUT_REVIEW_REQUIRED");
    }

    private static IllegalStateException catalogUnavailable(SQLException unavailable) {
        return new IllegalStateException("DM_TARGET_LAYOUT_CATALOG_UNAVAILABLE", unavailable);
    }
}

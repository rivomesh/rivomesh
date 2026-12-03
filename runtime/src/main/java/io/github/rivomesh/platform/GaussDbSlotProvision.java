package io.github.rivomesh.platform;

import io.github.rivomesh.GaussDbCnSlots;
import io.github.rivomesh.cdc.Codec;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Creates one slot explicitly requested by the task wizard using its pinned source connection. */
final class GaussDbSlotProvision {
    static final String REPLICATION_PRIVILEGE_SQL = """
            SELECT r.rolreplication OR r.rolsuper OR r.rolsystemadmin OR EXISTS (
                SELECT 1 FROM pg_catalog.pg_roles g
                WHERE g.rolname = 'gs_role_replication'
                  AND pg_catalog.pg_has_role(r.oid, g.oid, 'USAGE')
            ) AS can_create_slot
            FROM pg_catalog.pg_roles r WHERE r.rolname = SESSION_USER
            """;
    private static final String CREATE = """
            SELECT * FROM pg_catalog.pg_create_logical_replication_slot(
                CAST(? AS name), 'mppdb_decoding', CAST(? AS integer))
            """;
    private static final String UNCONFIRMED = "GAUSSDB_SLOT_CREATE_UNCONFIRMED";
    private static final String PERMISSION = "GAUSSDB_SLOT_CREATE_PERMISSION_DENIED";

    private GaussDbSlotProvision() {}

    @FunctionalInterface
    interface Inspect {
        Map<String, Object> read() throws SQLException;
    }

    static String slotName(String requestId) {
        if (requestId == null || !requestId.matches("ui_[a-f0-9]{32}"))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        return "rm_" + requestId.substring(3);
    }

    static Boolean creationPrivilege(Statement query) {
        try (var rows = query.executeQuery(REPLICATION_PRIVILEGE_SQL)) {
            if (rows.next()) {
                boolean authorized = rows.getBoolean(1);
                return rows.wasNull() ? null : authorized;
            }
        } catch (SQLException ignored) {
            // Managed variants can hide role metadata. The create function enforces authorization.
        }
        return null;
    }

    static Map<String, Object> provision(Connection connection, String database, String topology, String mode,
                                         String slot, Inspect inspect, ConnectionRegistry.ProbeGuard guard)
            throws Exception {
        boolean coordinator = "DISTRIBUTED".equals(topology);
        String position = coordinator ? "csn" : "lsn";
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            Map<String, Object> observed = inspect.read();
            if (!database.equals(observed.get("database")) || !topology.equals(observed.get("topology")))
                return issue(slot, "GAUSSDB_SLOT_CREATE_SOURCE_CHANGED");
            String modeKey = "INCREMENTAL".equals(mode) ? "incremental" : "fullAndIncremental";
            if (!Boolean.TRUE.equals(observed.get(modeKey)))
                return issue(slot, Objects.toString(observed.get("cnIssue"), "GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED"));
            if (!claim(connection, database, position)) return issue(slot, "GAUSSDB_SLOT_CREATE_BUSY");

            Map<String, Object> named = new LinkedHashMap<>();
            ConnectionRegistry.readGaussSlotOptions(query, coordinator, named, slot);
            var existing = verified(named, slot, position);
            if (existing != null) return existing;
            String namedIssue = problem(named, slot);
            if (namedIssue != null) return issue(slot, namedIssue);

            // Another request may have completed after the initial profile check.
            var fresh = new LinkedHashMap<String, Object>();
            ConnectionRegistry.readGaussSlotOptions(query, coordinator, fresh, null);
            if (fresh.containsKey("slotError")) return issue(slot, fresh.get("slotError").toString());
            if (Boolean.TRUE.equals(fresh.get("moreSlots"))) return issue(slot, "GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE");
            if (hasCandidate(fresh, position)) return issue(slot, "GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE");
            if (Boolean.FALSE.equals(observed.get("slotCreatePermission"))) return issue(slot, PERMISSION);
            if (coordinator) {
                try {
                    if (!GaussDbCnSlots.absentOnEveryPrimary(query, slot))
                        return issue(slot, "GAUSSDB_SLOT_CREATE_PARTIAL");
                } catch (SQLException failed) {
                    return issue(slot, ConnectionRegistry.gaussSlotSqlIssue(failed, true));
                } catch (IllegalStateException incomplete) {
                    return issue(slot, "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
                }
            }

            guard.check();
            String createdLsn = null;
            try (var create = connection.prepareStatement(CREATE)) {
                create.setQueryTimeout(12);
                create.setString(1, slot);
                create.setInt(2, coordinator ? 1 : 0);
                try (var rows = create.executeQuery()) {
                    if (!rows.next() || !slot.equals(rows.getString(1))) return issue(slot, UNCONFIRMED);
                    if (!coordinator) createdLsn = rows.getString(2);
                    if (rows.next()) return issue(slot, UNCONFIRMED);
                }
            } catch (SQLException failed) {
                return issue(slot, creationIssue(failed));
            }

            named = new LinkedHashMap<>();
            ConnectionRegistry.readGaussSlotOptions(query, coordinator, named, slot);
            var confirmed = verified(named, slot, position);
            if (confirmed != null && (coordinator || Objects.equals(normalizedLsn(createdLsn),
                    normalizedLsn(confirmed.get(position).toString())))) return confirmed;
            return issue(slot, Objects.toString(problem(named, slot), UNCONFIRMED));
        }
    }

    private static boolean claim(Connection connection, String database, String position) throws SQLException {
        long key = Long.parseUnsignedLong(Codec.sha256("rivomesh.gauss.slot-provision:" + database + ":" + position)
                .substring(0, 16), 16);
        try (var statement = connection.prepareStatement("SELECT pg_catalog.pg_try_advisory_lock(?)")) {
            statement.setQueryTimeout(5);
            statement.setLong(1, key);
            try (var rows = statement.executeQuery()) { return rows.next() && rows.getBoolean(1); }
        }
    }

    static String normalizedLsn(String lsn) {
        if (lsn == null || !lsn.matches("(?i)[0-9a-f]{1,8}/[0-9a-f]{1,8}")) return null;
        String[] segments = lsn.split("/");
        long high = Long.parseLong(segments[0], 16), low = Long.parseLong(segments[1], 16);
        return high == 0 && low == 0 ? null : Long.toHexString(high) + "/" + Long.toHexString(low);
    }

    private static boolean hasCandidate(Map<String, Object> report, String position) {
        return report.get("slots") instanceof List<?> slots && slots.stream()
                .anyMatch(item -> item instanceof Map<?, ?> candidate && candidate.get(position) instanceof String);
    }

    private static Map<String, Object> verified(Map<String, Object> report, String slot, String position) {
        if (report.get("slots") instanceof List<?> slots)
            for (var item : slots) {
                if (item instanceof Map<?,?> candidate && slot.equals(candidate.get("name"))
                        && candidate.get(position) instanceof String value) return Map.of("slot", slot, position, value);
            }
        return null;
    }

    private static String problem(Map<String, Object> report, String slot) {
        for (String key : List.of("slotError", "cnIssue")) {
            if (report.get(key) instanceof String issue) return issue;
        }
        if (report.get("slotProblems") instanceof Map<?, ?> problems && problems.get(slot) instanceof String issue)
            return issue;
        if (report.get("slots") instanceof List<?> slots && !slots.isEmpty()) return UNCONFIRMED;
        return null;
    }

    static String creationIssue(SQLException error) {
        String state = Objects.toString(error.getSQLState(), "");
        if ("42501".equals(state)) return PERMISSION;
        if (Set.of("53300", "53400").contains(state)) return "GAUSSDB_SLOT_CREATE_CAPACITY";
        if (Set.of("42883", "0A000").contains(state)) return "GAUSSDB_SLOT_CREATE_UNSUPPORTED";
        return UNCONFIRMED;
    }

    private static Map<String, Object> issue(String slot, String code) {
        return Map.of("slot", slot, "issue", code);
    }
}

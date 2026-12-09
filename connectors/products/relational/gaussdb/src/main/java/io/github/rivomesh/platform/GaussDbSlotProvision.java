package io.github.rivomesh.platform;

import io.github.rivomesh.GaussDbCnSlots;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;

import java.io.IOException;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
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

    @FunctionalInterface
    interface Authorization {
        void check() throws IOException;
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
                                         String slot, Inspect inspect, Authorization guard)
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
            readGaussSlotOptions(query, coordinator, named, slot);
            var existing = verified(named, slot, position);
            if (existing != null) return existing;
            String namedIssue = problem(named, slot);
            if (namedIssue != null) return issue(slot, namedIssue);

            // Another request may have completed after the initial profile check.
            var fresh = new LinkedHashMap<String, Object>();
            readGaussSlotOptions(query, coordinator, fresh, null);
            if (fresh.containsKey("slotError")) return issue(slot, fresh.get("slotError").toString());
            if (Boolean.TRUE.equals(fresh.get("moreSlots"))) return issue(slot, "GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE");
            if (hasCandidate(fresh, position)) return issue(slot, "GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE");
            if (Boolean.FALSE.equals(observed.get("slotCreatePermission"))) return issue(slot, PERMISSION);
            if (coordinator) {
                try {
                    if (!GaussDbCnSlots.absentOnEveryPrimary(query, slot))
                        return issue(slot, "GAUSSDB_SLOT_CREATE_PARTIAL");
                } catch (SQLException failed) {
                    return issue(slot, gaussSlotSqlIssue(failed, true));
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
            readGaussSlotOptions(query, coordinator, named, slot);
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

    static Map<String,Object> inspect(Connection connection, String revision,
                                                          boolean multipleAddresses, boolean pinnedReachable,
                                                          boolean inventory) throws SQLException {
        var profile = GaussTargetProfile.observe(connection, "GAUSSDB");
        String topology = profile.get("topology");
        var result = new LinkedHashMap<String, Object>();
        result.put("revision", revision);
        result.put("topology", topology);
        if (profile.containsKey("dataNode")) result.put("nodeName", profile.get("dataNode"));
        boolean directDn = "DISTRIBUTED_DN".equals(topology);
        boolean coordinator = "DISTRIBUTED".equals(topology);
        boolean centralized = "CENTRALIZED".equals(topology);
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            boolean decoding;
            try (var row = query.executeQuery("""
                    SELECT pg_catalog.current_database(), pg_catalog.current_setting('sql_compatibility'),
                           pg_catalog.current_setting('server_encoding'), pg_catalog.pg_is_in_recovery(),
                           pg_catalog.current_setting('wal_level'), pg_catalog.current_setting('client_encoding')
                    """)) {
                if (!row.next()) throw new io.github.rivomesh.api.AnalyticalCatalog.Conflict("GAUSSDB_CDC_ENGINE_UNAVAILABLE");
                result.put("database", row.getString(1));
                String mode = row.getString(2);
                String encoding = row.getString(3);
                result.put("databaseEncoding", encoding);
                boolean writable = !row.getBoolean(4) && !row.wasNull();
                String wal = row.getString(5);
                boolean supported = GaussTargetProfile.supportsDistributedSnapshot(profile)
                        || GaussTargetProfile.supportsCentralizedSnapshot(profile, mode, encoding, !writable)
                        || directDn && profile.get("version").contains("Kernel " + GaussTargetProfile.DISTRIBUTED_SNAPSHOT_KERNEL + " ");
                result.put("snapshot", "STANDALONE".equals(topology) || supported && !directDn);
                String issue = gaussCaptureIssue(centralized, directDn || coordinator, supported, writable, mode, encoding, wal);
                if (issue == null && "SQL_ASCII".equals(encoding) && !"UTF8".equals(row.getString(6)))
                    issue = "GAUSSDB_CDC_CLIENT_UTF8_REQUIRED";
                decoding = issue == null;
                if (issue != null) result.put("cnIssue", issue);
            }
            if (multipleAddresses) {
                if (coordinator && pinnedReachable) result.put("cnPinnedFirstAddress", true);
                else {
                    decoding = false;
                    result.put("cnIssue", pinnedReachable ? "GAUSSDB_CDC_SINGLE_ADDRESS_REQUIRED"
                            : "GAUSSDB_CDC_CN_FIRST_ADDRESS_UNAVAILABLE");
                }
            }
            if (decoding && coordinator) {
                try (var row = query.executeQuery("""
                        SELECT pg_catalog.current_setting('enable_gtm_free'),
                               pg_catalog.current_setting('gtm_option'),
                               (SELECT setting FROM pg_catalog.pg_settings WHERE name='logical_decode_options_default'),
                               pg_catalog.current_setting('port')::integer
                        """)) {
                    decoding = row.next() && "off".equals(row.getString(1)) && "1".equals(row.getString(2));
                    if (!decoding) result.put("cnIssue", "GAUSSDB_CDC_CN_GTM_LITE_REQUIRED");
                    else if (row.getString(3) != null && GaussTargetProfile.coordinatorDecodingDisabled(row.getString(3))) {
                        decoding = false;
                        result.put("cnIssue", "GAUSSDB_CDC_CN_DECODING_DISABLED");
                    }
                    if (decoding) result.put("sqlPort", row.getInt(4));
                } catch (SQLException failure) {
                    decoding = false;
                    result.put("cnIssue", "GAUSSDB_SLOT_PROBE_CN_SETTINGS_UNAVAILABLE");
                }
            }
            result.put("incremental", decoding);
            result.put("fullAndIncremental", decoding && (centralized || coordinator));
            if (!decoding) return result;
            result.put("positionKind", coordinator ? "CSN" : "LSN");
            if (inventory) readGaussSlotOptions(query, coordinator, result);
            var role = GaussDbSlotProvision.creationPrivilege(query);
            if (role != null) {
                result.put("slotCreatePermission", role);
                if (!role) result.put("captureRoleIssue", "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING");
            }
        }
        return result;
    }

    private static final int GAUSS_SLOT_SCAN_LIMIT = 500;
    private static final int GAUSS_SLOT_CANDIDATE_LIMIT = 50;

    static String gaussCaptureIssue(boolean centralized, boolean distributed, boolean supported, boolean writable,
                                    String mode, String encoding, String wal) {
        if (!centralized && !distributed) return "GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED";
        if (!writable) return "GAUSSDB_SLOT_PROBE_PRIMARY_REQUIRED";
        if (!GaussTargetProfile.supportsCaptureEncoding(distributed, encoding)) return "GAUSSDB_SLOT_PROBE_UTF8_REQUIRED";
        if (mode == null || !(centralized ? "B".equals(mode) : Set.of("B", "MYSQL", "PG").contains(mode)))
            return centralized ? "GAUSSDB_SLOT_PROBE_CENTRALIZED_B_REQUIRED" : "GAUSSDB_SLOT_PROBE_COMPATIBILITY_UNSUPPORTED";
        if (!supported) return "GAUSSDB_SLOT_PROBE_KERNEL_UNSUPPORTED";
        if (!"logical".equals(wal)) return "GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED";
        return null;
    }

    static String gaussSlotProblem(boolean coordinator, String confirmedCsn, String lsn, String restartLsn, boolean active) {
        boolean csn = confirmedCsn != null && !"0".equals(confirmedCsn);
        if (coordinator ? "0".equals(confirmedCsn) : csn)
            return coordinator ? "GAUSSDB_SLOT_PROBE_FOUND_LSN" : "GAUSSDB_SLOT_PROBE_FOUND_CSN";
        if (active) return "GAUSSDB_SLOT_PROBE_ACTIVE";
        if (coordinator ? csn && !confirmedCsn.matches("[1-9][0-9]{0,19}")
                : GaussDbSlotProvision.normalizedLsn(restartLsn) == null || GaussDbSlotProvision.normalizedLsn(lsn) == null)
            return "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE";
        return null;
    }

    private static void readGaussSlotOptions(Statement query, boolean coordinator, Map<String, Object> result) {
        readGaussSlotOptions(query, coordinator, result, null);
    }

    static void readGaussSlotOptions(Statement query, boolean coordinator, Map<String, Object> result, String exactSlot) {
        if (exactSlot != null && !exactSlot.matches("[a-z_][a-z0-9_]{0,62}"))
            throw new IllegalArgumentException("GAUSSDB_CDC_CN_SLOT_INVALID");
        var slots = new LinkedHashMap<String, String>();
        var problems = new LinkedHashMap<String, String>();
        boolean truncated = false;
        try (var rows = query.executeQuery("""
                SELECT slot_name::text, confirmed_csn::text, confirmed_flush::text, restart_lsn::text, active
                FROM pg_catalog.pg_get_replication_slots()
                WHERE plugin='mppdb_decoding' AND slot_type='logical' AND NOT coalesce(dummy_standby,false)
                  AND datoid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
                %s ORDER BY slot_name LIMIT %d
                """.formatted(exactSlot == null ? "" : "AND slot_name='" + exactSlot + "'", GAUSS_SLOT_SCAN_LIMIT + 1))) {
            int count = 0;
            while (rows.next()) {
                if (++count > GAUSS_SLOT_SCAN_LIMIT) { truncated = true; break; }
                String name = rows.getString(1), csn = rows.getString(2), lsn = rows.getString(3);
                if (name == null || !name.matches("[a-z_][a-z0-9_]{0,62}")) continue;
                String issue = gaussSlotProblem(coordinator, csn, lsn, rows.getString(4), rows.getBoolean(5));
                if (rows.wasNull() && issue == null) issue = "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE";
                if (issue == null) slots.put(name, coordinator ? csn : lsn);
                else problems.put(name, issue);
            }
        } catch (SQLException failure) {
            result.put("slotError", gaussSlotSqlIssue(failure, false));
            return;
        }
        var names = slots.keySet().stream().limit(GAUSS_SLOT_CANDIDATE_LIMIT).toList();
        Map<String, GaussDbCnSlots.SlotObservation> observed = Map.of();
        if (coordinator) {
            try {
                observed = GaussDbCnSlots.observeInitialCsns(query, names);
            } catch (SQLException failure) {
                result.put("cnIssue", gaussSlotSqlIssue(failure, true));
            } catch (IllegalStateException invalid) {
                result.put("cnIssue", "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
            }
        }
        var options = new ArrayList<Map<String, String>>();
        for (String name : names) {
            String position = slots.get(name);
            var option = new LinkedHashMap<String, String>();
            option.put("name", name);
            if (!coordinator) option.put("lsn", position);
            else {
                var slot = observed.get(name);
                String verified = slot == null ? null : slot.csn();
                if (verified != null && (position == null || position.equals(verified))) option.put("csn", verified);
                else {
                    if (position != null) option.put("observedCsn", position);
                    if (verified != null) problems.put(name, "GAUSSDB_SLOT_PROBE_CSN_MISMATCH");
                    else if (slot != null && slot.issue() != null) problems.put(name, slot.issue());
                }
            }
            options.add(option);
        }
        if (names.isEmpty() && !truncated) {
            for (String issue : List.of("GAUSSDB_SLOT_PROBE_ACTIVE", "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE",
                    "GAUSSDB_SLOT_PROBE_FOUND_CSN", "GAUSSDB_SLOT_PROBE_FOUND_LSN")) {
                if (problems.containsValue(issue)) { result.put("slotIssue", issue); break; }
            }
        }
        result.put("slots", options);
        result.put("slotProblems", problems);
        result.put("moreSlots", truncated || slots.size() > GAUSS_SLOT_CANDIDATE_LIMIT);
    }

    static String gaussSlotSqlIssue(SQLException failure, boolean dataNodes) {
        String state = Objects.toString(failure.getSQLState(), "");
        if ("42501".equals(state))
            return dataNodes ? "GAUSSDB_CDC_CN_DN_CHECK_DENIED" : "GAUSSDB_SLOT_PROBE_CATALOG_DENIED";
        if (Set.of("0A000", "42883", "42703", "42P01").contains(state))
            return dataNodes ? "GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED" : "GAUSSDB_SLOT_PROBE_CATALOG_UNSUPPORTED";
        if ("57014".equals(state) || failure instanceof java.sql.SQLTimeoutException
                || "HYT00".equals(state) || "HYT01".equals(state))
            return "GAUSSDB_SLOT_PROBE_TIMEOUT";
        return dataNodes ? "GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE" : "GAUSSDB_SLOT_CATALOG_UNAVAILABLE";
    }

}

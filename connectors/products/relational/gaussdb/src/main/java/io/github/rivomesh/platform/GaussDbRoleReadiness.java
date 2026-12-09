package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcSourceRoleReview;
import io.github.rivomesh.cdc.GaussTargetProfile;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Read-only connection checks for a commercial coordinator, data node, or centralized server. */
public final class GaussDbRoleReadiness implements JdbcSourceRoleReview {
    private static final String CHECK_SOURCE_READ = "VERIFY_SELECTED_SOURCE_TABLE_READ";
    private static final String CHECK_SOURCE_CDC = "VERIFY_SELECTED_SOURCE_CAPTURE_PROFILE";
    private static final Pattern GAUSS_KERNEL_VERSION =
            Pattern.compile("GaussDB Kernel ([A-Za-z0-9._-]{1,64})(?= )");
    private record GaussWal(String level, String slots, String senders) {}

    private static String topology(Map<String, String> profile) {
        return profile == null ? "" : profile.getOrDefault("topology", "");
    }

    @Override public List<Check> identity(Map<String, String> profile) {
        return switch (topology(profile)) {
            case "CENTRALIZED", "UNCONFIRMED" -> List.of(
                    new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, "GAUSSDB_ENGINE_OBSERVED", null),
                    gaussTopology(profile));
            default -> List.of();
        };
    }

    @Override public List<Check> source(Reader read, Map<String, String> profile) {
        var checks = new ArrayList<Check>();
        switch (topology(profile)) {
            case "DISTRIBUTED" -> {
                distributedGaussSource(read, checks, profile);
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_DISTRIBUTED_CAPTURE_NOT_ATTEMPTED",
                        "QUALIFY_GAUSSDB_DISTRIBUTED_CAPTURE"));
            }
            case "DISTRIBUTED_DN" -> {
                checks.add(new Check("GAUSSDB_DATA_NODE", Status.VERIFIED, "GAUSSDB_DATA_NODE_OBSERVED", null)
                        .withVerification(Map.of("dataNode", profile.get("dataNode")),
                                GaussTargetProfile.DATA_NODE_TOPOLOGY_SQL));
                gaussLogicalSettings(read, checks, "DN");
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_DN_CAPTURE_NOT_ATTEMPTED", "QUALIFY_GAUSSDB_DN_CAPTURE"));
            }
            case "CENTRALIZED" -> {
                var snapshot = read.one(GaussTargetProfile.CENTRALIZED_SNAPSHOT_SQL,
                        row -> GaussTargetProfile.supportsCentralizedSnapshot(profile, row.getString(1),
                                row.getString(2), bool(row, 3)));
                checks.add(observed("GAUSSDB_SOURCE_MODE", snapshot, snapshot.value(),
                        "GAUSSDB_CENTRALIZED_SNAPSHOT_SUPPORTED", GaussTargetProfile.CENTRALIZED_SOURCE_UNQUALIFIED,
                        "REVIEW_GAUSSDB_CENTRALIZED_SOURCE_SUPPORT")
                        .withVerification(Map.of(), GaussTargetProfile.CENTRALIZED_SNAPSHOT_SQL));
                gaussLogicalSettings(read, checks, "CENTRALIZED");
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_CENTRALIZED_CAPTURE_NOT_ATTEMPTED",
                        "QUALIFY_GAUSSDB_CENTRALIZED_CAPTURE"));
            }
            case "UNCONFIRMED" -> checks.add(notChecked("SOURCE_CDC",
                    "GAUSSDB_CAPTURE_TOPOLOGY_NOT_CONFIRMED", "REVIEW_GAUSSDB_TOPOLOGY"));
            default -> {
                checks.add(notChecked("GAUSSDB_SOURCE_MODE", "GAUSSDB_SOURCE_SNAPSHOT_ONLY", CHECK_SOURCE_READ));
                checks.add(notChecked("SOURCE_CDC", "GAUSSDB_SOURCE_SNAPSHOT_ONLY", CHECK_SOURCE_CDC));
            }
        }
        return List.copyOf(checks);
    }

    private static Check gaussTopology(Map<String, String> profile) {
        boolean centralized = "CENTRALIZED".equals(profile.get("topology"));
        var kernel = GAUSS_KERNEL_VERSION.matcher(profile.get("version"));
        Map<String, String> details = new LinkedHashMap<>();
        if (kernel.find()) details.put("kernel", kernel.group(1));
        for (String key : List.of("coordinators", "dataNodes")) {
            String count = profile.get(key);
            if (count != null) details.put(key, count);
        }
        if (centralized) {
            return new Check("GAUSSDB_TOPOLOGY", Status.VERIFIED, "GAUSSDB_CENTRALIZED_OBSERVED", null)
                    .withVerification(details, GaussTargetProfile.SERVER_VERSION_SQL,
                            GaussTargetProfile.COORDINATOR_TOPOLOGY_SQL, GaussTargetProfile.CENTRALIZED_TOPOLOGY_SQL);
        }
        return unknown("GAUSSDB_TOPOLOGY", profile.get("topologyEvidence"), "REVIEW_GAUSSDB_TOPOLOGY")
                .withVerification(details, GaussTargetProfile.SERVER_VERSION_SQL, GaussTargetProfile.COORDINATOR_TOPOLOGY_SQL);
    }

    private static void distributedGaussSource(Reader read, List<Check> checks, Map<String, String> profile) {
        var kernel = GAUSS_KERNEL_VERSION.matcher(profile.get("version"));
        checks.add(new Check("GAUSSDB_COORDINATOR", Status.VERIFIED, "GAUSSDB_COORDINATOR_OBSERVED", null)
                .withVerification(Map.of("kernel", kernel.find() ? kernel.group(1) : "—",
                                "coordinators", profile.get("coordinators"), "dataNodes", profile.get("dataNodes")),
                        GaussTargetProfile.SERVER_VERSION_SQL, GaussTargetProfile.COORDINATOR_TOPOLOGY_SQL));
        checks.add(check("GAUSSDB_SOURCE_MODE", GaussTargetProfile.supportsDistributedSnapshot(profile),
                "GAUSSDB_DISTRIBUTED_SNAPSHOT_SUPPORTED", GaussTargetProfile.DISTRIBUTED_SOURCE_UNQUALIFIED,
                "REVIEW_GAUSSDB_DISTRIBUTED_SOURCE_SUPPORT"));
        gaussLogicalSettings(read, checks, "COORDINATOR");
    }

    private static void gaussLogicalSettings(Reader read, List<Check> checks, String endpoint) {
        boolean coordinator = "COORDINATOR".equals(endpoint);
        String prefix = "GAUSSDB_" + endpoint;
        String walSql = """
                SELECT pg_catalog.current_setting('wal_level') AS wal_level,
                       pg_catalog.current_setting('max_replication_slots') AS max_replication_slots,
                       pg_catalog.current_setting('max_wal_senders') AS max_wal_senders
                """;
        var wal = read.one(walSql, row -> new GaussWal(row.getString(1), row.getString(2), row.getString(3)));
        var walValues = wal.value();
        var settings = new LinkedHashMap<String, String>();
        if (walValues != null) {
            if (walValues.level() != null) settings.put("walLevel", walValues.level());
            if (walValues.slots() != null) settings.put("slots", walValues.slots());
            if (walValues.senders() != null) settings.put("senders", walValues.senders());
        }
        checks.add(observed(prefix + "_WAL",
                wal, walValues == null ? null : equal("logical", walValues.level()),
                coordinator ? "GAUSSDB_COORDINATOR_LOGICAL_WAL_OBSERVED" : "GAUSSDB_LOGICAL_WAL_OBSERVED",
                coordinator ? "GAUSSDB_COORDINATOR_WAL_LEVEL_MISMATCH" : "GAUSSDB_WAL_LEVEL_MISMATCH",
                "REVIEW_GAUSSDB_LOGICAL_WAL").withVerification(settings, walSql));

        String replicationSql = GaussDbSlotProvision.REPLICATION_PRIVILEGE_SQL;
        var replication = read.one(replicationSql, row -> bool(row, 1));
        var privilege = replication.value();
        checks.add(observed("GAUSSDB_CAPTURE_ROLE", replication, privilege,
                "GAUSSDB_REPLICATION_ATTRIBUTE_OBSERVED", "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING",
                "REVIEW_GAUSSDB_CAPTURE_ROLE").withVerification(
                privilege == null ? Map.of() : Map.of("canCreateSlot", privilege.toString()), replicationSql));

        String slotSql = """
                SELECT count(*) AS logical_slots FROM pg_catalog.pg_replication_slots
                WHERE slot_type = 'logical' AND database = pg_catalog.current_database()
                """;
        var slots = read.one(slotSql, row -> row.getString(1));
        var count = slots.value();
        checks.add(observed(prefix + "_SLOTS",
                slots, count == null ? null : true,
                coordinator ? "GAUSSDB_COORDINATOR_SLOT_CATALOG_OBSERVED" : "GAUSSDB_SLOT_CATALOG_OBSERVED",
                null, "REVIEW_GAUSSDB_SLOT_CATALOG")
                .withVerification(count == null ? Map.of() : Map.of("logicalSlots", count), slotSql));
    }

    private static Check observed(String id, Observation<?> observation, Boolean valid, String positive,
                                  String negative, String remedy) {
        if (observation.failure() != null) return unknown(id, observation.failure(), remedy);
        if (valid == null) return unknown(id, "METADATA_VALUE_UNAVAILABLE", remedy);
        return check(id, valid, positive, negative, remedy);
    }

    private static Check check(String id, boolean valid, String positive, String negative, String remedy) {
        return valid ? new Check(id, Status.VERIFIED, positive, null) : new Check(id, Status.FAILED, negative, remedy);
    }

    private static Check unknown(String id, String evidence, String remedy) {
        return new Check(id, Status.UNKNOWN, evidence, remedy);
    }

    private static Check notChecked(String id, String evidence, String remedy) {
        return new Check(id, Status.NOT_CHECKED, evidence, remedy);
    }

    private static Boolean bool(ResultSet row, int index) throws SQLException {
        boolean value = row.getBoolean(index);
        return row.wasNull() ? null : value;
    }

    private static Boolean equal(String expected, String actual) {
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }
}

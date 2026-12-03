package io.github.rivomesh;

import io.github.rivomesh.gaussdb.jdbc.Driver;
import io.github.rivomesh.gaussdb.jdbc.PGConnection;
import io.github.rivomesh.gaussdb.jdbc.replication.LogSequenceNumber;
import io.github.rivomesh.gaussdb.jdbc.replication.PGReplicationStream;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.GaussDbCnDecoding.csn;
import static io.github.rivomesh.GaussDbCnDecoding.invalid;

public final class GaussDbCnSlots {
    static final String REPLICATION_UNAVAILABLE = "GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE";
    public static final String DN_CHECK_DENIED = "GAUSSDB_CDC_CN_DN_CHECK_DENIED";
    public static final String DN_CHECK_SKIPPED = "GAUSSDB_CDC_CN_DN_CHECK_SKIPPED";
    public static final String ALLOW_DENIED_DN_CHECK_TASK = "rivomesh.gaussdb.allowDeniedDnCheckTask";
    static final String SLOT_AHEAD = "GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL";
    private static final String SLOT_NAME = "[a-z_][a-z0-9_]{0,62}";
    private final String slot;
    private final long initial;
    private final List<String> dataNodes;

    GaussDbCnSlots(String slot, long initial, List<String> dataNodes) {
        if (!slot.matches(SLOT_NAME) || dataNodes.isEmpty())
            throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
        this.slot = slot;
        this.initial = initial;
        this.dataNodes = List.copyOf(dataNodes);
    }

    void claim(Connection db) throws SQLException {
        GaussDbCdcSlot.claimTaskLock(db, slot);
    }

    public static boolean supportsPermissionRisk(PipelineConfig config) {
        return "GAUSSDB".equals(config.effectiveSourceType()) && GaussDbCdcSource.coordinator(config.source)
                && !config.onlySnapshots();
    }

    /** Returns false when the authorized task proceeds after the DN query is denied. */
    boolean check(Connection db, long durable, boolean starting, boolean acceptPermissionRisk) throws SQLException {
        // A CN slot is a placeholder. Check it for identity, then verify the real slots on all primary DNs.
        try (var query = db.prepareStatement("""
                SELECT confirmed_csn::text, active
                FROM pg_catalog.pg_get_replication_slots()
                WHERE slot_name=? AND plugin='mppdb_decoding' AND slot_type='logical'
                  AND datoid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
                """)) {
            query.setQueryTimeout(10);
            query.setString(1, slot);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw invalid("GAUSSDB_CDC_CN_SLOT_MISSING");
                String confirmed = rows.getString(1);
                if (confirmed != null && csn(confirmed) != initial) throw invalid("GAUSSDB_CDC_START_SLOT_MISMATCH");
                if (rows.getBoolean(2)) throw busy();
                if (rows.wasNull() || rows.next()) throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
            }
        }
        var observed = new HashSet<String>();
        try (var query = db.createStatement()) {
            query.setQueryTimeout(10);
            try (var rows = query.executeQuery(primarySlotsSql(List.of(slot)))) {
                while (rows.next()) {
                    String node = rows.getString(1);
                    if (!dataNodes.contains(node) || !observed.add(node))
                        throw invalid("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
                    long confirmed = csn(rows.getString(3));
                    if (Long.compareUnsigned(confirmed, durable) > 0)
                        throw new SlotAhead(slot, node, durable, confirmed, starting);
                    if (starting && confirmed != initial || Long.compareUnsigned(confirmed, initial) < 0)
                        throw invalid("GAUSSDB_CDC_START_SLOT_MISMATCH");
                    if (rows.getBoolean(4)) throw busy();
                    if (rows.wasNull() || !validRestartLsn(rows.getString(5)))
                        throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
                }
            }
        } catch (SQLException failure) {
            if ("42501".equals(failure.getSQLState())) {
                if (acceptPermissionRisk && observed.isEmpty()) return false;
                throw new SQLException(DN_CHECK_DENIED, failure.getSQLState(), failure);
            }
            if ("0A000".equals(failure.getSQLState()))
                throw new SQLException("GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED",failure.getSQLState(),failure);
            throw failure;
        }
        if (observed.size() != dataNodes.size()) throw invalid("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
        return true;
    }

    record PositionEvidence(String slot, String node, String requiredCsn, String confirmedCsn, boolean configuredStart) {}

    static final class SlotAhead extends IllegalStateException {
        final PositionEvidence evidence;

        SlotAhead(String slot, String node, long required, long confirmed, boolean configuredStart) {
            super(SLOT_AHEAD);
            evidence = new PositionEvidence(slot, node, Long.toUnsignedString(required),
                    Long.toUnsignedString(confirmed), configuredStart);
        }
    }

    record PrimarySlot(String node, String confirmedCsn, Boolean active, String restartLsn, boolean ahead) {}
    record PrimarySlotReview(int expectedNodes, List<PrimarySlot> nodes, String code, String sqlState) {}

    PrimarySlotReview inspectPrimaries(Connection db, long required) {
        var observed = new TreeMap<String, PrimarySlot>();
        String code = null;
        String state = null;
        try (var query = db.createStatement()) {
            query.setQueryTimeout(10);
            try (var rows = query.executeQuery(primarySlotsSql(List.of(slot)))) {
                while (rows.next()) {
                    String node = rows.getString(1);
                    if (!dataNodes.contains(node) || observed.containsKey(node)) {
                        code = "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED";
                        continue;
                    }
                    String confirmed = null;
                    boolean ahead = false;
                    try {
                        long value = csn(rows.getString(3));
                        confirmed = Long.toUnsignedString(value);
                        ahead = Long.compareUnsigned(value, required) > 0;
                    } catch (IllegalStateException unavailable) {
                        if (code == null) code = "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE";
                    }
                    Boolean active = rows.getBoolean(4);
                    if (rows.wasNull()) active = null;
                    String restart = rows.getString(5);
                    if (code == null && (active == null || !validRestartLsn(restart)))
                        code = "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE";
                    observed.put(node, new PrimarySlot(node, confirmed, active, validRestartLsn(restart) ? restart : null, ahead));
                }
            }
            if (observed.size() != dataNodes.size()) code = "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED";
        } catch (SQLException failure) {
            state = FailureDiagnostics.sqlState(failure);
            code = "42501".equals(state) ? DN_CHECK_DENIED
                    : "0A000".equals(state) ? "GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED"
                    : "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED";
        }
        return new PrimarySlotReview(dataNodes.size(), List.copyOf(observed.values()), code, state);
    }

    static List<String> primaryDataNodes(Statement query) throws SQLException {
        var nodes = new ArrayList<String>();
        try (var rows = query.executeQuery("SELECT node_name::text FROM pg_catalog.pgxc_node WHERE node_type='D' ORDER BY node_name")) {
            while (rows.next()) nodes.add(rows.getString(1));
        }
        if (nodes.isEmpty() || nodes.stream().anyMatch(name -> name == null || name.isBlank())
                || Set.copyOf(nodes).size() != nodes.size())
            throw invalid("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
        return List.copyOf(nodes);
    }

    public record SlotObservation(String csn, String issue) {}

    /** Also proves read access to each primary before provisioning a distributed slot. */
    public static boolean absentOnEveryPrimary(Statement query, String slot) throws SQLException {
        if (!slot.matches(SLOT_NAME)) throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
        var expected = Set.copyOf(primaryDataNodes(query));
        var seen = new java.util.HashSet<String>();
        boolean absent = true;
        String sql = """
                SELECT pg_catalog.current_setting('pgxc_node_name'), count(*)
                FROM pg_catalog.pg_get_replication_slots() WHERE slot_name='%s'
                """.formatted(slot).strip();
        try (var rows = query.executeQuery("EXECUTE DIRECT ON DATANODES '" + sql.replace("'", "''") + "'")) {
            while (rows.next()) {
                if (!seen.add(rows.getString(1))) throw invalid("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
                absent &= rows.getLong(2) == 0 && !rows.wasNull();
            }
        }
        if (!seen.equals(expected)) throw invalid("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
        return absent;
    }

    /** Verifies each candidate on every primary DN and records the reason when no CSN can be used. */
    public static Map<String, SlotObservation> observeInitialCsns(Statement query, List<String> slots) throws SQLException {
        if (slots.isEmpty()) return Map.of();
        var nodes = Set.copyOf(primaryDataNodes(query));
        var positions = new HashMap<String, Map<String, String>>();
        var issues = new HashMap<String, String>();
        try (var rows = query.executeQuery(primarySlotsSql(slots))) {
            while (rows.next()) {
                String slot = rows.getString(2), node = rows.getString(1), confirmed = rows.getString(3);
                boolean active = rows.getBoolean(4);
                if (active) {
                    issues.put(slot, "GAUSSDB_SLOT_PROBE_ACTIVE");
                    continue;
                }
                if (node == null || !nodes.contains(node)) {
                    issues.putIfAbsent(slot, "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
                    continue;
                }
                if (rows.wasNull() || !validRestartLsn(rows.getString(5))) {
                    issues.putIfAbsent(slot, "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE");
                    continue;
                }
                try {
                    csn(confirmed);
                } catch (IllegalStateException invalid) {
                    issues.putIfAbsent(slot, "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE");
                    continue;
                }
                if (positions.computeIfAbsent(slot, ignored -> new HashMap<>()).putIfAbsent(node, confirmed) != null)
                    issues.putIfAbsent(slot, "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
            }
        }
        var result = new HashMap<String, SlotObservation>();
        for (String slot : slots) {
            var observed = positions.getOrDefault(slot, Map.of());
            String issue = issues.get(slot);
            if (issue != null) result.put(slot, new SlotObservation(null, issue));
            else if (!observed.keySet().equals(nodes))
                result.put(slot, new SlotObservation(null, "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED"));
            else if (observed.values().stream().distinct().count() != 1)
                result.put(slot, new SlotObservation(null, "GAUSSDB_SLOT_PROBE_CSN_MISMATCH"));
            else result.put(slot, new SlotObservation(observed.values().iterator().next(), null));
        }
        return result;
    }

    private static boolean validRestartLsn(String lsn) {
        if (lsn == null || !lsn.matches("(?i)[0-9a-f]{1,8}/[0-9a-f]{1,8}")) return false;
        long wal = PostgresSourcePosition.parse(lsn);
        return wal != 0 && wal != Long.MAX_VALUE && wal != -1;
    }

    private static String primarySlotsSql(List<String> slots) {
        if (slots.stream().anyMatch(name -> !name.matches(SLOT_NAME)))
            throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
        // This is a fixed read-only query, routed through the saved CN and executed by the task login.
        String read = """
                SELECT pg_catalog.current_setting('pgxc_node_name'), slot_name::text, confirmed_csn::text, active, restart_lsn
                FROM pg_catalog.pg_get_replication_slots()
                WHERE slot_name IN ('%s') AND plugin='mppdb_decoding' AND slot_type='logical'
                  AND NOT dummy_standby
                  AND datoid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
                """.formatted(String.join("','", slots));
        return "EXECUTE DIRECT ON DATANODES '" + read.replace("'", "''") + "'";
    }

    private static SQLException busy() {
        return new SQLTransientException("GAUSSDB_CDC_SLOT_IN_USE", "55P03");
    }

    /** Addresses following the first coordinator are not used for CN CDC. Its slot lineage is node-specific. */
    public static String coordinatorUrl(String jdbcUrl) {
        String prefix = "jdbc:postgresql://";
        if (jdbcUrl == null || !jdbcUrl.startsWith(prefix))
            throw invalid("GAUSSDB_CDC_CN_REPLICATION_URL_INVALID");
        int path = jdbcUrl.indexOf('/', prefix.length());
        int query = jdbcUrl.indexOf('?', prefix.length());
        int authorityEnd = Math.min(path < 0 ? jdbcUrl.length() : path, query < 0 ? jdbcUrl.length() : query);
        String authority = jdbcUrl.substring(prefix.length(), authorityEnd);
        int comma = authority.indexOf(',');
        if (comma < 0) return jdbcUrl;
        return prefix + authority.substring(0, comma) + jdbcUrl.substring(authorityEnd);
    }

    static String replicationUrl(String jdbcUrl, Integer port) {
        final URI url;
        try {
            url = URI.create(jdbcUrl.substring("jdbc:".length()));
        } catch (IllegalArgumentException | IndexOutOfBoundsException error) {
            throw invalid("GAUSSDB_CDC_CN_REPLICATION_URL_INVALID");
        }
        int sqlPort = url.getPort() < 0 ? 5432 : url.getPort();
        int replicationPort = port == null ? sqlPort + 1 : port;
        if (!"postgresql".equals(url.getScheme()) || url.getHost() == null || url.getRawUserInfo() != null
                || url.getRawFragment() != null || replicationPort < 1 || replicationPort > 65535)
            throw invalid("GAUSSDB_CDC_CN_REPLICATION_URL_INVALID");
        return "jdbc:postgresql://" + url.getHost() + ":" + replicationPort + url.getRawPath()
                + (url.getRawQuery() == null ? "" : "?" + url.getRawQuery());
    }

    static Connection connect(Config.Source source, String coordinatorSqlUrl) throws SQLException {
        return connect(source, coordinatorSqlUrl, false);
    }

    static Connection connect(Config.Source source, String coordinatorSqlUrl, boolean probe) throws SQLException {
        String url = replicationUrl(coordinatorSqlUrl, source.gaussdbCdc.replicationPort);
        var settings = new Properties();
        settings.setProperty("user", source.username);
        if (source.password != null) settings.setProperty("password", source.password);
        settings.setProperty("assumeMinServerVersion", "9.4");
        settings.setProperty("replication", "database");
        settings.setProperty("preferQueryMode", "simple");
        settings.setProperty("connectTimeout", probe ? "3" : "5");
        settings.setProperty("socketTimeout", probe ? "4" : "20");
        if (probe) settings.setProperty("loginTimeout", "5");
        Connection connection;
        try {
            connection = new Driver().connect(url, settings);
        } catch (SQLException failure) {
            String state = failure.getSQLState();
            if (state != null && state.startsWith("08"))
                throw new SQLException(REPLICATION_UNAVAILABLE,state,failure);
            throw failure;
        }
        if (connection == null) throw new SQLException("GAUSSDB_CDC_CN_REPLICATION_URL_INVALID", "08001");
        return connection;
    }

    PGReplicationStream stream(Connection wire, long durable, String selectedRelations) throws SQLException {
        return wire.unwrap(PGConnection.class).getReplicationAPI().replicationStream().logical()
                .withSlotName(slot).withStartPosition(LogSequenceNumber.valueOf(durable))
                .withSlotOption("include-xids", true).withSlotOption("include-user", false)
                .withSlotOption("include-timestamp", false).withSlotOption("skip-empty-xacts", true)
                .withSlotOption("parallel-decode-num", 2).withSlotOption("decode-style", "j")
                .withSlotOption("sending-batch", 0).withSlotOption("enable-heartbeat", true)
                .withSlotOption("enable-ddl-decoding", true).withSlotOption("white-table-list", selectedRelations)
                .withStatusInterval(2, TimeUnit.SECONDS).start();
    }
}

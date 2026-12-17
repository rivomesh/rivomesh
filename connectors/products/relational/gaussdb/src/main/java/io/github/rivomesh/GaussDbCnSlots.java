package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.gaussdb.jdbc.PGConnection;
import io.github.rivomesh.gaussdb.jdbc.replication.LogSequenceNumber;
import io.github.rivomesh.gaussdb.jdbc.replication.PGReplicationStream;
import io.github.rivomesh.gaussdb.jdbc.util.PSQLException;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static io.github.rivomesh.GaussDbCnDecoding.csn;
import static io.github.rivomesh.GaussDbCnDecoding.invalid;

public final class GaussDbCnSlots {
    public static final String REPLICATION_UNAVAILABLE = "GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE";
    public static final String REPLICATION_HBA_MISSING = "GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING";
    public static final String DN_REPLICATION_AUTH_REQUIRED = "GAUSSDB_CDC_CN_DN_REPLICATION_AUTH_REQUIRED";
    private static final String DN_AUTH_MESSAGE = "connection from cn must use trust or gss auth method";
    private static final Pattern DN_REPLICATION_PORT = Pattern.compile("(?i)could not connect to port ([0-9]{1,5})\\b");
    private static final Pattern DN_REPLICATION_NODE = Pattern.compile("(?i)\\b([A-Za-z_][A-Za-z0-9_]{0,62}):\\s*\\[FATAL]\\s*"
            + DN_AUTH_MESSAGE);
    public static final String DN_CHECK_DENIED = "GAUSSDB_CDC_CN_DN_CHECK_DENIED";
    public static final String DN_CHECK_SKIPPED = "GAUSSDB_CDC_CN_DN_CHECK_SKIPPED";
    public static final String ALLOW_DENIED_DN_CHECK_TASK = "rivomesh.gaussdb.allowDeniedDnCheckTask";
    public static final String SLOT_AHEAD = "GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL";
    private static final String SLOT_NAME = "[a-z_][a-z0-9_]{0,62}";
    private static final Pattern REPLICATION_HBA_CLIENT = Pattern.compile(
            "entry for replication connection from host \"([0-9a-f:.]{2,45})\", user [^\\r\\n]+?, SSL (on|off)",
            Pattern.CASE_INSENSITIVE);
    private static final String IPV4_OCTET = "(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])";
    private static final Pattern IPV4 = Pattern.compile(IPV4_OCTET + "(?:\\." + IPV4_OCTET + "){3}");
    static final String DECODERS = "RIVOMESH_GAUSSDB_PARALLEL_DECODE_NUM";
    private final String slot;
    private final long initial;
    private final List<String> dataNodes;
    private final boolean snapshotAndIncremental;

    GaussDbCnSlots(String slot, long initial, List<String> dataNodes) {
        this(slot, initial, dataNodes, false);
    }

    GaussDbCnSlots(String slot, long initial, List<String> dataNodes, boolean snapshotAndIncremental) {
        if (!slot.matches(SLOT_NAME) || dataNodes.isEmpty())
            throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
        this.slot = slot;
        this.initial = initial;
        this.dataNodes = List.copyOf(dataNodes);
        this.snapshotAndIncremental = snapshotAndIncremental;
    }

    void claim(Connection db) throws SQLException {
        claimTaskLock(db, slot);
    }

    /** Returns false when the authorized task proceeds after the DN query is denied. */
    boolean check(Connection db, long durable, boolean starting, boolean acceptPermissionRisk) throws SQLException {
        return !checkedPositions(db,durable,starting,acceptPermissionRisk).isEmpty();
    }

    Set<Long> checkedPositions(Connection db, long durable, boolean starting, boolean acceptPermissionRisk) throws SQLException {
        return inspectPositions(db, durable, starting, acceptPermissionRisk, false);
    }

    void inspectLive(Connection db, long durable, boolean acceptPermissionRisk) throws SQLException {
        inspectPositions(db, durable, false, acceptPermissionRisk, true);
    }

    private Set<Long> inspectPositions(Connection db, long durable, boolean starting, boolean acceptPermissionRisk,
                                       boolean live) throws SQLException {
        var positions = new HashSet<Long>();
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
                if (rows.getBoolean(2) && !live) throw busy();
                if (rows.wasNull() || rows.next()) throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
            }
        }
        var observed = new HashSet<String>();
        boolean dnActive = false;
        try (var query = db.createStatement()) {
            query.setQueryTimeout(10);
            try (var rows = query.executeQuery(primarySlotsSql(List.of(slot)))) {
                while (rows.next()) {
                    String node = rows.getString(1);
                    if (!dataNodes.contains(node) || !observed.add(node))
                        throw invalid("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
                    long confirmed = csn(rows.getString(3));
                    positions.add(confirmed);
                    if (Long.compareUnsigned(confirmed, durable) > 0)
                        throw new SlotAhead(slot, node, durable, confirmed, starting);
                    // A consistent full snapshot covers earlier commits. A DN may retain an older CSN
                    // than the requested start or durable boundary, but must never be ahead of it.
                    if (!snapshotAndIncremental && (starting && confirmed != initial
                            || Long.compareUnsigned(confirmed, initial) < 0))
                        throw invalid("GAUSSDB_CDC_START_SLOT_MISMATCH");
                    if (rows.getBoolean(4) && !live) dnActive = true;
                    if (rows.wasNull() || !validRestartLsn(rows.getString(5)))
                        throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
                }
            }
        } catch (SQLException failure) {
            if ("42501".equals(failure.getSQLState())) {
                if (acceptPermissionRisk && observed.isEmpty()) return Set.of();
                throw new SQLException(DN_CHECK_DENIED, failure.getSQLState(), failure);
            }
            if ("0A000".equals(failure.getSQLState()))
                throw new SQLException("GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED",failure.getSQLState(),failure);
            throw failure;
        }
        if (observed.size() != dataNodes.size()) throw invalid("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
        if (dnActive) throw new DnBusy();
        return Set.copyOf(positions);
    }

    record PositionEvidence(String slot, String node, String requiredCsn, String confirmedCsn, boolean configuredStart) {}

    static final class SlotAhead extends IllegalStateException implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        @Override public String contextKey() { return "gaussSlotPosition"; }
        @Override public Object contextValue() { return evidence; }

        final PositionEvidence evidence;

        SlotAhead(String slot, String node, long required, long confirmed, boolean configuredStart) {
            super(SLOT_AHEAD);
            evidence = new PositionEvidence(slot, node, Long.toUnsignedString(required),
                    Long.toUnsignedString(confirmed), configuredStart);
        }
    }

    record PrimarySlot(String node, String confirmedCsn, Boolean active, String restartLsn, boolean ahead) {}
    record PrimarySlotReview(int expectedNodes, List<PrimarySlot> nodes, String code, String sqlState) {
        boolean coversRequiredPosition() {
            return code == null && nodes.size() == expectedNodes && nodes.stream().allMatch(node ->
                    node.confirmedCsn() != null && Boolean.FALSE.equals(node.active())
                            && node.restartLsn() != null && !node.ahead());
        }

        String skipTo(String required) {
            if (code != null || nodes.size() != expectedNodes) return null;
            long floor = csn(required);
            long candidate = floor;
            for (var node : nodes) {
                if (node.confirmedCsn() == null || !Boolean.FALSE.equals(node.active()) || node.restartLsn() == null)
                    return null;
                long confirmed = csn(node.confirmedCsn());
                if (Long.compareUnsigned(confirmed, candidate) > 0) candidate = confirmed;
            }
            return candidate == floor ? null : Long.toUnsignedString(candidate);
        }
    }

    // A single inactive DN is not proof of a broken CN stream. Other DNs may
    // still be decoding history. Require a complete, stationary set of slots.
    static final class StreamHealth {
        private Map<String,Long> previousReaders = Map.of();
        private PrimarySlotReview previous;
        private int unchanged;
        private Map<String,Long> decoded = Map.of();

        boolean stalled(PrimarySlotReview current, Map<String,Long> times) {
            return stalled(current,times,Map.of());
        }

        boolean stalled(PrimarySlotReview current, Map<String,Long> times, Map<String,Long> positions) {
            if (current.code()!=null || current.nodes().size()!=current.expectedNodes()
                    || current.nodes().stream().anyMatch(n -> n.ahead() || n.active()==null
                            || n.confirmedCsn()==null || n.restartLsn()==null)
                    || current.nodes().stream().noneMatch(n -> Boolean.FALSE.equals(n.active()))) {
                reset();
                return false;
            }
            // restart_lsn can stay fixed during a long scan. WAL time is evidence of
            // activity on the same node only, never a commit or an ordering boundary.
            // After a DN reconnects it can scan below its old high-water mark.
            // Require adjacent stationary observations, including reader availability.
            unchanged = current.equals(previous) && decoded.equals(times)
                    && previousReaders.equals(positions) ? unchanged+1 : 0;
            previousReaders = Map.copyOf(positions);
            decoded = Map.copyOf(times);
            previous = current;
            return unchanged >= 2;
        }

        void reset() { previous = null; previousReaders = Map.of(); decoded = Map.of(); unchanged = 0; }
    }

    private static final String DECODED_TIME =
            ", extract(epoch from pg_catalog.gs_get_slot_decoded_wal_time(slot_name))::bigint";

    boolean stalled(Connection db, long required, StreamHealth health) {
        var review = inspectPrimaries(db,required);
        if (review.code()!=null || review.nodes().stream().noneMatch(n -> Boolean.FALSE.equals(n.active()))
                || review.nodes().stream().noneMatch(n -> Boolean.TRUE.equals(n.active())))
            return health.stalled(review,Map.of());
        var times = new TreeMap<String,Long>();
        try (var query = db.createStatement()) {
            query.setQueryTimeout(3);
            try (var rows = query.executeQuery(primarySlotsSql(List.of(slot), DECODED_TIME))) {
                while (rows.next()) {
                    long seconds = rows.getLong(6);
                    if (!rows.wasNull()) times.put(rows.getString(1),seconds);
                }
            }
        } catch (SQLException unavailable) {
            // A failed observation cannot establish inactivity.
            health.reset();
            return false;
        }
        // A quiet DN can read a large span of WAL with a constant decoded timestamp.
        return health.stalled(review,times,readerPositions(db));
    }

    Map<String,Long> readerPositions(Connection db) {
        var positions = new HashMap<String,Long>();
        try (var query = db.createStatement()) {
            query.setQueryTimeout(3);
            decoderStats(query,slot,new HashSet<>(dataNodes)).forEach((node,stats) -> {
                String lsn = stats.get("readerLsn");
                if (lsn != null) positions.put(node,PostgresSourcePosition.parse(lsn));
            });
        } catch (SQLException unavailable) {
            // Optional observation. Keep the original deadline without evidence of progress.
            return Map.of();
        }
        return positions;
    }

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
            String sqlState = failure.getSQLState();
            state = sqlState != null && sqlState.matches("[A-Z0-9]{5}") ? sqlState : null;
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

    static Map<String,Object> decodeProgress(GaussDbCaptureSettings settings) throws SQLException {
        String name = settings.slot().slot();
        String nodes = primarySlotsSql(List.of(name), DECODED_TIME);
        var login = settings.login();
        var progress = new java.util.LinkedHashMap<String,Object>();
        record Slice(int slice, int queued, int connections, String received) {}
        var slices = new ArrayList<Slice>();
        var times = new TreeMap<String,Object>();
        Connection db;
        try {
            db = settings.jdbc().open(GaussDbSnapshotSource.DRIVER, coordinatorUrl(login.url()),
                    login.username(), login.password(), Map.of("connectTimeout","3","socketTimeout","5"));
        } catch (SQLException unavailable) {
            return Map.of("connectionUnavailable",true);
        }
        try (db; var query = db.createStatement()) {
            query.setQueryTimeout(3);
            // Slot name validated by primarySlotsSql. Slice IDs do not identify DN names.
            try (var rows = query.executeQuery("""
                    SELECT d.slice_id,d.queue_len,d.connect_times,d.received_csn,s.last_sent_csn,s.last_confirmed_csn,s.logical_receiver_num
                    FROM pg_catalog.gs_get_distribute_decode_status_detail() d
                    JOIN pg_catalog.gs_get_distribute_decode_status() s USING(slot_name)
                    WHERE d.slot_name='%s' ORDER BY 1
                    """.formatted(name))) {
                while (rows.next()) {
                    slices.add(new Slice(rows.getInt(1),rows.getInt(2),rows.getInt(3),rows.getString(4)));
                    progress.put("sent",rows.getString(5));
                    progress.put("confirmed",rows.getString(6));
                    progress.put("receivers",rows.getInt(7));
                }
            }
            try (var rows = query.executeQuery(nodes)) {
                while (rows.next()) {
                    long seconds = rows.getLong(6);
                    String time = rows.wasNull() ? "" : java.time.Instant.ofEpochSecond(seconds).toString();
                    String confirmed = rows.getString(3), restart = rows.getString(5);
                    times.put(rows.getString(1),Map.of("active",rows.getBoolean(4),"walTime",time,
                            "confirmedCsn",confirmed != null && confirmed.matches("[0-9]{1,20}") ? confirmed : "",
                            "restartLsn",validRestartLsn(restart) ? restart : ""));
                }
            } catch (SQLException unavailable) {
                progress.put("nodeStatusUnavailable",true);
            }
            if (!slices.isEmpty() && !times.isEmpty()) {
                try {
                    progress.put("decoders", decoderStats(query,name,times.keySet()));
                } catch (SQLException unavailable) {
                    // Parallel decoding statistics are optional on older clusters and restricted logins.
                    progress.put("decoderStatusUnavailable",true);
                }
            }
        }
        progress.put("observedAt",java.time.Instant.now().toString());
        progress.put("slices",slices);
        progress.put("nodes",times);
        return progress;
    }

    private static Map<String,Map<String,String>> decoderStats(java.sql.Statement query, String slot,
                                                               java.util.Set<String> nodes) throws SQLException {
        if (!slot.matches(SLOT_NAME)) throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
        String sql = """
                SELECT pg_catalog.current_setting('pgxc_node_name'),stat_name,value,pg_catalog.pg_current_xlog_location()::text
                FROM pg_catalog.gs_logical_parallel_decode_status('%s')
                WHERE stat_name IN ('reader_lsn','input_queue_full_count','output_queue_full_count',
                                   'transaction_count','sent_transaction_count','net_wait_total_time','spill_disk_bytes')
                """.formatted(slot);
        var result = new TreeMap<String,Map<String,String>>();
        try (var rows = query.executeQuery("EXECUTE DIRECT ON DATANODES '"+sql.replace("'","''")+"'")) {
            while (rows.next()) {
                String node = rows.getString(1), key = rows.getString(2), value = rows.getString(3);
                if (node == null || !nodes.contains(node) || value == null) continue;
                if ("reader_lsn".equals(key) && validRestartLsn(value)) {
                    var stats = result.computeIfAbsent(node,k -> new TreeMap<>());
                    stats.put("readerLsn",value);
                    String distance = walDistance(value,rows.getString(4));
                    if (distance != null) stats.put("remainingBytes",distance);
                } else if (value.matches("[0-9]{1,20}") && key != null) {
                    String metric = switch (key) {
                        case "input_queue_full_count" -> "inputFull";
                        case "output_queue_full_count" -> "outputFull";
                        case "transaction_count" -> "transactions";
                        case "sent_transaction_count" -> "sentTransactions";
                        case "net_wait_total_time" -> "networkWait";
                        case "spill_disk_bytes" -> "spillBytes";
                        default -> null;
                    };
                    if (metric != null) result.computeIfAbsent(node,k -> new TreeMap<>()).put(metric,value);
                }
            }
        }
        return result;
    }

    static String walDistance(String reader, String end) {
        if (!validRestartLsn(reader) || !validRestartLsn(end)) return null;
        long from = PostgresSourcePosition.parse(reader), to = PostgresSourcePosition.parse(end);
        return Long.compareUnsigned(to,from) < 0 ? null : Long.toUnsignedString(to-from);
    }

    private static String primarySlotsSql(List<String> slots) {
        return primarySlotsSql(slots,"");
    }

    private static String primarySlotsSql(List<String> slots, String extraColumns) {
        if (slots.stream().anyMatch(name -> !name.matches(SLOT_NAME)))
            throw invalid("GAUSSDB_CDC_CN_SLOT_INVALID");
        // This is a fixed read-only query, routed through the saved CN and executed by the task login.
        String read = """
                SELECT pg_catalog.current_setting('pgxc_node_name'), slot_name::text, confirmed_csn::text, active, restart_lsn%s
                FROM pg_catalog.pg_get_replication_slots()
                WHERE slot_name IN ('%s') AND plugin='mppdb_decoding' AND slot_type='logical'
                  AND NOT dummy_standby
                  AND datoid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
                """.formatted(extraColumns, String.join("','", slots));
        return "EXECUTE DIRECT ON DATANODES '" + read.replace("'", "''") + "'";
    }

    // Only after checking the idle CN, all expected primary DNs and the durable cut.
    static final class DnBusy extends SQLTransientException {
        DnBusy() { super("GAUSSDB_CDC_SLOT_IN_USE", "55P03"); }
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

    static void claimTaskLock(Connection db, String slot) throws SQLException {
        long key = Long.parseUnsignedLong(Codec.sha256("rivomesh.gaussdb.slot:" + slot).substring(0, 16), 16);
        try (var query = db.prepareStatement("SELECT pg_catalog.pg_try_advisory_lock(?)")) {
            query.setQueryTimeout(15);
            query.setLong(1, key);
            try (var result = query.executeQuery()) {
                if (!result.next() || !result.getBoolean(1))
                    throw new java.sql.SQLTransientException("GAUSSDB_CDC_SLOT_IN_USE", "55P03");
            }
        }
    }

    static Connection connect(JdbcAccess jdbc, String username, String password, Integer replicationPort,
                              String coordinatorSqlUrl, boolean probe) throws SQLException {
        String url = replicationUrl(coordinatorSqlUrl, replicationPort);
        var settings = new HashMap<String, String>();
        settings.put("assumeMinServerVersion", "9.4");
        settings.put("replication", "database");
        settings.put("preferQueryMode", "simple");
        settings.put("connectTimeout", probe ? "3" : "5");
        settings.put("socketTimeout", probe ? "4" : "20");
        if (probe) settings.put("loginTimeout", "5");
        Connection connection;
        try {
            connection = jdbc.open(GaussDbSnapshotSource.DRIVER, url, username, password, settings);
        } catch (SQLException failure) {
            throw classifyReplicationFailure(failure);
        }
        if (connection == null) throw new SQLException("GAUSSDB_CDC_CN_REPLICATION_URL_INVALID", "08001");
        return connection;
    }

    static SQLException classifyReplicationFailure(SQLException failure) {
        String state = failure.getSQLState();
        if ("28000".equals(state) && failure instanceof PSQLException vendor && vendor.getServerErrorMessage() != null) {
            String message = vendor.getServerErrorMessage().getMessage();
            if (message != null) {
                String normalized = message.toLowerCase(Locale.ROOT);
                if (normalized.startsWith("no gs_hba.conf entry for replication connection")
                        || normalized.startsWith("no pg_hba.conf entry for replication connection"))
                    return new SQLException(REPLICATION_HBA_MISSING, state, failure);
            }
        }
        return state != null && state.startsWith("08")
                ? new SQLException(REPLICATION_UNAVAILABLE, state, failure) : failure;
    }

    record DnReplicationAccess(String node, Integer port) {}

    static final class DnReplicationAuthFailure extends SQLException implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        @Override public String contextKey() { return "gaussDnReplicationAccess"; }
        @Override public Object contextValue() { return evidence; }
        @Override public String failureCode() { return getMessage(); }

        final DnReplicationAccess evidence;

        DnReplicationAuthFailure(SQLException cause, DnReplicationAccess evidence) {
            super(DN_REPLICATION_AUTH_REQUIRED, cause.getSQLState(), cause.getErrorCode(), cause);
            this.evidence = evidence;
        }
    }

    static SQLException classifyDnReplicationFailure(SQLException failure) {
        if (!"42809".equals(failure.getSQLState()) || !(failure instanceof PSQLException gauss)
                || gauss.getServerErrorMessage() == null) return failure;
        String message = gauss.getServerErrorMessage().getMessage();
        if (message == null || !message.toLowerCase(Locale.ROOT).contains(DN_AUTH_MESSAGE)) return failure;
        var node = DN_REPLICATION_NODE.matcher(message);
        var port = DN_REPLICATION_PORT.matcher(message);
        int observedPort = port.find() ? Integer.parseInt(port.group(1)) : 0;
        return new DnReplicationAuthFailure(failure, new DnReplicationAccess(node.find() ? node.group(1) : null,
                observedPort > 0 && observedPort <= 65535 ? observedPort : null));
    }

    static String replicationHbaExample(String login, Throwable cause) {
        String user = login != null && login.matches("[a-zA-Z_][a-zA-Z0-9_]{0,62}") && !login.equalsIgnoreCase("all")
                ? login : "<capture-role>";
        String address = "<worker-source-ip>/32", type = "host";
        if (cause instanceof PSQLException vendor && vendor.getServerErrorMessage() != null) {
            String message = vendor.getServerErrorMessage().getMessage();
            if (message != null) {
                var client = REPLICATION_HBA_CLIENT.matcher(message);
                if (client.find()) {
                    address = singleHostCidr(client.group(1), address);
                    if ("on".equalsIgnoreCase(client.group(2))) type = "hostssl";
                }
            }
        }
        return type + " replication " + user + " " + address + " sha256";
    }

    private static String singleHostCidr(String ip, String fallback) {
        if (IPV4.matcher(ip).matches()) return ip + "/32";
        if (ip.contains(":")) {
            try {
                URI.create("http://[" + ip + "]");
                return ip + "/128";
            } catch (IllegalArgumentException invalid) {
                return fallback;
            }
        }
        return fallback;
    }

    static int receiverCount(int primaries) {
        if (primaries < 1) throw new IllegalArgumentException("GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED");
        return Math.min(20,primaries);
    }

    static int decoderCount(String configured) {
        if (configured == null) return 2;
        // Serial decoding cannot use our parallel stream options.
        if (!configured.matches("[2-9]|1[0-9]|20"))
            throw new IllegalArgumentException("GAUSSDB_CDC_DECODER_COUNT_INVALID");
        return Integer.parseInt(configured);
    }

    PGReplicationStream stream(Connection wire, long durable, String selectedRelations, boolean ddl) throws SQLException {
        var builder = wire.unwrap(PGConnection.class).getReplicationAPI().replicationStream().logical();
        return builder.withSlotOption("logical-receiver-num", receiverCount(dataNodes.size()))
                .withSlotName(slot).withStartPosition(LogSequenceNumber.valueOf(durable))
                .withSlotOption("include-xids", true).withSlotOption("include-user", false)
                .withSlotOption("include-timestamp", false).withSlotOption("skip-empty-xacts", false)
                .withSlotOption("parallel-decode-num", decoderCount(System.getenv(DECODERS))).withSlotOption("decode-style", "j")
                .withSlotOption("sending-batch", 0).withSlotOption("enable-heartbeat", true)
                .withSlotOption("auto-advance", false).withSlotOption("enable-ddl-decoding", ddl)
                .withSlotOption("enable-ddl-json-format", false)
                .withSlotOption("white-table-list", selectedRelations)
                .withStatusInterval(2, TimeUnit.SECONDS).start();
    }
}

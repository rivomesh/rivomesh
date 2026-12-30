package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SlotCaptureSource;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.PipelineFailure;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.gaussdb.jdbc.replication.LogSequenceNumber;
import io.github.rivomesh.gaussdb.jdbc.replication.PGReplicationStream;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Opt-in Huawei logical decoding from an operator-created slot on a centralized primary or a single DN. */
final class GaussDbCdcSource implements SlotCaptureSource {
    static boolean legacyTypeFailure(String failureCode) {
        return "POSTGRESQL_TYPE_UNSUPPORTED".equals(failureCode);
    }

    static String recordedTypeModifier(TableSchema table, TableSchema.Column column) {
        return table.properties.get("pg.modifier." + column.name);
    }

    static final String PROFILE = "CENTRALIZED_SQL_LSN_EXPERIMENTAL";
    static final String CENTRALIZED_B_PROFILE = "CENTRALIZED_B_SQL_LSN_EXPERIMENTAL";
    static final String DISTRIBUTED_DN_PROFILE = "DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL";
    static final String DISTRIBUTED_CN_PROFILE = "DISTRIBUTED_CN_CSN_EXPERIMENTAL";
    static final String SNAPSHOT_BEFORE_SLOT = "GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT";
    static final String CENTRALIZED_B_KERNEL = "505.2.1.SPC0800";
    private static final String DRIVER = GaussDbSnapshotSource.DRIVER;
    private static final Pattern KERNEL = Pattern.compile("(?:gaussdb )?\\(GaussDB Kernel ([A-Za-z0-9.]+) build ([A-Za-z0-9]+)\\)");
    private static final String IDENTIFIER = "[a-z_][a-z0-9_]{0,62}";
    private static final Pattern RELATION = Pattern.compile(IDENTIFIER + "\\." + IDENTIFIER);
    private static final String TX_PREFIX = "gaussdb-sql:";
    private static final String CN_TX_PREFIX = "gaussdb-cn-csn:";
    private static final Set<String> DISTRIBUTED_COMPATIBILITY = Set.of("B", "MYSQL", "PG");
    private static final Map<String, Set<String>> NATIVE_TYPES = Map.of(
            "16", Set.of("boolean", "bool"), "20", Set.of("bigint", "int8"),
            "21", Set.of("smallint", "int2"), "23", Set.of("integer", "int4"),
            "25", Set.of("text"), "1043", Set.of("character varying", "varchar"));

    private static final Map<String, Set<String>> NATIVE_SQL_TYPES = Map.of(
            "5545", Set.of("tinyint", "int1"), "114", Set.of("json"), "3802", Set.of("jsonb"),
            "1114", Set.of("timestamp", "timestamp without time zone"),
            "1184", Set.of("timestamptz", "timestamp with time zone"));
    private static final Map<String, Set<String>> COORDINATOR_TYPES = Map.of(
            "701", Set.of("double precision", "float8"), "1082", Set.of("date"));
    private static final Map<String, Set<String>> WIDE_TYPES = Map.of(
            "17", Set.of("bytea"), "90", Set.of("clob", "text"),
            "1700", Set.of("numeric", "decimal"),
            "3969", Set.of("nvarchar2"), "1009", Set.of("text[]", "_text"));
    enum TupleProfile {
        BASIC, NATIVE_SQL, CENTRALIZED_B, COORDINATOR;

        boolean supportsWideTypes() { return this == CENTRALIZED_B || this == COORDINATOR; }
    }

    static TupleProfile tupleProfile(GaussDbCaptureSettings.Slot slot) {
        if (coordinator(slot)) return TupleProfile.COORDINATOR;
        if (centralizedB(slot)) return TupleProfile.CENTRALIZED_B;
        return distributedDn(slot) ? TupleProfile.NATIVE_SQL : TupleProfile.BASIC;
    }

    private final GaussDbCaptureSettings config;
    private String selectedRelations;
    private Map<String,List<String>> replayTables;
    private Set<String> approvedKeylessIdentityRiskIds = Set.of();

    private static final String ORDINARY_ROW_TABLE = """
            c.relkind='r' AND c.relpersistence='p' AND c.parttype='n'
            AND NOT coalesce('orientation=column'=ANY(c.reloptions),false)
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid)
            """;
    private final String sqlUrl;
    private final String generation;
    private final Identity identity;
    private final long start;
    private SourcePosition approvedInitialCsn;
    private final java.util.concurrent.atomic.AtomicBoolean reportedUncheckedDn = new java.util.concurrent.atomic.AtomicBoolean();
    private Connection snapshotSession;
    private boolean waitingForDnRelease;
    private SourcePosition snapshotCut;
    private Map<String, TableSchema> tables = Map.of();
    private Set<String> droppedRelations = Set.of();

    private record Coordinator(String nodeName, List<String> primaryDns) {}
    private record Identity(GaussDbSnapshotSource.Identity database, String build, Coordinator coordinator,
                            String serverEncoding) {
        boolean sqlAscii() { return "SQL_ASCII".equals(serverEncoding); }
    }

    static boolean centralizedB(GaussDbCaptureSettings.Slot slot) {
        return slot != null && CENTRALIZED_B_PROFILE.equals(slot.profile());
    }

    static boolean coordinator(GaussDbCaptureSettings.Slot slot) {
        return slot != null && DISTRIBUTED_CN_PROFILE.equals(slot.profile());
    }

    static boolean distributedDn(GaussDbCaptureSettings.Slot slot) {
        return slot != null && DISTRIBUTED_DN_PROFILE.equals(slot.profile());
    }

    @Override public void loadApprovedRecovery(boolean starting, ApprovedRecovery approved) throws Exception {
        if (starting && coordinator(config.slot())) setApprovedInitialCsn(approved.initialPosition());
        if (config.fullAndIncremental()) setApprovedKeylessIdentityRisk(approved.rowIdentityRisk());
    }

    @Override public SnapshotBaseline snapshotBaseline() {
        if (!config.fullAndIncremental()) return SnapshotBaseline.NONE;
        return coordinator(config.slot()) ? SnapshotBaseline.REPLACE_UNPUBLISHED : SnapshotBaseline.RETAINED;
    }

    @Override public boolean baselineIsPartOfTaskIdentity() { return config.jdbcHistoricalStart(); }

    @Override public String missingSnapshotCode() { return "GAUSSDB_CDC_BASELINE_SNAPSHOT_MISSING"; }

    @Override public boolean canReplayStructure() { return config.ddlReplaySupported().getAsBoolean(); }

    @Override public boolean retainedTable(TableSchema table) { return !GaussDbDdlBatch.droppedTable(table); }

    @Override public Map<String, Object> preflightEvidence() throws SQLException {
        if (baselineIsPartOfTaskIdentity()) position();
        else validateFailover(null, List.of());
        return Map.of("gaussDbCdcProfile", profile());
    }

    @Override public Map<String,Object> inspectCheckpoint(SourcePosition captured, boolean live) throws SQLException {
        if (!live) validateFailover(captured, List.of());
        else try (var db = connect()) {
            requireIdentity(db);
            if (coordinator(config.slot())) {
                boolean acceptRisk = config.pipelineId().equals(System.getProperty(GaussDbCnSlots.ALLOW_DENIED_DN_CHECK_TASK));
                cnSlots().inspectLive(db, lsn(captured), acceptRisk);
            } else requireRetainedPosition(slot(db).inspectConfirmed(true), lsn(captured));
        }
        return Map.of("gaussDbCdcProfile", profile());
    }

    @Override public void checkDraftPosition() throws SQLException {
        if (!coordinator(config.slot())) return;
        verifyCoordinatorReplication();
        if (config.fullAndIncremental()) position();
        else validateFailover(null, List.of());
    }

    static void validate(GaussDbCaptureSettings config) {
        var source = config.login();
        GaussDbSnapshotSource.validateConnection(source);
        var cdc = config.slot();
        boolean centralizedB = centralizedB(cdc);
        boolean distributedDn = DISTRIBUTED_DN_PROFILE.equals(cdc.profile());
        boolean coordinator = coordinator(cdc);
        if ((coordinator && (cdc.captureQueryTimeoutSeconds() != null || cdc.captureSocketTimeoutSeconds() != null))
                || cdc.queryTimeoutSeconds() < 1 || cdc.socketTimeoutSeconds() <= cdc.queryTimeoutSeconds()
                || cdc.socketTimeoutSeconds() > Integer.MAX_VALUE / 1000)
            throw new IllegalArgumentException("GAUSSDB_CDC_CAPTURE_TIMEOUT_INVALID");
        if ((!PROFILE.equals(cdc.profile()) && !centralizedB && !distributedDn && !coordinator) || cdc.slot() == null || !cdc.slot().matches(IDENTIFIER)
                || !source.url().startsWith("jdbc:postgresql://") || !coordinator && source.url().contains(",")
                || !"SINGLE".equals(source.topology()) || source.expectedVersion() == null
                || (distributedDn ? cdc.nodeName() == null || !cdc.nodeName().matches(IDENTIFIER) : cdc.nodeName() != null)
                || (coordinator ? cdc.startLsn() != null : cdc.startCsn() != null || cdc.replicationPort() != null)
                || (centralizedB || distributedDn || coordinator ? !CENTRALIZED_B_KERNEL.equals(source.expectedVersion())
                    : !source.expectedVersion().matches("[0-9]{3}\\.[0-9]+\\.[A-Za-z0-9]+"))
                || source.hasPublicationOptions()
                || config.maxTransactionRows() < 1 || config.maxTransactionRows() > 100_000
                || config.healthCheckMillis() < 100 || config.sourceTables().isEmpty()
                || config.sourceTables().entrySet().stream().anyMatch(entry -> !entry.getKey().matches(IDENTIFIER)
                        || entry.getValue().stream().anyMatch(table -> !table.matches(IDENTIFIER))))
            throw new IllegalArgumentException("GAUSSDB_CDC_CONFIG_INVALID");
        if (coordinator) {
            try {
                GaussDbCnDecoding.csn(cdc.startCsn());
                GaussDbCnSlots.replicationUrl(GaussDbCnSlots.coordinatorUrl(source.url()), cdc.replicationPort());
            } catch (IllegalStateException invalid) {
                throw new IllegalArgumentException(invalid.getMessage());
            }
            var properties = PgJdbcEndpoint.parse(source.url());
            if (properties.containsKey("preferQueryMode") || properties.containsKey("assumeMinServerVersion"))
                throw new IllegalArgumentException("GAUSSDB_CDC_CN_REPLICATION_URL_INVALID");
            return;
        }
        try {
            if (PostgresSourcePosition.parse(cdc.startLsn()) == 0) throw new IllegalArgumentException();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("GAUSSDB_CDC_START_LSN_INVALID");
        }
    }

    GaussDbCdcSource(GaussDbCaptureSettings config, String generation) throws SQLException {
        validate(config);
        this.config = config;
        this.generation = generation;
        replayTables = config.sourceTables();
        var route = centralizedB(config.slot()) ? GaussPrimaryRoute.find(System.getenv(GaussPrimaryRoute.ENV),
                config.pipelineId(),config.slot().slot(),config.login().url()) : null;
        sqlUrl = route != null ? route.url() : coordinator(config.slot()) ? GaussDbCnSlots.coordinatorUrl(config.login().url())
                : config.login().url();
        selectedRelations = centralizedB(config.slot()) || distributedDn() || coordinator(config.slot())
                ? String.join(",", config.sourceTables().entrySet().stream()
                        .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name))
                        .sorted().toList())
                : null;
        start = coordinator(config.slot()) ? GaussDbCnDecoding.csn(config.slot().startCsn())
                : PostgresSourcePosition.parse(config.slot().startLsn());
        try (var db = connect()) {
            identity = inspect(db);
            if (route != null) route.verify(identity.database());
        }
    }

    Connection connect() throws SQLException {
        var source = config.login();
        var capture = config.slot();
        int socketTimeout = capture.socketTimeoutSeconds();
        TopologyConnection handshake = () -> config.jdbc().open(DRIVER, sqlUrl, source.username(), source.password(),
                Map.of("connectTimeout", "10", "socketTimeout", Integer.toString(socketTimeout)));
        var db = centralizedB(capture) ? openTopologyProbe(handshake) : handshake.open();
        if (capture.captureSocketTimeoutSeconds() != null || capture.captureQueryTimeoutSeconds() != null) {
            try {
                // An explicit task setting takes precedence over socketTimeout in the connection URL.
                db.setNetworkTimeout(Runnable::run, socketTimeout * 1000);
            } catch (SQLException | RuntimeException failure) {
                try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
                throw failure;
            }
        }
        return db;
    }

    String profile() {
        return config.slot().profile();
    }

    private boolean usesOlderSlotCatalog() {
        return selectedRelations != null;
    }

    private boolean distributedDn() {
        return distributedDn(config.slot());
    }

    private Identity inspect(Connection db) throws SQLException {
        String build, encoding;
        Coordinator coordinatorIdentity = null;
        try (var query = db.createStatement()) {
            query.setQueryTimeout(10);
            try (var row = query.executeQuery("""
                    SELECT pg_catalog.version(),pg_catalog.current_database(),pg_catalog.pg_is_in_recovery(),
                           pg_catalog.current_setting('wal_level'),pg_catalog.current_setting('server_encoding'),
                           pg_catalog.current_setting('sql_compatibility'),pg_catalog.current_setting('client_encoding')
                    """)) {
                if (!row.next()) throw rejected("GAUSSDB_CDC_ENGINE_UNAVAILABLE");
                String banner = row.getString(1);
                if (banner == null) throw rejected("GAUSSDB_CDC_ENGINE_UNAVAILABLE");
                Matcher kernel = KERNEL.matcher(banner);
                if (!kernel.lookingAt()) throw rejected("GAUSSDB_CDC_ENGINE_MISMATCH");
                build = kernel.group(2);
                if ("abb74b87".equals(build)) throw rejected("GAUSSDB_CDC_DEVELOPER_UNAVAILABLE");
                if (!config.login().expectedVersion().equals(kernel.group(1))) throw rejected("GAUSSDB_CDC_KERNEL_MISMATCH");
                if (!config.login().database().equals(row.getString(2))) throw rejected("GAUSSDB_CDC_DATABASE_CHANGED");
                if (!"f".equals(row.getString(3)) && !"false".equals(row.getString(3)))
                    throw rejected("GAUSSDB_CDC_PRIMARY_REQUIRED");
                encoding = row.getString(5);
                String compatibility = row.getString(6);
                boolean distributed = distributedDn() || coordinator(config.slot());
                boolean compatible = distributed
                        ? compatibility != null && DISTRIBUTED_COMPATIBILITY.contains(compatibility)
                        : (usesOlderSlotCatalog() ? "B" : "PG").equals(compatibility);
                if (!"logical".equals(row.getString(4)) || !GaussTargetProfile.supportsCaptureEncoding(distributed, encoding) || !compatible)
                    throw rejected("GAUSSDB_CDC_LOGICAL_SETTINGS_REQUIRED");
                if ("SQL_ASCII".equals(encoding) && !"UTF8".equals(row.getString(7)))
                    throw rejected("GAUSSDB_CDC_CLIENT_UTF8_REQUIRED");
            }
            if (coordinator(config.slot())) {
                coordinatorIdentity = coordinatorIdentity(query);
            } else if (distributedDn()) {
                requireDataNode(db);
            } else if (usesOlderSlotCatalog()) {
                try (var row = query.executeQuery(GaussTargetProfile.CENTRALIZED_TOPOLOGY_SQL)) {
                    if (!row.next() || !row.getBoolean(1))
                        throw rejected("GAUSSDB_CDC_CENTRALIZED_REQUIRED");
                }
            } else {
                try (var row = query.executeQuery("""
                        SELECT count(CASE WHEN node_type='C' THEN 1 END), count(CASE WHEN node_type='D' THEN 1 END)
                        FROM pg_catalog.pgxc_node
                        """)) {
                    if (!row.next() || row.getLong(1) != 0 || row.getLong(2) > 1)
                        throw rejected("GAUSSDB_CDC_CENTRALIZED_REQUIRED");
                }
            }
        }
        var database = GaussDbSnapshotSource.identify(db);
        if (database.system() == null || database.timeline() == null || database.databaseOid() == null)
            throw rejected("GAUSSDB_CDC_IDENTITY_UNAVAILABLE");
        return new Identity(database, build, coordinatorIdentity, encoding);
    }

    private static Coordinator coordinatorIdentity(java.sql.Statement query) throws SQLException {
        try (var row = query.executeQuery(GaussTargetProfile.COORDINATOR_TOPOLOGY_SQL)) {
            if (!row.next() || row.getLong(3) != 1)
                throw rejected(GaussTargetProfile.COORDINATOR_REQUIRED);
        }
        String nodeName;
        try (var row = query.executeQuery("""
                SELECT pg_catalog.current_setting('enable_gtm_free'), pg_catalog.current_setting('gtm_option'),
                       (SELECT setting FROM pg_catalog.pg_settings WHERE name='logical_decode_options_default'),
                       pg_catalog.current_setting('pgxc_node_name')
                """)) {
            if (!row.next() || !"off".equals(row.getString(1)) || !"1".equals(row.getString(2)))
                throw rejected("GAUSSDB_CDC_CN_GTM_LITE_REQUIRED");
            String options = row.getString(3);
            if (options != null && GaussTargetProfile.coordinatorDecodingDisabled(options))
                throw rejected("GAUSSDB_CDC_CN_DECODING_DISABLED");
            nodeName = row.getString(4);
            if (nodeName == null || nodeName.isBlank()) throw rejected(GaussTargetProfile.COORDINATOR_REQUIRED);
        }
        return new Coordinator(nodeName, GaussDbCnSlots.primaryDataNodes(query));
    }

    private GaussDbCnSlots cnSlots() {
        return new GaussDbCnSlots(config.slot().slot(), start, identity.coordinator().primaryDns(),
                config.fullAndIncremental());
    }

    private void requireDataNode(Connection db) throws SQLException {
        if (!config.slot().nodeName().equals(GaussTargetProfile.connectedDataNode(db)))
            throw rejected("GAUSSDB_CDC_DIRECT_DN_REQUIRED");
    }

    void requireIdentity(Connection db) throws SQLException {
        if (!identity.equals(inspect(db))) throw rejected("GAUSSDB_CDC_IDENTITY_CHANGED");
    }

    GaussDbCdcSlot slot(Connection db) {
        return new GaussDbCdcSlot(db, config.slot().slot(), identity.database().databaseOid(),
                selectedRelations, centralizedB(config.slot()), identity.sqlAscii(), config.slot().queryTimeoutSeconds());
    }

    private Map<String, String> lineage() {
        var db = identity.database();
        var lineage = new LinkedHashMap<>(Map.of("profile", profile(), "systemId", db.system(),
                "databaseOid", db.databaseOid(), "timeline", db.timeline(), "build", identity.build(),
                "slot", config.slot().slot()));
        if (distributedDn()) lineage.put("nodeName", config.slot().nodeName());
        if (coordinator(config.slot())) {
            lineage.put("coordinator", identity.coordinator().nodeName());
            lineage.put("dataNodes", Codec.sha256(String.join("\n", identity.coordinator().primaryDns())));
        }
        return lineage;
    }

    SourcePosition position(long lsn) {
        var payload = new LinkedHashMap<>(lineage());
        if (coordinator(config.slot())) payload.put("csn", Long.toUnsignedString(lsn));
        else payload.put("lsn", PostgresSourcePosition.format(lsn));
        return new SourcePosition(1, type(), config.login().clusterId(), payload);
    }

    long lsn(SourcePosition position) {
        if (position == null || position.getFormatVersion() != 1 || !type().equals(position.getSourceType())
                || !config.login().clusterId().equals(position.getSourceId())
                || !position.getPayload().entrySet().containsAll(lineage().entrySet()))
            throw rejected("GAUSSDB_CDC_POSITION_IDENTITY_CHANGED");
        long value = coordinator(config.slot()) ? GaussDbCnDecoding.csn(position.getPayload().get("csn"))
                : PostgresSourcePosition.parse(position.getPayload().get("lsn"));
        if (Long.compareUnsigned(value, start) < 0) throw rejected("GAUSSDB_CDC_POSITION_BEFORE_START");
        return value;
    }

    @Override public String type() { return GaussDbSnapshotSource.TYPE; }

    @Override public SourcePosition position() throws SQLException {
        validateFailover(null, List.of());
        if (config.fullAndIncremental()) {
            if (coordinator(config.slot())) return coordinatorSnapshot();
            verifySnapshotCut();
        } else if (config.jdbcHistoricalStart()) {
            verifyEmptySource();
        }
        return configuredStart();
    }

    @Override public SourcePosition configuredStart() {
        return approvedInitialCsn == null ? position(start) : approvedInitialCsn;
    }

    void setApprovedInitialCsn(SourcePosition approved) {
        if (coordinator(config.slot())) {
            if (approved != null) lsn(approved);
            approvedInitialCsn = approved;
        }
    }

    private void verifyCoordinatorStart(Connection db) throws SQLException {
        var slots = cnSlots();
        if (approvedInitialCsn == null) checkCoordinatorSlots(slots, db, start, true);
        else slots.check(db, lsn(approvedInitialCsn), false, false);
    }

    String verifyCoordinatorStartForKeylessApproval() throws SQLException {
        var required = configuredStart();
        try (var db = connect()) {
            requireIdentity(db);
            cnSlots().check(db, lsn(required), approvedInitialCsn == null, false);
        }
        return required.getPayload().get("csn");
    }

    /** The B-mode PostgreSQL profile starts while the selected source tables are empty. */
    private void verifyEmptySource() throws SQLException {
        try (var db = connect()) {
            requireIdentity(db);
            GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            try (var probe = db.createStatement()) {
                probe.setQueryTimeout(10);
                for (var scope : config.sourceTables().entrySet()) {
                    for (String table : scope.getValue()) {
                        try (var row = probe.executeQuery("SELECT 1 FROM " + PgIdentifier.quote(scope.getKey()) + "."
                                + PgIdentifier.quote(table) + " LIMIT 1")) {
                            if (row.next()) throw rejected("GAUSSDB_CDC_EMPTY_SOURCE_BASELINE_REQUIRED");
                        }
                    }
                }
            }
        }
    }

    @Override public void validateWorkerResume(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        waitingForDnRelease = false;
        try {
            validateFailover(captured,dependencies);
        } catch (GaussDbCnSlots.DnBusy busy) {
            if (captured == null || !coordinator(config.slot()) || lsn(captured)==start) throw busy;
            for (var dependency : dependencies) lsn(dependency);
            waitingForDnRelease = true;
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        try (var db = connect()) {
            requireIdentity(db);
            if (coordinator(config.slot())) {
                if (captured == null) verifyCoordinatorStart(db);
                else checkCoordinatorSlots(cnSlots(),db,lsn(captured),false);
                for (var dependency : dependencies) lsn(dependency);
                return;
            }
            long confirmed = slot(db).confirmed();
            if (captured == null && confirmed != start) throw rejected("GAUSSDB_CDC_START_SLOT_MISMATCH");
            if (captured != null) requireRetainedPosition(confirmed, lsn(captured));
            for (var dependency : dependencies) lsn(dependency);
        }
    }

    private void requireRetainedPosition(long confirmed, long durable) {
        if (Long.compareUnsigned(confirmed, durable) > 0) throw rejected("GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL");
        if (Long.compareUnsigned(confirmed, start) < 0) throw rejected("GAUSSDB_CDC_SLOT_BEFORE_START");
    }

    private java.util.Set<Long> checkCoordinatorSlots(GaussDbCnSlots slots, Connection db, long durable, boolean starting) throws SQLException {
        boolean acceptRisk = config.pipelineId().equals(System.getProperty(GaussDbCnSlots.ALLOW_DENIED_DN_CHECK_TASK));
        var positions = slots.checkedPositions(db,durable,starting,acceptRisk);
        if (positions.isEmpty() && reportedUncheckedDn.compareAndSet(false,true))
            System.err.println(GaussDbCnSlots.DN_CHECK_SKIPPED);
        return positions;
    }

    @Override public SourcePosition confirmJournalRecoveryPosition(SourcePosition baseline, String transactionId) throws SQLException {
        if (!centralizedB(config.slot()) || !transactionId.startsWith(TX_PREFIX))
            throw rejected("GAUSSDB_CDC_TRANSACTION_ID_INVALID");
        long candidate = PostgresSourcePosition.parse(transactionId.substring(TX_PREFIX.length()));
        if (Long.compareUnsigned(candidate, lsn(baseline)) < 0
                || !transactionId.equals(TX_PREFIX + PostgresSourcePosition.format(candidate)))
            throw rejected("GAUSSDB_CDC_POSITION_BEFORE_START");
        try (var db = connect()) {
            requireIdentity(db);
            if (slot(db).confirmed() != candidate) throw rejected("GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING");
        }
        return position(candidate);
    }

    @FunctionalInterface
    interface TopologyConnection { Connection open() throws SQLException; }

    // A failed auxiliary socket should not immediately tear down a healthy capture stream.
    // Retry only the connection handshake, never a failed identity or slot check.
    static Connection openTopologyProbe(TopologyConnection probe) throws SQLException {
        SQLException previous = null;
        for (int attempt = 0; ; attempt++) {
            try {
                return probe.open();
            } catch (SQLException failure) {
                if (previous != null && previous != failure) failure.addSuppressed(previous);
                boolean refused = failure.getCause() instanceof java.net.ConnectException;
                boolean retry = attempt == 0 ? refused || failure.getCause() instanceof SocketTimeoutException
                        || failure.getCause() instanceof java.io.EOFException
                        : attempt == 1 && refused && previous.getCause() instanceof java.net.ConnectException;
                if (!retry || !"08001".equals(failure.getSQLState()) || Thread.currentThread().isInterrupted())
                    throw failure;
                previous = failure;
                try {
                    Thread.sleep(attempt == 0 ? 250 : 1000);
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                    throw failure;
                }
            }
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        // The reader validates the slot against its own durable cursor. A separate read here could observe
        // a slot already advanced just after the controller took its journal snapshot.
        try (var db = coordinator(config.slot()) ? openTopologyProbe(this::connect) : connect()) {
            requireIdentity(db);
            if (captured == null && config.fullAndIncremental()) {
                if (!coordinator(config.slot()) && slot(db).confirmed() != start)
                    throw rejected("GAUSSDB_CDC_START_SLOT_MISMATCH");
            } else {
                lsn(captured);
            }
            for (var dependency : dependencies) lsn(dependency);
        }
    }

    @Override public List<TableSchema> discover() throws SQLException {
        return discover(tupleProfile(config.slot()).supportsWideTypes());
    }

    @Override public List<TableSchema> discoverForReplay(List<TableSchema> history, SnapshotLookup snapshots) throws Exception {
        if (!GaussDbDdlBatch.supports(config) || history.isEmpty()) return discover();
        var relations = new LinkedHashMap<String,TableSchema>();
        for (var table : history) {
            if (!type().equals(table.sourceEngine)
                    || !config.sourceTables().getOrDefault(table.database,List.of()).contains(
                    table.properties.getOrDefault(GaussDbDdlBatch.ORIGINAL_TABLE,table.name)))
                throw rejected("GAUSSDB_CDC_RELATION_SCOPE_CHANGED");
            var snapshot = snapshots.find("source",table.id);
            if (snapshot == null || !"COMPLETE".equals(snapshot.state)) return discover();
            lsn(snapshot.baseline);
            if (!GaussDbDdlBatch.droppedTable(table)) relations.put(table.database+"."+table.name,table);
        }
        if (relations.size() != history.stream().filter(table -> !GaussDbDdlBatch.droppedTable(table)).count()
                || history.size() != config.sourceTables().values().stream().mapToInt(List::size).sum())
            throw rejected("GAUSSDB_CDC_RELATION_SCOPE_CHANGED");
        replayScope(history);
        tables = Map.copyOf(relations);
        droppedRelations = history.stream().filter(GaussDbDdlBatch::droppedTable)
                .map(table -> table.database+"."+table.name).collect(java.util.stream.Collectors.toUnmodifiableSet());
        return List.copyOf(relations.values());
    }

    Map<String,List<String>> replayScope(List<TableSchema> history) {
        if (history.stream().noneMatch(table -> table.properties.containsKey(GaussDbDdlBatch.ORIGINAL_TABLE)))
            return config.sourceTables();
        var rewritten = new java.util.TreeMap<String,List<String>>();
        for (var entry : config.sourceTables().entrySet()) {
            var names = new ArrayList<String>();
            for (String original : entry.getValue()) {
                var matches = history.stream().filter(table -> table.database.equals(entry.getKey())
                        && original.equals(table.properties.getOrDefault(GaussDbDdlBatch.ORIGINAL_TABLE,table.name))).toList();
                if (matches.size()!=1 || !matches.getFirst().name.matches(IDENTIFIER)
                        || names.contains(matches.getFirst().name))
                    throw rejected("GAUSSDB_CDC_RELATION_SCOPE_CHANGED");
                names.add(matches.getFirst().name);
            }
            rewritten.put(entry.getKey(),List.copyOf(names));
        }
        var decoderScope = new java.util.TreeSet<String>();
        rewritten.forEach((schema,names) -> names.forEach(name -> decoderScope.add(schema+"."+name)));
        for (var table : history) {
            String previous = table.properties.get(GaussDbDdlBatch.PREVIOUS_TABLE);
            if (previous!=null && previous.matches(IDENTIFIER) && rewritten.containsKey(table.database))
                decoderScope.add(table.database+"."+previous);
        }
        selectedRelations = String.join(",",decoderScope);
        replayTables = Map.copyOf(rewritten);
        return replayTables;
    }

    // Reproduce catalog type admission only for old failure records that have no column evidence.
    List<TableSchema> discoverLegacyTypes() throws SQLException {
        return discover(false);
    }

    private List<TableSchema> discover(boolean gaussTextArray) throws SQLException {
        var selected = new LinkedHashMap<String, TableSchema>();
        try (var db = connect()) {
            requireIdentity(db);
            if (usesOlderSlotCatalog()) {
                GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            } else {
                db.setReadOnly(true);
                db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
                db.setAutoCommit(false);
            }
            for (String schema : config.databases()) {
                for (String name : config.sourceTables().get(schema))
                    selected.put(schema + "." + name, describe(db,schema,name,gaussTextArray));
            }
        }
        tables = Map.copyOf(selected);
        return List.copyOf(selected.values());
    }

    void setApprovedKeylessIdentityRisk(java.util.Collection<String> tableIds) {
        if (config.fullAndIncremental()) approvedKeylessIdentityRiskIds = Set.copyOf(tableIds);
    }

    Map<String,String> keylessAstoreDefaults() throws SQLException {
        var relations = new TreeMap<String,String>();
        try (var db = connect()) {
            requireIdentity(db);
            GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            String schemas = String.join(",", java.util.Collections.nCopies(config.databases().size(), "?"));
            try (var query = db.prepareStatement("""
                    SELECT n.nspname,c.relname,c.oid::text
                    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname IN (%s) AND %s AND c.relreplident='d'
                      AND NOT coalesce('storage_type=ustore'=ANY(c.reloptions),false)
                      AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid AND k.contype='p')
                      AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid)
                    """.formatted(schemas, ORDINARY_ROW_TABLE))) {
                query.setQueryTimeout(10);
                for (int i = 0; i < config.databases().size(); i++) query.setString(i + 1, config.databases().get(i));
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        String schema = rows.getString(1), table = rows.getString(2);
                        if (!config.sourceTables().getOrDefault(schema, List.of()).contains(table)) continue;
                        String id = tableId(schema, table, rows.getString(3));
                        if (!approvedKeylessIdentityRiskIds.contains(id)) relations.put(schema + "." + table, id);
                    }
                }
            }
        }
        return relations;
    }

    private String tableId(String schema, String table, String oid) {
        return Codec.sha256(String.join("\n", config.login().clusterId(), identity.database().system(),
                identity.database().databaseOid(), schema, table, oid));
    }

    record RowIdentityEvidence(String replicaIdentity, String storage, boolean primaryKey) {}

    static final class TableProfileFailure extends IllegalStateException implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        @Override public String contextKey() { return "sourceTable"; }
        @Override public Object contextValue() { return table; }
        @Override public String sourceObject() { return table; }

        final String table;
        final RowIdentityEvidence rowIdentity;

        TableProfileFailure(String code, String schema, String name) {
            this(code, schema, name, null);
        }

        TableProfileFailure(String code, String schema, String name, RowIdentityEvidence rowIdentity) {
            super(code);
            table = schema + "." + name;
            this.rowIdentity = rowIdentity;
        }
    }

    private TableSchema describe(Connection db, String schema, String name, boolean gaussTextArray) throws SQLException {
        String oid, replicaIdentity;
        boolean ustore;
        boolean centralized = centralizedB(config.slot());
        boolean coordinator = coordinator(config.slot());
        String rowPolicies = usesOlderSlotCatalog()
                ? ", EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid)" : "";
        String storage = centralized ? "" : "AND NOT coalesce('storage_type=ustore'=ANY(c.reloptions),false)";
        try (var query = db.prepareStatement("""
                SELECT c.oid::text,c.relreplident::text,
                  coalesce(pg_catalog.strpos(',' || pg_catalog.lower(pg_catalog.array_to_string(c.reloptions, ',')) || ',',
                                            ',storage_type=ustore,') > 0, false)%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname=? AND %s %s
                """.formatted(rowPolicies, ORDINARY_ROW_TABLE, storage))) {
            query.setQueryTimeout(10);
            query.setString(1, schema);
            query.setString(2, name);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new TableProfileFailure("GAUSSDB_CDC_REGULAR_ROW_TABLE_REQUIRED", schema, name);
                if (usesOlderSlotCatalog() && row.getBoolean(4))
                    throw new TableProfileFailure("GAUSSDB_CDC_ROW_SECURITY_UNSUPPORTED", schema, name);
                oid = row.getString(1);
                replicaIdentity = row.getString(2);
                ustore = row.getBoolean(3);
            }
        }
        boolean defaultIdentity = (centralized || coordinator) && "d".equals(replicaIdentity);
        if (!defaultIdentity && !"f".equals(replicaIdentity))
            throw new TableProfileFailure(centralized ? "GAUSSDB_CDC_REPLICA_IDENTITY_UNSUPPORTED"
                    : "GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED", schema, name);
        String id = tableId(schema, name, oid);
        var table = GaussDbTableCatalog.describe(db,schema,name,oid,type(),id,gaussTextArray,identity.sqlAscii());
        if (usesOlderSlotCatalog()) {
            if (table.keyless()) requireKeylessBaseline(config, schema, name, ustore, replicaIdentity,
                    approvedKeylessIdentityRiskIds.contains(id));
            var profile = tupleProfile(config.slot());
            for (var column : table.columns)
                if (nativeTypes(table,column,profile)==null)
                    throw columnFailure("GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED",table,column,null,null);
        } else if (table.keyless() || table.columns.stream().anyMatch(column ->
                column.nullable || nativeTypes(table,column,TupleProfile.BASIC) == null)) {
            throw rejected("GAUSSDB_CDC_KEYED_NOT_NULL_TYPES_REQUIRED");
        }
        if (defaultIdentity && !table.keyless())
            table.properties.put(TableSchema.GAUSSDB_DEFAULT_REPLICA_IDENTITY, "true");
        return table;
    }

    static void requireKeylessBaseline(GaussDbCaptureSettings config, String schema, String name,
                                       boolean ustore, String replicaIdentity, boolean acceptedIdentityRisk) {
        var evidence = new RowIdentityEvidence(replicaIdentity, ustore ? "Ustore" : "Astore", false);
        boolean centralized = centralizedB(config.slot());
        if (!centralized && !coordinator(config.slot()))
            throw new TableProfileFailure("GAUSSDB_CDC_PRIMARY_KEY_REQUIRED", schema, name, evidence);
        if (!config.fullAndIncremental())
            throw new TableProfileFailure("GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED", schema, name, evidence);
        // The centralized Ustore profile admits DEFAULT because it logs a full old row without a primary key.
        if (!("f".equals(replicaIdentity) || "d".equals(replicaIdentity)
                && (ustore ? centralized : acceptedIdentityRisk)))
            throw new TableProfileFailure("GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED", schema, name, evidence);
    }

    // Used before and after reading all selected tables. A fresh slot must retain the original
    // position, and the decoder must find no selected commit through the flushed WAL cut.
    @Override public void verifySnapshotCut() throws SQLException {
        if (coordinator(config.slot())) {
            if (snapshotSession == null || coordinatorVisibilityCut(snapshotSession) != lsn(snapshotCut))
                throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_CHANGED");
            try (var db = connect()) {
                requireIdentity(db);
                verifyCoordinatorStart(db);
            }
            return;
        }
        try (var db = connect()) {
            requireIdentity(db);
            var sourceSlot = slot(db);
            if (sourceSlot.claim() != start) throw rejected("GAUSSDB_CDC_START_SLOT_MISMATCH");
            try (var query = db.createStatement()) {
                query.setQueryTimeout(10);
                try (var row = query.executeQuery("""
                        SELECT pg_catalog.pg_current_xlog_insert_location(), flush_result::text
                        FROM pg_catalog.gs_walwriter_flush_position()
                        """)) {
                    if (!row.next()) throw rejected("GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE");
                    long head;
                    long flush;
                    try {
                        head = PostgresSourcePosition.parse(row.getString(1));
                        flush = Long.parseUnsignedLong(row.getString(2));
                    } catch (IllegalArgumentException invalid) {
                        throw rejected("GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE");
                    }
                    if (row.next()) throw rejected("GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE");
                    if (Long.compareUnsigned(head, start) < 0)
                        throw rejected("GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE");
                    if (Long.compareUnsigned(flush, head) < 0)
                        throw new java.sql.SQLTransientConnectionException("GAUSSDB_CDC_BASELINE_WAL_NOT_FLUSHED", "08006");
                }
            }
            if (!sourceSlot.peek(config.maxTransactionRows()).isEmpty())
                throw rejected("GAUSSDB_CDC_BASELINE_SLOT_HAS_CHANGES");
            if (sourceSlot.confirmed() != start) throw rejected("GAUSSDB_CDC_START_SLOT_MISMATCH");
        }
    }

    private SourcePosition coordinatorSnapshot() throws SQLException {
        if (snapshotSession != null) return snapshotCut;
        var db = connect();
        try {
            GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            requireIdentity(db);
            try (var settings = db.createStatement()) {
                PostgresFamilySql.configureSnapshot(settings);
            }
            long cutoff = coordinatorVisibilityCut(db);
            long required = lsn(configuredStart());
            if (Long.compareUnsigned(cutoff, required) < 0) throw new SnapshotBeforeSlot(cutoff, required);
            snapshotCut = position(cutoff);
            snapshotSession = db;
            return snapshotCut;
        } catch (Exception failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    static long coordinatorVisibilityCut(Connection db) throws SQLException {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(10);
            long snapshotCsn;
            try (var row = query.executeQuery("SELECT \"csn\" FROM pg_catalog.pg_export_snapshot_and_csn()")) {
                if (!row.next()) throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE");
                snapshotCsn = GaussDbCnDecoding.exportedSnapshotCsn(row.getString(1));
                if (row.next()) throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE");
            }
            if (Long.compareUnsigned(snapshotCsn, GaussDbCnDecoding.SNAPSHOT_CSN_LOW_MASK) <= 0) {
                // 505.2.1.SPC0800 can export just the low 32 bits. Resolve them while the same
                // transaction holds its snapshot, independently of the slot or configured start.
                snapshotCsn = resolveCoordinatorSnapshotCsn(query, snapshotCsn);
            }
            // A GTM-Lite transaction is visible when its commit CSN is below the snapshot's CSN.
            return snapshotCsn - 1;
        }
    }

    private static long resolveCoordinatorSnapshotCsn(Statement query, long lowBits) throws SQLException {
        // The CN's next_csn can lag the GTM-Lite snapshot. Use the latest CSN issued by
        // GTM as the upper bound, sampled after pinning the snapshot on this connection.
        long minimum;
        long maximum;
        try (var rows = query.executeQuery("""
                SELECT k.value::text, g."csn"::text
                FROM pg_catalog.gs_get_kernel_info() k CROSS JOIN pg_catalog.get_gtm_lite_status() g
                WHERE k.node_name = pg_catalog.current_setting('pgxc_node_name')
                  AND k.module = 'XACT' AND k.name = 'local_csn_min'
                """)) {
            if (!rows.next()) throw rejected(GaussDbCnDecoding.SNAPSHOT_CSN_UNPROVEN);
            minimum = GaussDbCnDecoding.csn(rows.getString(1));
            maximum = GaussDbCnDecoding.csn(rows.getString(2));
            if (rows.next()) throw rejected(GaussDbCnDecoding.SNAPSHOT_CSN_UNPROVEN);
        } catch (IllegalStateException invalid) {
            throw rejected(GaussDbCnDecoding.SNAPSHOT_CSN_UNPROVEN);
        } catch (SQLException unavailable) {
            var state = unavailable.getSQLState();
            if ("42501".equals(state) || "42883".equals(state) || "0A000".equals(state))
                throw new IllegalStateException(GaussDbCnDecoding.SNAPSHOT_CSN_UNPROVEN, unavailable);
            throw unavailable;
        }
        return GaussDbCnDecoding.resolveSnapshotCsn(lowBits, minimum, maximum);
    }

    record CoordinatorSnapshotReview(String requiredCsn, String visibleThroughCsn, String code, String sqlState) {}

    static final class SnapshotBeforeSlot extends IllegalStateException implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        @Override public String contextKey() { return "gaussCnSnapshot"; }
        @Override public Object contextValue() { return evidence; }

        final CoordinatorSnapshotReview evidence;

        SnapshotBeforeSlot(long cutoff, long required) {
            super(SNAPSHOT_BEFORE_SLOT);
            evidence = new CoordinatorSnapshotReview(Long.toUnsignedString(required), Long.toUnsignedString(cutoff),
                    SNAPSHOT_BEFORE_SLOT, null);
        }
    }

    CoordinatorSnapshotReview observeCoordinatorSnapshot() {
        String required = configuredStart().getPayload().get("csn");
        try {
            return new CoordinatorSnapshotReview(required, coordinatorSnapshot().getPayload().get("csn"), null, null);
        } catch (SnapshotBeforeSlot failure) {
            return failure.evidence;
        } catch (SQLException | IllegalStateException failure) {
            return new CoordinatorSnapshotReview(required, null, config.failureCode().apply(failure),
                    config.sqlState().apply(failure));
        }
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        if (!config.fullAndIncremental()) throw rejected("GAUSSDB_CDC_INCREMENTAL_ONLY");
        if (coordinator(config.slot())) {
            if (snapshotSession == null) throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE");
            verifySnapshotSchema(snapshotSession, table);
            return PostgresFamilySql.snapshotRows(snapshotSession, table, snapshotCut, false, identity.sqlAscii(), true);
        }
        var db = connect();
        try {
            requireIdentity(db);
            GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            verifySnapshotSchema(db, table);
            try (var query = db.createStatement()) { PostgresFamilySql.configureSnapshot(query); }
            return PostgresFamilySql.snapshotRows(db, table, position(start), true, false, true);
        } catch (Exception failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    void verifySnapshotSchema(Connection db, TableSchema table) throws SQLException {
        var current = describe(db,table.database,table.name,tupleProfile(config.slot()).supportsWideTypes());
        current.version = table.version;
        if (!Codec.encode(current).equals(Codec.encode(table))) throw rejected("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) throws SQLException {
        long durable = lsn(captured);
        if (coordinator(config.slot())) return coordinatorStream(durable, captured.getPayload().get("approvedDdl"), receiver);
        var db = connect();
        try {
            requireIdentity(db);
            var slot = slot(db);
            requireRetainedPosition(slot.claim(), durable);
            return new Capture(db, slot, durable, captured.getPayload().get("approvedDdl"), receiver);
        } catch (Exception failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private static final String REPLICATION_ROLE_SQL = """
            SELECT r.rolname, r.rolcanlogin, r.rolreplication,
                   EXISTS (SELECT 1 FROM pg_catalog.pg_roles g
                           WHERE g.rolname = 'gs_role_replication'
                             AND pg_catalog.pg_has_role(r.oid, g.oid, 'USAGE')) AS inherits_replication_role
            FROM pg_catalog.pg_roles r
            WHERE r.rolname = SESSION_USER
            """;

    record CoordinatorRecovery(String slot, String requiredCsn, boolean configuredStart, boolean approvedStart,
                               String observedAt, GaussDbCnSlots.PrimarySlotReview primaries, ReplicationProbe replication,
                               ReplicationRole replicationRole) {}
    record ReplicationProbe(int port, String state, String code, String sqlState, String hbaExample) {}
    record ReplicationRole(String login, Boolean canLogin, Boolean replicationAttribute, Boolean inheritsReplicationRole,
                           String sqlState, String checkSql, String grantSql) {}

    private ReplicationRole replicationRole(Boolean canLogin, Boolean direct, Boolean inherited, String sqlState) {
        String login = config.login().username();
        return new ReplicationRole(login, canLogin, direct, inherited, sqlState, REPLICATION_ROLE_SQL.strip(),
                "ALTER USER " + PgIdentifier.quote(login) + " WITH REPLICATION;");
    }

    private ReplicationRole inspectReplicationRole(Connection db) {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery(REPLICATION_ROLE_SQL)) {
                if (rows.next()) return replicationRole(rows.getBoolean(2), rows.getBoolean(3), rows.getBoolean(4), null);
            }
        } catch (SQLException failure) {
            return replicationRole(null, null, null, config.sqlState().apply(failure));
        }
        return replicationRole(null, null, null, null);
    }

    CoordinatorRecovery observeCoordinatorRecovery(SourcePosition checkpoint) {
        long required = lsn(checkpoint == null ? configuredStart() : checkpoint);
        GaussDbCnSlots.PrimarySlotReview primaries;
        ReplicationRole role = replicationRole(null, null, null, null);
        try (var db = connect()) {
            requireIdentity(db);
            role = inspectReplicationRole(db);
            primaries = cnSlots().inspectPrimaries(db, required);
        } catch (SQLException | IllegalStateException failure) {
            primaries = new GaussDbCnSlots.PrimarySlotReview(identity.coordinator().primaryDns().size(), List.of(),
                    failure instanceof SQLException ? "SOURCE_CONNECTION_UNAVAILABLE" : failure.getMessage(),
                    config.sqlState().apply(failure));
        }
        int port = URI.create(GaussDbCnSlots.replicationUrl(sqlUrl, config.slot().replicationPort())
                .substring("jdbc:".length())).getPort();
        ReplicationProbe replication;
        try {
            verifyCoordinatorReplication();
            replication = new ReplicationProbe(port, "VERIFIED", null, null, null);
        } catch (SQLException | IllegalStateException failure) {
            String state = "FAILED";
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof SocketTimeoutException || cause instanceof SQLTimeoutException) {
                    state = "TIMEOUT";
                    break;
                }
            }
            String sqlState = config.sqlState().apply(failure);
            String code = failure.getMessage();
            if (!(failure instanceof IllegalStateException) && !GaussDbCnSlots.REPLICATION_HBA_MISSING.equals(code))
                code = sqlState != null && sqlState.startsWith("28") ? "SOURCE_AUTHENTICATION_FAILED"
                        : GaussDbCnSlots.REPLICATION_UNAVAILABLE;
            String example = GaussDbCnSlots.REPLICATION_HBA_MISSING.equals(code)
                    ? GaussDbCnSlots.replicationHbaExample(config.login().username(), failure.getCause()) : null;
            replication = new ReplicationProbe(port, state, code, sqlState, example);
        }
        return new CoordinatorRecovery(config.slot().slot(), Long.toUnsignedString(required),
                checkpoint == null, checkpoint == null && approvedInitialCsn != null,
                Instant.now().toString(), primaries, replication, role);
    }

    void verifyCoordinatorReplication() throws SQLException {
        try (var wire = GaussDbCnSlots.connect(config.jdbc(), config.login().username(), config.login().password(),
                config.slot().replicationPort(), sqlUrl, true)) {
            requireCoordinatorWireIdentity(wire, 4);
        }
    }

    Connection holdCoordinatorSlot() throws SQLException {
        var lock = connect();
        try {
            requireIdentity(lock);
            cnSlots().claim(lock);
            return lock;
        } catch (SQLException | RuntimeException failure) {
            try { lock.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    GaussDbCnSlots.PrimarySlotReview recheckCoordinatorGap(Connection lock, SourcePosition required) {
        return cnSlots().inspectPrimaries(lock, lsn(required));
    }

    void verifyCoordinatorGapFloor(Connection lock, SourcePosition floor) throws SQLException {
        cnSlots().check(lock, lsn(floor), false, false);
    }

    private void requireCoordinatorWireIdentity(Connection wire, int timeoutSeconds) throws SQLException {
        try (var query = wire.createStatement()) {
            if (timeoutSeconds > 0) query.setQueryTimeout(timeoutSeconds);
            try (var row = query.executeQuery("IDENTIFY_SYSTEM")) {
                if (!row.next() || !identity.database().system().equals(row.getString(1))
                        || !identity.database().timeline().equals(row.getString(2))
                        || !config.login().database().equals(row.getString(4)))
                    throw rejected("GAUSSDB_CDC_CN_REPLICATION_IDENTITY_CHANGED");
            }
        }
    }

    record CoordinatorProof(GaussDbSqlDecoding.DdlCommit ddl, String intervalDigest) {}

    CoordinatorProof coordinatorDdl(Connection lock, long durable, boolean manual,
                                    java.util.function.BiConsumer<String,Integer> progress, Runnable authorize) throws Exception {
        var slots = cnSlots();
        // The worker can exit before the CN releases its advisory lock and DN streams.
        // Acquire once, then recheck every primary at the original durable cut.
        awaitCoordinatorRelease(() -> slots.claim(lock),progress,"WAIT_TASK_LOCK");
        awaitCoordinatorRelease(() -> slots.check(lock,durable,false,false),progress,"WAIT_DDL_SLOT");
        progress.accept("READ_DDL",0);
        // A CN may scan many empty transactions before returning the matching XID.
        var first = readCoordinatorDdl(lock,slots,manual,authorize,durable,null,selectedRelations,false).commit();
        if (first.ddl() == null) throw rejected("GAUSSDB_DDL_SOURCE_DDL_UNAVAILABLE");
        if (first.ddl().mixed()) throw rejected("GAUSSDB_DDL_ROW_STREAM_UNVERIFIED");
        String relations = GaussDbLogicalDdl.includeRenameTargets(selectedRelations,first.ddl());
        awaitCoordinatorRelease(() -> slots.check(lock,durable,false,false),progress,"WAIT_DDL_SLOT");
        progress.accept("VERIFY_ROWS",0);
        var rows = readCoordinatorDdl(lock,slots,manual,authorize,durable,first.csn(),relations,false).commit();
        String interval = null;
        if (!sameEmptyCoordinatorCommit(first,rows)) {
            if (!canCrossCheck(first,rows,manual,replayTables)) throw new RowProofFailure(first,rows);
            // Never retry until the XIDs happen to match. Reproduce both streams, including
            // the first BEGIN strictly past the cut. No later row payload or ACK is needed.
            awaitCoordinatorRelease(() -> slots.check(lock,durable,false,false),progress,"WAIT_DDL_SLOT");
            progress.accept("READ_DDL",0);
            var ddlPass = readCoordinatorDdl(lock,slots,manual,authorize,durable,null,relations,true);
            awaitCoordinatorRelease(() -> slots.check(lock,durable,false,false),progress,"WAIT_DDL_SLOT");
            progress.accept("VERIFY_ROWS",0);
            var rowPass = readCoordinatorDdl(lock,slots,manual,authorize,durable,first.csn(),relations,true);
            interval = intervalProof(first,rows,ddlPass,rowPass);
        }
        awaitCoordinatorRelease(() -> slots.check(lock,durable,false,false),progress,"WAIT_DDL_SLOT");
        return new CoordinatorProof(first.ddl(),interval);
    }

    record ProofPass(GaussDbCnDecoding.Commit commit, long nextCsn) {}

    private static boolean emptyAt(GaussDbCnDecoding.Commit first, GaussDbCnDecoding.Commit rows) {
        return first.csn()==rows.csn() && rows.ddl()==null && rows.changes().isEmpty();
    }

    // This only admits a second read. Both streams must reproduce their own
    // transaction and agree on the next boundary before planning any change.
    static boolean canCrossCheck(GaussDbCnDecoding.Commit first, GaussDbCnDecoding.Commit rows,
                                 boolean manual, Map<String,List<String>> scope) throws Exception {
        return first.ddl()!=null && !first.ddl().mixed() && first.changes().isEmpty()
                && emptyAt(first,rows) && !first.xid().equals(rows.xid())
                && (manual || GaussDbDdlBatch.outsideCaptureScope(first.ddl(),scope)
                    || GaussDbDdlBatch.allowedInterval(false,false,GaussDbDdlBatch.historicalChanges(first.ddl(),scope)));
    }

    static String intervalProof(GaussDbCnDecoding.Commit first, GaussDbCnDecoding.Commit rows,
                                ProofPass ddlPass, ProofPass rowPass) {
        if (first.ddl()==null || first.ddl().mixed() || !first.changes().isEmpty() || !emptyAt(first,rows)
                || !first.equals(ddlPass.commit()) || !rows.equals(rowPass.commit())
                || ddlPass.nextCsn()!=rowPass.nextCsn() || Long.compareUnsigned(rowPass.nextCsn(),first.csn())<=0)
            throw rejected("GAUSSDB_DDL_ROW_STREAM_UNVERIFIED");
        return Codec.sha256(Codec.encode(List.of(first.ddl().digest(),rows.xid(),Long.toUnsignedString(rowPass.nextCsn()))));
    }

    // Closing the replication socket releases DN slots asynchronously. Never open a
    // second stream until all primaries prove that the original cut is still available.
    @FunctionalInterface
    interface SlotCheck { void run() throws java.sql.SQLException; }

    private static final long DN_RELEASE_NANOS = java.util.concurrent.TimeUnit.MINUTES.toNanos(15);

    static void awaitCoordinatorRelease(SlotCheck check,java.util.function.BiConsumer<String,Integer> progress,
                                        String stage) throws Exception {
        // After a large scan a DN may still be flushing the last durable CSN after the CN closes.
        long began = System.nanoTime();
        long limit = java.util.concurrent.TimeUnit.SECONDS.toNanos("WAIT_DDL_SLOT".equals(stage) ? 120 : 45);
        int delay = 250;
        while (true) {
            try {
                check.run();
                return;
            } catch (java.sql.SQLTransientException busy) {
                if (!"55P03".equals(busy.getSQLState()) || !"GAUSSDB_CDC_SLOT_IN_USE".equals(busy.getMessage())) throw busy;
                // Only known draining DN slots on a capture reopen get the startup grace period.
                boolean draining = "WAIT_CN_SLOT".equals(stage) && busy instanceof GaussDbCnSlots.DnBusy;
                if (System.nanoTime()-began >= (draining ? DN_RELEASE_NANOS : limit))
                    throw new IllegalStateException("GAUSSDB_CDC_SLOT_IN_USE",busy);
                if (delay == 250) progress.accept(stage,0);
                Thread.sleep(delay);
                delay = Math.min(draining ? 5000 : 2000,delay*2);
            }
        }
    }

    // Both proof streams retain empty commits. Only skip empty transactions before the
    // requested cut. A selected row or DDL before it must stop verification.
    static boolean proofBoundary(GaussDbCnDecoding.Commit commit, Long expected) {
        if (expected == null) return commit.ddl()!=null || !commit.changes().isEmpty();
        if (Long.compareUnsigned(commit.csn(),expected) >= 0) return true;
        if (!commit.changes().isEmpty() || commit.ddl()!=null)
            throw rejected("GAUSSDB_DDL_ROW_STREAM_UNVERIFIED");
        return false;
    }

    static final class RowProofFailure extends IllegalStateException implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        private final Map<String,String> fields;

        RowProofFailure(GaussDbCnDecoding.Commit ddl, GaussDbCnDecoding.Commit rows) {
            super(ddl.csn()==rows.csn() && !ddl.xid().equals(rows.xid()) && rows.changes().isEmpty() && rows.ddl()==null
                    ? "GAUSSDB_DDL_ROW_XID_MISMATCH" : "GAUSSDB_DDL_ROW_STREAM_UNVERIFIED");
            fields = Map.of("ddlCsn",Long.toUnsignedString(ddl.csn()),"rowCsn",Long.toUnsignedString(rows.csn()),
                    "sameXid",Boolean.toString(ddl.xid().equals(rows.xid())),
                    "rowCount",Integer.toString(rows.changes().size()),"hasDdl",Boolean.toString(rows.ddl()!=null));
        }

        @Override public String contextKey() { return "gaussRowProof"; }
        @Override public Object contextValue() { return fields; }
        @Override public String failureCode() { return getMessage(); }
    }

    static boolean sameEmptyCoordinatorCommit(GaussDbCnDecoding.Commit ddl, GaussDbCnDecoding.Commit rows) {
        return ddl.csn() == rows.csn() && ddl.xid().equals(rows.xid()) && rows.ddl() == null && rows.changes().isEmpty();
    }

    static final class ProofTimeout extends IllegalStateException implements io.github.rivomesh.api.SourceDiagnostic.Evidence {
        private final Map<String,String> fields;
        ProofTimeout(boolean ddl,long cut,long packets,long commits,long empty,long last,GaussDbCnProgress.ProofWait wait) {
            super("GAUSSDB_DDL_PROOF_TIMEOUT",new java.sql.SQLTimeoutException("CN proof stream timed out","HYT00"));
            fields = Map.of("stream",ddl?"DDL":"ROWS","cut",Long.toUnsignedString(cut),
                    "packets",Long.toString(packets),"commits",Long.toString(commits),
                    "empty",Long.toString(empty),"lastCsn",Long.toUnsignedString(last),
                    "elapsedSeconds",Long.toString(wait.elapsedSeconds(System.nanoTime())),
                    "readerAdvances",Integer.toString(wait.advances()));
        }
        @Override public String contextKey() { return "gaussProofTimeout"; }
        @Override public Object contextValue() { return fields; }
        @Override public String failureCode() { return getMessage(); }
    }

    private ProofPass readCoordinatorDdl(Connection lock, GaussDbCnSlots slots, boolean manual,
                                         Runnable authorize, long durable, Long expected,
                                                       String relations, boolean throughNext) throws Exception {
        authorize.run();
        boolean ddlOutput = expected == null;
        try (var wire = GaussDbCnSlots.connect(config.jdbc(), config.login().username(), config.login().password(),
                config.slot().replicationPort(), sqlUrl, false)) {
            requireCoordinatorWireIdentity(wire,10);
            var stream = slots.stream(wire,durable,relations,ddlOutput);
            var decoder = new GaussDbCnDecoding(config.maxTransactionRows());
            GaussDbCnDecoding.Commit boundary = null;
            long packets=0, commits=0, empty=0, last=0;
            var wait = new GaussDbCnProgress.ProofWait(System.nanoTime(),manual);
            while (!stream.isClosed() && !wait.expired(System.nanoTime())) {
                if (wait.due(System.nanoTime())) {
                    authorize.run();
                    var positions = slots.readerPositions(lock);
                    long now = System.nanoTime();
                    if (wait.expired(now)) break;
                    wait.sample(now,positions);
                }
                var packet = stream.readPending();
                if (packet == null) {
                    Thread.sleep(25);
                    continue;
                }
                packets++;
                var commit = decoder.accept(packet,stream.getLastReceiveLSN().asLong());
                if (boundary!=null && decoder.inTransaction()) return new ProofPass(boundary,decoder.openCsn());
                if (commit == null) continue;
                commits++;
                last = commit.csn();
                if (commit.ddl()==null && commit.changes().isEmpty()) empty++;
                if (Long.compareUnsigned(last,durable) <= 0) continue;
                if (proofBoundary(commit,expected)) {
                    if (!throughNext) return new ProofPass(commit,0);
                    boundary = commit;
                }
            }
            if (!stream.isClosed()) throw new ProofTimeout(ddlOutput,durable,packets,commits,empty,last,wait);
        }
        throw rejected(ddlOutput ? "GAUSSDB_DDL_SOURCE_DDL_UNAVAILABLE" : "GAUSSDB_DDL_ROW_STREAM_UNVERIFIED");
    }

    private Stream coordinatorStream(long durable, String approvedDdl, Receiver receiver) throws SQLException {
        closeSnapshotSession();
        var lock = connect();
        Connection wire = null;
        try {
            requireIdentity(lock);
            var cn = cnSlots();
            cn.claim(lock);
            Set<Long> positions;
            try {
                positions = checkCoordinatorSlots(cn,lock,durable,false);
            } catch (GaussDbCnSlots.DnBusy busy) {
                if (!waitingForDnRelease) throw busy;
                return new CoordinatorCapture(lock,cn,durable,approvedDdl,receiver);
            }
            long wireStart = replayStart(start,durable,approvedDdl,positions);
            wire = GaussDbCnSlots.connect(config.jdbc(), config.login().username(), config.login().password(),
                config.slot().replicationPort(), sqlUrl, false);
            requireCoordinatorWireIdentity(wire, 0);
            return new CoordinatorCapture(lock, wire, cn.stream(wire, wireStart, selectedRelations, true), wireStart, durable, approvedDdl, positions.equals(java.util.Set.of(durable)), receiver);
        } catch (Exception failure) {
            if (wire != null) try { wire.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            try { lock.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            if (failure instanceof SQLException sql) throw GaussDbCnSlots.classifyDnReplicationFailure(sql);
            throw failure;
        }
    }

    @FunctionalInterface
    interface PrimaryCheck { Set<Long> check() throws SQLException; }

    static Set<Long> awaitIdlePrimaries(PrimaryCheck check, long pollMillis, long limitNanos)
            throws SQLException, InterruptedException {
        long began = System.nanoTime();
        while (true) {
            Thread.sleep(pollMillis);
            try {
                return check.check();
            } catch (GaussDbCnSlots.DnBusy draining) {
                if (System.nanoTime()-began >= limitNanos) throw draining;
            }
        }
    }

    private final class CoordinatorCapture implements Stream {
        private final Connection lock;
        private volatile Connection wire;
        private PGReplicationStream stream;
        private final Receiver receiver;
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private final Thread reader;
        private volatile boolean closing;

        CoordinatorCapture(Connection lock, Connection wire, PGReplicationStream stream, long wireStart, long durable,
                           String approvedDdl, boolean confirmedBoundary, Receiver receiver) {
            this.lock = lock;
            this.wire = wire;
            this.stream = stream;
            this.receiver = receiver;
            reader = Thread.ofVirtual().name("rivomesh-gaussdb-cn-capture").start(() -> read(wireStart,durable,approvedDdl,confirmedBoundary));
        }

        CoordinatorCapture(Connection lock, GaussDbCnSlots slots, long durable, String approvedDdl, Receiver receiver) {
            this.lock = lock;
            this.receiver = receiver;
            reader = Thread.ofVirtual().name("rivomesh-gaussdb-cn-release").start(() -> {
                try {
                    System.err.println("GAUSSDB_CDC_WAIT_DN_RELEASE durable="+Long.toUnsignedString(durable));
                    var positions = awaitIdlePrimaries(() -> slots.checkedPositions(lock,durable,false,false),
                            5000,DN_RELEASE_NANOS);
                    if (closing) return;
                    requireIdentity(lock);
                    long wireStart = replayStart(start,durable,approvedDdl,positions);
                    openWire(slots,wireStart);
                    System.err.println("GAUSSDB_CDC_DN_RELEASED");
                    read(wireStart,durable,approvedDdl,positions.equals(Set.of(durable)));
                } catch (Exception problem) {
                    if (!closing) failure.set(new PipelineFailure(PipelineFailure.Phase.SOURCE_CONNECT,problem));
                }
            });
        }

        private void reopen(GaussDbCnSlots slots, long durable) throws Exception {
            wire.close();
            awaitCoordinatorRelease(() -> slots.check(lock,durable,false,false), (stage,n) -> {}, "WAIT_CN_SLOT");
            requireIdentity(lock);
            openWire(slots,durable);
        }

        private void openWire(GaussDbCnSlots slots, long durable) throws Exception {
            if (closing) throw new InterruptedException();
            var next = GaussDbCnSlots.connect(config.jdbc(), config.login().username(), config.login().password(),
                    config.slot().replicationPort(), sqlUrl, false);
            try {
                wire = next;
                if (closing) throw new InterruptedException();
                requireCoordinatorWireIdentity(next,0);
                stream = slots.stream(next,durable,selectedRelations,true);
            } catch (Exception failure) {
                try { next.close(); } catch (SQLException close) { failure.addSuppressed(close); }
                throw failure;
            }
        }

        private void read(long wireStart, long durable, String approvedDdl, boolean confirmedBoundary) {
            boolean verifyingPrefix = wireStart != durable;
            boolean opening = false;
            var decoder = new GaussDbCnDecoding(config.maxTransactionRows());
            long confirmedByReader = 0;
            long pollLimit = Math.min(100, config.pollIntervalMillis());
            long idleMillis = 1;
            var health = new GaussDbCnSlots.StreamHealth();
            var progress = new GaussDbCnProgress();
            var slots = cnSlots();
            long interval = java.util.concurrent.TimeUnit.MINUTES.toNanos(1);
            long lastCheck = System.nanoTime();
            try {
                while (!closing) {
                    if (progress.replaySampleDue(System.nanoTime())) {
                        var positions = slots.readerPositions(lock);
                        progress.sampleReplay(System.nanoTime(),positions);
                    }
                    // Heartbeats may keep readPending non-null even while one DN is disconnected.
                    // Only sample outside a transaction. A heartbeat never acknowledges a CSN.
                    if (System.nanoTime()-lastCheck >= interval && progress.pendingProof() == null && !decoder.inTransaction()) {
                        if (slots.stalled(lock,durable,health))
                            throw new java.sql.SQLTransientConnectionException("GAUSSDB_CDC_CN_STALLED","08006");
                        lastCheck = System.nanoTime();
                    }
                    var packet = stream.readPending();
                    if (packet == null && stream.isClosed())
                        throw new java.sql.SQLTransientConnectionException("GAUSSDB_CDC_CN_DISCONNECTED", "08006");
                    GaussDbCnDecoding.Commit commit;
                    SourceTransaction projected = null;
                    try {
                        // Drain bursts promptly. Back off to the original cap on an idle stream.
                        if (packet == null) {
                            Thread.sleep(idleMillis);
                            idleMillis = Math.min(pollLimit, idleMillis * 2);
                        } else idleMillis = 1;
                        try {
                            commit = packet == null ? null : decoder.accept(packet,stream.getLastReceiveLSN().asLong());
                        } catch (GaussDbCnDecoding.BoundaryFailure boundary) {
                            if (verifyingPrefix || !progress.retry(boundary,durable,approvedDdl,System.nanoTime())) throw boundary;
                            System.err.println("GAUSSDB_CDC_CN_BOUNDARY_REREAD durable="+Long.toUnsignedString(durable)
                                    +" interrupted="+Long.toUnsignedString(boundary.interruptedCsn)
                                    +" next="+Long.toUnsignedString(boundary.followingCsn));
                            opening = true;
                            reopen(slots,durable);
                            opening = false;
                            progress.reopened(System.nanoTime());
                            decoder = new GaussDbCnDecoding(config.maxTransactionRows());
                            health.reset();
                            lastCheck = System.nanoTime();
                            confirmedByReader = 0;
                            continue;
                        }
                        if (progress.verifying(decoder.openCsn(),commit,durable,System.nanoTime())) {
                            if (progress.pendingProof()==null)
                                System.err.println("GAUSSDB_CDC_CN_BOUNDARY_VERIFIED next="+Long.toUnsignedString(decoder.openCsn()));
                            continue;
                        }
                        if (commit != null) {
                            health.reset();
                            lastCheck = System.nanoTime();
                        }
                        if (commit != null && verifyingPrefix) {
                            if (beforeApprovedBoundary(commit,wireStart,durable)) continue;
                            verifyingPrefix = false;
                        }
                        if (commit != null && approvedDdl != null
                                && verifiedApproval(commit,durable,approvedDdl,confirmedBoundary)) approvedDdl = null;
                        commit = progress.select(commit,decoder.inTransaction(),durable,approvedDdl,System.nanoTime());
                        if (commit != null && Long.compareUnsigned(commit.csn(), durable) > 0 && commit.ddl() == null)
                            projected = projectCoordinator(commit);
                    } catch (IOException | IllegalArgumentException | IllegalStateException invalid) {
                        throw new PipelineFailure(PipelineFailure.Phase.SOURCE_DECODE, invalid);
                    }
                    if (commit == null || closing) continue;
                    if (Long.compareUnsigned(commit.csn(),durable) > 0 && commit.ddl() != null) {
                        boolean supported = config.ddlReplaySupported().getAsBoolean();
                        if (supported) receiver.awaitAcknowledged(position(durable));
                        throw new PipelineFailure(PipelineFailure.Phase.DDL,new GaussDbCnDecoding.DdlBlocked(commit.ddl(),
                                supported ? GaussDbDdlBatch.REQUIRES_PLAN : GaussDbLogicalDdl.DISTRIBUTED_REPLAY_UNSUPPORTED));
                    }
                    if (projected != null) {
                        receiver.committed(projected);
                        durable = commit.csn();
                        approvedDdl = null;
                    }
                    if (closing || Long.compareUnsigned(commit.csn(), confirmedByReader) <= 0
                            || Long.compareUnsigned(commit.csn(), start) <= 0) continue;
                    var confirmed = LogSequenceNumber.valueOf(commit.csn());
                    stream.setFlushedLSN(confirmed);
                    stream.setAppliedLSN(confirmed);
                    stream.forceUpdateStatus();
                    confirmedByReader = commit.csn();
                }
            } catch (Exception error) {
                if (!closing) {
                    if (progress.pendingProof() != null) {
                        failure.set(new PipelineFailure(PipelineFailure.Phase.SOURCE_DECODE,progress.replayError(error,opening)));
                        return;
                    }
                    var diagnosed = error instanceof SQLException sql ? GaussDbCnSlots.classifyDnReplicationFailure(sql) : error;
                    failure.set(new PipelineFailure(PipelineFailure.phase(diagnosed, PipelineFailure.Phase.SOURCE_READ), diagnosed));
                }
            }
        }

        @Override public void check() throws Exception {
            var error = failure.get();
            if (error != null) throw error;
            if (lock.isClosed()) throw new java.sql.SQLTransientConnectionException("GAUSSDB_CDC_CN_DISCONNECTED", "08006");
        }

        @Override public void close() throws Exception {
            closing = true;
            receiver.cancelled();
            reader.interrupt();
            try { if (wire != null) wire.close(); } finally { try { reader.join(5000); } finally { lock.close(); } }
        }
    }

    // A CN can emit a different local XID when opened exactly at a distributed DDL.
    // Reproduce its original prefix when all primary slots still agree on that start.
    static long replayStart(long start, long durable, String approved, java.util.Set<Long> positions) {
        if (approved==null || positions.size()!=1) return durable;
        long common = positions.iterator().next();
        return Long.compareUnsigned(common,start)>=0 && Long.compareUnsigned(common,durable)<0 ? common : durable;
    }

    // The prefix is read-only. Neither deliver nor acknowledge any part of it, and
    // never project a later transaction before verifying the exact approved digest.
    static boolean beforeApprovedBoundary(GaussDbCnDecoding.Commit commit, long wireStart, long durable) {
        if (Long.compareUnsigned(commit.csn(),wireStart)<=0) return true;
        if (commit.csn()==durable) return false;
        if (Long.compareUnsigned(commit.csn(),durable)>0 || commit.ddl()!=null || !commit.changes().isEmpty())
            throw rejected("GAUSSDB_DDL_BOUNDARY_CHANGED");
        return true;
    }

    static boolean skipEmptyCommit(GaussDbCnDecoding.Commit commit, long durable, String approvedDdl) {
        // Capture and proof use the same framing. Validate the COMMIT before filtering.
        // An empty frame at an approved DDL boundary must fail the digest check.
        return commit.ddl() == null && commit.changes().isEmpty()
                && (approvedDdl == null || commit.csn() != durable);
    }

    // Inclusive streams must reproduce the approved DDL. An exclusive restart
    // can omit it only when every inspected primary already confirmed this cut.
    static boolean verifiedApproval(GaussDbCnDecoding.Commit commit, long durable, String approvedDdl,
                                    boolean confirmedBoundary) {
        if (commit.csn() != durable)
            return confirmedBoundary && Long.compareUnsigned(commit.csn(),durable) > 0;
        if (commit.ddl() == null || commit.ddl().mixed()
                || !approvedDdl.equals(commit.ddl().digest()))
            throw rejected("GAUSSDB_DDL_BOUNDARY_CHANGED");
        return true;
    }

    private SourceTransaction projectCoordinator(GaussDbCnDecoding.Commit commit) {
        requireCurrentRelations(commit.changes());
        var result = new SourceTransaction();
        result.id = CN_TX_PREFIX + Long.toUnsignedString(commit.csn());
        result.position = position(commit.csn());
        result.streamGeneration = generation;
        result.changes = projectChanges(new GaussDbSqlDecoding.Transaction(commit.xid(), commit.csn(), commit.changes()),
                tables,result.id,TupleProfile.COORDINATOR);
        result.validate();
        return result;
    }

    private SourceTransaction project(GaussDbSqlDecoding.Transaction transaction) {
        requireCurrentRelations(transaction.changes());
        var result = new SourceTransaction();
        result.id = TX_PREFIX + PostgresSourcePosition.format(transaction.commitLsn());
        result.position = position(transaction.commitLsn());
        result.streamGeneration = generation;
        result.changes = projectChanges(transaction, tables, result.id, tupleProfile(config.slot()));
        result.validate();
        return result;
    }

    private void requireCurrentRelations(List<GaussDbSqlDecoding.Change> rows) {
        if (rows.stream().anyMatch(row -> droppedRelations.contains(row.relation())))
            throw rejected("GAUSSDB_DDL_TABLE_CREATE_BASELINE_REQUIRED");
    }

    static List<Change> projectChanges(GaussDbSqlDecoding.Transaction transaction, Map<String,TableSchema> tables,
                                       String id, boolean nativeSql) {
        return projectChanges(transaction,tables,id,nativeSql ? TupleProfile.NATIVE_SQL : TupleProfile.BASIC);
    }

    static List<Change> projectChanges(GaussDbSqlDecoding.Transaction transaction, Map<String,TableSchema> tables,
                                       String id, TupleProfile profile) {
        var changes = new ArrayList<Change>();
        for (var row : transaction.changes()) {
            if (!RELATION.matcher(row.relation()).matches())
                throw rejected("GAUSSDB_CDC_RELATION_FORMAT_UNSUPPORTED");
            var table = tables.get(row.relation());
            if (table == null) continue;
            var change = new Change();
            change.eventId = id + ":" + changes.size();
            change.tableId = table.id;
            change.schemaVersion = table.version;
            change.operation = Change.Operation.valueOf(row.operation());
            if (change.operation != Change.Operation.INSERT) {
                boolean keyIdentity = "true".equals(table.properties.get(TableSchema.GAUSSDB_DEFAULT_REPLICA_IDENTITY));
                change.before = cells(table,row.oldKeys(),profile,keyIdentity);
            }
            if (change.operation != Change.Operation.DELETE) change.after = cells(table,row.columns(),profile,false);
            changes.add(change);
        }
        return changes;
    }

    private static Set<String> nativeTypes(TableSchema table, TableSchema.Column column, TupleProfile profile) {
        String oid = table.properties.get("pg.oid." + column.name);
        if (oid == null) return null;
        Set<String> supported = NATIVE_TYPES.get(oid);
        if (supported == null && profile != TupleProfile.BASIC) supported = NATIVE_SQL_TYPES.get(oid);
        if (supported == null && profile.supportsWideTypes()) {
            if ("1009".equals(oid) && !GaussDbTableCatalog.TEXT_ARRAY.equals(column.sourceType)) return null;
            supported = WIDE_TYPES.get(oid);
        }
        if (supported == null && profile == TupleProfile.COORDINATOR) supported = COORDINATOR_TYPES.get(oid);
        return supported;
    }

    private static SourceColumnFailure columnFailure(String code, TableSchema table, TableSchema.Column column,
                                                      String decodedType, Throwable cause) {
        String oid=table.properties.get("pg.oid."+column.name);
        String modifier=table.properties.get("pg.modifier."+column.name);
        String type=oid!=null&&oid.equals(column.sourceType) ? column.type.name() : column.sourceType;
        return new SourceColumnFailure(code,new SourceColumnFailure.Detail(table.database,table.name,column.name,type,
                oid,modifier == null ? null : Integer.valueOf(modifier),decodedType),cause);
    }

    private static List<Cell> cells(TableSchema table, List<GaussDbSqlDecoding.Column> raw, TupleProfile profile,
                                    boolean primaryKeyImage) {
        if (!primaryKeyImage && raw.size() != table.columns.size())
            throw new TableProfileFailure("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED",table.database,table.name);
        var columns = new LinkedHashMap<String, GaussDbSqlDecoding.Column>();
        for (var column : raw) {
            if (columns.put(column.name(), column) != null) throw rejected("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED");
        }
        var row = new ArrayList<Cell>(table.columns.size());
        for (var expected : table.columns) {
            var actual = columns.remove(expected.name);
            if (primaryKeyImage) {
                if (table.primaryKey.contains(expected.name)) {
                    if (actual == null || actual.value() == null)
                        throw columnFailure("GAUSSDB_CDC_OLD_PRIMARY_KEY_MISSING",table,expected,null,null);
                } else if (actual == null) {
                    row.add(Cell.missing());
                    continue;
                }
            }
            var nativeTypes = nativeTypes(table,expected,profile);
            if (actual == null || nativeTypes == null || !nativeTypes.contains(actual.type())
                    || actual.value() == null && !(profile != TupleProfile.BASIC && expected.nullable))
                throw columnFailure("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED",table,expected,
                        actual == null ? null : actual.type(),null);
            try {
                row.add(PgTextValues.value(expected, actual.value(), true));
            } catch (IllegalStateException invalid) {
                if (!PostgresTimestamp.OUT_OF_RANGE.equals(invalid.getMessage())) throw invalid;
                throw columnFailure(PostgresTimestamp.OUT_OF_RANGE,table,expected,actual.type(),invalid);
            } catch (IllegalArgumentException invalid) {
                throw columnFailure("GAUSSDB_CDC_VALUE_INVALID",table,expected,actual.type(),invalid);
            }
        }
        if (!columns.isEmpty()) throw rejected("GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED");
        return row;
    }

    private final class Capture implements Stream {
        private final Connection db;
        private final GaussDbCdcSlot slot;
        private final Receiver receiver;
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private final Thread worker;
        private volatile boolean closing;

        private Capture(Connection db, GaussDbCdcSlot slot, long durable, String approvedDdl, Receiver receiver) {
            this.db = db;
            this.slot = slot;
            this.receiver = receiver;
            worker = Thread.ofVirtual().name("rivomesh-gaussdb-capture").start(() -> poll(durable, approvedDdl));
        }

        private void poll(long durable, String approvedDdl) {
            try {
                while (!closing) {
                    long confirmed = slot.confirmed();
                    requireRetainedPosition(confirmed, durable);
                    var frames = slot.peek(config.maxTransactionRows());
                    if (frames.isEmpty()) {
                        if (confirmed != durable) throw rejected("GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING");
                        Thread.sleep(config.pollIntervalMillis());
                        continue;
                    }
                    long[] observed = {confirmed};
                    String replayDdl = confirmed == durable ? null : approvedDdl;
                    durable = GaussDbSqlDecoding.apply(frames, confirmed, durable, config.maxTransactionRows(),
                            centralizedB(config.slot()), replayDdl,
                            (cut,ddl) -> {
                                if (GaussDbDdlBatch.outsideCaptureScope(ddl,replayTables)
                                        && slot.noSelectedRowsAtDdl(cut,ddl,config.maxTransactionRows())) return true;
                                // The replay planner requires prior transactions to be applied.
                                receiver.awaitAcknowledged(position(cut));
                                return false;
                            }, transaction -> {
                        if (closing) throw new InterruptedException("CAPTURE_DELIVERY_CANCELLED");
                        SourceTransaction projected;
                        try { projected = project(transaction); }
                        catch (IllegalArgumentException | IllegalStateException error) {
                            throw new PipelineFailure(PipelineFailure.Phase.SOURCE_DECODE, error);
                        }
                        receiver.committed(projected);
                    }, committed -> {
                        if (closing) throw new InterruptedException("CAPTURE_DELIVERY_CANCELLED");
                        requireIdentity(db);
                        try {
                            return observed[0] = slot.advance(observed[0], committed);
                        } catch (GaussDbCdcSlot.QueryInterrupted interrupted) {
                            throw new PipelineFailure(PipelineFailure.Phase.JOURNAL_ACK, interrupted);
                        }
                    });
                    approvedDdl = null;
                }
            } catch (GaussDbSqlDecoding.DdlBlocked blocked) {
                if (!closing) {
                    var reason = distributedDn() && !config.ddlReplaySupported().getAsBoolean()
                            ? new GaussDbSqlDecoding.DdlBlocked(blocked.commit(),GaussDbLogicalDdl.DISTRIBUTED_REPLAY_UNSUPPORTED)
                            : blocked;
                    failure.set(new PipelineFailure(PipelineFailure.Phase.DDL,reason));
                }
            } catch (IOException error) {
                if (!closing) failure.set(new PipelineFailure(PipelineFailure.Phase.SOURCE_DECODE,
                        new SyncFailure(error.getMessage(), "GAUSSDB_SQL_DECODING", false,
                                "GaussDB SQL decoding stopped before confirming the affected commit", error, null, 0, null)));
            } catch (Exception error) {
                if (!closing) failure.set(new PipelineFailure(PipelineFailure.phase(error, PipelineFailure.Phase.SOURCE_READ), error));
            }
        }

        @Override public void check() throws Exception {
            var error = failure.get();
            if (error != null) throw error;
        }

        @Override public void close() throws Exception {
            closing = true;
            receiver.cancelled();
            worker.interrupt();
            try { db.close(); } finally { worker.join(5000); }
        }
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!DRIVER.equals(driver) && !"org.postgresql.Driver".equals(driver)) return;
        try (var db = config.jdbc().open(driver, url, user, password, Map.of())) {
            if (!config.login().database().equals(db.getCatalog())) return;
            try (var query = db.createStatement()) {
                query.setQueryTimeout(5);
                try (var row = query.executeQuery(GaussTargetProfile.SERVER_VERSION_SQL)) {
                    if (row.next() && row.getString(1).startsWith("PostgreSQL ")) return;
                }
            }
            if (Objects.equals(identity.database().system(), GaussDbSnapshotSource.identify(db).system()))
                throw rejected("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    @Override public boolean includes(SourcePosition baseline, String transactionId) {
        boolean cn = coordinator(config.slot());
        String prefix = cn ? CN_TX_PREFIX : TX_PREFIX;
        if (transactionId == null || !transactionId.startsWith(prefix))
            throw rejected("GAUSSDB_CDC_TRANSACTION_ID_INVALID");
        String value = transactionId.substring(prefix.length());
        long transaction = cn ? GaussDbCnDecoding.csn(value) : PostgresSourcePosition.parse(value);
        return Long.compareUnsigned(lsn(baseline), transaction) >= 0;
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && Long.compareUnsigned(lsn(captured), lsn(required)) >= 0;
    }

    private void closeSnapshotSession() throws SQLException {
        if (snapshotSession == null) return;
        var db = snapshotSession;
        snapshotSession = null;
        db.close();
    }

    @Override public void close() throws SQLException { closeSnapshotSession(); }

    private static IllegalStateException rejected(String code) { return new IllegalStateException(code); }
}

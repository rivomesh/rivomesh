package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.GaussDbTextArray;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.PipelineFailure;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.gaussdb.jdbc.replication.LogSequenceNumber;
import io.github.rivomesh.gaussdb.jdbc.replication.PGReplicationStream;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Opt-in Huawei logical decoding from an operator-created slot on a centralized primary or a single DN. */
final class GaussDbCdcSource implements SourceAdapter {
    static final String PROFILE = "CENTRALIZED_SQL_LSN_EXPERIMENTAL";
    static final String CENTRALIZED_B_PROFILE = "CENTRALIZED_B_SQL_LSN_EXPERIMENTAL";
    static final String DISTRIBUTED_DN_PROFILE = "DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL";
    static final String DISTRIBUTED_CN_PROFILE = "DISTRIBUTED_CN_CSN_EXPERIMENTAL";
    static final String CENTRALIZED_B_KERNEL = "505.2.1.SPC0800";
    private static final String DRIVER = PipelineConfig.driver(TargetProduct.GAUSSDB);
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

    private static final Map<String, Set<String>> CENTRALIZED_B_TYPES = Map.of(
            "5545", Set.of("tinyint", "int1"), "114", Set.of("json"), "3802", Set.of("jsonb"),
            "1114", Set.of("timestamp", "timestamp without time zone"),
            "1184", Set.of("timestamptz", "timestamp with time zone"));
    private static final Map<String, Set<String>> COORDINATOR_TYPES = Map.of(
            "3969", Set.of("nvarchar2"), "1009", Set.of("text[]", "_text"));
    enum TupleProfile { BASIC, NATIVE_SQL, COORDINATOR }

    private final PipelineConfig config;
    private final String selectedRelations;
    private final String sqlUrl;
    private final String generation;
    private final Identity identity;
    private final long start;
    private final java.util.concurrent.atomic.AtomicBoolean reportedUncheckedDn = new java.util.concurrent.atomic.AtomicBoolean();
    private Connection snapshotSession;
    private SourcePosition snapshotCut;
    private Map<String, TableSchema> tables = Map.of();

    private record Coordinator(String nodeName, List<String> primaryDns) {}
    private record Identity(GaussDbSnapshotSource.Identity database, String build, Coordinator coordinator,
                            String serverEncoding) {
        boolean sqlAscii() { return "SQL_ASCII".equals(serverEncoding); }
    }

    static boolean centralizedB(Config.Source source) {
        return source.gaussdbCdc != null && CENTRALIZED_B_PROFILE.equals(source.gaussdbCdc.profile);
    }

    static boolean coordinator(Config.Source source) {
        return source.gaussdbCdc != null && DISTRIBUTED_CN_PROFILE.equals(source.gaussdbCdc.profile);
    }

    static void validate(PipelineConfig config) {
        var source = config.source;
        GaussDbSnapshotSource.validateConnection(source);
        var options = source.postgresql;
        var cdc = source.gaussdbCdc;
        boolean centralizedB = centralizedB(source);
        boolean distributedDn = DISTRIBUTED_DN_PROFILE.equals(cdc.profile);
        boolean coordinator = coordinator(source);
        if ((!PROFILE.equals(cdc.profile) && !centralizedB && !distributedDn && !coordinator) || cdc.slot == null || !cdc.slot.matches(IDENTIFIER)
                || !source.postgresql.url.startsWith("jdbc:postgresql://") || !coordinator && source.postgresql.url.contains(",")
                || !"SINGLE".equals(source.topology) || source.expectedVersion == null
                || (distributedDn ? cdc.nodeName == null || !cdc.nodeName.matches(IDENTIFIER) : cdc.nodeName != null)
                || (coordinator ? cdc.startLsn != null : cdc.startCsn != null || cdc.replicationPort != null)
                || (centralizedB || distributedDn || coordinator ? !CENTRALIZED_B_KERNEL.equals(source.expectedVersion)
                    : !source.expectedVersion.matches("[0-9]{3}\\.[0-9]+\\.[A-Za-z0-9]+"))
                || options.publication != null || options.failoverSlot || options.captureSecondaryIndexes
                || options.commonCutValidation || options.startLsn != null || options.startSlot != null
                || options.startSystemId != null || options.startTimeline != null
                || config.maxTransactionRows < 1 || config.maxTransactionRows > 100_000
                || source.healthCheckMillis < 100 || config.sourceTables.isEmpty()
                || config.sourceTables.entrySet().stream().anyMatch(entry -> !entry.getKey().matches(IDENTIFIER)
                        || entry.getValue().stream().anyMatch(table -> !table.matches(IDENTIFIER))))
            throw new IllegalArgumentException("GAUSSDB_CDC_CONFIG_INVALID");
        if (coordinator) {
            try {
                GaussDbCnDecoding.csn(cdc.startCsn);
                GaussDbCnSlots.replicationUrl(GaussDbCnSlots.coordinatorUrl(options.url), cdc.replicationPort);
            } catch (IllegalStateException invalid) {
                throw new IllegalArgumentException(invalid.getMessage());
            }
            var properties = org.postgresql.Driver.parseURL(options.url, new java.util.Properties());
            if (properties.containsKey("preferQueryMode") || properties.containsKey("assumeMinServerVersion"))
                throw new IllegalArgumentException("GAUSSDB_CDC_CN_REPLICATION_URL_INVALID");
            return;
        }
        try {
            if (PostgresSourcePosition.parse(cdc.startLsn) == 0) throw new IllegalArgumentException();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("GAUSSDB_CDC_START_LSN_INVALID");
        }
    }

    GaussDbCdcSource(PipelineConfig config, String generation) throws SQLException {
        validate(config);
        this.config = config;
        this.generation = generation;
        sqlUrl = coordinator(config.source) ? GaussDbCnSlots.coordinatorUrl(config.source.postgresql.url)
                : config.source.postgresql.url;
        selectedRelations = centralizedB(config.source) || distributedDn() || coordinator(config.source)
                ? String.join(",", config.sourceTables.entrySet().stream()
                        .flatMap(entry -> entry.getValue().stream().map(name -> entry.getKey() + "." + name))
                        .sorted().toList())
                : null;
        start = coordinator(config.source) ? GaussDbCnDecoding.csn(config.source.gaussdbCdc.startCsn)
                : PostgresSourcePosition.parse(config.source.gaussdbCdc.startLsn);
        try (var db = connect()) {
            identity = inspect(db);
        }
    }

    Connection connect() throws SQLException {
        var source = config.source;
        return JdbcConnections.open(DRIVER, sqlUrl, source.username, source.password,
                Map.of("connectTimeout", "10", "socketTimeout", "30"));
    }

    String profile() {
        return config.source.gaussdbCdc.profile;
    }

    private boolean usesOlderSlotCatalog() {
        return selectedRelations != null;
    }

    private boolean distributedDn() {
        return DISTRIBUTED_DN_PROFILE.equals(profile());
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
                if (!config.source.expectedVersion.equals(kernel.group(1))) throw rejected("GAUSSDB_CDC_KERNEL_MISMATCH");
                if (!config.source.database.equals(row.getString(2))) throw rejected("GAUSSDB_CDC_DATABASE_CHANGED");
                if (!"f".equals(row.getString(3)) && !"false".equals(row.getString(3)))
                    throw rejected("GAUSSDB_CDC_PRIMARY_REQUIRED");
                encoding = row.getString(5);
                String compatibility = row.getString(6);
                boolean distributed = distributedDn() || coordinator(config.source);
                boolean compatible = distributed
                        ? compatibility != null && DISTRIBUTED_COMPATIBILITY.contains(compatibility)
                        : (usesOlderSlotCatalog() ? "B" : "PG").equals(compatibility);
                if (!"logical".equals(row.getString(4)) || !GaussTargetProfile.supportsCaptureEncoding(distributed, encoding) || !compatible)
                    throw rejected("GAUSSDB_CDC_LOGICAL_SETTINGS_REQUIRED");
                if ("SQL_ASCII".equals(encoding) && !"UTF8".equals(row.getString(7)))
                    throw rejected("GAUSSDB_CDC_CLIENT_UTF8_REQUIRED");
            }
            if (coordinator(config.source)) {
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
        return new GaussDbCnSlots(config.source.gaussdbCdc.slot, start, identity.coordinator().primaryDns());
    }

    private void requireDataNode(Connection db) throws SQLException {
        if (!config.source.gaussdbCdc.nodeName.equals(GaussTargetProfile.connectedDataNode(db)))
            throw rejected("GAUSSDB_CDC_DIRECT_DN_REQUIRED");
    }

    void requireIdentity(Connection db) throws SQLException {
        if (!identity.equals(inspect(db))) throw rejected("GAUSSDB_CDC_IDENTITY_CHANGED");
    }

    GaussDbCdcSlot slot(Connection db) {
        return new GaussDbCdcSlot(db, config.source.gaussdbCdc.slot, identity.database().databaseOid(),
                selectedRelations, centralizedB(config.source), identity.sqlAscii());
    }

    private Map<String, String> lineage() {
        var db = identity.database();
        var lineage = new LinkedHashMap<>(Map.of("profile", profile(), "systemId", db.system(),
                "databaseOid", db.databaseOid(), "timeline", db.timeline(), "build", identity.build(),
                "slot", config.source.gaussdbCdc.slot));
        if (distributedDn()) lineage.put("nodeName", config.source.gaussdbCdc.nodeName);
        if (coordinator(config.source)) {
            lineage.put("coordinator", identity.coordinator().nodeName());
            lineage.put("dataNodes", Codec.sha256(String.join("\n", identity.coordinator().primaryDns())));
        }
        return lineage;
    }

    SourcePosition position(long lsn) {
        var payload = new LinkedHashMap<>(lineage());
        if (coordinator(config.source)) payload.put("csn", Long.toUnsignedString(lsn));
        else payload.put("lsn", PostgresSourcePosition.format(lsn));
        return new SourcePosition(1, type(), config.source.clusterId, payload);
    }

    long lsn(SourcePosition position) {
        if (position == null || position.getFormatVersion() != 1 || !type().equals(position.getSourceType())
                || !config.source.clusterId.equals(position.getSourceId())
                || !position.getPayload().entrySet().containsAll(lineage().entrySet()))
            throw rejected("GAUSSDB_CDC_POSITION_IDENTITY_CHANGED");
        long value = coordinator(config.source) ? GaussDbCnDecoding.csn(position.getPayload().get("csn"))
                : PostgresSourcePosition.parse(position.getPayload().get("lsn"));
        if (Long.compareUnsigned(value, start) < 0) throw rejected("GAUSSDB_CDC_POSITION_BEFORE_START");
        return value;
    }

    @Override public String type() { return GaussDbSnapshotSource.TYPE; }

    @Override public SourcePosition position() throws SQLException {
        validateFailover(null, List.of());
        if (config.gaussDbFullAndIncremental()) {
            if (coordinator(config.source)) return coordinatorSnapshot();
            verifySnapshotCut();
        } else if (config.gaussDbPostgresHistoricalStart()) {
            verifyEmptySource();
        }
        return configuredStart();
    }

    SourcePosition configuredStart() {
        return position(start);
    }

    /** The B-mode PostgreSQL profile starts while the selected source tables are empty. */
    private void verifyEmptySource() throws SQLException {
        try (var db = connect()) {
            requireIdentity(db);
            GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            try (var probe = db.createStatement()) {
                probe.setQueryTimeout(10);
                for (var scope : config.sourceTables.entrySet()) {
                    for (String table : scope.getValue()) {
                        try (var row = probe.executeQuery("SELECT 1 FROM " + Sql.pg(scope.getKey()) + "."
                                + Sql.pg(table) + " LIMIT 1")) {
                            if (row.next()) throw rejected("GAUSSDB_CDC_EMPTY_SOURCE_BASELINE_REQUIRED");
                        }
                    }
                }
            }
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        try (var db = connect()) {
            requireIdentity(db);
            if (coordinator(config.source)) {
                checkCoordinatorSlots(cnSlots(),db,captured == null ? start : lsn(captured),captured == null);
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

    private void checkCoordinatorSlots(GaussDbCnSlots slots, Connection db, long durable, boolean starting) throws SQLException {
        boolean acceptRisk = config.pipelineId.equals(System.getProperty(GaussDbCnSlots.ALLOW_DENIED_DN_CHECK_TASK));
        if (!slots.check(db,durable,starting,acceptRisk) && reportedUncheckedDn.compareAndSet(false,true))
            System.err.println(GaussDbCnSlots.DN_CHECK_SKIPPED);
    }

    SourcePosition confirmJournalRecoveryPosition(SourcePosition baseline, String transactionId) throws SQLException {
        if (!centralizedB(config.source) || !transactionId.startsWith(TX_PREFIX))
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

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        // The reader validates the slot against its own durable cursor. A separate read here could observe
        // a slot already advanced just after the controller took its journal snapshot.
        try (var db = connect()) {
            requireIdentity(db);
            if (captured == null && config.gaussDbFullAndIncremental()) {
                if (!coordinator(config.source) && slot(db).confirmed() != start)
                    throw rejected("GAUSSDB_CDC_START_SLOT_MISMATCH");
            } else {
                lsn(captured);
            }
            for (var dependency : dependencies) lsn(dependency);
        }
    }

    @Override public List<TableSchema> discover() throws SQLException {
        return discover(coordinator(config.source));
    }

    List<TableSchema> discoverForReplay(JdbcJournal journal, List<TableSchema> history) throws Exception {
        if (!GaussDbDdlBatch.supports(config) || history.isEmpty()) return discover();
        var relations = new LinkedHashMap<String,TableSchema>();
        for (var table : history) {
            if (!type().equals(table.sourceEngine)
                    || !config.sourceTables.getOrDefault(table.database,List.of()).contains(table.name))
                throw rejected("GAUSSDB_CDC_RELATION_SCOPE_CHANGED");
            var snapshot = journal.snapshot("source",table.id);
            if (snapshot == null || !"COMPLETE".equals(snapshot.state)) return discover();
            lsn(snapshot.baseline);
            relations.put(table.database+"."+table.name,table);
        }
        if (relations.size() != config.sourceTables.values().stream().mapToInt(List::size).sum())
            throw rejected("GAUSSDB_CDC_RELATION_SCOPE_CHANGED");
        tables = Map.copyOf(relations);
        return List.copyOf(relations.values());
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
            for (String schema : config.databases) {
                for (String name : config.sourceTables.get(schema))
                    selected.put(schema + "." + name, describe(db,schema,name,gaussTextArray));
            }
        }
        tables = Map.copyOf(selected);
        return List.copyOf(selected.values());
    }

    static final class TableProfileFailure extends IllegalStateException {
        final String table;
        TableProfileFailure(String code, String schema, String name) {
            super(code);
            table = schema + "." + name;
        }
    }

    private TableSchema describe(Connection db, String schema, String name, boolean gaussTextArray) throws SQLException {
        String oid, replicaIdentity;
        boolean ustore;
        boolean centralized = centralizedB(config.source);
        String rowPolicies = usesOlderSlotCatalog()
                ? ", EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid)" : "";
        String storage = centralized ? "" : "AND NOT coalesce('storage_type=ustore'=ANY(c.reloptions),false)";
        try (var query = db.prepareStatement("""
                SELECT c.oid::text,c.relreplident::text,
                  coalesce(pg_catalog.strpos(',' || pg_catalog.lower(pg_catalog.array_to_string(c.reloptions, ',')) || ',',
                                            ',storage_type=ustore,') > 0, false)%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname=? AND c.relkind='r' AND c.relpersistence='p'
                  AND c.parttype='n'
                  AND NOT coalesce('orientation=column'=ANY(c.reloptions),false)
                  %s
                  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid)
                """.formatted(rowPolicies, storage))) {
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
        boolean defaultIdentity = centralized && "d".equals(replicaIdentity);
        if (!defaultIdentity && !"f".equals(replicaIdentity))
            throw new TableProfileFailure(centralized ? "GAUSSDB_CDC_REPLICA_IDENTITY_UNSUPPORTED"
                    : "GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED", schema, name);
        String id = Codec.sha256(String.join("\n", config.source.clusterId, identity.database().system(),
                identity.database().databaseOid(), schema, name, oid));
        var table = OpenGaussCdcSource.describeTable(db,schema,name,oid,type(),id,gaussTextArray,identity.sqlAscii());
        if (usesOlderSlotCatalog()) {
            if (table.keyless()) {
                requireKeylessBaseline(config, schema, name, ustore, replicaIdentity);
            }
            var profile = coordinator(config.source) ? TupleProfile.COORDINATOR : TupleProfile.NATIVE_SQL;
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

    static void requireKeylessBaseline(PipelineConfig config, String schema, String name,
                                       boolean ustore, String replicaIdentity) {
        if (!centralizedB(config.source))
            throw new TableProfileFailure("GAUSSDB_CDC_PRIMARY_KEY_REQUIRED", schema, name);
        if (!config.gaussDbFullAndIncremental())
            throw new TableProfileFailure("GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED", schema, name);
        // GaussDB 8.x Ustore logs a full old row with DEFAULT when the table has no primary key.
        if (!("f".equals(replicaIdentity) || ustore && "d".equals(replicaIdentity)))
            throw new TableProfileFailure("GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED", schema, name);
    }

    // Used before and after reading all selected tables. A fresh slot must retain the original
    // position, and the decoder must find no selected commit through the flushed WAL cut.
    void verifySnapshotCut() throws SQLException {
        if (coordinator(config.source)) {
            if (snapshotSession == null || coordinatorVisibilityCut(snapshotSession) != lsn(snapshotCut))
                throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_CHANGED");
            try (var db = connect()) {
                requireIdentity(db);
                checkCoordinatorSlots(cnSlots(),db,start,true);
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
            if (!sourceSlot.peek(config.maxTransactionRows).isEmpty())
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
                PostgresqlCdcSource.configureSnapshot(settings);
            }
            long cutoff = coordinatorVisibilityCut(db);
            if (Long.compareUnsigned(cutoff, start) < 0)
                throw rejected("GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT");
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
            try (var row = query.executeQuery("SELECT \"csn\" FROM pg_catalog.pg_export_snapshot_and_csn()")) {
                if (!row.next()) throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE");
                // A GTM-lite transaction is visible when its commit CSN is below the snapshot's CSN.
                long cutoff = GaussDbCnDecoding.snapshotCsn(row.getString(1)) - 1;
                if (row.next()) throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE");
                return cutoff;
            }
        }
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        if (!config.gaussDbFullAndIncremental()) throw rejected("GAUSSDB_CDC_INCREMENTAL_ONLY");
        if (coordinator(config.source)) {
            if (snapshotSession == null) throw rejected("GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE");
            verifySnapshotSchema(snapshotSession, table);
            return PostgresqlCdcSource.snapshotRows(snapshotSession, table, snapshotCut, false, identity.sqlAscii());
        }
        var db = connect();
        try {
            requireIdentity(db);
            GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            verifySnapshotSchema(db, table);
            try (var query = db.createStatement()) { PostgresqlCdcSource.configureSnapshot(query); }
            return PostgresqlCdcSource.snapshotRows(db, table, position(start), true);
        } catch (Exception failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    void verifySnapshotSchema(Connection db, TableSchema table) throws SQLException {
        var current = describe(db,table.database,table.name,coordinator(config.source));
        current.version = table.version;
        if (!Codec.encode(current).equals(Codec.encode(table))) throw rejected("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) throws SQLException {
        long durable = lsn(captured);
        if (coordinator(config.source)) return coordinatorStream(durable, receiver);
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

    record CoordinatorRecovery(String slot, String requiredCsn, boolean configuredStart, String observedAt,
                               GaussDbCnSlots.PrimarySlotReview primaries, ReplicationProbe replication) {}
    record ReplicationProbe(int port, String state, String code, String sqlState) {}

    CoordinatorRecovery observeCoordinatorRecovery(SourcePosition checkpoint) {
        long required = checkpoint == null ? start : lsn(checkpoint);
        GaussDbCnSlots.PrimarySlotReview primaries;
        try (var db = connect()) {
            requireIdentity(db);
            primaries = cnSlots().inspectPrimaries(db, required);
        } catch (SQLException | IllegalStateException failure) {
            primaries = new GaussDbCnSlots.PrimarySlotReview(identity.coordinator().primaryDns().size(), List.of(),
                    failure instanceof SQLException ? "SOURCE_CONNECTION_UNAVAILABLE" : failure.getMessage(),
                    FailureDiagnostics.sqlState(Sql.sqlCause(failure)));
        }
        int port = URI.create(GaussDbCnSlots.replicationUrl(sqlUrl, config.source.gaussdbCdc.replicationPort)
                .substring("jdbc:".length())).getPort();
        ReplicationProbe replication;
        try (var wire = GaussDbCnSlots.connect(config.source, sqlUrl, true)) {
            requireCoordinatorWireIdentity(wire, 4);
            replication = new ReplicationProbe(port, "VERIFIED", null, null);
        } catch (SQLException | IllegalStateException failure) {
            String state = "FAILED";
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof SocketTimeoutException || cause instanceof SQLTimeoutException) {
                    state = "TIMEOUT";
                    break;
                }
            }
            String sqlState = FailureDiagnostics.sqlState(Sql.sqlCause(failure));
            String code = failure instanceof IllegalStateException ? failure.getMessage()
                    : sqlState != null && sqlState.startsWith("28") ? "SOURCE_AUTHENTICATION_FAILED"
                    : GaussDbCnSlots.REPLICATION_UNAVAILABLE;
            replication = new ReplicationProbe(port, state, code, sqlState);
        }
        return new CoordinatorRecovery(config.source.gaussdbCdc.slot, Long.toUnsignedString(required),
                checkpoint == null, Instant.now().toString(), primaries, replication);
    }

    private void requireCoordinatorWireIdentity(Connection wire, int timeoutSeconds) throws SQLException {
        try (var query = wire.createStatement()) {
            if (timeoutSeconds > 0) query.setQueryTimeout(timeoutSeconds);
            try (var row = query.executeQuery("IDENTIFY_SYSTEM")) {
                if (!row.next() || !identity.database().system().equals(row.getString(1))
                        || !identity.database().timeline().equals(row.getString(2))
                        || !config.source.database.equals(row.getString(4)))
                    throw rejected("GAUSSDB_CDC_CN_REPLICATION_IDENTITY_CHANGED");
            }
        }
    }

    private Stream coordinatorStream(long durable, Receiver receiver) throws SQLException {
        closeSnapshotSession();
        var lock = connect();
        Connection wire = null;
        try {
            requireIdentity(lock);
            var cn = cnSlots();
            cn.claim(lock);
            checkCoordinatorSlots(cn,lock,durable,false);
            wire = GaussDbCnSlots.connect(config.source, sqlUrl);
            requireCoordinatorWireIdentity(wire, 0);
            return new CoordinatorCapture(lock, wire, cn.stream(wire, durable, selectedRelations), durable, receiver);
        } catch (Exception failure) {
            if (wire != null) try { wire.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            try { lock.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private final class CoordinatorCapture implements Stream {
        private final Connection lock, wire;
        private final PGReplicationStream stream;
        private final Receiver receiver;
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private final Thread reader;
        private volatile boolean closing;

        CoordinatorCapture(Connection lock, Connection wire, PGReplicationStream stream, long durable, Receiver receiver) {
            this.lock = lock;
            this.wire = wire;
            this.stream = stream;
            this.receiver = receiver;
            reader = Thread.ofVirtual().name("rivomesh-gaussdb-cn-capture").start(() -> read(durable));
        }

        private void read(long durable) {
            var decoder = new GaussDbCnDecoding(config.maxTransactionRows);
            long confirmedByReader = 0;
            try {
                while (!closing) {
                    var packet = stream.readPending();
                    if (packet == null) {
                        if (stream.isClosed()) throw new java.sql.SQLTransientConnectionException("GAUSSDB_CDC_CN_DISCONNECTED", "08006");
                        Thread.sleep(Math.min(100, config.pollIntervalMillis));
                        continue;
                    }
                    GaussDbCnDecoding.Commit commit;
                    SourceTransaction projected = null;
                    try {
                        commit = decoder.accept(packet, stream.getLastReceiveLSN().asLong());
                        if (commit != null && Long.compareUnsigned(commit.csn(), durable) > 0) projected = projectCoordinator(commit);
                    } catch (IOException | IllegalArgumentException | IllegalStateException invalid) {
                        throw new PipelineFailure(PipelineFailure.Phase.SOURCE_DECODE, invalid);
                    }
                    if (commit == null || closing) continue;
                    if (projected != null) {
                        receiver.committed(projected);
                        durable = commit.csn();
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
                if (!closing) failure.set(new PipelineFailure(PipelineFailure.phase(error, PipelineFailure.Phase.SOURCE_READ), error));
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
            try { wire.close(); } finally { try { reader.join(5000); } finally { lock.close(); } }
        }
    }

    private SourceTransaction projectCoordinator(GaussDbCnDecoding.Commit commit) {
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
        var result = new SourceTransaction();
        result.id = TX_PREFIX + PostgresSourcePosition.format(transaction.commitLsn());
        result.position = position(transaction.commitLsn());
        result.streamGeneration = generation;
        result.changes = projectChanges(transaction, tables, result.id, usesOlderSlotCatalog());
        result.validate();
        return result;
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
        if (supported == null && profile != TupleProfile.BASIC) supported = CENTRALIZED_B_TYPES.get(oid);
        if (supported == null && profile == TupleProfile.COORDINATOR) {
            if ("1009".equals(oid) && !GaussDbTextArray.SOURCE_TYPE.equals(column.sourceType)) return null;
            supported = COORDINATOR_TYPES.get(oid);
        }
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
                row.add(PgOutput.value(expected, actual.value()));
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
                    var frames = slot.peek(config.maxTransactionRows);
                    if (frames.isEmpty()) {
                        if (confirmed != durable) throw rejected("GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING");
                        Thread.sleep(config.pollIntervalMillis);
                        continue;
                    }
                    long[] observed = {confirmed};
                    String replayDdl = confirmed == durable ? null : approvedDdl;
                    durable = GaussDbSqlDecoding.apply(frames, confirmed, durable, config.maxTransactionRows,
                            centralizedB(config.source), replayDdl,
                            (cut,ddl) -> {
                                if (GaussDbDdlBatch.outsideCaptureScope(ddl,config.sourceTables)
                                        && slot.noSelectedRowsAtDdl(cut,ddl,config.maxTransactionRows)) return true;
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
                        return observed[0] = slot.advance(observed[0], committed);
                    });
                    approvedDdl = null;
                }
            } catch (GaussDbSqlDecoding.DdlBlocked blocked) {
                if (!closing) failure.set(new PipelineFailure(PipelineFailure.Phase.DDL,
                        blocked));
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
        try (var db = JdbcConnections.open(driver, url, user, password)) {
            if (!config.source.database.equals(db.getCatalog())) return;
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
        boolean cn = coordinator(config.source);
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

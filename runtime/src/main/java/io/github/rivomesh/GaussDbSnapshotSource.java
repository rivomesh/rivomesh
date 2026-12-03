package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/** Read-only table snapshots from qualified Huawei standalone, centralized and coordinator profiles. */
final class GaussDbSnapshotSource implements SourceAdapter {
    static final String TYPE = "GAUSSDB";
    private static final String DRIVER = PipelineConfig.driver(TargetProduct.GAUSSDB);
    private final PipelineConfig config;
    private final Identity identity;
    private final boolean distributed;
    private final boolean centralized;
    private final PostgresSourcePosition positions;

    record Identity(String system, String timeline, String databaseOid) {}

    static void validate(PipelineConfig config) {
        var source = config.source;
        var options = source.postgresql;
        validateConnection(source);
        if (!config.onlySnapshots() || options.publication != null || options.failoverSlot || options.captureSecondaryIndexes
                || options.commonCutValidation || options.startLsn != null || options.startSlot != null
                || options.startSystemId != null || options.startTimeline != null)
            throw new IllegalArgumentException("GAUSSDB_SOURCE_SNAPSHOT_ONLY");
        if (source.expectedVersion != null && !Set.of("507.0.T1", GaussTargetProfile.DISTRIBUTED_SNAPSHOT_KERNEL)
                .contains(source.expectedVersion))
            throw new IllegalArgumentException("GAUSSDB_SOURCE_VERSION_UNSUPPORTED");
    }

    static void validateConnection(Config.Source source) {
        var options = source.postgresql;
        if (options == null || options.url == null || source.database == null || source.database.isBlank()
                || source.username == null || source.username.isBlank() || source.nodes == null || !source.nodes.isEmpty()
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !Set.of("AUTO", "SINGLE").contains(source.topology))
            throw new IllegalArgumentException("GAUSSDB_SOURCE_SNAPSHOT_CONFIGURATION_INVALID");
        var parsed = org.postgresql.Driver.parseURL(options.url, new Properties());
        if (parsed == null || Set.of("replication", "user", "password", "options").stream().anyMatch(parsed::containsKey))
            throw new IllegalArgumentException("GAUSSDB_SOURCE_URL_INVALID");
    }

    GaussDbSnapshotSource(PipelineConfig config) throws SQLException {
        this.config = config;
        try (var db = open()) {
            var profile = GaussTargetProfile.observe(db, TargetProduct.GAUSSDB);
            String topology = profile.get("topology");
            if ("UNCONFIRMED".equals(topology)) throw new IllegalStateException(profile.get("topologyEvidence"));
            if ("DISTRIBUTED_DN".equals(topology)) throw new IllegalStateException(GaussTargetProfile.COORDINATOR_REQUIRED);
            distributed = "DISTRIBUTED".equals(topology);
            centralized = "CENTRALIZED".equals(topology);
            if (centralized) requireCentralizedSnapshot(db, profile);
            if (distributed && !GaussTargetProfile.supportsDistributedSnapshot(profile))
                throw new IllegalStateException(GaussTargetProfile.DISTRIBUTED_SOURCE_UNQUALIFIED);
            String kernel = distributed || centralized ? GaussTargetProfile.DISTRIBUTED_SNAPSHOT_KERNEL : "507.0.T1";
            if (config.source.expectedVersion != null && !kernel.equals(config.source.expectedVersion))
                throw new IllegalStateException("GAUSSDB_SOURCE_VERSION_UNSUPPORTED");
            if (!config.source.database.equals(db.getCatalog()))
                throw new IllegalStateException("GAUSSDB_SOURCE_DATABASE_CHANGED");
            identity = identify(db);
        }
        positions = new PostgresSourcePosition(TYPE, config.source.clusterId, identity.system(), identity.timeline(),
                (distributed ? "distributed-snapshot:" : centralized ? "centralized-snapshot:" : "snapshot:")
                        + identity.databaseOid(), Map.of());
    }

    private static void requireCentralizedSnapshot(Connection db, Map<String, String> profile) throws SQLException {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery(GaussTargetProfile.CENTRALIZED_SNAPSHOT_SQL)) {
                if (row.next()) {
                    boolean recovery = row.getBoolean(3);
                    if (!row.wasNull() && GaussTargetProfile.supportsCentralizedSnapshot(profile, row.getString(1),
                            row.getString(2), recovery)) return;
                }
                throw new IllegalStateException(GaussTargetProfile.CENTRALIZED_SOURCE_UNQUALIFIED);
            }
        }
    }

    private Connection open() throws SQLException {
        return JdbcConnections.open(DRIVER, config.source.postgresql.url, config.source.username, config.source.password);
    }

    static Identity identify(Connection db) throws SQLException {
        try (var query = db.createStatement(); var row = query.executeQuery("""
                SELECT s.system_identifier::text, p.timeline_id::text, d.oid::text
                FROM pg_catalog.pg_control_system() s, pg_catalog.pg_control_checkpoint() p, pg_catalog.pg_database d
                WHERE d.datname=pg_catalog.current_database()
                """)) {
            if (!row.next()) throw new IllegalStateException("GAUSSDB_SOURCE_IDENTITY_UNAVAILABLE");
            return new Identity(row.getString(1), row.getString(2), row.getString(3));
        }
    }

    private void requireIdentity(Connection db) throws SQLException {
        if (!identity.equals(identify(db))) throw new IllegalStateException("GAUSSDB_SOURCE_IDENTITY_CHANGED");
    }

    private SourcePosition position(Connection db) throws SQLException {
        // A full table scan needs a lineage marker, independent of the coordinator's local WAL.
        if (distributed) return positions.at(0);
        try (var query = db.createStatement(); var row = query.executeQuery("SELECT pg_catalog.pg_current_xlog_location()")) {
            if (!row.next()) throw new IllegalStateException("GAUSSDB_SOURCE_POSITION_UNAVAILABLE");
            return positions.at(PostgresSourcePosition.parse(row.getString(1)));
        }
    }

    @Override public String type() { return TYPE; }

    @Override public SourcePosition position() throws SQLException {
        try (var db = open()) {
            requireIdentity(db);
            return position(db);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        var head = position();
        if (captured != null && !positions.covers(head, captured)
                || dependencies.stream().anyMatch(previous -> !positions.covers(head, previous)))
            throw new IllegalStateException("GAUSSDB_SOURCE_SNAPSHOT_POSITION_AHEAD");
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        validateFailover(captured, dependencies);
    }

    @Override public List<TableSchema> discover() throws SQLException {
        List<TableSchema> tables = new ArrayList<>();
        try (var db = open()) {
            begin(db);
            requireIdentity(db);
            for (String schema : config.databases) {
                var selected = config.sourceTables.getOrDefault(schema, List.of());
                try (var query = db.prepareStatement("""
                        SELECT c.relname, c.oid::text, c.relkind, c.relpersistence, c.parttype,
                               coalesce('orientation=column'=ANY(c.reloptions),false)
                        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                        WHERE n.nspname=? AND c.relkind IN ('r','p','f','m') ORDER BY c.relname
                        """)) {
                    query.setString(1, schema);
                    int start = tables.size();
                    try (var rows = query.executeQuery()) {
                        while (rows.next()) {
                            String table = rows.getString(1);
                            if (!selected.isEmpty() && !selected.contains(table)) continue;
                            if (!"r".equals(rows.getString(3)) || !"p".equals(rows.getString(4))
                                    || !"n".equals(rows.getString(5)) || rows.getBoolean(6))
                                throw new IllegalStateException("GAUSSDB_SOURCE_TABLE_PROFILE_UNSUPPORTED");
                            tables.add(describe(db, schema, table, rows.getString(2)));
                        }
                    }
                    int count = tables.size() - start;
                    if (count == 0 || !selected.isEmpty() && count != selected.size())
                        throw new IllegalStateException("GAUSSDB_SOURCE_TABLE_SCOPE_UNAVAILABLE");
                }
            }
        }
        return tables;
    }

    private TableSchema describe(Connection db, String schema, String name, String oid) throws SQLException {
        String id = Codec.sha256(String.join("\n", config.source.clusterId, identity.system(), identity.databaseOid(),
                schema, name, oid));
        return OpenGaussCdcSource.describeTable(db, schema, name, oid, TYPE, id, distributed);
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var db = open();
        try {
            begin(db);
            requireIdentity(db);
            try (var query = db.prepareStatement("""
                    SELECT c.oid::text FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=? AND c.relname=? AND c.relkind='r' AND c.relpersistence='p' AND c.parttype='n'
                      AND NOT coalesce('orientation=column'=ANY(c.reloptions),false)
                    """)) {
                query.setString(1, table.database);
                query.setString(2, table.name);
                try (var row = query.executeQuery()) {
                    if (!row.next()) throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
                    var live = describe(db, table.database, table.name, row.getString(1));
                    live.version = table.version;
                    if (!Codec.encode(live).equals(Codec.encode(table)))
                        throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
                }
            }
            try (var command = db.createStatement()) {
                PostgresqlCdcSource.configureSnapshot(command);
            }
            return PostgresqlCdcSource.snapshotRows(db, table, position(db), true);
        } catch (Exception error) {
            try { db.close(); } catch (SQLException close) { error.addSuppressed(close); }
            throw error;
        }
    }

    private void begin(Connection db) throws SQLException {
        if (!distributed && !centralized) {
            db.setReadOnly(true);
            db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            db.setAutoCommit(false);
            return;
        }
        beginReadOnlySnapshot(db);
    }

    static void beginReadOnlySnapshot(Connection db) throws SQLException {
        db.setAutoCommit(false);
        try (var query = db.createStatement()) {
            query.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
            try (var row = query.executeQuery("""
                    SELECT pg_catalog.current_setting('transaction_isolation'),
                           pg_catalog.current_setting('transaction_read_only')
                    """)) {
                if (!row.next() || !"repeatable read".equals(row.getString(1)) || !"on".equals(row.getString(2)))
                    throw new IllegalStateException("GAUSSDB_SOURCE_SNAPSHOT_ISOLATION_UNAVAILABLE");
            }
        }
    }

    @Override public Stream stream(SourcePosition position, Receiver receiver) {
        throw new UnsupportedOperationException("GAUSSDB_SOURCE_SNAPSHOT_ONLY");
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!DRIVER.equals(driver)) return;
        try (var db = JdbcConnections.open(driver, url, user, password)) {
            if (identity.equals(identify(db))) throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    @Override public boolean includes(SourcePosition position, String transaction) { return false; }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) { return positions.covers(captured, required); }
    @Override public void close() {}
}

package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.Db2Profile;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Db2 LUW full loads using one repeatable-read view per captured table. */
final class Db2SnapshotSource implements SourceAdapter {
    static final String TYPE = "IBM_DB2";
    private final PipelineConfig config;
    private final SourcePosition baseline;

    static void validate(PipelineConfig config) {
        var source = config.source;
        if (source.db2 == null || !Db2Profile.validAddress(source.db2.url)
                || source.database == null || source.database.isBlank()
                || source.username == null || source.username.isBlank()
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.nodes == null || !source.nodes.isEmpty())
            throw new IllegalArgumentException("DB2_SOURCE_CONFIGURATION_INVALID");
        if (!config.onlySnapshots()) throw new IllegalArgumentException("DB2_SOURCE_SNAPSHOT_ONLY");
    }

    Db2SnapshotSource(PipelineConfig config) throws SQLException {
        this.config = config;
        try (var db = open()) {
            baseline = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, config.source.clusterId,
                    Map.of("database", Db2Profile.currentDatabase(db), "mode", "snapshot"));
        }
    }

    private Connection open() throws SQLException {
        var db = JdbcConnections.open(Db2Profile.DRIVER, config.source.db2.url, config.source.username,
                config.source.password);
        try {
            if (!config.source.database.equals(Db2Profile.check(db).get("database")))
                throw new IllegalStateException("DB2_SOURCE_DATABASE_CHANGED");
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public String type() { return TYPE; }

    @Override public List<TableSchema> discover() throws SQLException {
        var tables = new ArrayList<TableSchema>();
        try (var db = open()) {
            for (String schema : config.databases) {
                var selected = config.sourceTables.getOrDefault(schema, List.of());
                int first = tables.size();
                try (var query = db.prepareStatement("""
                        SELECT TABNAME, CREATE_TIME FROM SYSCAT.TABLES
                        WHERE TABSCHEMA=? AND TYPE='T' ORDER BY TABNAME
                        """)) {
                    query.setString(1, schema);
                    query.setQueryTimeout(15);
                    try (var rows = query.executeQuery()) {
                        while (rows.next()) {
                            String table = rows.getString(1);
                            if (selected.isEmpty() || selected.contains(table))
                                tables.add(describe(db, schema, table, rows.getString(2)));
                        }
                    }
                }
                if (tables.size() == first || !selected.isEmpty() && tables.size() - first != selected.size())
                    throw new IllegalStateException("DB2_SOURCE_TABLE_SCOPE_UNAVAILABLE");
            }
        }
        return List.copyOf(tables);
    }

    private TableSchema describe(Connection db, String schema, String name, String creation) throws SQLException {
        var table = new TableSchema();
        table.database = schema;
        table.name = name;
        table.sourceEngine = TYPE;
        table.id = Codec.sha256(String.join("\n", config.source.clusterId, config.source.database, schema, name, creation));
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(15);
            try (var rows = statement.executeQuery("SELECT * FROM " + JdbcSnapshotRows.qualified(table) + " WHERE 1=0")) {
                var meta = rows.getMetaData();
                for (int i = 1; i <= meta.getColumnCount(); i++) table.columns.add(JdbcSnapshotRows.column(meta, i, "DB2"));
            }
        }
        var primary = new TreeMap<Integer, String>();
        try (var keys = db.getMetaData().getPrimaryKeys(null, schema, name)) {
            while (keys.next()) primary.put(keys.getInt("KEY_SEQ"), keys.getString("COLUMN_NAME"));
        }
        table.primaryKey.addAll(primary.values());
        table.validate();
        return table;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var db = open();
        try {
            db.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            db.setAutoCommit(false);
            try (var identity = db.prepareStatement("""
                    SELECT CREATE_TIME FROM SYSCAT.TABLES WHERE TABSCHEMA=? AND TABNAME=? AND TYPE='T'
                    """)) {
                identity.setString(1, table.database);
                identity.setString(2, table.name);
                identity.setQueryTimeout(15);
                try (var result = identity.executeQuery()) {
                    if (!result.next() || !Codec.encode(table).equals(
                            Codec.encode(describe(db, table.database, table.name, result.getString(1)))))
                        throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
                }
            }
            return JdbcSnapshotRows.open(db, table, baseline);
        } catch (Exception failure) {
            try { db.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public SourcePosition position() throws SQLException { try (var db = open()) { return baseline; } }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        var current = position();
        if (captured != null && !current.equals(captured) || dependencies.stream().anyMatch(position -> !current.equals(position)))
            throw new IllegalStateException("DB2_SOURCE_POSITION_CHANGED");
    }
    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        validateFailover(captured, dependencies);
    }
    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) throws SQLException {
        if (!Db2Profile.DRIVER.equals(driver)) return;
        try (var db = JdbcConnections.open(driver, url, username, password)) {
            if (config.source.database.equals(Db2Profile.currentDatabase(db)))
                throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) { return captured != null && captured.equals(required); }
    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("DB2_SOURCE_SNAPSHOT_ONLY");
    }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void close() {}
}

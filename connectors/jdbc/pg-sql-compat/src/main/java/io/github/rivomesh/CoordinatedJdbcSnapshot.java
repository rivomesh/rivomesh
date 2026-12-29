package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.api.JdbcAnalyticalProfile.Coordinator;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Native single-instance, per-table consistent full loads. */
public final class CoordinatedJdbcSnapshot implements SourceAdapter {
    public record Settings(String product, String driver, String url, String user, String password,
                           String database, String cluster, List<String> schemas, Map<String, List<String>> tables) {}

    @FunctionalInterface
    public interface ConnectionOpener {
        Connection open(String driver, String url, String user, String password, Map<String, String> timeouts)
                throws SQLException;
    }

    private final Settings settings;
    private final Coordinator profile;
    private final ConnectionOpener opener;
    private final SourcePosition baseline;

    public CoordinatedJdbcSnapshot(Settings settings, Coordinator profile, ConnectionOpener opener) throws SQLException {
        this.settings = settings;
        this.profile = profile;
        this.opener = opener;
        try (var db = open(settings.url(), settings.user(), settings.password())) {
            profile.verify(db);
            baseline = identity(db);
            if (!settings.database().equals(baseline.getPayload().get("database")))
                throw new IllegalStateException(type() + "_SOURCE_DATABASE_CHANGED");
        }
    }

    private Connection open(String url, String user, String password) throws SQLException {
        return opener.open(settings.driver(), url, user, password, Map.of("connectTimeout", "5", "socketTimeout", "60"));
    }

    private SourcePosition identity(Connection db) throws SQLException {
        try (var query = db.createStatement(); var row = query.executeQuery("""
                SELECT datname, oid::text FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()
                """)) {
            if (!row.next()) throw new IllegalStateException(type() + "_SOURCE_IDENTITY_UNAVAILABLE");
            String address = db.getMetaData().getURL().split("[?]", 2)[0];
            return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), settings.cluster(),
                    Map.of("database", row.getString(1), "oid", row.getString(2),
                            "system", Codec.sha256(address), "mode", "snapshot"));
        }
    }

    /** Reuse the snapshot transaction for the sequence head and business rows. */
    public SourceAdapter withTransactionalOutbox(int maxRows) throws Exception {
        JdbcOutboxSource.validateScope(settings.schemas(),settings.tables());
        return new JdbcOutboxSource(this,settings.cluster(),maxRows,this::begin,
                (db,t)->tables(db,t.database,List.of(t.name)).getFirst(),
                JdbcSnapshotRows::quote,null,null,true);
    }

    private Connection begin() throws SQLException {
        var db = open(settings.url(), settings.user(), settings.password());
        try {
            profile.verify(db);
            db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            db.setAutoCommit(false);
            try (var statement = db.createStatement()) {
                statement.execute("SET TRANSACTION READ ONLY");
                PostgresFamilySql.configureSnapshot(statement);
            }
            if (!baseline.equals(identity(db))) throw new IllegalStateException(type() + "_SOURCE_IDENTITY_CHANGED");
            return db;
        } catch (SQLException | RuntimeException failure) {
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public String type() { return settings.product(); }

    @Override public List<TableSchema> discover() throws SQLException {
        var tables = new ArrayList<TableSchema>();
        try (var db = begin()) {
            for (String schema : settings.schemas())
                tables.addAll(tables(db, schema, settings.tables().getOrDefault(schema, List.of())));
        }
        return List.copyOf(tables);
    }

    private List<TableSchema> tables(Connection db, String schema, List<String> selected) throws SQLException {
        var tables = new ArrayList<TableSchema>();
        String query = PostgresFamilySql.snapshotRelations(
                profile.snapshotRelationFilter());
        try (var statement = db.prepareStatement(query)) {
            statement.setQueryTimeout(15);
            statement.setString(1, schema);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selected.isEmpty() && !selected.contains(name)) continue;
                    if (!rows.getBoolean(3)) throw new IllegalStateException(type() + "_SOURCE_TABLE_PROFILE_UNSUPPORTED");
                    String id = Codec.sha256(String.join("\n", settings.cluster(), baseline.getPayload().get("system"),
                            schema, name, rows.getString(2)));
                    tables.add(JdbcSnapshotRows.describe(db, type(), schema, name, id, true));
                }
            }
        }
        if (tables.isEmpty() || !selected.isEmpty() && selected.size() != tables.size())
            throw new IllegalStateException(type() + "_SOURCE_TABLE_SCOPE_UNAVAILABLE");
        return tables;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var db = begin();
        try {
            var current = tables(db, table.database, List.of(table.name)).getFirst();
            if (!Codec.encode(table).equals(Codec.encode(current)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            return PostgresFamilySql.snapshotRows(db, table, baseline, true);
        } catch (Exception failure) {
            try { db.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public SourcePosition position() throws SQLException { try (var db = begin()) { return baseline; } }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) { return baseline.equals(captured) && baseline.equals(required); }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        var observed = position();
        if (captured != null && !observed.equals(captured) || dependencies.stream().anyMatch(p -> !observed.equals(p)))
            throw new IllegalStateException(type() + "_SOURCE_POSITION_CHANGED");
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        validateFailover(captured, dependencies);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!settings.driver().equals(driver)) return;
        try (var db = open(url, user, password)) {
            try {
                profile.verify(db);
            } catch (IllegalStateException differentProduct) {
                if ("CONNECTION_PROFILE_MISMATCH".equals(differentProduct.getMessage())) return;
                throw differentProduct;
            }
            if (baseline.equals(identity(db))) throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException(type() + "_SOURCE_SNAPSHOT_ONLY");
    }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void close() {}
}

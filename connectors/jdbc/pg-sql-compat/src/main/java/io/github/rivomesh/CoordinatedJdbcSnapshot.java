package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.api.JdbcAnalyticalProfile.Coordinator;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native single-instance, per-table consistent full loads. */
public final class CoordinatedJdbcSnapshot extends JdbcSnapshotSource {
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
        super(settings.schemas(), settings.tables());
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
                this::describe,
                JdbcSnapshotRows::quote,null,null,true);
    }

    @Override protected Connection begin() throws SQLException {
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

    @Override protected SourcePosition baseline() { return baseline; }

    @Override protected List<TableSchema> tables(Connection db, String schema, List<String> selected) throws SQLException {
        return JdbcSnapshotRows.catalogTables(db, PostgresFamilySql.snapshotRelations(profile.snapshotRelationFilter()),
                baseline, schema, selected, (name, nativeId, id) -> JdbcSnapshotRows.describe(db, type(), schema, name, id, true));
    }

    @Override protected Snapshot rows(Connection db, TableSchema table) throws Exception {
        return PostgresFamilySql.snapshotRows(db, table, baseline, true);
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
}

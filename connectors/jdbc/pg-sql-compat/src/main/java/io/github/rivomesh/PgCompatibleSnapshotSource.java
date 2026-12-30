package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

final class PgCompatibleSnapshotSource extends JdbcSnapshotSource {
    private final PgCompatibleSnapshotProvider profile;
    private final PgCompatibleSnapshotProvider.Settings settings;
    private final JdbcAccess jdbc;
    private final SourcePosition baseline;

    PgCompatibleSnapshotSource(PgCompatibleSnapshotProvider profile, PgCompatibleSnapshotProvider.Settings settings,
                               JdbcAccess jdbc) throws SQLException {
        super(settings.source().databases(), settings.source().tables());
        this.profile = profile;
        this.settings = settings;
        this.jdbc = jdbc;
        try (var connection = open()) {
            profile.check(connection);
            baseline = identity(connection);
            if (!settings.database().equals(baseline.getPayload().get("database")))
                throw failure("DATABASE_CHANGED");
        }
    }

    @Override public String type() { return profile.product(); }

    private IllegalStateException failure(String code) { return new IllegalStateException(type() + "_SOURCE_" + code); }

    Connection open() throws SQLException {
        var source = settings.source();
        return profile.open(jdbc, source.endpoint(), source.username(), source.credential());
    }

    SourcePosition identity(Connection connection) throws SQLException {
        try (var query = connection.createStatement(); var rows = query.executeQuery("""
                SELECT s.system_identifier::text, p.timeline_id::text, d.oid::text
                FROM pg_catalog.pg_control_system() s, pg_catalog.pg_control_checkpoint() p, pg_catalog.pg_database d
                WHERE d.datname=pg_catalog.current_database()
                """)) {
            if (!rows.next()) throw new IllegalStateException("GAUSSDB_SOURCE_IDENTITY_UNAVAILABLE");
            return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), settings.source().clusterId(),
                    Map.of("database", connection.getCatalog(), "oid", rows.getString(3), "system", rows.getString(1),
                            "timeline", rows.getString(2), "mode", "snapshot"));
        }
    }

    @Override protected Connection begin() throws SQLException {
        var connection = open();
        try {
            profile.check(connection);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                statement.execute("SET TRANSACTION READ ONLY");
                PostgresFamilySql.configureSnapshot(statement);
            }
            if (!baseline.equals(identity(connection))) throw failure("IDENTITY_CHANGED");
            return connection;
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override protected SourcePosition baseline() { return baseline; }

    @Override protected List<TableSchema> tables(Connection connection, String schema, List<String> selected) throws SQLException {
        return JdbcSnapshotRows.catalogTables(connection, """
                SELECT c.relname,c.oid::text,c.relkind='r' AND c.relpersistence='p' AND (%s)
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relkind IN ('r','p','f','m') ORDER BY c.relname
                """.formatted(profile.relationPredicate()), baseline, schema, selected,
                (name, oid, id) -> PgSnapshotCatalog.describe(connection, schema, name, oid, type(), id,
                        profile.generatedColumn(), false, PgSnapshotCatalog::configureStandardType));
    }

    @Override protected Snapshot rows(Connection db, TableSchema table) throws Exception {
        return PostgresFamilySql.snapshotRows(db, table, baseline, true);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!profile.driver().equals(driver)) return;
        try (var connection = profile.open(jdbc, url, user, password)) {
            if (baseline.equals(identity(connection))) throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }
}

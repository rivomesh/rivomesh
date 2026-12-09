package io.github.rivomesh;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

final class PgCompatibleSnapshotSource implements SourceAdapter {
    private final PgCompatibleSnapshotProvider profile;
    private final PgCompatibleSnapshotProvider.Settings settings;
    private final JdbcAccess jdbc;
    private final SourcePosition baseline;

    PgCompatibleSnapshotSource(PgCompatibleSnapshotProvider profile, PgCompatibleSnapshotProvider.Settings settings,
                               JdbcAccess jdbc) throws SQLException {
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

    private Connection open() throws SQLException {
        var source = settings.source();
        return profile.open(jdbc, source.endpoint(), source.username(), source.credential());
    }

    private SourcePosition identity(Connection connection) throws SQLException {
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

    private Connection begin() throws SQLException {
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

    @Override public List<TableSchema> discover() throws SQLException {
        var tables = new ArrayList<TableSchema>();
        try (var connection = begin()) {
            for (String schema : settings.source().databases())
                tables.addAll(tables(connection, schema, settings.source().tables().getOrDefault(schema, List.of())));
        }
        return List.copyOf(tables);
    }

    private List<TableSchema> tables(Connection connection, String schema, List<String> selected) throws SQLException {
        var tables = new ArrayList<TableSchema>();
        try (var statement = connection.prepareStatement("""
                SELECT c.relname,c.oid::text,c.relkind='r' AND c.relpersistence='p' AND (%s)
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relkind IN ('r','p','f','m') ORDER BY c.relname
                """.formatted(profile.relationPredicate()))) {
            statement.setQueryTimeout(15);
            statement.setString(1, schema);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selected.isEmpty() && !selected.contains(name)) continue;
                    if (!rows.getBoolean(3)) throw failure("TABLE_PROFILE_UNSUPPORTED");
                    String oid = rows.getString(2);
                    String id = Codec.sha256(String.join("\n", settings.source().clusterId(),
                            baseline.getPayload().get("system"), schema, name, oid));
                    tables.add(PgSnapshotCatalog.describe(connection, schema, name, oid, type(), id, profile.generatedColumn(),
                            false, PgSnapshotCatalog::configureStandardType));
                }
            }
        }
        if (tables.isEmpty() || !selected.isEmpty() && selected.size() != tables.size())
            throw failure("TABLE_SCOPE_UNAVAILABLE");
        return tables;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        var connection = begin();
        try {
            var current = tables(connection, table.database, List.of(table.name)).getFirst();
            if (!Codec.encode(table).equals(Codec.encode(current)))
                throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
            return PostgresFamilySql.snapshotRows(connection, table, baseline, true);
        } catch (Exception failure) {
            try { connection.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public SourcePosition position() throws SQLException {
        try (var ignored = begin()) { return baseline; }
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        var observed = position();
        if (captured != null && !observed.equals(captured) || dependencies.stream().anyMatch(p -> !observed.equals(p)))
            throw failure("POSITION_CHANGED");
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SQLException {
        validateFailover(captured, dependencies);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!profile.driver().equals(driver)) return;
        try (var connection = profile.open(jdbc, url, user, password)) {
            if (baseline.equals(identity(connection))) throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException(type() + "_SOURCE_SNAPSHOT_ONLY");
    }

    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void close() {}
}

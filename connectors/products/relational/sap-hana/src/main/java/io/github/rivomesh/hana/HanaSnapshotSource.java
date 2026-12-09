package io.github.rivomesh.hana;

import io.github.rivomesh.JdbcSnapshotRows;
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

final class HanaSnapshotSource implements SourceAdapter {
    private static final String TABLES = "SELECT TABLE_NAME, TABLE_OID, CASE WHEN " + HanaProvider.BUSINESS_TABLE
            + " THEN 1 ELSE 0 END FROM SYS.TABLES WHERE SCHEMA_NAME = ? ORDER BY TABLE_NAME";
    private final HanaProvider.Settings settings;
    private final JdbcAccess jdbc;
    private final SourcePosition baseline;

    HanaSnapshotSource(HanaProvider.Settings settings, JdbcAccess jdbc) throws SQLException {
        this.settings = settings;
        this.jdbc = jdbc;
        var source = settings.source();
        try (var connection = connect(source.endpoint(), source.username(), source.credential())) {
            HanaProvider.verify(connection);
            baseline = identity(connection);
            if (!settings.database().equals(baseline.getPayload().get("database")))
                throw failure("DATABASE_CHANGED");
        }
    }

    private Connection connect(String endpoint, String user, String password) throws SQLException {
        return jdbc.open(HanaProvider.DRIVER, endpoint, user, password,
                Map.of("connectTimeout", "5000", "communicationTimeout", "60000"));
    }

    private SourcePosition identity(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery("SELECT DATABASE_NAME, SYSTEM_ID FROM SYS.M_DATABASE")) {
                if (!row.next()) throw failure("IDENTITY_UNAVAILABLE");
                String name = row.getString(1);
                String system = row.getString(2);
                if (name == null || name.isBlank() || system == null || system.isBlank() || row.next())
                    throw failure("IDENTITY_UNAVAILABLE");
                return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), settings.source().clusterId(),
                        Map.of("database", name, "system", Codec.sha256(settings.source().endpoint() + "\n" + system),
                                "mode", "snapshot"));
            }
        }
    }

    private Connection begin() throws SQLException {
        var source = settings.source();
        var connection = connect(source.endpoint(), source.username(), source.credential());
        try {
            HanaProvider.verify(connection);
            connection.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) { statement.execute("SET TRANSACTION READ ONLY"); }
            if (!baseline.equals(identity(connection))) throw failure("IDENTITY_CHANGED");
            return connection;
        } catch (SQLException | RuntimeException failure) {
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public String type() { return HanaProvider.PRODUCT; }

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
        try (var statement = connection.prepareStatement(TABLES)) {
            statement.setQueryTimeout(15);
            statement.setString(1, schema);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    if (!selected.isEmpty() && !selected.contains(name)) continue;
                    if (!rows.getBoolean(3)) throw failure("TABLE_PROFILE_UNSUPPORTED");
                    String id = Codec.sha256(String.join("\n", settings.source().clusterId(),
                            baseline.getPayload().get("system"), schema, name, rows.getString(2)));
                    tables.add(JdbcSnapshotRows.describe(connection, type(), schema, name, id, true));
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
            return JdbcSnapshotRows.open(connection, table, baseline);
        } catch (Exception failure) {
            try { connection.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    @Override public SourcePosition position() throws SQLException { try (var connection = begin()) { return baseline; } }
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
        if (!HanaProvider.DRIVER.equals(driver)) return;
        try (var connection = connect(url, user, password)) {
            if (baseline.equals(identity(connection))) throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        }
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException(type() + "_SOURCE_SNAPSHOT_ONLY");
    }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public void close() {}

    private static IllegalStateException failure(String symptom) {
        return new IllegalStateException(HanaProvider.PRODUCT + "_SOURCE_" + symptom);
    }
}

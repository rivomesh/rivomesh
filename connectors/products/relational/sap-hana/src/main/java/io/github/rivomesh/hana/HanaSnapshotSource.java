package io.github.rivomesh.hana;

import io.github.rivomesh.JdbcSnapshotRows;
import io.github.rivomesh.JdbcSnapshotSource;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

final class HanaSnapshotSource extends JdbcSnapshotSource {
    private static final String TABLES = "SELECT TABLE_NAME, TABLE_OID, CASE WHEN " + HanaProvider.BUSINESS_TABLE
            + " THEN 1 ELSE 0 END FROM SYS.TABLES WHERE SCHEMA_NAME = ? ORDER BY TABLE_NAME";
    private final HanaProvider.Settings settings;
    private final JdbcAccess jdbc;
    private final SourcePosition baseline;

    HanaSnapshotSource(HanaProvider.Settings settings, JdbcAccess jdbc) throws SQLException {
        super(settings.source().databases(), settings.source().tables());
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

    @Override protected Connection begin() throws SQLException {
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

    @Override protected SourcePosition baseline() { return baseline; }

    @Override protected List<TableSchema> tables(Connection connection, String schema, List<String> selected) throws SQLException {
        return JdbcSnapshotRows.catalogTables(connection, TABLES, baseline, schema, selected,
                (name, nativeId, id) -> JdbcSnapshotRows.describe(connection, type(), schema, name, id, true));
    }

    @Override protected Snapshot rows(Connection db, TableSchema table) throws Exception {
        return JdbcSnapshotRows.open(db, table, baseline);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
        if (!HanaProvider.DRIVER.equals(driver)) return;
        try (var connection = connect(url, user, password)) {
            verifySeparateJournalDatabase(connection, driver, url, user, password);
        }
    }

    @Override public boolean verifySeparateJournalDatabase(Connection connection, String driver, String url,
                                                            String user, String password) throws SQLException {
        if (!HanaProvider.DRIVER.equals(driver)) return false;
        HanaProvider.verify(connection);
        // identity() salts both system IDs with the source endpoint, so a second
        // URL for the same tenant cannot defeat the physical identity check.
        if (baseline.equals(identity(connection)))
            throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
        return true;
    }

    private static IllegalStateException failure(String symptom) {
        return new IllegalStateException(HanaProvider.PRODUCT + "_SOURCE_" + symptom);
    }
}

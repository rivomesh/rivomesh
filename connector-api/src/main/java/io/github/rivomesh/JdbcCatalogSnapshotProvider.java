package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Serializable per-table snapshots for native JDBC catalogs. */
public abstract class JdbcCatalogSnapshotProvider implements DatabaseSourceProvider.Configured<JdbcCatalogSnapshotProvider.Settings> {
    @Override public final boolean transactionalOutbox() { return true; }

    public record Settings(NativeSettings source, String database) implements io.github.rivomesh.api.CaptureProvider.DatabaseSelection {}

    protected abstract String driver();
    protected abstract String endpointPrefix();
    protected abstract String tablesSql();
    protected abstract void check(Connection connection, String database) throws SQLException;
    protected abstract Map<String, String> positionFields(Connection connection, Settings settings) throws SQLException;

    protected Map<String, String> driverProperties() { return Map.of(); }
    protected boolean matchesDatabase(Connection connection) throws SQLException { return true; }
    protected void checkScope(Connection connection, String schema) throws SQLException {}
    protected String diagnosticProduct() { return product(); }

    protected TableSchema.Column describeColumn(ResultSetMetaData metadata, int index) throws SQLException {
        return JdbcSnapshotRows.column(metadata, index, product());
    }

    protected boolean qualifyChangeTables() { return true; }

    protected void resolvePrimaryKey(Connection db, TableSchema table) throws SQLException {}
    protected void verifyChangeKey(Connection db, TableSchema table) throws SQLException {}

    protected JdbcSnapshotRows.RowDecoder rowDecoder() { return null; }

    @Override public final Class<Settings> settingsType() { return Settings.class; }

    @Override public Settings settings(NativeSettings source, String database, JsonNode options) {
        return new Settings(source, database);
    }

    @Override public String validate(Settings settings, int maximumRows) {
        var source = settings.source();
        if (source.endpoint() == null || settings.database() == null || settings.database().isBlank()
                || source.username() == null || source.username().isBlank()
                || source.clusterId() == null || !source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !source.singlePrimary())
            throw new IllegalArgumentException(product() + "_SOURCE_CONFIGURATION_INVALID");
        if (!source.endpoint().startsWith(endpointPrefix())) throw new IllegalArgumentException("TARGET_URL_INVALID");
        JdbcOutboxSource.validate(source);
        return null;
    }

    @Override public Set<String> publicDiagnosticCodes() {
        return Set.of(product() + "_SOURCE_CONFIGURATION_INVALID", product() + "_SOURCE_SNAPSHOT_ONLY",
                product() + "_SOURCE_DATABASE_CHANGED", product() + "_SOURCE_IDENTITY_CHANGED",
                product() + "_SOURCE_POSITION_CHANGED", product() + "_SOURCE_TABLE_PROFILE_UNSUPPORTED",
                product() + "_SOURCE_TABLE_SCOPE_UNAVAILABLE", diagnosticProduct() + "_SOURCE_IDENTITY_UNAVAILABLE",
                product() + "_SOURCE_COLUMN_TYPE_UNSUPPORTED", product() + "_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED");
    }

    @Override public SourceAdapter open(Settings settings, Context context) throws Exception {
        var catalog = new SnapshotSource(settings, context.jdbc());
        return JdbcOutboxSource.bind(settings.source(), context.maximumRows(), catalog, catalog::begin, rowDecoder(), qualifyChangeTables());
    }

    @Override public Connection openInspection(Settings settings, JdbcAccess jdbc) throws SQLException {
        var source = settings.source();
        return jdbc.open(driver(), source.endpoint(), source.username(), source.credential(), driverProperties());
    }

    private final class SnapshotSource extends JdbcSnapshotSource {
        private final JdbcAccess jdbc;
        private final Settings settings;
        private final SourcePosition baseline;

        private SnapshotSource(Settings settings, JdbcAccess jdbc) throws SQLException {
            super(settings.source().databases(), settings.source().tables());
            this.settings = settings;
            this.jdbc = jdbc;
            try (var connection = openInspection(settings, jdbc)) {
                check(connection, settings.database());
                baseline = identity(connection);
                if (!settings.database().equals(baseline.getPayload().get("database")))
                    throw failure("DATABASE_CHANGED");
            }
        }

        private IllegalStateException failure(String suffix) {
            return new IllegalStateException(type() + "_SOURCE_" + suffix);
        }

        private SourcePosition identity(Connection connection) throws SQLException {
            return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), settings.source().clusterId(),
                    positionFields(connection, settings));
        }

        @Override protected Connection begin() throws SQLException {
            var connection = openInspection(settings, jdbc);
            try {
                check(connection, settings.database());
                connection.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
                connection.setAutoCommit(false);
                if (!baseline.equals(identity(connection))) throw failure("IDENTITY_CHANGED");
                return connection;
            } catch (SQLException | RuntimeException failure) {
                try { connection.close(); } catch (SQLException close) { failure.addSuppressed(close); }
                throw failure;
            }
        }

        @Override public String type() { return product(); }

        @Override protected SourcePosition baseline() { return baseline; }

        @Override protected List<TableSchema> tables(Connection connection, String schema, List<String> selected) throws SQLException {
            checkScope(connection, schema);
            var result = JdbcSnapshotRows.catalogTables(connection, tablesSql(), baseline, schema, selected,
                    (name, nativeId, id) -> JdbcSnapshotRows.describe(connection, type(), schema, name, id, false,
                            JdbcCatalogSnapshotProvider.this::describeColumn));
            for (var table : result) {
                resolvePrimaryKey(connection, table);
                if (settings.source().streaming()) verifyChangeKey(connection, table);
            }
            return result;
        }

        @Override protected Snapshot rows(Connection db, TableSchema table) throws Exception {
            return JdbcSnapshotRows.open(db, table, baseline, rowDecoder());
        }

        @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws SQLException {
            if (!driver().equals(driver)) return;
            try (var connection = jdbc.open(driver, url, user, password, driverProperties())) {
                if (matchesDatabase(connection) && baseline.equals(identity(connection)))
                    throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
            }
        }
    }
}

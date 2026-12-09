package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Serializable per-table snapshots for native JDBC catalogs. */
public abstract class JdbcCatalogSnapshotProvider implements DatabaseSourceProvider.Configured<JdbcCatalogSnapshotProvider.Settings> {
    public record Settings(NativeSettings source, String database) {}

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
        if (source.streaming()) throw new IllegalArgumentException(product() + "_SOURCE_SNAPSHOT_ONLY");
        return null;
    }

    @Override public Set<String> publicDiagnosticCodes() {
        return Set.of(product() + "_SOURCE_CONFIGURATION_INVALID", product() + "_SOURCE_SNAPSHOT_ONLY",
                product() + "_SOURCE_DATABASE_CHANGED", product() + "_SOURCE_IDENTITY_CHANGED",
                product() + "_SOURCE_POSITION_CHANGED", product() + "_SOURCE_TABLE_PROFILE_UNSUPPORTED",
                product() + "_SOURCE_TABLE_SCOPE_UNAVAILABLE", diagnosticProduct() + "_SOURCE_IDENTITY_UNAVAILABLE",
                product() + "_SOURCE_COLUMN_TYPE_UNSUPPORTED", product() + "_SOURCE_TIMESTAMP_PRECISION_UNSUPPORTED");
    }

    @Override public SourceAdapter open(Settings settings, Context context) throws SQLException {
        return new SnapshotSource(settings, context.jdbc());
    }

    @Override public Connection openInspection(Settings settings, JdbcAccess jdbc) throws SQLException {
        var source = settings.source();
        return jdbc.open(driver(), source.endpoint(), source.username(), source.credential(), driverProperties());
    }

    private final class SnapshotSource implements SourceAdapter {
        private final JdbcAccess jdbc;
        private final Settings settings;
        private final SourcePosition baseline;

        private SnapshotSource(Settings settings, JdbcAccess jdbc) throws SQLException {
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

        private Connection begin() throws SQLException {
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

        @Override public List<TableSchema> discover() throws SQLException {
            var tables = new ArrayList<TableSchema>();
            try (var connection = begin()) {
                for (String schema : settings.source().databases())
                    tables.addAll(tables(connection, schema, settings.source().tables().getOrDefault(schema, List.of())));
            }
            return List.copyOf(tables);
        }

        private List<TableSchema> tables(Connection connection, String schema, List<String> selected) throws SQLException {
            checkScope(connection, schema);
            var tables = new ArrayList<TableSchema>();
            try (var statement = connection.prepareStatement(tablesSql())) {
                statement.setQueryTimeout(15);
                statement.setString(1, schema);
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        String name = rows.getString(1);
                        if (!selected.isEmpty() && !selected.contains(name)) continue;
                        if (!rows.getBoolean(3)) throw failure("TABLE_PROFILE_UNSUPPORTED");
                        String id = Codec.sha256(String.join("\n", settings.source().clusterId(),
                                baseline.getPayload().get("system"), schema, name, rows.getString(2)));
                        tables.add(JdbcSnapshotRows.describe(connection, type(), schema, name, id, false,
                                JdbcCatalogSnapshotProvider.this::describeColumn));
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
                return JdbcSnapshotRows.open(connection, table, baseline, rowDecoder());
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
            if (!driver().equals(driver)) return;
            try (var connection = jdbc.open(driver, url, user, password, driverProperties())) {
                if (matchesDatabase(connection) && baseline.equals(identity(connection)))
                    throw new IllegalStateException("SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP");
            }
        }

        @Override public Stream stream(SourcePosition captured, Receiver receiver) {
            throw new UnsupportedOperationException(type() + "_SOURCE_SNAPSHOT_ONLY");
        }

        @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
        @Override public void close() {}
    }
}

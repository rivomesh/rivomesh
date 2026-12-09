package io.github.rivomesh.fixture.files;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.PostgresSourceSettings;
import io.github.rivomesh.PostgresqlSourceProvider;
import io.github.rivomesh.api.AnalyticalCatalog.Item;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.DataWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** A snapshot-only native source that qualifies a mounted-file peer on the real PostgreSQL transport. */
public final class ExternalFileDatabaseSource implements DatabaseSourceProvider<DatabaseSourceProvider.NativeSettings>,
        DataWorkspaceProvider {
    public static final String PRODUCT = "DB_FILE_FIXTURE";
    private static final String FILE_PRODUCT = "FILE_PAIR_FIXTURE";
    private static final String DRIVER = "org.postgresql.Driver";
    private final PostgresqlSourceProvider postgres = new PostgresqlSourceProvider();

    @Override public String product() { return PRODUCT; }
    @Override public Class<NativeSettings> settingsType() { return NativeSettings.class; }

    @Override public String validate(NativeSettings settings, int maximumRows) {
        return postgres.validate(postgresSettings(settings), maximumRows);
    }

    @Override public void validateTask(TaskScope.Source scope) {
        if (scope.targets().stream().anyMatch(target -> target == null || !FILE_PRODUCT.equals(target.product())
                || target.mode() != TaskScope.Mode.SNAPSHOT_ONLY))
            throw new IllegalArgumentException("FILE_DATABASE_FIXTURE_PEER_REQUIRED");
    }

    @Override public SourceAdapter open(NativeSettings settings, Context context) throws Exception {
        return new SnapshotSource(postgres.open(postgresSettings(settings), context));
    }

    private PostgresSourceSettings postgresSettings(NativeSettings settings) {
        validateEndpoint(settings.endpoint());
        String database = URI.create(settings.endpoint().substring(5)).getPath().substring(1);
        var options = new PostgresSourceSettings.Options(settings.endpoint(), "fixture_pub", "fixture_file", false,
                false, false, null, null, null, null);
        return new PostgresSourceSettings(settings.clusterId(), database, settings.username(),
                settings.credential(), settings.expectedVersion(), settings.singlePrimary(), options);
    }

    @Override public ConsoleProfile consoleProfile() {
        return new ConsoleProfile("File peer database fixture", "RELATIONAL", null, FILE_PRODUCT, false, "", null);
    }

    @Override public void validateEndpoint(String endpoint) {
        if (endpoint == null || !endpoint.matches("jdbc:postgresql://[a-zA-Z0-9.:-]+/[a-zA-Z0-9_]+"))
            throw new IllegalArgumentException("FILE_DATABASE_FIXTURE_ENDPOINT_INVALID");
    }

    @Override public String probe(Login login) throws SQLException {
        try (var connection = connect(login)) {
            return connection.isValid(5) ? "CONNECTION_REACHABLE" : "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public List<Item> catalog(Login login, CatalogSelection selection) throws SQLException {
        try (var connection = connect(login);
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT to_regclass('fixture.orders') IS NOT NULL")) {
            if (!rows.next() || !rows.getBoolean(1)) return List.of();
            return selection.catalog() == null
                    ? List.of(new Item("fixture", null, null)) : List.of(new Item("orders", "BASE TABLE", null));
        }
    }

    @Override public Preview query(Login login, JsonNode input, int limit) throws SQLException {
        if (!"count".equals(input.path("operation").asText()))
            throw new IllegalArgumentException("FILE_DATABASE_FIXTURE_QUERY_INVALID");
        try (var connection = connect(login);
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT count(*) FROM fixture.orders")) {
            rows.next();
            return new Preview(List.of("count"), List.of(List.of(rows.getString(1))), false);
        }
    }

    private Connection connect(Login login) throws SQLException {
        validateEndpoint(login.endpoint());
        return login.jdbc().open(DRIVER, login.endpoint(), login.username(), login.credential(), Map.of());
    }

    private record SnapshotSource(SourceAdapter nativeSource) implements SourceAdapter {
        @Override public String type() { return PRODUCT; }
        @Override public List<TableSchema> discover() throws Exception { return nativeSource.discover(); }
        @Override public void checkReadAccess() throws Exception { nativeSource.checkReadAccess(); }

        @Override public SourcePosition position() throws Exception {
            return remapPosition(nativeSource.position(), PRODUCT);
        }

        @Override public Snapshot snapshot(TableSchema table) throws Exception {
            var snapshot = nativeSource.snapshot(table);
            return new Snapshot() {
                @Override public SourcePosition baseline() { return remapPosition(snapshot.baseline(), PRODUCT); }
                @Override public List<List<Cell>> next(int limit) throws Exception { return snapshot.next(limit); }
                @Override public void close() throws Exception { snapshot.close(); }
            };
        }

        @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
            nativeSource.validateFailover(remapPosition(captured, nativeSource.type()),
                    dependencies.stream().map(position -> remapPosition(position, nativeSource.type())).toList());
        }

        @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
            nativeSource.checkTopology(remapPosition(captured, nativeSource.type()),
                    dependencies.stream().map(position -> remapPosition(position, nativeSource.type())).toList());
        }

        @Override public boolean includes(SourcePosition position, String transactionId) {
            return nativeSource.includes(remapPosition(position, nativeSource.type()), transactionId);
        }

        @Override public void requireSeparateDatabase(String driver, String url, String username, String password) throws Exception {
            nativeSource.requireSeparateDatabase(driver, url, username, password);
        }

        @Override public Stream stream(SourcePosition captured, Receiver receiver) {
            throw new UnsupportedOperationException("FILE_DATABASE_FIXTURE_SNAPSHOT_ONLY");
        }

        @Override public void close() throws Exception { nativeSource.close(); }
    }

    private static SourcePosition remapPosition(SourcePosition position, String product) {
        return position == null ? null
                : new SourcePosition(position.getFormatVersion(), product, position.getSourceId(), position.getPayload());
    }
}

package io.github.rivomesh.fixture.database;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.DataWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.RedisKeyValueSource;
import io.github.rivomesh.cdc.RedisSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.util.List;

/** Exercises an independent product identity on a disposable, existing native transport. */
public class ExternalDatabaseSource implements DatabaseSourceProvider<DatabaseSourceProvider.NativeSettings>,
        DataWorkspaceProvider {
    public static final String PRODUCT = "RIVOMESH_DATABASE_FIXTURE";
    private final RedisSourceProvider redis = new RedisSourceProvider();

    @Override public String product() { return PRODUCT; }
    @Override public Class<NativeSettings> settingsType() { return NativeSettings.class; }

    @Override public String validate(NativeSettings settings, int maximumRows) {
        return redis.validate(settings, maximumRows);
    }

    @Override public void validateTask(TaskScope.Source scope) { redis.validateTask(scope); }
    @Override public boolean supportsProjectedStructure() { return true; }

    @Override public SourceAdapter open(NativeSettings settings, Context context) throws Exception {
        var underlying = redis.open(settings, context);
        return new SourceAdapter() {
            @Override public String type() { return PRODUCT; }
            @Override public DraftReadAccess draftReadAccess() { return underlying.draftReadAccess(); }
            @Override public SnapshotStructure projectedSnapshotStructure() {
                return underlying.projectedSnapshotStructure();
            }
            @Override public List<TableSchema> discover() throws Exception { return underlying.discover(); }
            @Override public void checkReadAccess() throws Exception { underlying.checkReadAccess(); }
            @Override public SourcePosition position() throws Exception {
                return translate(underlying.position(), underlying.type(), PRODUCT);
            }
            @Override public Snapshot snapshot(TableSchema table) throws Exception {
                var scan = underlying.snapshot(table);
                return new Snapshot() {
                    @Override public SourcePosition baseline() { return translate(scan.baseline(), underlying.type(), PRODUCT); }
                    @Override public List<List<Cell>> next(int max) throws Exception { return scan.next(max); }
                    @Override public void close() throws Exception { scan.close(); }
                };
            }
            @Override public Stream stream(SourcePosition captured, Receiver receiver) {
                throw new UnsupportedOperationException("RIVOMESH_DATABASE_FIXTURE_SNAPSHOT_ONLY");
            }
            @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
                underlying.validateFailover(nativePosition(captured), dependencies.stream().map(this::nativePosition).toList());
            }
            @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
                underlying.checkTopology(nativePosition(captured), dependencies.stream().map(this::nativePosition).toList());
            }
            @Override public boolean covers(SourcePosition current, SourcePosition required) {
                return underlying.covers(nativePosition(current), nativePosition(required));
            }
            @Override public boolean includes(SourcePosition position, String transactionId) {
                return underlying.includes(nativePosition(position), transactionId);
            }
            @Override public void requireSeparateDatabase(String driver, String url, String user, String password) throws Exception {
                underlying.requireSeparateDatabase(driver, url, user, password);
            }
            @Override public void close() throws Exception { underlying.close(); }

            private SourcePosition nativePosition(SourcePosition position) {
                return translate(position, PRODUCT, underlying.type());
            }
        };
    }

    @Override public ConsoleProfile consoleProfile() {
        return new ConsoleProfile("Native Database Fixture", "NOSQL", "META-INF/rivomesh/source-fixture/logo.png",
                "POSTGRESQL", false, "", redis.consoleProfile().hints());
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        if (role != ConnectorCapability.Role.SOURCE) return null;
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED, "Native database provider test fixture.",
                "原生数据库源端验收模块。",
                List.of(new ConnectorCapability.Profile("7.4.2", "FIXTURE_NATIVE_SNAPSHOT",
                        List.of(ConnectorCapability.Mode.SNAPSHOT))));
    }

    @Override public List<AnalyticalCatalog.Item> catalog(Login login, CatalogSelection selection) throws Exception {
        if (selection.catalog() != null && !RedisKeyValueSource.DATABASE.equals(selection.catalog()))
            throw new AnalyticalCatalog.Conflict("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE");
        String status = redis.probe(login);
        if (!"CONNECTION_REACHABLE".equals(status)) throw new AnalyticalCatalog.Conflict(status);
        boolean databases = selection.catalog() == null;
        String name = databases ? RedisKeyValueSource.DATABASE : RedisKeyValueSource.TABLE;
        if (selection.after() != null && name.compareTo(selection.after()) <= 0) return List.of();
        return List.of(new AnalyticalCatalog.Item(name, databases ? null : "TABLE", null));
    }

    @Override public void validateEndpoint(String endpoint) { redis.validateEndpoint(endpoint); }
    @Override public String probe(Login login) throws Exception { return redis.probe(login); }
    @Override public Preview query(Login login, JsonNode input, int limit) throws Exception {
        return redis.query(login, input, limit);
    }
    @Override public String failureCode(Throwable failure) { return redis.failureCode(failure); }

    private static SourcePosition translate(SourcePosition position, String from, String to) {
        if (position == null) return null;
        if (!from.equals(position.getSourceType())) throw new IllegalArgumentException("FIXTURE_SOURCE_POSITION_INVALID");
        return new SourcePosition(position.getFormatVersion(), to, position.getSourceId(), position.getPayload());
    }

    public static final class Replacement extends ExternalDatabaseSource {}
}

package io.github.rivomesh.fixture.stateful;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DataWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.cdc.RedisSourceProvider;
import io.github.rivomesh.cdc.RedisTargetProvider;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.TableSchema;
/** Alias of the existing Redis protocol used to test extension registration under a new product ID. */
public class ExternalStateful implements StatefulTargetProvider, DataWorkspaceProvider {
    private final RedisSourceProvider workspace = new RedisSourceProvider();
    private final RedisTargetProvider target = new RedisTargetProvider();
    @Override public String product() { return "FIXTURE_STATEFUL"; }
    @Override public Profile profile() { return new Profile(product(), "FIXTURE_STATEFUL_V1", Kind.KEY_VALUE); }
    @Override public ConsoleProfile consoleProfile() {
        var hints = workspace.consoleProfile().hints();
        return new ConsoleProfile("Fixture KV", "NOSQL", "META-INF/rivomesh/stateful-fixture/logo.png", "POSTGRESQL", false, "", hints);
    }
    @Override public void validateEndpoint(String endpoint) { target.validateEndpoint(endpoint); }
    @Override public String probe(NativeSnapshotProvider.Login login) throws Exception { return workspace.probe(login); }
    @Override public Preview query(NativeSnapshotProvider.Login login, JsonNode query, int limit) throws Exception { return workspace.query(login, query, limit); }
    @Override public String destinationAddressKey(String endpoint) { return target.destinationAddressKey(endpoint); }
    @Override public void validateSettings(Settings settings, int snapshotRows) { target.validateSettings(settings, snapshotRows); }
    @Override public void validateTable(Settings settings, TableSchema table) { target.validateTable(settings, table); }
    @Override public String columnType(TableSchema.Column column) { return target.columnType(column); }
    @Override public String probe(Settings settings) throws Exception { return target.probe(settings); }
    @Override public SinkAdapter open(Settings settings, Authority authority, boolean allowBootstrap) throws Exception {
        return target.open(settings, authority, allowBootstrap);
    }

    public static final class Replacement extends ExternalStateful {}
}

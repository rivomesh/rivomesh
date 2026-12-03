package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.api.StatefulTargetProvider.Kind;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Built-in Redis and MongoDB profiles discovered with the same stable product IDs. */
public final class StatefulTargets {
    private static final Map<String, Kind> BUILT_INS = Map.of("REDIS", Kind.KEY_VALUE, "MONGODB", Kind.DOCUMENT);
    private static final Map<String, Entry> PROVIDERS = discover(ServiceLoader.load(StatefulTargetProvider.class));

    private record Entry(StatefulTargetProvider provider, boolean compatible) {}

    private StatefulTargets() {}

    public static boolean supports(String product) { return product != null && BUILT_INS.containsKey(product); }

    public static Collection<String> entries() { return PROVIDERS.keySet(); }

    public static StatefulTargetProvider require(String product) {
        var entry = product == null ? null : PROVIDERS.get(product);
        if (entry == null) throw new IllegalArgumentException("STATEFUL_TARGET_PROVIDER_NOT_INSTALLED");
        if (!entry.compatible()) throw new IllegalArgumentException("CONNECTOR_SPI_VERSION_UNSUPPORTED");
        return entry.provider();
    }

    private static Map<String, Entry> discover(Iterable<StatefulTargetProvider> providers) {
        var entries = new TreeMap<String, Entry>();
        for (var provider : providers) {
            var profile = provider.profile();
            String product = profile.product();
            if (!supports(product) || BUILT_INS.get(product) != profile.kind()
                    || profile.id() == null || !MessageConnectors.productId(profile.id()))
                throw new IllegalStateException("STATEFUL_TARGET_DESCRIPTOR_INVALID " + product);
            var candidate = new Entry(provider, ConnectorProtocol.SPI.supports(provider.spiVersion()));
            var existing = entries.putIfAbsent(product, candidate);
            if (existing != null)
                throw new IllegalStateException("STATEFUL_TARGET_DUPLICATE_PRODUCT " + product + " "
                        + existing.provider().getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(entries);
    }

    public static String probe(String product, StatefulTargetProvider.Settings settings) throws Exception {
        try { return require(product).probe(settings); }
        catch (LinkageError unavailable) { throw missingDependency(unavailable); }
    }

    public static void validateTable(String product, StatefulTargetProvider.Settings settings, TableSchema table) {
        require(product).validateTable(settings, table);
    }

    public static String columnType(String product, TableSchema.Column column) {
        return require(product).columnType(column);
    }

    public static SinkAdapter open(String product, StatefulTargetProvider.Settings settings,
                                   PublicationStore store, boolean allowBootstrap) throws Exception {
        try { return require(product).open(settings, new JournalAuthority(store), allowBootstrap); }
        catch (LinkageError unavailable) { throw missingDependency(unavailable); }
    }

    private record JournalAuthority(PublicationStore store) implements StatefulTargetProvider.Authority {
        @Override public String pipelineId() { return store.pipelineId(); }
        @Override public void check(long epoch) throws Exception { store.check(epoch); }
        @Override public void identity(long epoch, String identity) throws Exception { store.identity(epoch, identity); }
        @Override public String progress() throws Exception { return store.progress(); }
        @Override public void progress(long epoch, String expected, String confirmed) throws Exception {
            store.progress(epoch, expected, confirmed);
        }
        @Override public RuntimeException fenced() { return new JdbcJournal.Fenced(); }
        @Override public String rowKey(TableSchema table, List<Cell> row, String rowId) {
            return MessageSink.key(table, row, rowId);
        }
    }

    private static SyncFailure missingDependency(LinkageError error) {
        return new SyncFailure("STATEFUL_TARGET_DEPENDENCY_UNAVAILABLE", "TARGET_APPLY", false,
                "The installed stateful connector needs a compatible dependency", error, null, 0, null);
    }
}

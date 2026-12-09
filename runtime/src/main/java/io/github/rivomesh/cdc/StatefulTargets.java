package io.github.rivomesh.cdc;

import io.github.rivomesh.Model;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.StatefulTargetProvider;
import io.github.rivomesh.api.StatefulTargetProvider.Kind;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** Native stateful destinations and the identifiers used by existing task documents. */
public final class StatefulTargets {
    private record LegacyProfile(String product, Kind kind, String catalogCapability, String privatePositionField,
                                 String name, String category, String logoPath, boolean projectedSource) {}

    private static final Map<String, LegacyProfile> LEGACY = loadLegacy();
    private static final Map<String, Entry> PROVIDERS = discover(ServiceLoader.load(StatefulTargetProvider.class));

    private record Entry(StatefulTargetProvider provider, boolean compatible) {}

    private StatefulTargets() {}

    public static boolean known(String product) { return product != null && LEGACY.containsKey(product); }

    public static boolean supports(String product) { return known(product) || product != null && PROVIDERS.containsKey(product); }

    public static boolean external(String product) { return supports(product) && !known(product); }

    public static Collection<String> legacyProducts() { return LEGACY.keySet(); }

    public static String catalogCapability(String product) {
        return known(product) ? LEGACY.get(product).catalogCapability() : null;
    }

    public static boolean projectedSource(String product) {
        return known(product) && LEGACY.get(product).projectedSource();
    }

    public static MessageConnectors.Logo legacyLogoAt(String path) {
        for (var profile : LEGACY.values()) {
            if (path.equals(profile.logoPath())) return DataWorkspaces.logo(profile.product());
        }
        return null;
    }

    public static boolean legacyLogoPath(String path) {
        return LEGACY.values().stream().anyMatch(profile -> path.equals(profile.logoPath()));
    }

    public static Map<String, Object> describe(String product) {
        var legacy = known(product) ? LEGACY.get(product) : null;
        var workspace = DataWorkspaces.find(product);
        var profile = workspace == null ? null : workspace.consoleProfile();
        if (profile == null && (legacy == null || legacy.name() == null) && !external(product)) return Map.of();
        var view = new TreeMap<String, Object>();
        if (profile != null) {
            view.put("name", profile.name());
            view.put("category", profile.category());
            view.put("available", true);
            if (profile.hints() != null && profile.hints().endpointExample() != null)
                view.put("endpointExample", profile.hints().endpointExample());
            String logo = DataWorkspaces.logoUrl(product);
            if (logo != null) view.put("logo", logo);
        } else if (legacy != null) {
            view.put("name", legacy.name());
            view.put("category", legacy.category());
            view.put("available", false);
        } else {
            view.put("name", product);
            view.put("category", "NOSQL");
            view.put("available", true);
        }
        if (external(product)) {
            var installed = PROVIDERS.get(product);
            var sink = installed.provider().profile();
            view.put("available", installed.compatible());
            view.put("statefulTarget", true);
            view.put("profile", sink.id());
            view.put("kind", sink.kind().name());
            if (profile != null && profile.peer() != null) view.put("peer", profile.peer());
        }
        if (legacy != null && legacy.logoPath() != null) view.put("logoPath", legacy.logoPath());
        return view;
    }

    public static String progressSemantics(String product) {
        var entry = product == null ? null : PROVIDERS.get(product);
        var kind = entry == null ? LEGACY.get(product).kind() : entry.provider().profile().kind();
        return kind == Kind.DOCUMENT ? "DOCUMENT_COMMITTED" : "KEY_VALUE_COMMITTED";
    }

    public static SourcePosition displayPosition(SourcePosition position) {
        if (!known(position.getSourceType())) return position;
        var field = LEGACY.get(position.getSourceType()).privatePositionField();
        if (field == null || !position.getPayload().containsKey(field)) return position;
        var summary = new TreeMap<>(position.getPayload());
        summary.put(field + "Sha256", Codec.sha256(summary.remove(field)));
        return new SourcePosition(position.getFormatVersion(), position.getSourceType(), position.getSourceId(), summary);
    }

    private static Map<String, LegacyProfile> loadLegacy() {
        try (var resource = StatefulTargets.class.getResourceAsStream("/META-INF/rivomesh/stateful-v1.json")) {
            if (resource == null) throw new IllegalStateException("STATEFUL_V1_CATALOG_MISSING");
            var entries = new TreeMap<String, LegacyProfile>();
            for (var entry : Model.JSON.readValue(resource, LegacyProfile[].class)) {
                if (!MessageConnectors.productId(entry.product()) || entry.kind() == null
                        || (entry.catalogCapability() != null || entry.projectedSource()) && (entry.name() == null || entry.category() == null
                                || entry.logoPath() == null || !entry.logoPath().matches("/brand/connections/[a-z0-9-]{1,64}[.]png"))
                        || entries.putIfAbsent(entry.product(), entry) != null)
                    throw new IllegalStateException("STATEFUL_V1_CATALOG_INVALID");
            }
            return Map.copyOf(entries);
        } catch (IOException invalid) {
            throw new IllegalStateException("STATEFUL_V1_CATALOG_INVALID", invalid);
        }
    }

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
            if (!MessageConnectors.productId(product) || profile.kind() == null
                    || known(product) && LEGACY.get(product).kind() != profile.kind()
                    || !known(product) && (TargetProduct.legacyJdbcAlias(product) || java.util.Arrays.stream(TargetProduct.values()).anyMatch(value -> value.name().equals(product)))
                    || !MessageConnectors.productId(profile.id()))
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

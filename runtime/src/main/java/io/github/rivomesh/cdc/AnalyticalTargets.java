package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.AnalyticalReceiptVerifier;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.TaskScope;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.TreeMap;

public final class AnalyticalTargets {
    public record Entry(AnalyticalTargetProvider provider, AnalyticalTargetProvider.Profile profile,
                        MessageConnectors.Logo logo, String problem, String engineId) {
        public String logoUrl() { return MessageConnectors.logoUrl(profile.product(), logo); }
        public boolean external() { return !legacy(profile.product()); }
        public boolean providerEngine() { return profile.engine() == AnalyticalTargetProvider.Engine.PROVIDER; }

        public String indexPlansKey() {
            if (provider instanceof io.github.rivomesh.api.AnalyticalOperations operations) {
                String key = operations.legacyIndexPlansKey();
                if (key != null) return key;
            }
            var wireProfile = compatibility();
            return wireProfile == null ? "analyticalIndexPlans" : wireProfile.indexPlansKey();
        }

        public String probeLabel() {
            if (provider instanceof io.github.rivomesh.api.AnalyticalOperations operations) {
                String label = operations.legacyProbeLabel();
                if (label != null) return label;
            }
            var wireProfile = compatibility();
            return wireProfile == null || wireProfile.probeLabel() == null ? profile.product() : wireProfile.probeLabel();
        }

        private AnalyticalTargetV1.Profile compatibility() {
            return providerEngine() ? null : AnalyticalTargetV1.product(engineId);
        }
    }

    private static final Map<String,Entry> PROVIDERS = discover(ServiceLoader.load(AnalyticalTargetProvider.class));

    private AnalyticalTargets() {}

    public static Collection<Entry> entries() { return PROVIDERS.values(); }
    public static Entry find(String product) { return product == null ? null : PROVIDERS.get(product); }
    public static boolean legacy(String product) { return AnalyticalTargetV1.product(product) != null; }
    public static boolean known(String product) { return legacy(product) || find(product) != null; }
    public static boolean external(String product) { var entry = find(product); return entry != null && entry.external(); }

    public static Entry require(String product) {
        var entry = find(product);
        if (entry == null) throw new IllegalArgumentException("ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED");
        if (entry.problem() != null) throw new IllegalArgumentException(entry.problem());
        return entry;
    }

    public static io.github.rivomesh.api.AnalyticalOperations operations(String product) {
        if (!(require(product).provider() instanceof io.github.rivomesh.api.AnalyticalOperations operations))
            throw new IllegalArgumentException("ANALYTICAL_OPERATIONS_UNSUPPORTED");
        return operations;
    }

    private static Map<String,Entry> discover(Iterable<AnalyticalTargetProvider> providers) {
        var entries = new TreeMap<String,Entry>();
        for (var provider : providers) {
            var profile = provider.profile();
            String id = profile.product();
            if (!MessageConnectors.productId(id)
                    || MessageConnectors.find(id) != null || JdbcTargets.find(id) != null
                    || (!id.equals(profile.engine().name())
                        && (TargetProduct.legacyJdbcAlias(id) || Arrays.stream(TargetProduct.values()).anyMatch(product -> product.name().equals(id) || product.wireId().equals(id)))))
                throw new IllegalStateException("ANALYTICAL_TARGET_PRODUCT_RESERVED " + id);
            String engineId = provider.engineId();
            boolean providedEngine = profile.engine() == AnalyticalTargetProvider.Engine.PROVIDER;
            if (!MessageConnectors.productId(engineId)
                    || providedEngine && (legacy(id) || legacy(engineId))
                    || !providedEngine && !profile.engine().name().equals(engineId))
                throw new IllegalStateException("ANALYTICAL_TARGET_DESCRIPTOR_INVALID");
            var options = new HashSet<String>();
            for (var option : profile.options()) {
                if (!MessageConnectors.validOptionKey(option.key()) || !options.add(option.key()))
                    throw new IllegalStateException("ANALYTICAL_TARGET_DESCRIPTOR_INVALID");
            }
            String problem = ConnectorProtocol.SPI.supports(provider.spiVersion())
                    ? null : "CONNECTOR_SPI_VERSION_UNSUPPORTED";
            var pairing = problem == null ? provider.taskPairing() : null;
            if (pairing != null && (!pairing.externalJournalProducts().isEmpty()
                    || pairing.modes().contains(TaskScope.Mode.INCREMENTAL_ONLY)))
                throw new IllegalStateException("ANALYTICAL_TARGET_DESCRIPTOR_INVALID");
            var entry = new Entry(provider, profile, MessageConnectors.loadLogo(provider, profile.logoResource()), problem, engineId);
            var previous = entries.putIfAbsent(id, entry);
            if (previous != null)
                throw new IllegalStateException("ANALYTICAL_TARGET_DUPLICATE_PRODUCT " + id + " "
                        + previous.provider().getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(entries);
    }

    public static io.github.rivomesh.api.AnalyticalCatalog.Provider catalog(String product) {
        var entry = find(product);
        return entry == null || entry.problem() != null ? null
                : entry.provider() instanceof io.github.rivomesh.api.AnalyticalCatalog.Provider provider ? provider : null;
    }

    public static io.github.rivomesh.api.AnalyticalSqlSession.Provider sqlSession(String product) {
        if (!(require(product).provider() instanceof io.github.rivomesh.api.AnalyticalSqlSession.Provider provider))
            throw new IllegalArgumentException("ANALYTICAL_WORKSPACE_UNSUPPORTED");
        return provider;
    }

    public static Map<String,Object> describe(Entry entry) {
        var result = new java.util.LinkedHashMap<String, Object>();
        result.put("name", entry.profile().name());
        result.put("profile", entry.profile().id());
        result.put("engine", entry.engineId());
        result.put("logo", Objects.toString(entry.logoUrl(), ""));
        result.put("options", entry.profile().options());
        result.put("external", entry.external());
        result.put("available", entry.problem() == null);
        if (entry.problem() == null) {
            var wizard = entry.provider().consoleWizard();
            String endpoint = wizard == null ? entry.provider().endpointExample() : wizard.endpointExample();
            if (wizard != null) result.put("wizard", wizard);
            if (endpoint != null) result.put("endpointExample", endpoint);
            result.put("receiptReview", supportsReceiptReview(entry));
            TargetPairings.describe(result, entry.provider().taskPairing());
        }
        return Map.copyOf(result);
    }

    public static Map<String,Object> probe(String product, AnalyticalTargetProvider.Settings settings) throws Exception {
        try { return require(product).provider().probe(settings); }
        catch (LinkageError unavailable) { throw missingDependency(unavailable); }
    }

    public static ConfirmedPublisher open(String product, AnalyticalTargetProvider.Settings settings) throws Exception {
        try { return require(product).provider().open(settings); }
        catch (LinkageError unavailable) { throw missingDependency(unavailable); }
    }

    public static boolean supportsReceiptReview(Entry entry) {
        return entry.problem() == null && entry.provider() instanceof AnalyticalReceiptVerifier
                && (!(entry.provider() instanceof io.github.rivomesh.api.AnalyticalOperations operations)
                    || operations.supportsPrecedingCommit());
    }

    public static void verifyPrecedingCommit(String product, AnalyticalTargetProvider.Settings settings,
                                             AnalyticalReceiptVerifier.PrecedingCommit commit) throws Exception {
        var entry = require(product);
        if (!(entry.provider() instanceof AnalyticalReceiptVerifier verifier))
            throw new IllegalArgumentException("DESTINATION_RECEIPT_TARGET_UNSUPPORTED");
        try { verifier.verifyPrecedingCommit(settings, commit); }
        catch (LinkageError unavailable) { throw missingDependency(unavailable); }
    }

    private static SyncFailure missingDependency(LinkageError error) {
        return new SyncFailure("ANALYTICAL_TARGET_DEPENDENCY_UNAVAILABLE", "MESSAGE_PUBLICATION", false,
                "The installed analytical connector needs a compatible dependency", error, null, 0, null);
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.AnalyticalReceiptVerifier;
import io.github.rivomesh.api.AnalyticalTargetProvider;
import io.github.rivomesh.api.ConnectorProtocol;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.TreeMap;

public final class AnalyticalTargets {
    public record Entry(AnalyticalTargetProvider provider, AnalyticalTargetProvider.Profile profile,
                        MessageConnectors.Logo logo, String problem) {
        public TargetProduct engine() { return TargetProduct.valueOf(profile.engine().name()); }
        public String logoUrl() { return MessageConnectors.logoUrl(profile.product(), logo); }
        public boolean external() { return !profile.product().equals(engine().name()); }
    }

    private static final Map<String,Entry> PROVIDERS = discover(ServiceLoader.load(AnalyticalTargetProvider.class));

    private AnalyticalTargets() {}

    public static Collection<Entry> entries() { return PROVIDERS.values(); }
    public static Entry find(String product) { return product == null ? null : PROVIDERS.get(product); }
    public static boolean external(String product) { var entry = find(product); return entry != null && entry.external(); }

    public static Entry require(String product) {
        var entry = find(product);
        if (entry == null) throw new IllegalArgumentException("ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED");
        if (entry.problem() != null) throw new IllegalArgumentException(entry.problem());
        return entry;
    }

    private static Map<String,Entry> discover(Iterable<AnalyticalTargetProvider> providers) {
        var entries = new TreeMap<String,Entry>();
        for (var provider : providers) {
            var profile = provider.profile();
            String id = profile.product();
            if (!MessageConnectors.productId(id)
                    || MessageConnectors.find(id) != null || JdbcTargets.find(id) != null
                    || (!id.equals(profile.engine().name())
                        && Arrays.stream(TargetProduct.values()).anyMatch(product -> product.name().equals(id))))
                throw new IllegalStateException("ANALYTICAL_TARGET_PRODUCT_RESERVED " + id);
            var options = new HashSet<String>();
            for (var option : profile.options()) {
                if (!MessageConnectors.validOptionKey(option.key()) || !options.add(option.key()))
                    throw new IllegalStateException("ANALYTICAL_TARGET_DESCRIPTOR_INVALID");
            }
            String problem = ConnectorProtocol.SPI.supports(provider.spiVersion())
                    ? null : "CONNECTOR_SPI_VERSION_UNSUPPORTED";
            var entry = new Entry(provider, profile, MessageConnectors.loadLogo(provider, profile.logoResource()), problem);
            var previous = entries.putIfAbsent(id, entry);
            if (previous != null)
                throw new IllegalStateException("ANALYTICAL_TARGET_DUPLICATE_PRODUCT " + id + " "
                        + previous.provider().getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(entries);
    }

    public static Map<String,Object> describe(Entry entry) {
        return Map.of("name", entry.profile().name(), "profile", entry.profile().id(), "engine", entry.profile().engine().name(),
                "logo", Objects.toString(entry.logoUrl(), ""), "options", entry.profile().options(),
                "external", entry.external(), "available", entry.problem() == null);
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
        return entry.problem() == null && entry.provider() instanceof AnalyticalReceiptVerifier;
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

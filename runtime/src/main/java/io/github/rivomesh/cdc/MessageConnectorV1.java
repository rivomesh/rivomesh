package io.github.rivomesh.cdc;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Stable product identifiers and presentation for message profiles declared before the connector SPI. */
public final class MessageConnectorV1 {
    public record Product(String id, boolean providerCatalog, String name, String website, String logoPath, Source source, Destination destination, DestinationReview destinationReview) {}

    public record Source(String group, String invalidCode, String probeCapability,
                         String catalogCapability, Map<String, String> fingerprint,
                         String optionsMismatchCode, String resourceName, int maxResources, String connectionOptionsCode,
                         String consumerOption, boolean pagedCatalog) {
        public Source { fingerprint = Map.copyOf(fingerprint); }
        public boolean fallbackEndpoints() { return fingerprint.containsKey("endpoints"); }
    }

    public record Destination(List<String> schemes, boolean tokenWithoutUsername, boolean retainedReview,
                              boolean offlineAppend, String noticeSuffix, boolean implicitSink, boolean singleLog,
                              boolean fingerprintReplicas, String streamClaimPrefix, String localAppendErrorPrefix,
                              Map<String, String> localAppendActions) {
        public Destination {
            schemes = List.copyOf(schemes);
            localAppendActions = localAppendActions == null ? Map.of() : Map.copyOf(localAppendActions);
        }
        public boolean localAppend() { return localAppendErrorPrefix != null; }
        public String localAppendCode(String suffix) { return localAppendErrorPrefix + "_" + suffix; }
        public String connectionPrefix() {
            return String.join("|", schemes.stream().map(value -> value + "://").toList());
        }
    }

    public record DestinationReview(String codePrefix, String destinationName, String namespaceName,
                                    String requireCommandsCode, String changeRouteCode, Map<String, String> actions) {
        public DestinationReview { actions = Map.copyOf(actions); }
        public String code(String suffix) { return codePrefix + "_" + suffix; }
        public String action(String code) {
            return code.startsWith(codePrefix + "_") ? actions.get(code.substring(codePrefix.length() + 1)) : null;
        }
    }

    private static final Map<String, Product> PRODUCTS = load();

    private MessageConnectorV1() {}

    public static boolean known(String id) { return id != null && PRODUCTS.containsKey(id); }

    public static Product product(String id) { return known(id) ? PRODUCTS.get(id) : null; }

    public static Source source(String productId) {
        var product = product(productId);
        return product == null ? null : product.source();
    }

    public static Destination destination(String productId) {
        var product = product(productId);
        return product == null ? null : product.destination();
    }

    public static boolean tokenWithoutUsername(String productId) {
        var destination = destination(productId);
        return destination != null && destination.tokenWithoutUsername();
    }

    public static boolean retainedReview(String productId) {
        var destination = destination(productId);
        return destination != null && destination.retainedReview();
    }

    public static boolean offlineAppend(String productId) {
        var destination = destination(productId);
        return destination != null && destination.offlineAppend();
    }

    public static String localAppendCode(String product, String suffix) {
        var profile = destination(product);
        if (profile != null && profile.localAppend()) return profile.localAppendCode(suffix);
        return providerCatalogProducts().stream().map(MessageConnectorV1::destination)
                .filter(candidate -> candidate != null && candidate.localAppend()).findFirst()
                .map(candidate -> candidate.localAppendCode(suffix)).orElse("TARGET_ADDITION_LOCAL_MESSAGE_" + suffix);
    }

    public static String localAppendAction(String code) {
        for (var product : providerCatalogProducts()) {
            var profile = destination(product);
            if (profile == null || !profile.localAppend() || !code.startsWith(profile.localAppendErrorPrefix() + "_")) continue;
            return profile.localAppendActions().get(code.substring(profile.localAppendErrorPrefix().length() + 1));
        }
        return null;
    }

    public static DestinationReview destinationReview(String productId) {
        var product = product(productId);
        return product == null ? null : product.destinationReview();
    }

    public static Source sourceGroup(String group) {
        return PRODUCTS.values().stream().map(Product::source).filter(java.util.Objects::nonNull)
                .filter(profile -> profile.group().equals(group)).findFirst().orElse(null);
    }

    public static List<String> sourceGroups() {
        return PRODUCTS.values().stream().map(Product::source).filter(java.util.Objects::nonNull)
                .map(Source::group).sorted().toList();
    }

    public static List<String> providerCatalogProducts() {
        return PRODUCTS.values().stream().filter(Product::providerCatalog).map(Product::id).sorted().toList();
    }

    public static MessageConnectors.Logo logoAt(String path) {
        for (var product : PRODUCTS.values()) {
            if (!path.equals(product.logoPath())) continue;
            var connector = MessageConnectors.find(product.id());
            if (connector != null) return connector.logo();
        }
        return null;
    }

    private static Map<String, Product> load() {
        try (var input = MessageConnectorV1.class.getResourceAsStream("/META-INF/rivomesh/message-connector-v1.json")) {
            if (input == null) throw new IllegalStateException("MESSAGE_CONNECTOR_V1_CATALOG_MISSING");
            var products = new TreeMap<String, Product>();
            for (var product : Model.JSON.readValue(input, Product[].class)) {
                if (product.id() == null || !product.id().matches("[A-Z][A-Z0-9_]{0,31}")
                        || product.logoPath() != null && !product.logoPath().matches("/brand/connections/[a-z0-9-]{1,64}[.]png")
                        || products.putIfAbsent(product.id(), product) != null)
                    throw new IllegalStateException("MESSAGE_CONNECTOR_V1_CATALOG_INVALID");
            }
            return Map.copyOf(products);
        } catch (IOException invalid) {
            throw new IllegalStateException("MESSAGE_CONNECTOR_V1_CATALOG_INVALID", invalid);
        }
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;
import io.github.rivomesh.api.JdbcTargetMaintenance.ReferentialAction;

import java.io.IOException;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Stable V1 target IDs and their shared engine. Reading V1 metadata requires no installed module. */
final class JdbcTargetV1 {
    record Profile(String product, JdbcTargetProvider.Engine engine, String runtimeEngine, String endpointExample,
                   List<String> observationTimeouts, Set<RecoveryCapability> engineRecovery,
                   Set<RecoveryCapability> productRecovery, Map<String, ReferentialAction> referentialActions,
                   JdbcTargetProvider.Wizard wizard, boolean legacyEndpoint, String fingerprintProduct,
                   boolean incrementalBaseline, Set<String> aliases, String legacyDriver,
                   boolean requiresNativeReceipt, boolean legacyBusinessCatalog, boolean requiresLegacyIncrementalReceipt,
                   boolean probesLegacyPairing, boolean catalogCompatibilityFamily, boolean internalOnly) {
        TargetProduct type() { return TargetProduct.valueOf(runtimeEngine); }

        Map<String, String> observationProperties(int timeoutMillis) {
            String seconds = Long.toString(Math.max(1, (timeoutMillis + 999L) / 1000L));
            var properties = new HashMap<String, String>();
            observationTimeouts.forEach(key -> properties.put(key, seconds));
            return Map.copyOf(properties);
        }
    }

    private record Catalog(Map<String, Profile> products, Map<JdbcTargetProvider.Engine, Profile> engines,
                           Map<String, Profile> runtimeTypes, Map<String, String> aliases) {}

    private static final Catalog CATALOG = read();

    private JdbcTargetV1() {}

    static Profile product(String product) { return product == null ? null : CATALOG.products().get(product); }
    static Profile engine(JdbcTargetProvider.Engine engine) { return engine == null ? null : CATALOG.engines().get(engine); }
    static Profile runtimeType(String type) { return CATALOG.runtimeTypes().get(type); }
    static String canonicalName(String name) { return name == null ? null : CATALOG.aliases().getOrDefault(name, name); }

    private static Catalog read() {
        try (var resource = JdbcTargetV1.class.getResourceAsStream("/META-INF/rivomesh/jdbc-target-v1.json")) {
            if (resource == null) throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_MISSING");
            var products = new HashMap<String, Profile>();
            var engines = new EnumMap<JdbcTargetProvider.Engine, Profile>(JdbcTargetProvider.Engine.class);
            var runtimeTypes = new HashMap<String, Profile>();
            var aliases = new HashMap<String, String>();
            for (var profile : Codec.JSON.readValue(resource, Profile[].class)) {
                if (profile.product() == null || !profile.product().matches("[A-Z][A-Z0-9_]{1,31}")
                        || profile.runtimeEngine() == null
                        || products.putIfAbsent(profile.product(), profile) != null
                        || runtimeTypes.putIfAbsent(profile.runtimeEngine(), profile) != null)
                    throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_INVALID");
                if (profile.legacyEndpoint()) {
                    if (profile.engine() != null || !MessageConnectors.productId(profile.fingerprintProduct()))
                        throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_INVALID");
                } else if (profile.engine() != null) {
                    if (profile.observationTimeouts() == null || profile.engineRecovery() == null
                            || profile.productRecovery() == null || profile.referentialActions() == null
                            || engines.putIfAbsent(profile.engine(), profile) != null)
                        throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_INVALID");
                } else if ((profile.legacyDriver() == null) != profile.internalOnly()) {
                    throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_INVALID");
                }
                if (profile.aliases() == null) continue;
                for (String alias : profile.aliases()) {
                    if (!MessageConnectors.productId(alias) || aliases.putIfAbsent(alias, profile.product()) != null)
                        throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_INVALID");
                }
            }
            if (aliases.keySet().stream().anyMatch(products::containsKey))
                throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_INVALID");
            return new Catalog(Map.copyOf(products), Map.copyOf(engines), Map.copyOf(runtimeTypes), Map.copyOf(aliases));
        } catch (IOException invalid) {
            throw new IllegalStateException("JDBC_TARGET_V1_CATALOG_INVALID", invalid);
        }
    }
}

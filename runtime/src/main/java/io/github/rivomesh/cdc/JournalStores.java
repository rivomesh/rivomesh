package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PgCompatibleJournalObjects;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcJournalDialect;
import io.github.rivomesh.api.JournalStoreProvider;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;

/** Journal profiles are independent of the same database's target and source roles. */
public final class JournalStores {
    private JournalStores() {}

    record LegacyStore(String product, boolean providerRequired, boolean defaultExternal, boolean sqlDialect, MigrationProfile migration,
                       JournalStoreProvider.TargetMaintenance targetMaintenance) {}

    public record MigrationProfile(String command, String action, String diagnosticPrefix, boolean configureLockTimeout,
                                   boolean offlineLayout) {
        public String code(String suffix) { return diagnosticPrefix + "_" + suffix; }
    }

    private static final class Compatibility {
        private static final Map<String, LegacyStore> stores = load();
        private static final Set<String> legacyFailureTables = loadLegacyFailureTables();
        private static final LegacyStore defaultStore = defaultStore();

        private static LegacyStore defaultStore() {
            var defaults = stores.values().stream().filter(LegacyStore::defaultExternal).toList();
            if (defaults.size() != 1 || !defaults.getFirst().providerRequired() || defaults.getFirst().migration() == null)
                throw new IllegalStateException("JOURNAL_STORE_COMPATIBILITY_INVALID");
            return defaults.getFirst();
        }

        private static Set<String> loadLegacyFailureTables() {
            try (var data = JournalStores.class.getResourceAsStream("/META-INF/rivomesh/journal-failure-evidence-v1.json")) {
                if (data == null) throw new IllegalStateException("JOURNAL_STORE_COMPATIBILITY_MISSING");
                var tables = Set.of(Codec.JSON.readValue(data, String[].class));
                if (tables.stream().anyMatch(name -> !name.matches("[a-z][a-z0-9_]{0,44}")))
                    throw new IllegalStateException("JOURNAL_STORE_COMPATIBILITY_INVALID");
                return tables;
            } catch (IOException | NullPointerException invalid) {
                throw new IllegalStateException("JOURNAL_STORE_COMPATIBILITY_INVALID", invalid);
            }
        }

        private static Map<String, LegacyStore> load() {
            try (var data = JournalStores.class.getResourceAsStream("/META-INF/rivomesh/journal-store-v1.json")) {
                if (data == null) throw new IllegalStateException("JOURNAL_STORE_COMPATIBILITY_MISSING");
                var stores = new TreeMap<String, LegacyStore>();
                for (var store : Arrays.asList(Codec.JSON.readValue(data, LegacyStore[].class))) {
                    var migration = store.migration();
                    if (!MessageConnectors.productId(store.product())
                            || migration == null && !store.providerRequired() && !store.sqlDialect()
                            || migration != null && (!migration.command().matches("migrate-[a-z0-9-]{1,60}")
                            || !migration.action().matches("[A-Z][A-Z0-9_]{1,63}")
                            || !migration.diagnosticPrefix().matches("[A-Z][A-Z0-9_]{1,63}"))
                            || stores.putIfAbsent(store.product(), store) != null)
                        throw new IllegalStateException("JOURNAL_STORE_COMPATIBILITY_INVALID");
                }
                return Map.copyOf(stores);
            } catch (IOException | NullPointerException invalid) {
                throw new IllegalStateException("JOURNAL_STORE_COMPATIBILITY_INVALID", invalid);
            }
        }
    }

    private static final class Installed {
        private static final Map<String, JournalStoreProvider> providers = load();
    }

    private static Map<String, JournalStoreProvider> load() {
        var providers = new TreeMap<String, JournalStoreProvider>();
        for (var provider : ServiceLoader.load(JournalStoreProvider.class)) {
            var profile = provider.profile();
            ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
            if (profile == null || !MessageConnectors.productId(profile.product())
                    || profile.id() == null || profile.id().isBlank())
                throw new IllegalStateException("JOURNAL_STORE_DESCRIPTOR_INVALID");
            var previous = providers.putIfAbsent(profile.product(), provider);
            if (previous != null)
                throw new IllegalStateException("DUPLICATE_JOURNAL_STORE_PROVIDER " + profile.product() + " "
                        + previous.getClass().getName() + " " + provider.getClass().getName());
        }
        return Map.copyOf(providers);
    }

    private static final class OfflineLayouts {
        private static final Map<String, JournalStoreProvider.OfflineLayout> INSTALLED = load();

        private static Map<String, JournalStoreProvider.OfflineLayout> load() {
            var layouts = new TreeMap<String, JournalStoreProvider.OfflineLayout>();
            for (var layout : ServiceLoader.load(JournalStoreProvider.OfflineLayout.class)) {
                var profile = migration(layout.product());
                if (profile == null || !profile.offlineLayout() || layout.driver() == null || layout.driver().isBlank()
                        || layouts.putIfAbsent(layout.product(), layout) != null)
                    throw new IllegalStateException("JOURNAL_OFFLINE_LAYOUT_INVALID");
            }
            return Map.copyOf(layouts);
        }
    }

    static JournalStoreProvider.OfflineLayout offlineLayout(String product) {
        return product == null ? null : OfflineLayouts.INSTALLED.get(product);
    }

    static JournalStoreProvider.OfflineLayout currentWireLayout(String driver) {
        return OfflineLayouts.INSTALLED.values().stream().filter(layout -> layout.driver().equals(driver))
                .findFirst().orElse(null);
    }

    private static final class LegacyCatalogs {
        private static final Map<String, JournalStoreProvider.LegacyCatalog> INSTALLED =
                ServiceLoader.load(JournalStoreProvider.LegacyCatalog.class).stream().map(ServiceLoader.Provider::get)
                        .collect(java.util.stream.Collectors.toUnmodifiableMap(JournalStoreProvider.LegacyCatalog::driver,
                                catalog -> catalog));
    }

    static JournalStoreProvider.LegacyCatalog legacyCatalog(String driver) {
        return driver == null ? null : LegacyCatalogs.INSTALLED.get(driver);
    }

    static JournalStoreProvider.LegacyCatalog legacyCatalogForMetadata(String name) {
        var matching = LegacyCatalogs.INSTALLED.values().stream().filter(catalog -> catalog.matchesMetadata(name)).toList();
        if (matching.size() > 1) throw new IllegalStateException("JOURNAL_LEGACY_CATALOG_AMBIGUOUS");
        return matching.isEmpty() ? null : matching.getFirst();
    }

    static java.util.stream.Stream<String> retainedCatalogObjects() {
        return LegacyCatalogs.INSTALLED.values().stream().flatMap(catalog -> catalog.retainedObjects().stream());
    }

    public static JournalStoreProvider.PlacementProbe legacyPlacementProbe(String product) {
        if (product == null) return null;
        var matching = LegacyCatalogs.INSTALLED.values().stream().map(catalog -> catalog.placementProbe(product))
                .filter(java.util.Objects::nonNull).toList();
        if (matching.size() > 1) throw new IllegalStateException("JOURNAL_PLACEMENT_PROFILE_AMBIGUOUS");
        return matching.isEmpty() ? null : matching.getFirst();
    }

    static boolean isCatalogDuplicate(java.sql.SQLException failure) {
        return LegacyCatalogs.INSTALLED.values().stream().anyMatch(catalog -> catalog.duplicate(failure));
    }

    private static final class SqlDialects {
        private static final Map<String, JdbcJournalDialect> INSTALLED = load();

        private static Map<String, JdbcJournalDialect> load() {
            var dialects = new TreeMap<String, JdbcJournalDialect>();
            for (var provider : ServiceLoader.load(JdbcJournalDialect.class)) {
                ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
                if (!MessageConnectors.productId(provider.product()) || dialects.putIfAbsent(provider.product(), provider) != null)
                    throw new IllegalStateException("JOURNAL_SQL_DIALECT_INVALID");
            }
            return Map.copyOf(dialects);
        }
    }

    static JdbcJournalDialect sqlDialect(String product) {
        if (!hasSqlDialect(product)) return null;
        var dialect = SqlDialects.INSTALLED.get(product);
        if (dialect == null) throw new IllegalArgumentException("JOURNAL_STORE_PROVIDER_NOT_INSTALLED");
        return dialect;
    }

    static JdbcJournalDialect legacySqlDialect(String driver) {
        return SqlDialects.INSTALLED.values().stream()
                .filter(dialect -> driver != null && driver.equals(dialect.legacyDriver()))
                .findFirst().orElse(null);
    }

    public static void validateNamespace(String product, String namespace, String username) {
        var dialect = sqlDialect(product);
        if (dialect != null) dialect.validateNamespace(namespace, username);
    }

    public static boolean missingCatalogNamespace(String driver, java.sql.SQLException failure) {
        var dialect = legacyCatalog(driver);
        return dialect != null && dialect.missingNamespace(failure);
    }

    public static boolean missingSqlTable(String product, java.sql.SQLException failure) {
        var dialect = sqlDialect(product);
        return dialect != null && dialect.missingTable(failure);
    }

    public static Map<String, JournalStoreProvider> entries() { return Installed.providers; }

    public static JournalStoreProvider find(String product) {
        return product == null ? null : entries().get(product);
    }

    public static boolean hasProfile(String product) {
        return product != null && (find(product) != null || requiresProvider(product));
    }

    public static boolean hasSqlDialect(String product) {
        var profile = product == null ? null : Compatibility.stores.get(product);
        return profile != null && profile.sqlDialect();
    }

    public static boolean requiresProvider(String product) {
        var stored = product == null ? null : Compatibility.stores.get(product);
        return stored != null && stored.providerRequired();
    }

    public static JournalStoreProvider provider(String product) {
        return requiresProvider(product) ? require(product) : find(product);
    }

    static JournalStoreProvider.ObjectMigration objectMigration(String product) {
        var store = provider(product);
        if (store != null) return store.objectMigration();
        var profile = migration(product);
        return profile == null || profile.offlineLayout() ? null : PgCompatibleJournalObjects.INSTANCE;
    }

    public static JournalStoreProvider.ConnectionProfile connectionProfile(String product) {
        var provider = find(product);
        return provider == null ? null : provider.connectionProfile();
    }

    public static boolean externalProduct(String product) {
        if (find(product) == null || JdbcVendorProfiles.legacy(product) || TargetProduct.legacyJdbcAlias(product)) return false;
        String canonical = TargetProduct.canonicalName(product);
        return Arrays.stream(TargetProduct.values()).noneMatch(known -> known.name().equals(canonical)
                || known.wireId().equals(canonical));
    }

    public static boolean supportsExternalConnection(String product) {
        var provider = find(product);
        return provider != null && externalConnection(provider.connectionProfile()) && provider.transactionDialect() != null;
    }

    public static JournalStoreProvider.ConnectionProfile requireExternalConnection(String product) {
        var provider = require(product);
        var connection = provider.connectionProfile();
        if (!externalConnection(connection))
            throw new IllegalArgumentException("JOURNAL_CONNECTION_PROFILE_UNAVAILABLE");
        if (provider.transactionDialect() == null)
            throw new IllegalArgumentException("JOURNAL_TRANSACTION_DIALECT_UNAVAILABLE");
        return connection;
    }

    private static boolean externalConnection(JournalStoreProvider.ConnectionProfile connection) {
        return connection != null && connection.driver() != null && !connection.driver().isBlank()
                && connection.endpointPrefix() != null && connection.endpointPrefix().startsWith("jdbc:")
                && connection.endpointPrefix().length() > "jdbc:".length();
    }

    public static boolean supportsFeature(String product, JournalStoreProvider.Feature feature) {
        var store = provider(product);
        return store != null && store.features().contains(feature);
    }

    public static boolean supportsTargetMaintenance(PipelineConfig.Storage journal, String targetProduct,
                                                    JournalStoreProvider.Maintenance operation) {
        if (!"EXTERNAL".equals(journal.mode)) return false;
        var store = find(journal.productId());
        var target = JdbcTargets.find(targetProduct);
        if (store == null || store.transactionDialect() == null || target == null || target.problem() != null)
            return false;
        var profile = store.targetMaintenance();
        if (profile == null) {
            var legacy = Compatibility.stores.get(journal.productId());
            if (legacy != null) profile = legacy.targetMaintenance();
        }
        return profile != null && profile.operations().contains(operation)
                && profile.jdbcEngines().contains(target.engineId());
    }

    static boolean supportsColocatedSchemaRecovery(PipelineConfig.Storage journal, String targetProduct) {
        if (!supportsTargetMaintenance(journal, targetProduct, JournalStoreProvider.Maintenance.COLOCATED))
            return false;
        return find(journal.productId()).schemaRecovery() != null;
    }

    public static boolean supportsWriterAssignment(String product) {
        var provider = find(product);
        return provider != null && provider.supportsWriterAssignment();
    }

    public static MigrationProfile migration(String product) {
        var stored = product == null ? null : Compatibility.stores.get(product);
        return stored == null ? null : stored.migration();
    }

    public static MigrationProfile migrationCommand(String command) {
        return Compatibility.stores.values().stream()
                .map(LegacyStore::migration).filter(java.util.Objects::nonNull)
                .filter(profile -> profile.command().equals(command))
                .findFirst().orElse(null);
    }

    public static String migrationUsage() {
        return Compatibility.stores.values().stream().map(LegacyStore::migration)
                .filter(java.util.Objects::nonNull).map(MigrationProfile::command).distinct().sorted()
                .map(command -> command + " config.yml --confirm-offline [--shared-schema] [--rollback checkpointSha256]")
                .collect(java.util.stream.Collectors.joining("; "));
    }

    static Set<String> legacyFailureTables() { return Compatibility.legacyFailureTables; }

    public static boolean isMigrationAction(String action) {
        return Compatibility.stores.values().stream()
                .map(LegacyStore::migration).filter(java.util.Objects::nonNull)
                .anyMatch(profile -> profile.action().equals(action));
    }

    public static boolean isMigrationDiagnostic(String code) {
        if (code == null || !code.matches("[A-Z0-9_]+")) return false;
        return Compatibility.stores.values().stream()
                .map(LegacyStore::migration).filter(java.util.Objects::nonNull)
                .map(profile -> profile.diagnosticPrefix() + "_")
                .anyMatch(prefix -> code.startsWith(prefix) && code.length() > prefix.length());
    }

    public static String defaultProduct() { return Compatibility.defaultStore.product(); }

    public static MigrationProfile defaultMigration() { return Compatibility.defaultStore.migration(); }

    public static boolean supportsWriterTarget(String storageProduct, String targetProduct) {
        var store = find(storageProduct);
        return store != null && store.supportsWriterTarget(targetProduct);
    }

    public static JournalStoreProvider require(String product) {
        var provider = find(product);
        if (provider == null) throw new IllegalArgumentException("JOURNAL_STORE_PROVIDER_NOT_INSTALLED");
        return provider;
    }
}

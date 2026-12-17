package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcLegacyWriter;
import io.github.rivomesh.api.JdbcReceiptLayout;
import io.github.rivomesh.PgCatalogReceiptLayout;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcPermissionReview;
import io.github.rivomesh.api.JdbcTableCatalog;
import io.github.rivomesh.api.JdbcTargetDialect;
import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.JdbcTargetMaintenance.ReferentialAction;
import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;
import io.github.rivomesh.api.JdbcCaptureCompatibility;
import io.github.rivomesh.api.JdbcTargetProvider;
import io.github.rivomesh.api.TaskScope;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.EnumSet;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;

public final class JdbcTargets {
    public record Entry(JdbcTargetProvider provider, JdbcTargetProvider.Profile profile,
                        MessageConnectors.Logo logo, String problem) {
        public String logoUrl() { return MessageConnectors.logoUrl(profile.product(), logo); }

        public boolean providerEngine() { return profile.engine() == JdbcTargetProvider.Engine.PROVIDER; }

        public String engineId() { return providerEngine() ? provider.engineId() : profile.engine().name(); }

        public TargetProduct engine() {
            return providerEngine() ? TargetProduct.PROVIDED_JDBC : JdbcTargetV1.engine(profile.engine()).type();
        }

        public String jdbcDriver() {
            String driver = provider.jdbcDriver();
            return driver == null ? PipelineConfig.driver(engine()) : driver;
        }

        public Map<String, String> observationProperties(int timeoutMillis) {
            var properties = provider.observationProperties(timeoutMillis);
            if (properties != null) return Map.copyOf(properties);
            var legacy = JdbcTargetV1.engine(profile.engine());
            return legacy == null ? Map.of() : legacy.observationProperties(timeoutMillis);
        }

        Set<RecoveryCapability> recoveryCapabilities() {
            var declared = provider.recoveryCapabilities();
            if (declared != null) return Set.copyOf(declared);
            var legacyEngine = JdbcTargetV1.engine(profile.engine());
            if (legacyEngine == null) return Set.of();
            var features = EnumSet.noneOf(RecoveryCapability.class);
            features.addAll(legacyEngine.engineRecovery());
            var legacyProduct = JdbcTargetV1.product(profile.product());
            if (legacyProduct != null) features.addAll(legacyProduct.productRecovery());
            return features;
        }
    }

    public record Policy(Entry entry, Map<String, String> options) {
        public Policy { options = Map.copyOf(options); }

        public String type(TableSchema.Column column, String engineType) {
            return entry.provider().columnType(column, engineType, options);
        }
    }

    private static final Map<String, Entry> PROVIDERS = discover(ServiceLoader.load(JdbcTargetProvider.class));

    private JdbcTargets() {}

    private static final class LegacyWriters {
        static final Map<String, JdbcLegacyWriter> PROFILES = load();

        private static Map<String, JdbcLegacyWriter> load() {
            var profiles = new TreeMap<String, JdbcLegacyWriter>();
            for (var writer : ServiceLoader.load(JdbcLegacyWriter.class)) {
                if (profiles.putIfAbsent(writer.family(), writer) != null)
                    throw new IllegalStateException("JDBC_LEGACY_WRITER_DUPLICATED " + writer.family());
            }
            return Map.copyOf(profiles);
        }
    }

    /** Built-in V1 targets can install a writer or receipt profile without a JdbcTargetProvider. */
    public static Object legacyCatalogProvider(String product) {
        var family = LegacyJdbcFamilies.profile(product);
        if (family != null) return LegacyWriters.PROFILES.get(family.writer());
        var layout = NativeReceipts.PROFILES.get(product);
        return layout != null ? layout : legacyReceipt(product);
    }

    public static JdbcLegacyWriter legacyWriter(TargetProduct product) {
        String family = LegacyJdbcFamilies.writer(product);
        if (family == null) return null;
        var writer = LegacyWriters.PROFILES.get(family);
        if (writer == null) throw new IllegalStateException("JDBC_LEGACY_WRITER_MISSING " + family);
        return writer;
    }

    public static io.github.rivomesh.api.AnalyticalCatalog.Projection projectLegacyCatalogType(String product,
                                                                                              String nativeType) {
        var family = LegacyJdbcFamilies.profile(product);
        if (family == null) family = LegacyJdbcFamilies.defaultSource();
        var writer = family == null ? null : LegacyWriters.PROFILES.get(family.writer());
        return writer == null ? null : writer.portableProjection(nativeType);
    }

    public static Integer legacyDefaultPort(String jdbcUrl) {
        for (var writer : LegacyWriters.PROFILES.values()) {
            if (jdbcUrl.startsWith(writer.endpointPrefix())) return writer.defaultPort();
        }
        return null;
    }

    static int legacyRoutedIdentifierBytes(TargetProduct engine, String product) {
        String family = LegacyJdbcFamilies.writer(engine);
        var writer = family == null ? null : LegacyWriters.PROFILES.get(family);
        return writer == null ? 0 : writer.routedIdentifierBytes(product);
    }

    public static boolean legacyRecoveryReceipts(String product) {
        String family = LegacyJdbcFamilies.writer(LegacyJdbcFamilies.engine(product));
        var writer = family == null ? null : LegacyWriters.PROFILES.get(family);
        var tables = writer == null ? null : writer.existingTables();
        return tables != null && tables.supportsRecoveryReceipts(product);
    }

    public static JdbcLegacyWriter physicalWriter(Connection connection) throws SQLException {
        String name = connection.getMetaData().getDatabaseProductName().toLowerCase(java.util.Locale.ROOT);
        JdbcLegacyWriter result = null;
        for (var writer : LegacyWriters.PROFILES.values()) {
            if (!writer.matchesDatabaseProduct(name)) continue;
            if (result != null) throw new IllegalStateException("JDBC_LEGACY_WRITER_AMBIGUOUS");
            result = writer;
        }
        return result;
    }

    public static boolean legacyDuplicateKey(SQLException failure) {
        return LegacyWriters.PROFILES.values().stream().anyMatch(writer -> writer.duplicateKey(failure));
    }

    public static String legacyPlacementDriver(String product) {
        if (product == null) return null;
        var writers = LegacyWriters.PROFILES.values().stream().filter(writer -> writer.qualifiedPlacement(product)).toList();
        if (writers.size() > 1) throw new IllegalStateException("JDBC_PLACEMENT_PROFILE_AMBIGUOUS");
        return writers.isEmpty() ? null : writers.getFirst().driver();
    }

    static JdbcLegacyWriter.ExistingTables legacyExistingTables(TargetProduct engine) {
        var writer = legacyWriter(engine);
        return writer == null ? null : writer.existingTables();
    }

    private static final class SessionWriters {
        static final Map<String, io.github.rivomesh.api.JdbcSessionWriter> PROFILES = load();

        private static Map<String, io.github.rivomesh.api.JdbcSessionWriter> load() {
            var profiles = new TreeMap<String, io.github.rivomesh.api.JdbcSessionWriter>();
            for (var writer : ServiceLoader.load(io.github.rivomesh.api.JdbcSessionWriter.class)) {
                ConnectorProtocol.SPI.requireSupported(writer.spiVersion());
                if (!MessageConnectors.productId(writer.product()) || profiles.putIfAbsent(writer.product(), writer) != null)
                    throw new IllegalStateException("JDBC_SESSION_WRITER_INVALID " + writer.product());
            }
            return Map.copyOf(profiles);
        }
    }

    public static io.github.rivomesh.api.JdbcSessionWriter sessionWriter(TargetProduct engine, String product) {
        var writer = product == null ? null : SessionWriters.PROFILES.get(product);
        if (writer == null && engine != null && engine.usesProductSessionWriter()) {
            var profile = LegacyJdbcFamilies.profile(product);
            throw new IllegalStateException(profile != null && profile.writerUnavailable() != null
                    ? profile.writerUnavailable() : "JDBC_SESSION_WRITER_NOT_INSTALLED");
        }
        return writer;
    }

    private static final class LegacyBusinessCatalogs {
        static final Map<String, JdbcTargetProvider.LegacyBusinessCatalog> PROFILES = load();

        private static Map<String, JdbcTargetProvider.LegacyBusinessCatalog> load() {
            var profiles = new TreeMap<String, JdbcTargetProvider.LegacyBusinessCatalog>();
            for (var profile : ServiceLoader.load(JdbcTargetProvider.LegacyBusinessCatalog.class)) {
                ConnectorProtocol.SPI.requireSupported(profile.spiVersion());
                for (String product : profile.products()) {
                    if (!MessageConnectors.productId(product) || profiles.putIfAbsent(product, profile) != null)
                        throw new IllegalStateException("JDBC_LEGACY_BUSINESS_CATALOG_INVALID " + product);
                }
            }
            return Map.copyOf(profiles);
        }
    }

    static JdbcTargetProvider.LegacyBusinessCatalog legacyBusinessCatalog(String product) {
        var compatibility = JdbcTargetV1.product(product);
        if (compatibility == null || !compatibility.legacyBusinessCatalog()) return null;
        var catalog = LegacyBusinessCatalogs.PROFILES.get(product);
        if (catalog == null) throw new IllegalStateException("JDBC_LEGACY_BUSINESS_CATALOG_NOT_INSTALLED");
        return catalog;
    }

    public static boolean legacyExistingStructure(TargetProduct engine, String product) {
        var tables = legacyExistingTables(engine);
        return tables != null && tables.supportsExistingStructure(product);
    }

    public static boolean legacyVerifiedBaseline(TargetProduct engine, String product, String source) {
        var tables = legacyExistingTables(engine);
        return tables != null && tables.verifiedBaseline(product, source);
    }

    private static final class LegacyReceipts {
        static final Map<String, JdbcTargetProvider.LegacyReceiptProfile> PROFILES = load();

        private static Map<String, JdbcTargetProvider.LegacyReceiptProfile> load() {
            var entries = new TreeMap<String, JdbcTargetProvider.LegacyReceiptProfile>();
            for (var profile : ServiceLoader.load(JdbcTargetProvider.LegacyReceiptProfile.class)) {
                ConnectorProtocol.SPI.requireSupported(profile.spiVersion());
                for (String product : profile.products()) {
                    if (!MessageConnectors.productId(product))
                        throw new IllegalStateException("JDBC_LEGACY_RECEIPT_PRODUCT_INVALID");
                    if (entries.putIfAbsent(product, profile) != null)
                        throw new IllegalStateException("JDBC_LEGACY_RECEIPT_PROFILE_DUPLICATED " + product);
                }
            }
            return Map.copyOf(entries);
        }
    }

    private static final JdbcReceiptLayout MPP_RECEIPT_LAYOUT = new PgCatalogReceiptLayout(true, false);

    static JdbcReceiptLayout compatibilityReceiptLayout(TargetProduct engine, String product,
                                                        JdbcTargetProvider.LegacyReceiptProfile selected) {
        var vendor = JdbcVendorProfiles.pgTarget(product);
        if (vendor != null) return vendor.receipts();
        if (engine != null && engine.mppCatalog()) return MPP_RECEIPT_LAYOUT;
        return selected == null ? null : selected.layout();
    }

    static JdbcTargetProvider.LegacyReceiptProfile legacyReceipt(String product) {
        return product == null ? null : LegacyReceipts.PROFILES.get(product);
    }

    static JdbcTargetProvider.LegacyReceiptProfile selectedLegacyReceipt(Connection connection, String product) throws SQLException {
        var profile = legacyReceipt(product);
        return profile != null && profile.select(connection, product) ? profile : null;
    }

    private static final class NativeReceipts {
        static final Map<String, JdbcTargetProvider.NativeReceiptProfile> PROFILES = load();

        private static Map<String, JdbcTargetProvider.NativeReceiptProfile> load() {
            var profiles = new TreeMap<String, JdbcTargetProvider.NativeReceiptProfile>();
            for (var profile : ServiceLoader.load(JdbcTargetProvider.NativeReceiptProfile.class)) {
                ConnectorProtocol.SPI.requireSupported(profile.spiVersion());
                for (String product : profile.products()) {
                    if (!MessageConnectors.productId(product) || profiles.putIfAbsent(product, profile) != null)
                        throw new IllegalStateException("JDBC_NATIVE_RECEIPT_PROFILE_INVALID " + product);
                }
            }
            return Map.copyOf(profiles);
        }
    }

    public static boolean hasNativeReceiptLayout(String product) {
        return product != null && NativeReceipts.PROFILES.containsKey(product);
    }

    static JdbcTargetProvider.NativeReceiptProfile nativeReceipt(String product) {
        if (product == null) return null;
        var profile = NativeReceipts.PROFILES.get(product);
        var compatibility = JdbcTargetV1.product(product);
        if (profile == null && compatibility != null && compatibility.requiresNativeReceipt())
            throw new IllegalStateException("JDBC_NATIVE_RECEIPT_PROFILE_NOT_INSTALLED");
        return profile;
    }

    public static void validateLegacyTask(TaskScope.Target target, boolean configuredDatabaseSource) {
        var profile = NativeReceipts.PROFILES.get(target.product());
        if (profile != null) profile.validateTask(target, configuredDatabaseSource);
    }

    private static final class WriteReviews {
        static final java.util.List<io.github.rivomesh.api.JdbcWritePermissions.Provider> INSTALLED =
                java.util.ServiceLoader.load(io.github.rivomesh.api.JdbcWritePermissions.Provider.class)
                        .stream().map(java.util.ServiceLoader.Provider::get).toList();
    }

    public static io.github.rivomesh.api.JdbcWritePermissions writePermissions(String product) {
        io.github.rivomesh.api.JdbcWritePermissions result = null;
        for (var provider : WriteReviews.INSTALLED) {
            var candidate = provider.writePermissions(product);
            if (candidate == null) continue;
            if (result != null) throw new IllegalStateException("JDBC_WRITE_PERMISSION_PROFILE_DUPLICATED");
            result = candidate;
        }
        return result;
    }

    public static Collection<Entry> entries() { return PROVIDERS.values(); }
    public static Entry find(String product) { return product == null ? null : PROVIDERS.get(product); }
    public static boolean legacy(String product) {
        var profile = JdbcTargetV1.product(product);
        return profile != null && profile.engine() != null;
    }

    public static boolean external(String product) { return find(product) != null && !legacy(product); }

    public static JdbcTableCatalog tableCatalog(String product) {
        var entry = find(product);
        if (entry == null) return null;
        var catalog = entry.provider().tableCatalog();
        if (catalog != null || entry.providerEngine()) return catalog;
        var legacy = find(JdbcTargetV1.engine(entry.profile().engine()).product());
        return legacy == null || legacy == entry ? null : legacy.provider().tableCatalog();
    }

    public static JdbcPermissionReview.Target permissionReview(String product) {
        var entry = find(product);
        if (entry == null) return null;
        var review = entry.provider().permissionReview();
        if (review != null || entry.providerEngine()) return review;
        var legacy = find(JdbcTargetV1.engine(entry.profile().engine()).product());
        return legacy == null ? null : legacy.provider().permissionReview();
    }

    @FunctionalInterface
    interface ReceiptServerCheck {
        boolean matches(Connection connection) throws SQLException;
    }

    record ReceiptMigration(String family, JdbcReceiptLayout layout, ReceiptServerCheck serverCheck) {}

    static ReceiptMigration receiptMigration(PipelineConfig.Target target) {
        String product = target.productId();
        var entry = find(product);
        if (entry != null && entry.problem() == null) {
            var maintenance = entry.provider().maintenance();
            var dialect = dialect(target);
            if (maintenance != null && dialect != null) {
                var layout = receiptMigrationLayout(maintenance);
                if (layout != null) {
                    var family = entry.provider().receiptMigrationFamily();
                    String key = family == null ? "product:" + product : entry.engineId() + ":" + family;
                    return new ReceiptMigration(key, layout, dialect::matchesSharedDdlServer);
                }
            }
        }
        var vendor = JdbcVendorProfiles.find(product);
        if (vendor != null && vendor.pgTarget() != null)
            return new ReceiptMigration("legacy:" + product, vendor.pgTarget().receipts(), connection -> {
                vendor.checkWriter(connection);
                return true;
            });
        var legacy = legacyReceipt(product);
        if (legacy == null) return null;
        return new ReceiptMigration("legacy:" + legacy.family(), legacy.layout(),
                connection -> legacy.matchesMigrationServer(connection, product));
    }

    private static JdbcReceiptLayout receiptMigrationLayout(JdbcTargetMaintenance maintenance) {
        try {
            return maintenance.receiptLayout();
        } catch (UnsupportedOperationException unsupported) {
            return null;
        }
    }

    public static boolean supportsRowRepair(String product) {
        if (legacyRecoveryReceipts(product)) return true;
        var entry = find(product);
        if (entry == null || entry.problem() != null) return false;
        var dialect = dialect(entry.engine(), new Policy(entry, Map.of()));
        return dialect != null && dialect.supportsRecoveryReceipts();
    }

    public static boolean supportsFailureReview(String product) {
        if (legacyRecoveryReceipts(product)) return true;
        var entry = find(product);
        if (entry == null || entry.problem() != null) return false;
        var dialect = dialect(entry.engine(), new Policy(entry, Map.of()));
        return dialect != null && dialect.supportsFailureReview();
    }

    private static JdbcTargetProvider.Wizard wizard(Entry entry) {
        var declared = entry.provider().wizard();
        if (declared != null) return declared;
        var legacy = JdbcTargetV1.product(entry.profile().product());
        return legacy == null ? null : legacy.wizard();
    }

    public static boolean supportsVerifiedBaselineFrom(String product, String source) {
        if (!supportsRecovery(product, RecoveryCapability.VERIFIED_BASELINE)) return false;
        var entry = require(product);
        var controls = wizard(entry);
        return controls != null && controls.baselineSources().contains(source);
    }

    private static final List<JdbcCaptureCompatibility> CAPTURE_COMPATIBILITY = ServiceLoader.load(JdbcCaptureCompatibility.class)
            .stream().map(ServiceLoader.Provider::get)
            .peek(provider -> ConnectorProtocol.SPI.requireSupported(provider.spiVersion())).toList();

    private static JdbcTargetProvider.Wizard legacyWizard(Entry entry) {
        var profile = JdbcTargetV1.product(entry.profile().product());
        return profile == null ? null : profile.wizard();
    }

    public static boolean supportsCapture(String product, JdbcTargetProvider.CapturePairing capture) {
        var entry = find(product);
        if (entry == null || entry.problem() != null) return false;
        if (!entry.provider().capturePairings().contains(capture)
                && CAPTURE_COMPATIBILITY.stream().noneMatch(profile -> profile.pairings(entry.provider(), legacyWizard(entry)).contains(capture))) return false;
        var task = entry.provider().taskProfile();
        if (task != null && (!task.sourceProducts().contains(capture.source()) || !task.modes().contains(capture.mode())))
            return false;
        return capture.mode() == TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL
                || supportsExistingStructure(product) && supportsRecovery(product, RecoveryCapability.VERIFIED_BASELINE);
    }

    public static boolean supportsExistingStructure(String product) {
        var entry = find(product);
        if (entry == null || entry.problem() != null) return false;
        var dialect = dialect(entry.engine(), new Policy(entry, Map.of()));
        return dialect != null && dialect.supportsExistingBusinessStructure();
    }

    public static boolean supportsRecovery(String product, RecoveryCapability feature) {
        var entry = find(product);
        if (entry == null || entry.problem() != null || !entry.recoveryCapabilities().contains(feature)) return false;
        var policy = new Policy(entry, Map.of());
        var dialect = dialect(entry.engine(), policy);
        if (dialect == null) return false;
        return switch (feature) {
            case VERIFIED_BASELINE -> dialect.supportsExistingBaseline() && maintenance(entry.engine(), policy) != null;
            case TRANSACTIONAL_SCHEMA_REPLAY -> dialect.schemaChanges() != null && maintenance(entry.engine(), policy) != null;
            case HASH_PARTITIONS, ROUTE_CUTOVER, CROSS_DATABASE_ROUTES, TARGET_ADOPTION, UNIQUE_RESTORATION ->
                    maintenance(entry.engine(), policy) != null;
            case LOCAL_CHECKPOINT_REBUILD, AUTOMATIC_FAILOVER -> true;
        };
    }

    static ReferentialAction referentialAction(String product, String value) {
        var action = ReferentialAction.fromName(value);
        if (action != ReferentialAction.UNKNOWN || value == null) return action;
        var entry = find(product);
        var legacy = entry == null ? null : JdbcTargetV1.engine(entry.profile().engine());
        return legacy == null ? action : legacy.referentialActions().getOrDefault(value, action);
    }

    static JdbcTargetDialect dialect(PipelineConfig.Target target) {
        return dialect(target.product, target.jdbcPolicy());
    }

    static JdbcTargetMaintenance.Relation receiptRelation(PipelineConfig.Target target, String role) {
        return new JdbcTargetMaintenance.Relation(target.metadataSchema, dialect(target).receiptTableName(role));
    }

    static JdbcTargetDialect dialect(TargetProduct engine, Policy requested) {
        if (requested != null) {
            var dialect = requested.entry().provider().dialect();
            if (dialect != null || requested.entry().providerEngine()) return dialect;
        }
        var entry = engine == null ? null : find(engine.wireId());
        return entry == null ? null : entry.provider().dialect();
    }

    static JdbcTargetMaintenance maintenance(TargetProduct engine, Policy requested) {
        if (requested != null) {
            var maintenance = requested.entry().provider().maintenance();
            if (maintenance != null || requested.entry().providerEngine()) return maintenance;
        }
        var entry = engine == null ? null : find(engine.wireId());
        return entry == null ? null : entry.provider().maintenance();
    }

    public static JdbcTargetMaintenance requireMaintenance(String product) {
        var maintenance = require(product).provider().maintenance();
        if (maintenance == null) throw new IllegalStateException("JDBC_TARGET_MAINTENANCE_UNSUPPORTED");
        return maintenance;
    }

    public static Entry require(String product) {
        var entry = find(product);
        if (entry == null) throw new IllegalArgumentException("JDBC_TARGET_PROVIDER_NOT_INSTALLED");
        if (entry.problem() != null) throw new IllegalArgumentException(entry.problem());
        return entry;
    }

    private static Map<String, Entry> discover(Iterable<JdbcTargetProvider> providers) {
        var entries = new TreeMap<String, Entry>();
        for (var provider : providers) {
            var profile = provider.profile();
            String product = profile.product();
            if (!MessageConnectors.productId(product) || "PROVIDED_MESSAGE".equals(product)
                    || MessageConnectors.find(product) != null)
                throw new IllegalStateException("JDBC_TARGET_PRODUCT_RESERVED " + product);
            boolean providerEngine = profile.engine() == JdbcTargetProvider.Engine.PROVIDER;
            if (!providerEngine && JdbcTargetV1.engine(profile.engine()) == null)
                throw new IllegalStateException("JDBC_TARGET_ENGINE_UNSUPPORTED");
            if (!legacy(product)) {
                if (TargetProduct.legacyJdbcAlias(product))
                    throw new IllegalStateException("JDBC_TARGET_PRODUCT_RESERVED " + product);
                for (var existing : TargetProduct.values()) {
                    if (existing.name().equals(product))
                        throw new IllegalStateException("JDBC_TARGET_PRODUCT_RESERVED " + product);
                }
            }
            var options = new HashSet<String>();
            for (var option : profile.options()) {
                if (!MessageConnectors.validOptionKey(option.key()) || !options.add(option.key()))
                    throw new IllegalStateException("JDBC_TARGET_DESCRIPTOR_INVALID");
            }
            String problem = ConnectorProtocol.SPI.supports(provider.spiVersion())
                    ? null : "CONNECTOR_SPI_VERSION_UNSUPPORTED";
            if (problem == null) validateProfile(provider, providerEngine, product);
            var entry = new Entry(provider, profile, MessageConnectors.loadLogo(provider, profile.logoResource()), problem);
            var previous = entries.putIfAbsent(product, entry);
            if (previous != null)
                throw new IllegalStateException("JDBC_TARGET_DUPLICATE_PRODUCT " + product + " "
                        + previous.provider().getClass().getName() + " " + provider.getClass().getName());
        }
        var availableEngines = EnumSet.noneOf(JdbcTargetProvider.Engine.class);
        for (var entry : entries.values()) {
            var legacy = JdbcTargetV1.engine(entry.profile().engine());
            if (entry.problem() == null && legacy != null && legacy.product().equals(entry.profile().product())
                    && entry.provider().dialect() != null)
                availableEngines.add(entry.profile().engine());
        }
        entries.replaceAll((product, entry) -> entry.problem() == null && !entry.providerEngine() && !legacy(product)
                && entry.provider().dialect() == null && !availableEngines.contains(entry.profile().engine())
                ? new Entry(entry.provider(), entry.profile(), entry.logo(), "JDBC_TARGET_ENGINE_PROVIDER_NOT_INSTALLED")
                : entry);
        return Map.copyOf(entries);
    }

    private static void validateProfile(JdbcTargetProvider provider, boolean providerEngine, String product) {
        TaskScope.Pairing task;
        try {
            task = provider.taskPairing();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException("JDBC_TARGET_TASK_PROFILE_INVALID", invalid);
        }
        if (task != null) {
            var recovery = provider.recoveryCapabilities();
            boolean verifiesBaseline = recovery != null && recovery.contains(RecoveryCapability.VERIFIED_BASELINE);
            if (task.modes().contains(TaskScope.Mode.INCREMENTAL_ONLY) && !verifiesBaseline)
                throw new IllegalStateException("JDBC_TARGET_TASK_PROFILE_INVALID");
        }
        if (!providerEngine) return;
        String engine = provider.engineId();
        var dialect = provider.dialect();
        if (legacy(product) || engine == null || !engine.matches("[A-Z][A-Z0-9_]{0,63}")
                || EnumSet.allOf(JdbcTargetProvider.Engine.class).stream().anyMatch(reserved -> reserved.name().equals(engine))
                || provider.jdbcDriver() == null || provider.jdbcDriver().isBlank()
                || dialect == null || dialect.bootstrap() == null || task == null)
            throw new IllegalStateException("JDBC_TARGET_ENGINE_PROFILE_INVALID");
    }

    public static Map<String, Object> describe(Entry entry) {
        var provider = entry.provider();
        Map<String, Object> values = new TreeMap<>();
        values.put("name", entry.profile().name());
        values.put("profile", entry.profile().id());
        values.put("logo", java.util.Objects.toString(entry.logoUrl(), ""));
        values.put("options", entry.profile().options());
        values.put("external", external(entry.profile().product()));
        values.put("available", entry.problem() == null);
        if (entry.problem() == null) {
            values.put("engine", entry.engineId());
            if (!provider.externalJournalProducts().isEmpty())
                values.put("externalJournalProducts", provider.externalJournalProducts().stream().sorted().toList());
            var wizard = wizard(entry);
            if (wizard != null) {
                Map<String, Object> fields = new TreeMap<>();
                fields.put("baselineSources", wizard.baselineSources().stream().sorted().toList());
                fields.put("hashShardSources", wizard.hashShardSources().stream().sorted().toList());
                fields.put("automaticFailoverSources", wizard.automaticFailoverSources().stream().sorted().toList());
                CAPTURE_COMPATIBILITY.forEach(profile -> fields.putAll(profile.wizardView(wizard)));
                values.put("wizard", fields);
            }
            String product = entry.profile().product();
            boolean schemaReplay = supportsRecovery(product, RecoveryCapability.TRANSACTIONAL_SCHEMA_REPLAY);
            CAPTURE_COMPATIBILITY.forEach(profile -> values.putAll(profile.targetView(provider, legacyWizard(entry),
                    pairing -> supportsCapture(product, pairing), schemaReplay)));
            values.put("targetNamespace", provider.targetNamespace().name());
            values.put("incrementalBaselineProgress", provider.incrementalBaselineProgress()
                    || JdbcTargetV1.product(product) != null && supportsRecovery(product, RecoveryCapability.VERIFIED_BASELINE));
            values.put("existingStructure", supportsExistingStructure(product));
            values.put("recovery", entry.recoveryCapabilities().stream()
                    .filter(feature -> supportsRecovery(entry.profile().product(), feature))
                    .map(Enum::name).sorted().toList());
            var task = provider.taskProfile();
            if (task != null) values.put("taskProfile", Map.of(
                    "sourceProducts", task.sourceProducts().stream().sorted().toList(),
                    "modes", task.modes().stream().map(Enum::name).sorted().toList()));
            TargetPairings.describe(values, provider.taskPairing());
            String endpointExample = provider.endpointExample();
            if (endpointExample == null && !entry.providerEngine())
                endpointExample = JdbcTargetV1.engine(entry.profile().engine()).endpointExample();
            if (endpointExample != null) values.put("endpointExample", endpointExample);
        }
        return Map.copyOf(values);
    }
}

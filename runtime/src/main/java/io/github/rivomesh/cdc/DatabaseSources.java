package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.FrozenSource;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.RetainedCaptureArchive;
import io.github.rivomesh.DatabaseSourceV1;

import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.stream.Stream;
import java.util.ServiceLoader;

public final class DatabaseSources {
    private static final Map<String, DatabaseSourceProvider<?>> PROVIDERS = load();

    private DatabaseSources() {}

    private static Map<String, DatabaseSourceProvider<?>> load() {
        var providers = new HashMap<String, DatabaseSourceProvider<?>>();
        for (DatabaseSourceProvider<?> provider : ServiceLoader.load(DatabaseSourceProvider.class)) {
            if (providers.putIfAbsent(provider.product(), provider) != null)
                throw new IllegalStateException("DATABASE_SOURCE_PROVIDER_DUPLICATE " + provider.product());
        }
        return Map.copyOf(providers);
    }

    public static DatabaseSourceProvider<?> require(String product) {
        var provider = find(product);
        if (provider == null) throw new IllegalStateException("DATABASE_SOURCE_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    public static String defaultV1Product() {
        var profile = LegacyJdbcFamilies.defaultSource();
        if (profile == null) throw new IllegalStateException("V1_SOURCE_DEFAULT_UNAVAILABLE");
        return profile.product();
    }

    public static String v1Product(JsonNode source) {
        String declared = source.path("type").asText(null);
        return declared == null ? defaultV1Product() : declared;
    }

    public static String defaultV1Error(String purpose, String fallback) {
        var profile = LegacyJdbcFamilies.defaultSource();
        return profile == null || profile.historicalErrors() == null
                ? fallback : profile.historicalErrors().getOrDefault(purpose, fallback);
    }

    public static boolean publicArchiveDiagnostic(String code) {
        var profile = LegacyJdbcFamilies.defaultSource();
        if (profile != null && profile.archiveErrorPrefix() != null
                && code.startsWith(profile.archiveErrorPrefix())
                && code.substring(profile.archiveErrorPrefix().length()).matches("[A-Z0-9_]+")) return true;
        if (code.equals(defaultV1Error("archiveUnavailable", "SOURCE_RETAINED_ARCHIVE_UNAVAILABLE"))) return true;
        return PROVIDERS.values().stream().map(DatabaseSourceProvider::retainedCaptureArchive)
                .filter(java.util.Objects::nonNull).anyMatch(archive -> code.equals(archive.unavailableCode()));
    }

    public static boolean reservedV1Catalog(String name) {
        var profile = LegacyJdbcFamilies.defaultSource();
        return profile != null && profile.reservedCatalogs() != null
                && profile.reservedCatalogs().contains(name.toLowerCase(java.util.Locale.ROOT));
    }

    public static String savedSourceMembersField(String product) {
        var binding = savedSourceBinding(product);
        if (binding != null && binding.membersField() != null) return binding.membersField();
        var profile = LegacyJdbcFamilies.profile(product);
        return profile == null ? null : profile.membersField();
    }

    public static java.util.Set<String> legacySourceMembersFields() {
        return LegacyJdbcFamilies.membersFields();
    }

    public static DatabaseSourceProvider<?> find(String product) {
        return product == null ? null : PROVIDERS.get(product);
    }

    public static boolean transactionalOutbox(String product) {
        if (find(product) instanceof DatabaseSourceProvider.Configured<?> source) return source.transactionalOutbox();
        if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP)) return true;
        var compatible = compatibleSnapshot(product);
        return compatible != null && "TRANSACTIONAL_OUTBOX_V1".equals(compatible.changeProtocol());
    }

    public static RetainedCaptureArchive retainedArchive(String product) {
        var provider = find(product);
        return provider == null ? null : provider.retainedCaptureArchive();
    }

    public static RetainedCaptureArchive.ArchivedFile describeRetainedFile(byte[] receipt, String task,
            String originalDirectory, String file) throws java.io.IOException {
        RetainedCaptureArchive.ArchivedFile found = null;
        for (var provider : PROVIDERS.values()) {
            var archive = provider.retainedCaptureArchive();
            if (archive == null) continue;
            RetainedCaptureArchive.ArchivedFile proof;
            try {
                proof = archive.describeArchivedFile(receipt, task, originalDirectory, file);
            } catch (java.io.IOException invalid) {
                // The receipt may be in another installed format.
                continue;
            }
            if (found != null) throw new java.io.IOException("CAPTURE_EVIDENCE_FORMAT_AMBIGUOUS");
            found = proof;
        }
        if (found == null) throw new java.io.IOException("CAPTURE_EVIDENCE_FORMAT_UNAVAILABLE");
        return found;
    }

    public static boolean coversRetainedPosition(String product, SourcePosition captured, SourcePosition required) {
        var provider = find(product);
        return provider != null && provider.coversRetainedPosition(captured, required);
    }

    public static boolean usesNativeSettings(String product) {
        var provider = find(product);
        return provider != null && provider.settingsType() == DatabaseSourceProvider.NativeSettings.class;
    }

    public static boolean externalNative(String product) {
        return usesNativeSettings(product) && availableNativeProductId(product);
    }

    public static boolean externalConfigured(String product) {
        return find(product) instanceof DatabaseSourceProvider.Configured<?> && availableNativeProductId(product);
    }

    public static List<String> externalNativeProducts() {
        return PROVIDERS.keySet().stream().filter(DatabaseSources::externalNative).sorted().toList();
    }

    public static DatabaseSourceProvider.FileProbe fileProbe(String command) {
        return PROVIDERS.values().stream().map(DatabaseSourceProvider::fileProbe)
                .filter(java.util.Objects::nonNull).filter(probe -> probe.command().equals(command)).findFirst().orElse(null);
    }

    public static DatabaseSourceProvider.ProtocolFailure protocolFailure(Throwable error) {
        for (var provider : PROVIDERS.values()) {
            var failure = provider.protocolFailure(error);
            if (failure != null) return failure;
        }
        return null;
    }

    public static boolean publicDiagnostic(String code) {
        return code != null && PROVIDERS.values().stream().anyMatch(provider -> provider.publicDiagnosticCodes().contains(code));
    }

    public static void requireExternalSource(String product) {
        if (!availableNativeProductId(product))
            throw new IllegalArgumentException("SOURCE_CONNECTOR_KIND_INVALID");
        var provider = require(product);
        if (provider.settingsType() != DatabaseSourceProvider.NativeSettings.class
                && !(provider instanceof DatabaseSourceProvider.Configured<?>))
            throw new IllegalArgumentException("SOURCE_CONNECTOR_KIND_INVALID");
    }

    private static boolean availableNativeProductId(String product) {
        if (!MessageConnectors.productId(product) || StatefulTargets.known(product)
                || DatabaseSourceV1.optionsGroupFor(product) != null || BrokerMessageBindings.known(product)
                || AnalyticalTargetV1.product(product) != null || JdbcTargetV1.product(product) != null || TargetProduct.legacyJdbcAlias(product)
                || NativeSnapshotV1.product(product) != null || SnapshotFiles.legacy(product)
                || CatalogSnapshots.hasCatalogProfile(product) && !CatalogSnapshots.external(product))
            return false;
        for (var reserved : TargetProduct.values())
            if (TargetProduct.canonicalName(product).equals(reserved.name()) || product.equals(reserved.wireId()))
                return false;
        return true;
    }

    public static DatabaseSourceProvider.CaptureWizard captureWizard(String product) {
        var provider = find(product);
        var configured = provider == null ? null : provider.captureWizard();
        return configured != null ? configured : DatabaseSourceV1.captureWizard(product);
    }

    public static DatabaseSourceProvider.ObjectScope objectScope(String product) {
        var provider = find(product);
        var declared = provider == null ? null : provider.objectScope();
        return declared != null ? declared : DatabaseSourceV1.objectScope(product);
    }

    public static List<String> legacyWizardTargets(String product) {
        var provider = find(product);
        var declared = provider == null ? null : provider.legacyWizardTargets();
        return declared != null ? declared.stream().sorted().toList() : DatabaseSourceV1.wizardTargets(product);
    }

    public static boolean requiresOpenedJdbcIdentity(String product) {
        if (DatabaseSourceV1.requiresOpenedJournalIdentity(product)) return true;
        var provider = find(product);
        return provider != null && provider.requiresOpenedJdbcIdentity();
    }

    public static DatabaseSourceProvider.LegacyFlat.CompatibleCapture compatibleCapture(String product) {
        var matches = PROVIDERS.values().stream()
                .filter(DatabaseSourceProvider.LegacyFlat.class::isInstance)
                .map(provider -> ((DatabaseSourceProvider.LegacyFlat<?>) provider).compatibleCapture(product))
                .filter(java.util.Objects::nonNull).toList();
        if (matches.size() > 1) throw new IllegalStateException("SOURCE_COMPATIBLE_CAPTURE_AMBIGUOUS");
        return matches.isEmpty() ? null : matches.getFirst();
    }

    public static DatabaseSourceProvider.LegacyFlat.CompatibleSnapshot compatibleSnapshot(String product) {
        DatabaseSourceProvider.LegacyFlat.CompatibleSnapshot result = null;
        for (var installed : PROVIDERS.values()) {
            if (!(installed instanceof DatabaseSourceProvider.LegacyFlat<?> provider)) continue;
            var profile = provider.compatibleSnapshot(product);
            if (profile == null) continue;
            if (result != null) throw new IllegalStateException("SOURCE_COMPATIBLE_SNAPSHOT_AMBIGUOUS");
            result = profile;
        }
        return result;
    }

    public static String serverIdClaimNamespace(String product) {
        return find(product) instanceof DatabaseSourceProvider.LegacyFlat<?> provider ? provider.serverIdClaimNamespace() : null;
    }

    public static boolean supportsLegacyTask(String product, DatabaseSourceProvider.LegacyTaskFeature feature) {
        var provider = find(product);
        return provider != null && provider.legacyTaskFeatures().contains(feature);
    }

    public static boolean allowsDeliveryTimingPosition(String product) {
        var provider = find(product);
        return provider != null && provider.allowsDeliveryTimingPosition();
    }

    public static DatabaseSourceProvider.JournalEvidence journalEvidence(String product) {
        var provider = find(product);
        return provider == null ? new DatabaseSourceProvider.JournalEvidence(false, false) : provider.journalEvidence();
    }

    static List<DatabaseSourceProvider.FailureEvidence<?>> failureEvidence(String product) {
        var provider = find(product);
        return provider == null ? List.of() : provider.failureEvidence();
    }

    static io.github.rivomesh.api.SourceRecoveryApprovalProvider recoveryApprovalForAction(String action) {
        return PROVIDERS.values().stream().map(DatabaseSourceProvider::recoveryApproval)
                .filter(java.util.Objects::nonNull).filter(provider -> provider.profile().action().equals(action))
                .findFirst().orElse(null);
    }

    static Stream<String> failureEvidenceTables() {
        return PROVIDERS.values().stream().flatMap(provider -> provider.failureEvidence().stream())
                .map(DatabaseSourceProvider.FailureEvidence::table);
    }

    public static Object configuredSettings(String product, DatabaseSourceProvider.NativeSettings source,
                                            String database, JsonNode options) {
        if (!(require(product) instanceof DatabaseSourceProvider.Configured<?> configured))
            throw new IllegalStateException("DATABASE_SOURCE_OPTIONS_PROFILE_UNAVAILABLE");
        return configured.settings(source, database, options);
    }

    public static DatabaseSourceProvider.SavedSourceBinding savedSourceBinding(String product) {
        var provider = find(product);
        return provider == null ? null : provider.savedSourceBinding();
    }

    public static boolean legacyTask(String product) {
        return find(product) instanceof DatabaseSourceProvider.LegacyTask<?>;
    }

    public static Object legacyTaskSettings(String product, JsonNode source, JsonNode jdbc,
                                            DatabaseSourceProvider.LegacyTask.Options options) {
        if (require(product) instanceof DatabaseSourceProvider.LegacyTask<?> provider)
            return provider.settings(source, jdbc, options);
        throw new IllegalArgumentException("DATABASE_SOURCE_OPTIONS_UNSUPPORTED");
    }

    public static boolean legacyFlat(String product) {
        return find(product) instanceof DatabaseSourceProvider.LegacyFlat<?>;
    }

    private static DatabaseSourceProvider.LegacyFlat<?> requireFlat(String product) {
        if (require(product) instanceof DatabaseSourceProvider.LegacyFlat<?> legacy) return legacy;
        throw new IllegalStateException("DATABASE_SOURCE_OPTIONS_PROFILE_UNAVAILABLE");
    }

    public static Object flatSettings(String product, JsonNode source,
                                      io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess jdbc,
                                      java.util.function.Predicate<java.sql.SQLException> retryable) {
        return requireFlat(product).settings(source, jdbc, retryable);
    }

    public static boolean flatDeliveryTimingEvidence(String product, Object settings) {
        return flatDeliveryTimingEvidence(requireFlat(product), settings);
    }

    private static <S> boolean flatDeliveryTimingEvidence(DatabaseSourceProvider.LegacyFlat<S> provider, Object settings) {
        return provider.deliveryTimingEvidence(provider.settingsType().cast(settings));
    }

    public static java.sql.Connection flatInspection(String product, Object settings) throws Exception {
        return flatInspection(requireFlat(product), settings);
    }

    private static <S> java.sql.Connection flatInspection(DatabaseSourceProvider.LegacyFlat<S> provider, Object settings)
            throws Exception {
        return provider.openInspection(provider.settingsType().cast(settings));
    }

    public static Map<String, String> normalizedOptions(String product, Object settings) {
        if (require(product) instanceof DatabaseSourceProvider.Configured<?> configured)
            return normalizedOptions(configured, settings);
        return Map.of();
    }

    private static <S> Map<String, String> normalizedOptions(DatabaseSourceProvider.Configured<S> provider, Object settings) {
        return provider.normalizedOptions(provider.settingsType().cast(settings));
    }

    public static String validate(String product, Object settings, int maximumRows) {
        return validate(require(product), settings, maximumRows);
    }

    private static <S> String validate(DatabaseSourceProvider<S> provider, Object settings, int maximumRows) {
        return provider.validate(provider.settingsType().cast(settings), maximumRows);
    }

    public static FrozenSource openFrozen(String product, Object settings, SourcePosition position, long maximumMillis)
            throws Exception {
        return openFrozen(require(product), settings, position, maximumMillis);
    }

    @SuppressWarnings("unchecked")
    private static <S> FrozenSource openFrozen(DatabaseSourceProvider<S> provider, Object settings,
                                               SourcePosition position, long maximumMillis) throws Exception {
        if (!(provider instanceof FrozenSource.Provider<?> frozen))
            throw new IllegalArgumentException("UNIQUE_RESTORE_SOURCE_PROFILE_UNSUPPORTED");
        return ((FrozenSource.Provider<S>) frozen).openFrozen(provider.settingsType().cast(settings), position, maximumMillis);
    }

    public static SourceAdapter open(String product, Object settings, DatabaseSourceProvider.Context context) throws Exception {
        return open(product,settings,context,null);
    }

    public static SourceAdapter open(String product,Object settings,DatabaseSourceProvider.Context context,String route)throws Exception {
        var provider=require(product);
        SourceAdapter source;
        if(route==null)source=open(provider,settings,context);
        else {
            var selected=settings instanceof io.github.rivomesh.api.CaptureProvider.DatabaseSelection d ? d : null;
            if(!(provider instanceof io.github.rivomesh.api.CaptureProvider capture)
                    || !((selected==null?settings:selected.source()) instanceof DatabaseSourceProvider.NativeSettings nativeSettings))
                throw new IllegalArgumentException("CAPTURE_ROUTE_UNAVAILABLE");
            validate(product,settings,context.maximumRows());
            var login=new io.github.rivomesh.api.NativeSnapshotProvider.Login(selected==null ? nativeSettings.endpoint() : selected.endpoint(),
                    nativeSettings.username(),nativeSettings.credential(),context.jdbc());
            var selection=new io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings(login,
                    nativeSettings.clusterId(),nativeSettings.expectedVersion(),nativeSettings.databases(),nativeSettings.tables(),context.sameProduct());
            source=capture.openCapture(route,new io.github.rivomesh.api.CaptureProvider.Context(
                    selection,context.pipelineId(),context.maximumRows(),selected==null?null:selected.database()));
        }
        if (source == null || !product.equals(source.type())) {
            try (source) { throw new IllegalStateException("DATABASE_SOURCE_ADAPTER_INVALID"); }
        }
        return source;
    }

    private static <S> SourceAdapter open(DatabaseSourceProvider<S> provider, Object settings,
                                          DatabaseSourceProvider.Context context) throws Exception {
        return provider.open(provider.settingsType().cast(settings), context);
    }
}

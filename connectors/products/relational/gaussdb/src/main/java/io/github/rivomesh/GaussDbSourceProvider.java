package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.SourceAdapter;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class GaussDbSourceProvider implements DatabaseSourceProvider.LegacyTask<GaussDbSourceProvider.Settings> {
    @Override public java.util.Set<LegacyTaskFeature> legacyTaskFeatures() {
        return java.util.Set.of(LegacyTaskFeature.EXPLICIT_TABLES);
    }

    public record Settings(GaussDbSnapshotSettings snapshot, GaussDbCaptureSettings capture) {}

    @Override public HistoricalCapture historicalCapture(Map<String, JsonNode> options, boolean allTargetsFull) {
        var configured = options.get(GaussDbCaptureOptions.PROPERTY);
        if (configured == null || configured.isNull()) return null;
        var capture = Codec.JSON.convertValue(configured, GaussDbCaptureOptions.class);
        var mode = capture.targetPairing(allTargetsFull);
        var slot = capture.configuredSlot();
        return new HistoricalCapture(mode == null ? null : mode.pairing(),
                mode != io.github.rivomesh.api.JdbcTargetProvider.GaussCapture.DISTRIBUTED,
                GaussDbCdcSource.coordinator(slot), allTargetsFull && GaussDbCdcSource.centralizedB(slot),
                "GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET", "GAUSSDB_CDC_REQUIRES_INCREMENTAL_MESSAGE_TARGETS");
    }

    @Override public Settings settings(JsonNode source, JsonNode jdbc, Options options) {
        boolean hasPublicationOptions = jdbc.hasNonNull("publication") || jdbc.path("failoverSlot").asBoolean()
                || jdbc.path("captureSecondaryIndexes").asBoolean() || jdbc.path("commonCutValidation").asBoolean()
                || jdbc.hasNonNull("startLsn") || jdbc.hasNonNull("startSlot")
                || jdbc.hasNonNull("startSystemId") || jdbc.hasNonNull("startTimeline");
        var login = new GaussDbSnapshotSettings.Login(jdbc.path("url").textValue(),
                source.path("database").textValue(), source.path("username").textValue(),
                source.path("password").textValue(), source.path("clusterId").textValue(),
                source.path("topology").textValue(), source.path("expectedVersion").textValue(),
                source.path("nodes").isArray() && source.path("nodes").isEmpty(), hasPublicationOptions);
        var context = options.source();
        var configured = source.get(GaussDbCaptureOptions.PROPERTY);
        if (configured == null || configured.isNull())
            return new Settings(new GaussDbSnapshotSettings(login, options.snapshotOnly(), context.jdbc()), null);
        var slot = Codec.JSON.convertValue(configured, GaussDbCaptureOptions.class).configuredSlot();
        return new Settings(null, new GaussDbCaptureSettings(login, slot, context.databases(), context.tables(),
                context.maximumRows(), source.path("healthCheckMillis").asLong(), options.pollIntervalMillis(),
                context.pipelineId(), options.fullAndIncremental(), options.jdbcHistoricalStart(), context.jdbc(),
                options.decodedDdlSupported(), options.errorCode(), options.sqlState()));
    }

    @Override public io.github.rivomesh.api.JdbcSourceRoleReview topologyReadiness() {
        return new io.github.rivomesh.platform.GaussDbRoleReadiness();
    }

    @Override public String sourceFailureCode(String phase, String fallback, String sqlState) {
        if (!phase.startsWith("SOURCE_")) return null;
        if (GaussDbCnSlots.REPLICATION_HBA_MISSING.equals(fallback)) return fallback;
        return "22021".equals(sqlState) ? "GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8" : null;
    }

    private static final RecoveryCatalog RECOVERY = new RecoveryCatalog("CURRENT_GAUSSDB_CATALOG_VS_JOURNAL",
            GaussDbCdcSource::recordedTypeModifier, List.of(), Set.of());

    @Override public RecoveryCatalog recoveryCatalog() { return RECOVERY; }

    @Override public List<String> recoveryActions(String admission) {
        if (admission == null) return List.of();
        if (GaussDbRecoveryReview.snapshotFailure(admission))
            return List.of("PRESERVE_SOURCE_LOGS", "REPAIR_CAPTURE_CAUSE", "RETRY_ORIGINAL_CHECKPOINT");
        return switch (admission) {
            case "GAUSSDB_CDC_SLOT_REQUIRES_LSN" -> List.of("PREPARE_DEDICATED_GAUSS_LSN_SLOT", "REVIEW_NEW_BASELINE");
            case "GAUSSDB_CDC_INITIAL_SLOT_READY" -> List.of("VERIFY_INITIAL_GAUSS_CAPTURE_CONFIG");
            case GaussDbCnSlots.DN_REPLICATION_AUTH_REQUIRED ->
                    List.of("PRESERVE_SOURCE_LOGS", "REPAIR_CAPTURE_CAUSE", "RETRY_ORIGINAL_CHECKPOINT");
            case "GAUSSDB_CDC_SNAPSHOT_CSN_VERIFIED", GaussDbCnSlots.REPLICATION_HBA_MISSING,
                 GaussDbCnSlots.REPLICATION_UNAVAILABLE, "GAUSSDB_CDC_CN_PRIMARY_SLOTS_COVER_START" ->
                    List.of("PRESERVE_SOURCE_LOGS", "RETRY_ORIGINAL_CHECKPOINT");
            default -> List.of();
        };
    }

    @Override public String product() { return GaussDbSnapshotSource.TYPE; }

    @Override public Class<Settings> settingsType() { return Settings.class; }

    @Override public String validate(Settings settings, int maximumRows) {
        if (settings.capture() == null) GaussDbSnapshotSource.validate(settings.snapshot());
        else GaussDbCdcSource.validate(settings.capture());
        return null;
    }

    @Override public SourceAdapter open(Settings settings, Context context) throws Exception {
        return settings.capture() == null
                ? new GaussDbSnapshotSource(settings.snapshot(), context.databases(), context.tables())
                : new GaussDbCdcSource(settings.capture(), context.generation());
    }
}

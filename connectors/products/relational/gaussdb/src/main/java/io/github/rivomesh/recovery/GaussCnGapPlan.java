package io.github.rivomesh.recovery;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.GaussDbCnSlots;
import io.github.rivomesh.cdc.Codec;

import java.util.List;
import java.util.Map;

/** A reviewed interval with unknown transaction contents, bounded by the primary DN slots. */
public record GaussCnGapPlan(String pipelineId, String generation, long epoch, long errorGeneration,
                            long afterSequence, SourcePosition checkpoint, SourcePosition required,
                            SourcePosition resume, String primarySlotsHash, List<String> subscriptions) {
    public static final String CODE = "GAUSSDB_CDC_CN_GAP_SKIPPED";
    public static final String SLOT_AHEAD = GaussDbCnSlots.SLOT_AHEAD;
    public static final String REPLICATION_HBA_MISSING = GaussDbCnSlots.REPLICATION_HBA_MISSING;
    public static final String REPLICATION_UNAVAILABLE = GaussDbCnSlots.REPLICATION_UNAVAILABLE;
    public static final String SCOPE = "GAUSS_CN_CSN_RANGE";
    public static final String STARTUP_PREFIX = "gauss-cn-startup/";

    public GaussCnGapPlan {
        subscriptions = List.copyOf(subscriptions);
    }

    public static boolean capturePhase(String phase) {
        return "SOURCE_CONNECT".equals(phase) || "SOURCE_READ".equals(phase) || "SOURCE_SNAPSHOT".equals(phase);
    }

    public static boolean replicationFailure(Object code) {
        return REPLICATION_HBA_MISSING.equals(code) || REPLICATION_UNAVAILABLE.equals(code);
    }

    public static boolean eligibleFailure(Object code) {
        return SLOT_AHEAD.equals(code) || replicationFailure(code);
    }

    public String hash() { return Codec.sha256(Codec.encode(this)); }

    public String receiptKey() {
        return checkpoint == null ? STARTUP_PREFIX + String.format(java.util.Locale.ROOT, "%019d", epoch)
                : "gauss-cn-gap/" + hash();
    }

    public Map<String,Object> summary() {
        return Map.of("planHash", hash(), "requiredCsn", required.getPayload().get("csn"),
                "resumeCsn", resume.getPayload().get("csn"), "afterSequence", Long.toString(afterSequence),
                "startup", checkpoint == null, "slot", required.getPayload().get("slot"),
                "affectedSubscriptions", subscriptions);
    }
}

package io.github.rivomesh.recovery;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.cdc.Codec;

import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.Map;

/** Explicit approval to capture tables whose source may omit old row images. */
public record GaussKeylessRiskPlan(String pipelineId, String generation, long epoch, long errorGeneration,
                                    Map<String,String> tableIds, List<String> subscriptions,
                                    @JsonInclude(JsonInclude.Include.NON_NULL) String verifiedStartCsn) {
    public static final String SCOPE = "GAUSS_KEYLESS_IDENTITY_RISK";
    public static final String CODE = "GAUSSDB_CDC_KEYLESS_IDENTITY_RISK_ACCEPTED";
    public static final String PREFIX = "gauss-keyless/";
    public static final String IDENTITY_REQUIRED = "GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED";
    public static final String LEGACY_IDENTITY_REQUIRED = "GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED";

    public GaussKeylessRiskPlan(String pipelineId, String generation, long epoch, long errorGeneration,
                                Map<String,String> tableIds, List<String> subscriptions) {
        this(pipelineId, generation, epoch, errorGeneration, tableIds, subscriptions, null);
    }

    public GaussKeylessRiskPlan {
        tableIds = Collections.unmodifiableMap(new TreeMap<>(tableIds));
        subscriptions = List.copyOf(subscriptions);
        if (tableIds.isEmpty()) throw new IllegalArgumentException("GAUSSDB_CDC_KEYLESS_REVIEW_STALE");
    }

    public static boolean reviewable(String state, String phase, String code) {
        return "ERROR".equals(state) && "SOURCE_DISCOVERY".equals(phase)
                && (IDENTITY_REQUIRED.equals(code) || LEGACY_IDENTITY_REQUIRED.equals(code));
    }

    public static boolean startSlotMismatch(String phase, String code) {
        return "SOURCE_CONNECT".equals(phase) && "GAUSSDB_CDC_START_SLOT_MISMATCH".equals(code);
    }

    public boolean matchesFailure(String state, String phase, String code) {
        return verifiedStartCsn == null ? reviewable(state, phase, code)
                : "ERROR".equals(state) && startSlotMismatch(phase, code);
    }

    public String hash() { return Codec.sha256(Codec.encode(this)); }

    public Map<String,Object> summary() {
        return Map.of("planHash", hash(), "tables", tableIds.keySet().stream().sorted().toList(),
                "affectedSubscriptions", subscriptions);
    }
}

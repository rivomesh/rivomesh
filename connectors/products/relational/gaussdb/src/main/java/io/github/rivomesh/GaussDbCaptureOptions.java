package io.github.rivomesh;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.LegacySourceOptionGroup;
import io.github.rivomesh.api.JdbcTargetProvider.GaussCapture;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

/** Logical slot fields in the original GaussDB task format. */
public final class GaussDbCaptureOptions {
    public static final String PROPERTY = "gaussdbCdc";
    public String profile, slot, startLsn;
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String nodeName, startCsn;
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Integer replicationPort;
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Integer captureQueryTimeoutSeconds, captureSocketTimeoutSeconds;

    public GaussDbCaptureSettings.Slot configuredSlot() {
        return new GaussDbCaptureSettings.Slot(profile, slot, startLsn, nodeName, startCsn, replicationPort,
                captureQueryTimeoutSeconds, captureSocketTimeoutSeconds);
    }

    public GaussCapture targetPairing(boolean snapshotAndIncremental) {
        var configured = configuredSlot();
        if (GaussDbCdcSource.centralizedB(configured))
            return snapshotAndIncremental ? GaussCapture.CENTRALIZED_B_FULL : GaussCapture.CENTRALIZED_B;
        if (GaussDbCdcSource.coordinator(configured))
            return snapshotAndIncremental ? GaussCapture.CN_FULL : GaussCapture.CN_INCREMENTAL;
        return GaussDbCdcSource.distributedDn(configured) ? GaussCapture.DISTRIBUTED : null;
    }

    public static final class Profile implements LegacySourceOptionGroup<GaussDbCaptureOptions> {
        @Override public String product() { return "GAUSSDB"; }
        @Override public String property() { return PROPERTY; }
        @Override public String mismatchedSourceCode() { return "GAUSSDB_CDC_OPTIONS_REQUIRE_GAUSSDB_SOURCE"; }
        @Override public Class<GaussDbCaptureOptions> optionsType() { return GaussDbCaptureOptions.class; }

        @Override public void validateDocument(JsonNode options) {
            for (String key : List.of("captureQueryTimeoutSeconds", "captureSocketTimeoutSeconds")) {
                var timeout = options.get(key);
                if (timeout != null && !timeout.isNull() && (!timeout.isIntegralNumber() || !timeout.canConvertToInt()))
                    throw new IllegalArgumentException("GAUSSDB_CDC_CAPTURE_TIMEOUT_INVALID");
            }
        }

        @Override public Map<String, Object> identity(JsonNode options, String expectedVersion) {
            var slot = (ObjectNode) options.deepCopy();
            slot.remove(List.of("captureQueryTimeoutSeconds", "captureSocketTimeoutSeconds"));
            var result = new LinkedHashMap<String, Object>();
            result.put("gaussDbCdc", slot);
            result.put("gaussDbCdcKernel", expectedVersion);
            return result;
        }
    }
}

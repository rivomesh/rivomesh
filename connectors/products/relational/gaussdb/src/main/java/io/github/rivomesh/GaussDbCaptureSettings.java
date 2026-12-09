package io.github.rivomesh;

import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/** Runtime connection, table scope and recovery capabilities for a logical slot source. */
public record GaussDbCaptureSettings(GaussDbSnapshotSettings.Login login, Slot slot,
        List<String> databases, Map<String, List<String>> sourceTables, int maxTransactionRows,
        long healthCheckMillis, long pollIntervalMillis, String pipelineId, boolean fullAndIncremental,
        boolean jdbcHistoricalStart, JdbcAccess jdbc, BooleanSupplier ddlReplaySupported,
        Function<Throwable, String> failureCode, Function<Throwable, String> sqlState) {
    public record Slot(String profile, String slot, String startLsn, String nodeName, String startCsn,
            Integer replicationPort, Integer captureQueryTimeoutSeconds, Integer captureSocketTimeoutSeconds) {
        int queryTimeoutSeconds() {
            return captureQueryTimeoutSeconds == null ? GaussDbCdcSlot.DEFAULT_CAPTURE_QUERY_TIMEOUT_SECONDS
                    : captureQueryTimeoutSeconds;
        }

        int socketTimeoutSeconds() {
            return captureSocketTimeoutSeconds == null ? 30 : captureSocketTimeoutSeconds;
        }
    }

    @Override public String toString() { return "GaussDB capture settings"; }
}

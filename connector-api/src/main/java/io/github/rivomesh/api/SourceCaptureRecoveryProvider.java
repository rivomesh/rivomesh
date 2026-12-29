package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Predicate;

/** Product-owned inspection and approval of source recovery through a verified journal. */
public interface SourceCaptureRecoveryProvider {
    interface Task {
        Object sourceSettings();
        boolean historicalCapture();
        boolean fullHistoricalCapture();
        boolean incompleteTopologyApproval();
        String database();
        String pipelineId();
        List<String> subscribers();
        SourceAdapter openSource(String generation) throws Exception;
        Session open() throws Exception;
    }

    interface Session extends AutoCloseable {
        SourceExclusionLedger ledger();
        Map<String, Object> receipt(String operation, String approvalHash) throws Exception;
        Map<String, Object> status() throws Exception;
        SourcePosition captured() throws Exception;
        void requireUnchanged(Map<String, Object> state, SourcePosition checkpoint) throws Exception;
        @Override void close() throws Exception;
    }

    @FunctionalInterface
    public interface Probe {
        String inspect(boolean initialPosition) throws Exception;
    }

    public record Approval(long generation, String planHash, String resumePosition, String operation,
                           String actor, String reason, Callable<Void> authorize) {}

    @FunctionalInterface
    public interface Apply {
        Map<String, Object> approve(Task config, Approval approval) throws Exception;
    }

    public record Scope(String id, String appliedCode, String unavailableCode, String resumePositionPattern,
                        boolean resumeAfterApply, Predicate<Task> eligible, Apply apply) {
        public boolean acceptsResumePosition(String position) {
            return position == null || resumePositionPattern != null && position.matches(resumePositionPattern);
        }
    }

    interface Provider {
        default int spiVersion() { return ConnectorProtocol.SPI.version(); }
        String product();
        List<Scope> scopes();

        default SlotCaptureSource.ApprovedRecovery approvedRecovery(SourceExclusionLedger journal) { return null; }
        default void addReceiptStatus(SourceExclusionLedger.Receipts receipts, Map<String, Object> status) throws SQLException {}

        /** Optional non-secret decoder concurrency for a logical decoding worker. */
        default String decoderCountEnvironment() { return null; }
        /** Optional deployment-only primary routing rules. */
        default String primaryRouteEnvironment() { return null; }

        default TopologyAction topologyAction() { return null; }
        default Map<String,Object> decodeProgress(Task task) throws SQLException { return Map.of(); }
        default DiagnosticReview diagnosticReview(Map<?, ?> status) { return null; }
        default String initialProbeSuccessCode() { return "SOURCE_CONNECTION_CHECK_PASSED"; }

        default TopologyRisk topologyRisk(Task config) {
            return null;
        }
        String inspect(Task config, Session journal, Map<String, Object> state, SourcePosition checkpoint,
                       String phase, Map<String, Object> evidence, Probe probe) throws Exception;
    }

    public record TopologyAction(String product, String action, String confirmField, String confirmationCode,
                                 String staleCode, String acceptedCode, String scopeKey, String acceptedAtKey) {}

    public record DiagnosticReview(String reportKey, String bundleKey, List<String> additionalKeys) {
        public void copy(Map<String, Object> report, Map<String, Object> bundle) {
            if (report.get(reportKey) != null) bundle.put(bundleKey, report.get(reportKey));
            for (String key : additionalKeys)
                if (report.get(key) != null) bundle.put(key, report.get(key));
        }

        public void unavailable(Map<String, Object> bundle) {
            bundle.put(bundleKey + "Unavailable", true);
        }
    }

    public record WorkerPermit(String task, String property, String unsupportedCode, String scopeChangedCode) {}

    public interface TopologyRisk {
        String permissionDeniedCode();
        String staleApprovalCode();
        Map<String, Object> scope(Map<String, Object> status);
        WorkerPermit workerPermit(String task);

        default boolean permissionFailure(Map<String, Object> status, long generation) {
            return generation >= 0 && "ERROR".equals(status.get("run_state"))
                    && permissionDeniedCode().equals(status.get("error_code"))
                    && status.get("error_count") instanceof Number observed && observed.longValue() == generation;
        }
    }

}

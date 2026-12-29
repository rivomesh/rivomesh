package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SourceCaptureRecoveryProvider.*;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourceExclusionLedger;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.api.SlotCaptureSource;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcSourceExclusion;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Predicate;

/** Host adapter for product-specific V1 capture observations and durable approvals. */
public final class SourceCaptureRecovery {
    @FunctionalInterface
    public interface Apply {
        Map<String, Object> approve(PipelineConfig config, Approval approval) throws Exception;
    }

    public record Scope(String id, String appliedCode, String unavailableCode, String resumePositionPattern,
                        boolean resumeAfterApply, Predicate<PipelineConfig> eligible, Apply apply) {
        public boolean acceptsResumePosition(String position) {
            return position == null || resumePositionPattern != null && position.matches(resumePositionPattern);
        }
    }

    public static TopologyAction topologyAction(String action) {
        return action == null ? null : INSTALLED.topologyActions().get(action);
    }

    public static TopologyAction topologyActionForProduct(String product) {
        var provider = product == null ? null : INSTALLED.products().get(product);
        return provider == null ? null : provider.topologyAction();
    }

    public static Map<String,String> primaryRouteEnvironments() {
        var variables = new java.util.HashMap<String,String>();
        INSTALLED.products().forEach((product, provider) -> {
            String name = provider.primaryRouteEnvironment();
            if (name != null) variables.put(product,name);
        });
        return Map.copyOf(variables);
    }

    public static Map<String,String> decoderEnvironments() {
        var variables = new java.util.HashMap<String,String>();
        INSTALLED.products().forEach((product, provider) -> {
            String name = provider.decoderCountEnvironment();
            if (name != null) variables.put(product,name);
        });
        return Map.copyOf(variables);
    }

    public static Map<String,Object> decodeProgress(PipelineConfig config) throws SQLException {
        var provider = INSTALLED.products().get(config.effectiveSourceType());
        return provider == null ? Map.of() : provider.decodeProgress(new RecoveryTask(config));
    }

    public static DiagnosticReview diagnosticReview(String product, Map<?, ?> status) {
        var provider = product == null ? null : INSTALLED.products().get(product);
        return provider == null ? null : provider.diagnosticReview(status);
    }

    static String initialProbeSuccessCode(String product) {
        var provider = product == null ? null : INSTALLED.products().get(product);
        return provider == null ? "SOURCE_CONNECTION_CHECK_PASSED" : provider.initialProbeSuccessCode();
    }

    public static TopologyRisk topologyRisk(PipelineConfig config) {
        var provider = INSTALLED.products().get(config.effectiveSourceType());
        return provider == null || !config.supportsIncompleteTopologyApproval() ? null : provider.topologyRisk(new RecoveryTask(config));
    }

    private record Registry(Map<String, Provider> products, Map<String, Scope> scopes,
                            Map<String, TopologyAction> topologyActions) {}

    private static final Registry INSTALLED = load();

    private SourceCaptureRecovery() {}

    private static Registry load() {
        Map<String, Provider> products = new HashMap<>();
        Map<String, Scope> scopes = new HashMap<>();
        Map<String, TopologyAction> topologyActions = new HashMap<>();
        for (var provider : ServiceLoader.load(Provider.class)) {
            ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
            if (products.putIfAbsent(provider.product(), provider) != null)
                throw new IllegalStateException("SOURCE_CAPTURE_RECOVERY_PRODUCT_DUPLICATE " + provider.product());
            var topology = provider.topologyAction();
            if (topology != null && (!topology.product().equals(provider.product())
                    || topologyActions.putIfAbsent(topology.action(), topology) != null))
                throw new IllegalStateException("SOURCE_TOPOLOGY_ACTION_INVALID " + topology.action());
            for (var scope : provider.scopes()) {
                var bound = new Scope(scope.id(), scope.appliedCode(), scope.unavailableCode(),
                        scope.resumePositionPattern(), scope.resumeAfterApply(),
                        config -> provider.product().equals(config.effectiveSourceType())
                                && scope.eligible().test(new RecoveryTask(config)),
                        (config, approval) -> scope.apply().approve(new RecoveryTask(config), approval));
                if (scopes.putIfAbsent(scope.id(), bound) != null)
                    throw new IllegalStateException("SOURCE_CAPTURE_RECOVERY_SCOPE_DUPLICATE " + scope.id());
            }
        }
        return new Registry(Map.copyOf(products), Map.copyOf(scopes), Map.copyOf(topologyActions));
    }

    public static boolean exclusionReceiptCode(String code) {
        return INSTALLED.scopes().values().stream().anyMatch(scope -> scope.appliedCode().equals(code));
    }

    public static void addReceiptStatus(JdbcSourceExclusion.Receipts receipts, Map<String, Object> status) throws SQLException {
        for (var provider : INSTALLED.products().values()) provider.addReceiptStatus(receipts, status);
    }

    static SlotCaptureSource.ApprovedRecovery approvedRecovery(PipelineConfig config, JdbcJournal journal) {
        var provider = INSTALLED.products().get(config.effectiveSourceType());
        return provider == null ? null : provider.approvedRecovery(JdbcSourceExclusion.ledger(journal));
    }

    public static Scope scope(String id) {
        return id == null ? null : INSTALLED.scopes().get(id);
    }

    static String inspect(PipelineConfig config, JdbcJournal journal, Map<String, Object> state, SourcePosition checkpoint,
                          String phase, Map<String, Object> evidence, Probe probe) throws Exception {
        var provider = INSTALLED.products().get(config.effectiveSourceType());
        return provider == null ? probe.inspect(false) : provider.inspect(new RecoveryTask(config), new RecoverySession(journal), state, checkpoint, phase, evidence, probe);
    }

    private record RecoveryTask(PipelineConfig config) implements Task {
        @Override public Object sourceSettings() { return PipelineSources.legacyTaskSettings(config); }
        @Override public boolean historicalCapture() { return config.historicalCapture() != null; }
        @Override public boolean fullHistoricalCapture() { return PipelineConfig.fullHistoricalCapture(config.historicalCapture()); }
        @Override public boolean incompleteTopologyApproval() { return config.supportsIncompleteTopologyApproval(); }
        @Override public String database() { return config.source.database; }
        @Override public String pipelineId() { return config.pipelineId; }
        @Override public List<String> subscribers() { return config.subscribers(); }
        @Override public SourceAdapter openSource(String generation) throws Exception { return PipelineSources.open(config, generation); }
        @Override public Session open() throws Exception {
            var journal = new JdbcJournal(config.existingJournalSettings());
            try {
                journal.verifyIdentity(config.fingerprint(), config.subscribers());
                return new RecoverySession(journal);
            } catch (Exception failure) {
                try { journal.close(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }
    }

    private record RecoverySession(JdbcJournal journal) implements Session {
        @Override public SourceExclusionLedger ledger() { return JdbcSourceExclusion.ledger(journal); }
        @Override public Map<String, Object> receipt(String operation, String approvalHash) throws Exception {
            return journal.excludedCapture(operation, approvalHash);
        }
        @Override public Map<String, Object> status() throws Exception { return journal.status(); }
        @Override public SourcePosition captured() throws Exception { return journal.captured(); }
        @Override public void requireUnchanged(Map<String, Object> state, SourcePosition checkpoint) throws Exception {
            CaptureRecoveryReview.requireUnchanged(journal, state, checkpoint);
        }
        @Override public void close() throws Exception { journal.close(); }
    }
}

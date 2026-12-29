package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SlotCaptureSource;
import io.github.rivomesh.api.SourceCaptureRecoveryProvider.*;
import io.github.rivomesh.api.SourceExclusionLedger;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussRecoveryJournal;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.recovery.GaussCnGapPlan;
import io.github.rivomesh.recovery.GaussKeylessRiskPlan;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;

public final class GaussCaptureRecovery implements Provider {
    private static final TopologyAction TOPOLOGY_APPROVAL =
            new TopologyAction("GAUSSDB", "ACCEPT_GAUSS_DN_RISK", "acceptUnverifiedDnSlots",
                    "GAUSSDB_CDC_CN_DN_RISK_CONFIRMATION_REQUIRED", "GAUSSDB_CDC_CN_DN_RISK_SCOPE_CHANGED",
                    "GAUSSDB_CDC_CN_DN_RISK_ACCEPTED", "gaussDnRiskScope", "gaussDnRiskAcceptedAt");

    @Override public String primaryRouteEnvironment() { return GaussPrimaryRoute.ENV; }
    @Override public String decoderCountEnvironment() { return GaussDbCnSlots.DECODERS; }

    @Override public TopologyAction topologyAction() { return TOPOLOGY_APPROVAL; }

    @Override public SlotCaptureSource.ApprovedRecovery approvedRecovery(SourceExclusionLedger journal) {
        return new SlotCaptureSource.ApprovedRecovery() {
            @Override public SourcePosition initialPosition() throws SQLException {
                return GaussRecoveryJournal.initialPosition(journal);
            }

            @Override public java.util.Collection<String> rowIdentityRisk() throws SQLException {
                return GaussRecoveryJournal.keylessTables(journal).values();
            }
        };
    }

    @Override public void addReceiptStatus(SourceExclusionLedger.Receipts receipts, Map<String, Object> status) throws SQLException {
        GaussRecoveryJournal.projectStatus(receipts, status);
    }

    @Override public String initialProbeSuccessCode() { return "GAUSSDB_CDC_INITIAL_SLOT_READY"; }

    @Override public Map<String,Object> decodeProgress(Task task) throws SQLException {
        var settings = captureSettings(task);
        if (settings == null || !GaussDbCdcSource.coordinator(settings.slot())) return Map.of();
        return GaussDbCnSlots.decodeProgress(settings);
    }

    @Override public DiagnosticReview diagnosticReview(Map<?, ?> status) {
        if ("SOURCE_DISCOVERY".equals(status.get("error_stage")) && "POSTGRESQL_TYPE_UNSUPPORTED".equals(status.get("error_code")))
            return new DiagnosticReview("gaussBlockedSourceColumn", "sourceDiscoveryReview", List.of());
        if ("SOURCE_CONNECT".equals(status.get("error_stage")) && "GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL".equals(status.get("error_code")))
            return new DiagnosticReview("gaussCnRecovery", "gaussCnRecovery", List.of("gaussCnRecoveryUnavailable"));
        return null;
    }

    @Override public String product() { return "GAUSSDB"; }

    @Override public List<Scope> scopes() {
        return List.of(
                new Scope(GaussCnGapPlan.SCOPE, GaussCnGapPlan.CODE,
                        "GAUSSDB_CDC_CN_GAP_SKIP_UNAVAILABLE", "[1-9][0-9]{0,19}", true,
                        Task::incompleteTopologyApproval, (config, approval) -> skipGap(config,
                            approval.generation(), approval.planHash(), approval.resumePosition(), approval.operation(),
                            approval.actor(), approval.reason(), approval.authorize())),
                new Scope(GaussKeylessRiskPlan.SCOPE, GaussKeylessRiskPlan.CODE,
                        "GAUSSDB_CDC_KEYLESS_REVIEW_STALE", null, true,
                        GaussCaptureRecovery::supportsKeylessApproval, (config, approval) -> approveKeyless(config,
                            approval.generation(), approval.planHash(), approval.operation(), approval.actor(),
                            approval.reason(), approval.authorize())));
    }

    @Override public TopologyRisk topologyRisk(Task config) {
        var slot = slot(config);
        return new TopologyRisk() {
            @Override public String permissionDeniedCode() { return GaussDbCnSlots.DN_CHECK_DENIED; }
            @Override public String staleApprovalCode() { return TOPOLOGY_APPROVAL.staleCode(); }

            @Override public WorkerPermit workerPermit(String task) {
                return new WorkerPermit(task, GaussDbCnSlots.ALLOW_DENIED_DN_CHECK_TASK,
                        "GAUSSDB_CDC_CN_DN_OVERRIDE_WORKER_REQUIRED", staleApprovalCode());
            }

            @Override public Map<String, Object> scope(Map<String, Object> status) {
                var position = Codec.JSON.valueToTree(status.get("sourcePosition"))
                        .path("payload").path("csn").asText();
                if (!position.matches("[0-9]{1,20}")) position = slot.startCsn();
                return Map.of("database", config.database(), "slot", slot.slot(), "resumeCsn", position);
            }
        };
    }

    @Override public String inspect(Task config, Session journal, Map<String, Object> before,
                                    SourcePosition checkpoint, String phase, Map<String, Object> nativeEvidence,
                                    Probe probe) throws Exception {
        String failureCode=(String)before.get("errorCode");
        var configuredSlot = slot(config);
        boolean initialGaussSlot=checkpoint==null&&"SOURCE_CONNECT".equals(phase)&&config.historicalCapture()
                &&configuredSlot.startLsn()!=null
                &&("GAUSSDB_CDC_SLOT_PROFILE_MISMATCH".equals(failureCode)||"GAUSSDB_CDC_SLOT_REQUIRES_LSN".equals(failureCode));
        if(initialGaussSlot){
            nativeEvidence.put("gaussInitialSlot",Map.of("slot",configuredSlot.slot(),"startLsn",configuredSlot.startLsn(),
                    "database",config.database()));
        }
        String admission;
        boolean gaussCnSnapshotStartMismatch = false;
        GaussDbRecoveryReview.Inspection coordinator = null;
        if (config.historicalCapture()) {
            var settings = captureSettings(config);
            var cut = gaussRecoveryCut(config, before, checkpoint);
            gaussCnSnapshotStartMismatch = GaussDbRecoveryReview.snapshotStartMismatch(settings, cut);
            coordinator = GaussDbRecoveryReview.inspectCoordinator(settings, cut, () -> GaussRecoveryJournal.initialPosition(journal.ledger()), nativeEvidence);
        }
        admission = coordinator == null ? probe.inspect(initialGaussSlot) : coordinator.admission();
        if (gaussCnSnapshotStartMismatch || "SOURCE_DISCOVERY".equals(phase) && config.historicalCapture()) {
            boolean legacyTypeFailure = GaussDbCdcSource.legacyTypeFailure(failureCode);
            boolean rechecked = false;
            try (var source = config.openSource((String) before.get("generation"))) {
                if (source instanceof GaussDbCdcSource gauss) {
                    loadApprovedKeylessIdentityRisk(config, gauss, journal);
                    if (reviewableGaussKeyless(config, before, checkpoint)) {
                        try {
                            var plan = gaussKeylessPlan(config, before, gauss, journal);
                            if (plan != null) nativeEvidence.put("gaussKeylessRiskPlan", plan.summary());
                        } catch (SQLException | IllegalStateException unavailable) {
                            // Preserve the first table failure detail if the broader catalog check is unavailable.
                        }
                    }
                }
                source.discover();
                rechecked = true;
                nativeEvidence.put("gaussSourceCatalogRechecked",true);
                if (legacyTypeFailure && source instanceof GaussDbCdcSource gauss) gauss.discoverLegacyTypes();
            } catch (SourceColumnFailure column) {
                nativeEvidence.put("gaussBlockedSourceColumn",Map.of("detail",column.detail(),
                        "code",column.getMessage(),"legacy",rechecked));
            } catch (GaussDbCdcSource.TableProfileFailure table) {
                var blocked = new LinkedHashMap<String, Object>();
                blocked.put("table", table.table);
                blocked.put("code", table.getMessage());
                if (table.rowIdentity != null) blocked.put("rowIdentity", table.rowIdentity);
                nativeEvidence.put("gaussBlockedSourceTable", blocked);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw interrupted;
            } catch (Exception unavailable) {
                // Preserve the existing capture report if source metadata is unavailable.
            }
        }
        return admission;
    }

    private static Map<String,Object> skipGap(Task config, long errorGeneration, String planHash,
            String resumeCsn,
            String operation, String actor, String reason, Callable<Void> authorize) throws Exception {
        if (!config.incompleteTopologyApproval())
            throw new IllegalStateException("GAUSSDB_CDC_CN_GAP_SKIP_UNAVAILABLE");
        String approvalHash = Codec.sha256(Codec.encode(List.of(GaussCnGapPlan.SCOPE, errorGeneration, planHash, actor, reason)));
        authorize.call();
        try (var journal = config.open()) {
            var receipt = journal.receipt(operation, approvalHash);
            if (receipt != null) return receipt;
            var before = journal.status();
            var checkpoint = journal.captured();
            var cut = gaussRecoveryCut(config, before, checkpoint);
            if (errorGeneration != cut.errorGeneration() || !cut.gapReviewable())
                throw new IllegalStateException("SOURCE_REVIEW_STALE");
            return GaussDbRecoveryReview.skip(captureSettings(config), cut, () -> GaussRecoveryJournal.initialPosition(journal.ledger()),
                    planHash, resumeCsn, plan -> {
                        journal.requireUnchanged(before, checkpoint);
                        return GaussRecoveryJournal.commitGaussGap(journal.ledger(), plan, operation, approvalHash, actor, reason, authorize);
                    });
        }
    }

    private static boolean supportsKeylessApproval(Task config) {
        return config.fullHistoricalCapture();
    }

    private static Map<String,Object> approveKeyless(Task config, long errorGeneration, String planHash,
            String operation, String actor, String reason, Callable<Void> authorize) throws Exception {
        if (!supportsKeylessApproval(config)) throw new IllegalStateException("GAUSSDB_CDC_KEYLESS_REVIEW_STALE");
        String approvalHash = Codec.sha256(Codec.encode(List.of(GaussKeylessRiskPlan.SCOPE, errorGeneration, planHash, actor, reason)));
        authorize.call();
        try (var journal = config.open()) {
            var receipt = journal.receipt(operation, approvalHash);
            if (receipt != null) return receipt;
            var before = journal.status();
            var checkpoint = journal.captured();
            if (!Objects.equals(errorGeneration, before.get("errorGeneration"))
                    || !reviewableGaussKeyless(config, before, checkpoint))
                throw new IllegalStateException("GAUSSDB_CDC_KEYLESS_REVIEW_STALE");
            try (var source = new GaussDbCdcSource(captureSettings(config), (String) before.get("generation"))) {
                loadApprovedKeylessIdentityRisk(config, source, journal);
                GaussKeylessRiskPlan plan;
                try {
                    plan = gaussKeylessPlan(config, before, source, journal);
                } catch (SQLException | IllegalStateException unavailable) {
                    throw new IllegalStateException("GAUSSDB_CDC_KEYLESS_REVIEW_STALE", unavailable);
                }
                if (plan == null || !planHash.equals(plan.hash()))
                    throw new IllegalStateException("GAUSSDB_CDC_KEYLESS_REVIEW_STALE");
                journal.requireUnchanged(before, checkpoint);
                return GaussRecoveryJournal.commitGaussKeyless(journal.ledger(), plan, operation, approvalHash, actor, reason, authorize);
            }
        }
    }

    private static boolean reviewableGaussKeyless(Task config, Map<String,Object> state, SourcePosition checkpoint) {
        if (checkpoint != null || (long) state.get("lastSequence") != 0 || !supportsKeylessApproval(config)
                || !"ERROR".equals(state.get("run_state")) || "CLAIMED".equals(state.get("captureLeaseState")))
            return false;
        String phase = (String) state.get("errorStage"), code = (String) state.get("errorCode");
        return GaussKeylessRiskPlan.reviewable("ERROR", phase, code)
                || (GaussDbCdcSource.coordinator(slot(config)) && GaussKeylessRiskPlan.startSlotMismatch(phase, code));
    }

    private static GaussKeylessRiskPlan gaussKeylessPlan(Task config, Map<String,Object> before,
            GaussDbCdcSource source, Session journal) throws SQLException {
        var tables = source.keylessAstoreDefaults();
        if (tables.isEmpty()) return null;
        String verifiedStartCsn = null;
        if (GaussKeylessRiskPlan.startSlotMismatch((String) before.get("errorStage"), (String) before.get("errorCode"))) {
            loadApprovedInitialCsn(config, source, journal);
            verifiedStartCsn = source.verifyCoordinatorStartForKeylessApproval();
        }
        return new GaussKeylessRiskPlan(config.pipelineId(), (String) before.get("generation"),
                (long) before.get("epoch"), (long) before.get("errorGeneration"), tables, config.subscribers(), verifiedStartCsn);
    }

    private static GaussDbRecoveryReview.CaptureCut gaussRecoveryCut(Task config, Map<String, Object> state,
                                                                      SourcePosition checkpoint) {
        return new GaussDbRecoveryReview.CaptureCut((String) state.get("generation"), (long) state.get("epoch"),
                (long) state.get("errorGeneration"), (long) state.get("lastSequence"), (String) state.get("run_state"),
                (String) state.get("captureLeaseState"), (String) state.get("errorStage"),
                (String) state.get("errorCode"), checkpoint, config.subscribers());
    }


    private static GaussDbCaptureSettings captureSettings(Task task) {
        return ((GaussDbSourceProvider.Settings) task.sourceSettings()).capture();
    }

    private static GaussDbCaptureSettings.Slot slot(Task task) {
        var settings = captureSettings(task);
        return settings == null ? null : settings.slot();
    }

    private static void loadApprovedInitialCsn(Task task, GaussDbCdcSource source, Session journal) throws SQLException {
        if (GaussDbCdcSource.coordinator(slot(task)))
            source.setApprovedInitialCsn(GaussRecoveryJournal.initialPosition(journal.ledger()));
    }

    private static void loadApprovedKeylessIdentityRisk(Task task, GaussDbCdcSource source, Session journal) throws SQLException {
        if (task.fullHistoricalCapture())
            source.setApprovedKeylessIdentityRisk(GaussRecoveryJournal.keylessTables(journal.ledger()).values());
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.api.SourceExclusionLedger;
import io.github.rivomesh.api.SourceExclusionLedger.Decision;
import io.github.rivomesh.recovery.GaussCnGapPlan;
import io.github.rivomesh.recovery.GaussKeylessRiskPlan;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** GaussDB approvals stored by the shared journal's fenced source exclusion ledger. */
public final class GaussRecoveryJournal {
    private GaussRecoveryJournal() {}

    public static Map<String, String> keylessTables(SourceExclusionLedger ledger) throws SQLException {
        return ledger.observe(Map.of(), GaussRecoveryJournal::keylessTables);
    }

    private static Map<String, String> keylessTables(SourceExclusionLedger.Receipts receipts) throws SQLException {
        var tables = new TreeMap<String, String>();
        receipts.forEach(GaussKeylessRiskPlan.PREFIX, receipt -> {
            if (!GaussKeylessRiskPlan.CODE.equals(receipt.get("code"))
                    || !(receipt.get("tableIds") instanceof Map<?,?> scope) || scope.isEmpty())
                throw new IllegalStateException("CAPTURE_EXCLUSION_RECEIPT_CHANGED");
            for (var entry : scope.entrySet()) {
                if (!(entry.getKey() instanceof String table) || !table.matches("[a-z_][a-z0-9_]{0,62}\\.[a-z_][a-z0-9_]{0,62}")
                        || !(entry.getValue() instanceof String id) || !id.matches("[a-f0-9]{64}"))
                    throw new IllegalStateException("CAPTURE_EXCLUSION_RECEIPT_CHANGED");
                tables.put(table, id);
            }
        });
        return tables;
    }

    public static SourcePosition initialPosition(SourceExclusionLedger ledger) throws SQLException {
        return ledger.observe(null, receipts -> {
            var receipt = receipts.latest(GaussCnGapPlan.STARTUP_PREFIX);
            if (receipt == null) return null;
            if (!GaussCnGapPlan.CODE.equals(receipt.get("code")) || !Boolean.TRUE.equals(receipt.get("startup")))
                throw new IllegalStateException("CAPTURE_EXCLUSION_RECEIPT_CHANGED");
            return Codec.decode(Codec.encode(receipt.get("resumePosition")), SourcePosition.class);
        });
    }

    public static void projectStatus(SourceExclusionLedger.Receipts receipts, Map<String, Object> status) throws SQLException {
        var tables = keylessTables(receipts);
        if (!tables.isEmpty()) status.put("gaussKeylessIdentityRiskTables", List.copyOf(tables.keySet()));
    }

    private static void requireGaussCnGap(SourceExclusionLedger.FencedCut cut, GaussCnGapPlan plan) throws SQLException {
        if (!cut.pipeline().equals(plan.pipelineId()) || !plan.generation().equals(cut.generation())
                || plan.epoch() != cut.epoch() || plan.errorGeneration() != cut.errorGeneration()
                || plan.afterSequence() != cut.sequence() || !"ERROR".equals(cut.state())
                || !GaussCnGapPlan.eligibleFailure(cut.errorCode())
                || GaussCnGapPlan.replicationFailure(cut.errorCode()) && cut.checkpoint() == null
                || !GaussCnGapPlan.capturePhase(cut.phase())
                || !Objects.equals(plan.checkpoint(), cut.checkpoint())
                || cut.checkpoint() == null && plan.afterSequence() != 0
                || cut.captureLeaseHeld())
            throw new IllegalStateException("SOURCE_REVIEW_STALE");
    }

    private static void requireGaussKeylessApproval(SourceExclusionLedger.FencedCut cut, GaussKeylessRiskPlan plan) throws SQLException {
        if (!cut.pipeline().equals(plan.pipelineId()) || !plan.generation().equals(cut.generation())
                || plan.epoch() != cut.epoch() || plan.errorGeneration() != cut.errorGeneration()
                || cut.checkpoint() != null || cut.sequence() != 0
                || !plan.matchesFailure(cut.state(), cut.phase(), cut.errorCode())
                || cut.captureLeaseHeld())
            throw new IllegalStateException("GAUSSDB_CDC_KEYLESS_REVIEW_STALE");
    }

    public static Map<String,Object> commitGaussGap(SourceExclusionLedger ledger, GaussCnGapPlan plan,
                                             String operation, String approvalHash, String actor, String reason,
                                             java.util.concurrent.Callable<Void> authorize) throws Exception {
        var resolution = new LinkedHashMap<>(plan.summary());
        resolution.put("code", GaussCnGapPlan.CODE);
        resolution.put("resumePosition", plan.resume());
        var decision = new Decision(operation, approvalHash, actor, reason, plan.receiptKey(),
                plan.afterSequence(), plan.errorGeneration(), plan.subscriptions(),
                plan.checkpoint() == null ? null : plan.resume(), resolution);
        return ledger.approve(decision, cut -> requireGaussCnGap(cut, plan), authorize);
    }

    public static Map<String,Object> commitGaussKeyless(SourceExclusionLedger ledger, GaussKeylessRiskPlan plan,
            String operation, String approvalHash, String actor, String reason,
            java.util.concurrent.Callable<Void> authorize) throws Exception {
        var resolution = new LinkedHashMap<>(plan.summary());
        resolution.put("code", GaussKeylessRiskPlan.CODE);
        resolution.put("tableIds", plan.tableIds());
        String key = GaussKeylessRiskPlan.PREFIX + String.format(java.util.Locale.ROOT, "%019d", plan.epoch());
        var decision = new Decision(operation, approvalHash, actor, reason, key, 0,
                plan.errorGeneration(), plan.subscriptions(), null, resolution);
        return ledger.approve(decision, cut -> requireGaussKeylessApproval(cut, plan), authorize);
    }

}

package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.recovery.GaussCnGapPlan;
import io.github.rivomesh.recovery.GaussKeylessRiskPlan;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Native coordinator observations and revalidation of operator-approved CSN gaps. */
public final class GaussDbRecoveryReview {
    private static final String STALE = "GAUSSDB_CDC_CN_GAP_REVIEW_STALE";

    private GaussDbRecoveryReview() {}

    public record CaptureCut(String generation, long epoch, long errorGeneration, long sequence,
                             String state, String leaseState, String phase, String failureCode,
                             SourcePosition checkpoint, List<String> subscriptions) {
        public CaptureCut { subscriptions = List.copyOf(subscriptions); }

        public boolean gapReviewable() {
            return "ERROR".equals(state) && GaussCnGapPlan.eligibleFailure(failureCode)
                    && GaussCnGapPlan.capturePhase(phase) && !"CLAIMED".equals(leaseState);
        }
    }

    @FunctionalInterface public interface ApprovedStart {
        SourcePosition read() throws SQLException;
    }

    @FunctionalInterface public interface VerifyAndCommit<T> {
        T commit(GaussCnGapPlan plan) throws Exception;
    }

    public static boolean snapshotStartMismatch(GaussDbCaptureSettings settings, CaptureCut cut) {
        return cut.checkpoint() == null && settings.fullAndIncremental() && GaussDbCdcSource.coordinator(settings.slot())
                && GaussKeylessRiskPlan.startSlotMismatch(cut.phase(), cut.failureCode());
    }

    public record Inspection(String admission) {}

    public static Inspection inspectCoordinator(GaussDbCaptureSettings settings, CaptureCut cut, ApprovedStart initial,
                                                Map<String, Object> evidence) throws Exception {
        if (!GaussDbCdcSource.coordinator(settings.slot())) return null;
        String failureCode = cut.failureCode();
        boolean slotAhead = GaussCnGapPlan.capturePhase(cut.phase()) && GaussDbCnSlots.SLOT_AHEAD.equals(failureCode);
        boolean snapshotCut = cut.checkpoint() == null && settings.fullAndIncremental() && snapshotFailure(failureCode);
        boolean catalog = "SOURCE_DISCOVERY".equals(cut.phase());
        boolean replication = GaussCnGapPlan.replicationFailure(failureCode);
        boolean internalAuth = GaussDbCnSlots.DN_REPLICATION_AUTH_REQUIRED.equals(failureCode);
        if (internalAuth || replication) evidence.put("gaussCnHbaLogin", settings.login().username());
        if (!(slotAhead || snapshotStartMismatch(settings, cut) || snapshotCut || catalog || replication || internalAuth))
            return null;

        String admission = catalog ? "SOURCE_POSITION_UNAVAILABLE" : failureCode;
        try (var source = new GaussDbCdcSource(settings, cut.generation())) {
            if (cut.checkpoint() == null) source.setApprovedInitialCsn(initial.read());
            var observation = source.observeCoordinatorRecovery(cut.checkpoint());
            evidence.put("gaussCnRecovery", observation);
            if (replication) {
                if (!"VERIFIED".equals(observation.replication().state()))
                    return new Inspection(observation.replication().code());
                var primaries = observation.primaries();
                admission = primaries.coversRequiredPosition() ? "SOURCE_CHECKPOINT_AVAILABLE"
                        : primaries.skipTo(observation.requiredCsn()) == null ? "SOURCE_POSITION_UNAVAILABLE"
                        : GaussCnGapPlan.SLOT_AHEAD;
                if (cut.checkpoint() != null) {
                    var snapshot = source.observeCoordinatorSnapshot();
                    var plan = plan(settings, cut, source, primaries, snapshot.visibleThroughCsn());
                    if (plan != null) evidence.put("gaussCnGapPlan", plan.summary());
                }
            } else if (snapshotCut) {
                var snapshot = source.observeCoordinatorSnapshot();
                evidence.put("gaussCnSnapshot", snapshot);
                admission = snapshot.code() == null ? "GAUSSDB_CDC_SNAPSHOT_CSN_VERIFIED"
                        : snapshotFailure(snapshot.code()) ? snapshot.code() : failureCode;
            } else if (slotAhead) {
                var plan = plan(settings, cut, source, observation.primaries(), null);
                if (plan != null) evidence.put("gaussCnGapPlan", plan.summary());
            } else if (!internalAuth && cut.checkpoint() == null && settings.fullAndIncremental()
                    && observation.primaries().coversRequiredPosition()) {
                admission = "GAUSSDB_CDC_CN_PRIMARY_SLOTS_COVER_START";
            }
        } catch (SQLException unavailable) {
            String state = unavailable.getSQLState();
            evidence.put("gaussCnRecoveryUnavailable", state == null || !state.matches("[A-Z0-9]{5}")
                    ? "SOURCE_FAILED" : "SQL_" + state);
        } catch (IllegalStateException unavailable) {
            evidence.put("gaussCnRecoveryUnavailable", settings.failureCode().apply(unavailable));
        }
        return new Inspection(admission);
    }

    public static <T> T skip(GaussDbCaptureSettings settings, CaptureCut cut, ApprovedStart initial,
                             String planHash, String resumeCsn, VerifyAndCommit<T> commit) throws Exception {
        try (var source = new GaussDbCdcSource(settings, cut.generation())) {
            if (cut.checkpoint() == null) source.setApprovedInitialCsn(initial.read());
            var required = cut.checkpoint() == null ? source.configuredStart() : cut.checkpoint();
            try (var lock = source.holdCoordinatorSlot()) {
                var slots = source.recheckCoordinatorGap(lock, required);
                if (GaussCnGapPlan.replicationFailure(cut.failureCode())) {
                    if (cut.checkpoint() == null) throw new IllegalStateException("SOURCE_REVIEW_STALE");
                    source.verifyCoordinatorReplication();
                    var snapshot = source.observeCoordinatorSnapshot();
                    if (!withinSnapshot(resumeCsn, snapshot.visibleThroughCsn())) throw new IllegalStateException(STALE);
                }
                var plan = plan(settings, cut, source, slots, resumeCsn);
                if (plan == null || !plan.hash().equals(planHash)) throw new IllegalStateException(STALE);
                source.verifyCoordinatorGapFloor(lock, plan.resume());
                return commit.commit(plan);
            }
        }
    }

    private static GaussCnGapPlan plan(GaussDbCaptureSettings settings, CaptureCut cut, GaussDbCdcSource source,
                                       GaussDbCnSlots.PrimarySlotReview slots, String verifiedCsn) {
        if (!cut.gapReviewable()) return null;
        var checkpoint = cut.checkpoint();
        var required = checkpoint == null ? source.configuredStart() : checkpoint;
        String requiredCsn = required.getPayload().get("csn");
        String resumeCsn = slots.skipTo(requiredCsn);
        if (GaussCnGapPlan.replicationFailure(cut.failureCode())) {
            if (checkpoint == null || !slots.coversRequiredPosition() && resumeCsn == null) return null;
            String floor = resumeCsn == null ? requiredCsn : resumeCsn;
            if (!withinSnapshot(floor, verifiedCsn) || verifiedCsn.equals(requiredCsn)) return null;
            resumeCsn = verifiedCsn;
        }
        if (resumeCsn == null) return null;
        return new GaussCnGapPlan(settings.pipelineId(), cut.generation(), cut.epoch(), cut.errorGeneration(),
                cut.sequence(), checkpoint, required, source.position(GaussDbCnDecoding.csn(resumeCsn)),
                Codec.sha256(Codec.encode(slots.nodes())), cut.subscriptions());
    }

    private static boolean withinSnapshot(String candidate, String upper) {
        if (candidate == null || upper == null) return false;
        try {
            return Long.compareUnsigned(GaussDbCnDecoding.csn(candidate), GaussDbCnDecoding.csn(upper)) <= 0;
        } catch (IllegalStateException invalid) {
            return false;
        }
    }

    public static boolean snapshotFailure(String code) {
        return GaussDbCdcSource.SNAPSHOT_BEFORE_SLOT.equals(code) || GaussDbCnDecoding.SNAPSHOT_CSN_UNPROVEN.equals(code)
                || "GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE".equals(code);
    }
}

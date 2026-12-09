package io.github.rivomesh.api;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.recovery.FailureEvidence;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;

/** Native writer readiness and a reversible writer grant on a fenced adopted destination. */
public interface JdbcWriterAdministration {
    record Target(String metadata, String pipeline, String subscription, JdbcTargetMaintenance.Relation relation) {}

    record ReadinessApproval(String role, String requestId, String actor) {
        public ReadinessApproval {
            String code = "WRITER_READINESS_APPROVAL_INVALID";
            if (role == null || role.isEmpty() || role.indexOf(0) >= 0 || role.getBytes(StandardCharsets.UTF_8).length > 63)
                throw new IllegalStateException(code);
            validateApproval(requestId, actor, code);
        }
    }

    record Evidence(String adoptionSha256, String sourceCutSha256, String targetCatalogSha256,
                    String targetRowsSha256, String roleOid, String authoritySha256,
                    @JsonInclude(JsonInclude.Include.NON_NULL) String restoredUniqueSha256) {}

    record ReadinessReceipt(ReadinessApproval approval, Evidence evidence, String evidenceSha256, String recordedAt) {}

    record ReadinessOutcome(ReadinessReceipt receipt, boolean replayed) {}

    record HandoffApproval(String requestId, String actor) {
        public HandoffApproval { validateApproval(requestId, actor, "TARGET_WRITER_APPROVAL_INVALID"); }
    }

    record Activation(HandoffApproval approval, String readinessSha256, String role, String authoritySha256,
                      String witnessSha256) {}

    record HandoffReceipt(Activation activation, HandoffApproval failback) {}

    record HandoffOutcome(HandoffReceipt receipt, boolean replayed) {}

    record Baseline(String adoptionSha256, String sourceCutSha256, String targetCatalogSha256,
                    String targetRowsSha256, String restoredUniqueSha256) {}

    record Replay<T>(T adoption, Baseline baseline) {}

    enum Phase { ADOPTED, TARGET_WRITER, RETURNED }

    @FunctionalInterface
    interface Fence { void verify() throws Exception; }

    interface Host<T> {
        Replay<T> replay(Phase phase, String witness) throws Exception;
        void requireUnchangedDestination() throws Exception;
        void setPhase(Phase from, Phase to) throws Exception;
    }

    interface Transition<T> {
        T verifyBaseline(String readinessSha256, HandoffApproval approval, boolean failback) throws Exception;
        HandoffOutcome finish(HandoffApproval approval, boolean failback, Fence source) throws Exception;
    }

    ReadinessOutcome record(Connection connection, Target target, Baseline baseline, ReadinessApproval approval,
                            Fence verify) throws Exception;

    <T> Transition<T> handoff(Connection connection, Target target, Host<T> host);

    private static void validateApproval(String requestId, String actor, String code) {
        try {
            FailureEvidence.uuid(requestId);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException(code);
        }
        if (actor == null || !actor.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalStateException(code);
    }
}

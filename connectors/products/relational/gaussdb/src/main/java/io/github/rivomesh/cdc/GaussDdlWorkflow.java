package io.github.rivomesh.cdc;

import io.github.rivomesh.GaussDbDdlBatch;
import io.github.rivomesh.api.SourceSchemaMigrationProvider;

import java.util.List;
import java.util.Map;

public final class GaussDdlWorkflow implements SourceSchemaMigrationProvider {
    private static final AutomaticReplay EVENTS = new AutomaticReplay("GAUSSDB_DDL_AUTO_DEFERRED",
            "GAUSS_DDL_REPLAYED", "GAUSS_DDL_OUTSIDE_SCOPE", "GAUSS_DDL_AUTO_BLOCKED");

    @Override public String sourceProduct() { return "GAUSSDB"; }
    @Override public String action() { return "GAUSS_DDL_APPLY"; }
    @Override public String pendingCode() { return JdbcGaussDdlReplay.PENDING; }
    @Override public String unsupportedCode() { return "GAUSSDB_DDL_PROFILE_UNSUPPORTED"; }
    @Override public String appliedCode() { return JdbcGaussDdlReplay.APPLIED; }
    @Override public boolean authorizeBeforeStop() { return true; }

    @Override public boolean supports(Task config) {
        return JdbcGaussDdlReplay.supports(config);
    }

    @Override public boolean canReview(String failureCode) {
        return JdbcGaussDdlReplay.reviewableCode(failureCode);
    }

    @Override public void validateApproval(String digest, String requestId) {
        JdbcGaussDdlReplay.validateApproval(digest, requestId);
    }

    @Override public Map<String, Object> review(Task config, long generation) throws Exception {
        return JdbcGaussDdlReplay.review(config, generation);
    }

    @Override public Map<String, Object> apply(Task config, long generation, String digest, String requestId,
                                               Runnable authorize) throws Exception {
        return JdbcGaussDdlReplay.apply(config, generation, digest, requestId, authorize);
    }

    @Override public Map<String, Object> taskPolicy(Task config) {
        return supports(config) ? Map.of("gaussDdlPolicy", JdbcGaussDdlReplay.automaticPolicy(config) ? "AUTO" : "REVIEW") : Map.of();
    }

    @Override public void addReviewEvidence(Task config, Observation observation, Map<String, Object> report) {
        if (!canReview((String) observation.state().get("errorCode"))) return;
        report.put("gaussDdlReviewAvailable", true);
        report.put("gaussDdlPolicy", JdbcGaussDdlReplay.automaticPolicy(config) ? "AUTO" : "REVIEW");
        if (observation.checkpoint() == null || !"DDL".equals(observation.phase())
                || "CLAIMED".equals(observation.state().get("captureLeaseState"))) return;
        // Opening a CN stream here competes with replay and repeats the plan's source scan.
        if (observation.checkpoint().getPayload().containsKey("csn")) {
            report.put("gaussCnReviewDeferred",true);
            return;
        }
        try {
            var ddl = GaussDbDdlBatch.observeBoundary(JdbcGaussDdlReplay.captureSettings(config),
                    (String) observation.state().get("generation"), observation.checkpoint(), observation.schemaHistory().read());
            observation.cut().verify();
            report.put("blockedGaussDdl", ddl);
        } catch (Exception unavailable) {
            report.put("blockedGaussDdlUnavailable", true);
            report.put("blockedGaussDdlCode", observation.errorCode().apply(unavailable));
        }
    }

    @Override public AutomaticReplay automatic(Task config, String failureCode) {
        return JdbcGaussDdlReplay.automaticPolicy(config) && canReview(failureCode) ? EVENTS : null;
    }

    @Override public String replay(Task config, long generation, Runnable authorize) throws Exception {
        return JdbcGaussDdlReplay.automaticallyReplay(config, generation, authorize);
    }

    @Override public List<Command> commands() {
        return List.of(
                new Command("plan-gaussdb-ddl", 3, "plan-gaussdb-ddl config.yml failureGeneration",
                        false, (config, args) -> review(config, Long.parseLong(args[2]))),
                new Command("apply-gaussdb-ddl", 5, "apply-gaussdb-ddl config.yml failureGeneration approvedSha256 requestId",
                        false, (config, args) -> apply(config, Long.parseLong(args[2]), args[3], args[4], () -> {})));
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/** Exercises the same native observations returned by the stopped-task owner review. */
public final class PostgresCrossDatabaseRouteRecoveryNative {
    public static void main(String[] args) throws Exception {
        var original = PipelineConfig.load(Path.of(args[0]));
        var candidate = PipelineConfig.load(Path.of(args[1]));
        if (args.length == 2) {
            System.out.println(Codec.encode(inspect(original, candidate)));
            return;
        }
        var clean = inspect(original, candidate);
        require(!clean.needsRecoveryReview() && clean.operationId() == null, "Clean scope blocked the existing review");
        Path plan = Path.of(args[2]);
        String digest = PostgresCrossDatabaseRoutePlan.export(original, candidate, plan).documentSha256();
        var result = PostgresCrossDatabaseRouteExecution.execute(original, candidate, plan, digest, Path.of(args[3]), true,
                false, step -> {
                    switch (step) {
                        case ORIGINAL_PREPARED -> {
                            verify(original, candidate, "PENDING", "PENDING", true, false, false);
                            try {
                                var other = PipelineConfig.load(Path.of(args[0]));
                                var otherTarget = PipelineConfig.load(Path.of(args[1]));
                                other.pipelineId = "unrelated";
                                otherTarget.pipelineId = "unrelated";
                                var foreign = inspect(other, otherTarget);
                                require(foreign.state().equals("NATIVE_SCOPE_CONFLICT") && foreign.operationId() == null
                                        && foreign.candidate().reservation().equals("FOREIGN"), "Foreign reservation disclosed identity");
                            } catch (Exception failure) {
                                throw new IllegalStateException(failure);
                            }
                            System.out.println("PASS sees original-only prepare and redacts a foreign target reservation");
                        }
                        case BOTH_PREPARED -> {
                            verify(original, candidate, "PENDING", "PENDING", true, true, false);
                            System.out.println("PASS sees both prepared hints without claiming a decision");
                        }
                        case CANDIDATE_COMMITTED -> {
                            verify(original, candidate, "PENDING", "APPLIED", true, false, true);
                            System.out.println("PASS sees target native commit while original remains prepared");
                        }
                        default -> { }
                    }
                });
        require("CROSS_DATABASE_ROUTE_APPLIED".equals(result.state()), "Native operation did not complete");
        verify(original, candidate, "APPLIED", "APPLIED", false, false, true);
        System.out.println("PASS matches both terminal reservations with read-only native witness hints");
    }

    private static PostgresCrossDatabaseRouteRecovery.Report inspect(PipelineConfig original, PipelineConfig candidate) throws Exception {
        return PostgresCrossDatabaseRouteRecovery.inspect(original, candidate, System.nanoTime() + TimeUnit.SECONDS.toNanos(8));
    }

    private static void verify(PipelineConfig original, PipelineConfig candidate, String originalReservation,
                               String candidateReservation, boolean originalPrepared, boolean candidatePrepared,
                               boolean candidateWitness) {
        try {
            var report = inspect(original, candidate);
            require(report.state().equals("NATIVE_RECOVERY_REVIEW_REQUIRED") && report.operationId() != null
                    && report.decisionAuthority().equals("STANDALONE_CUSTODY_REQUIRED"), report.toString());
            require(report.original().reservation().equals(originalReservation)
                    && report.candidate().reservation().equals(candidateReservation), report.toString());
            require(report.original().preparedTransactions().equals(observation(originalPrepared))
                    && report.candidate().preparedTransactions().equals(observation(candidatePrepared)), report.toString());
            require(report.candidate().commitWitness().equals(observation(candidateWitness)), report.toString());
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static String observation(boolean found) {
        return found ? "OBSERVED_UNVERIFIED" : "NONE_OBSERVED";
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}

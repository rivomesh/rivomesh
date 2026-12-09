package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcCrossDatabaseRoutes;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.cdc.CrossDatabaseRouteExecution.CANDIDATE_RESERVATION_SCHEMA;
import static io.github.rivomesh.cdc.CrossDatabaseRouteExecution.preparedPrefix;
import static io.github.rivomesh.cdc.CrossDatabaseRouteExecution.registryRelation;
import static io.github.rivomesh.cdc.CrossDatabaseRouteExecution.scope;
import static io.github.rivomesh.cdc.CrossDatabaseRouteExecution.witnessRelation;
import static io.github.rivomesh.cdc.CrossDatabaseRoutePreflight.connect;
import static io.github.rivomesh.cdc.CrossDatabaseRoutePreflight.nativeRoutes;
import static io.github.rivomesh.cdc.CrossDatabaseRoutePreflight.physicalDatabase;
import static io.github.rivomesh.cdc.CrossDatabaseRoutePreflight.route;

/** Read-only snapshots of native participants. The participant's catalog cannot reveal the coordinator's decision. */
public final class CrossDatabaseRouteRecovery {
    public record Participant(String reservation, String preparedTransactions, String commitWitness) {}
    public record Report(String state, Participant original, Participant candidate,
                         @JsonInclude(JsonInclude.Include.NON_NULL) UUID operationId,
                         String decisionAuthority) {
        public boolean needsRecoveryReview() {
            return !"NO_NATIVE_RECOVERY_OBSERVED".equals(state);
        }
    }
    private record Reservation(UUID operation, String proof, String state) {}
    private record Scope(JdbcCrossDatabaseRoutes nativeRoutes, String key, Relation registry, boolean registryVisible,
                         String witnessNamespace) {}
    private record Observation(Report report, Reservation original, Reservation candidate, Reservation candidatePending) {}

    private static final String AUTHORITY = "STANDALONE_CUSTODY_REQUIRED";
    private static final Participant UNKNOWN = new Participant("UNAVAILABLE", "UNAVAILABLE", "UNAVAILABLE");
    private static final String ORIGINAL_JOB = JdbcJournal.OBJECT_PREFIX + "job";

    private CrossDatabaseRouteRecovery() {}

    public static Report inspect(PipelineConfig original, PipelineConfig candidate, long ownerDeadlineNanos) throws Exception {
        original.validate();
        candidate.validate();
        var routes = route(original, candidate);
        long now = System.nanoTime();
        long deadline = now + Math.min(TimeUnit.SECONDS.toNanos(7), ownerDeadlineNanos - now);
        try (var a = connect(routes.original(), deadline); var b = connect(routes.candidate(), deadline);
             var guardA = new RepairConnectionGuard(a, remaining(deadline));
             var guardB = new RepairConnectionGuard(b, remaining(deadline))) {
            var originalRoutes = nativeRoutes(routes.original());
            var candidateRoutes = nativeRoutes(routes.candidate());
            var first = observe(a, originalRoutes, b, candidateRoutes, original, candidate);
            a.rollback();
            b.rollback();
            var second = observe(a, originalRoutes, b, candidateRoutes, original, candidate);
            guardA.verify();
            guardB.verify();
            if (!first.equals(second)) return unavailable("NATIVE_OBSERVATION_CHANGED");
            return second.report();
        } catch (SQLException error) {
            remaining(deadline);
            return unavailable("NATIVE_OBSERVATION_UNAVAILABLE");
        } catch (IllegalStateException failure) {
            if ("REPAIR_TIMED_OUT".equals(failure.getMessage())) throw timeout();
            throw failure;
        }
    }

    private static Observation observe(Connection a, JdbcCrossDatabaseRoutes originalRoutes, Connection b,
                                       JdbcCrossDatabaseRoutes candidateRoutes, PipelineConfig original, PipelineConfig candidate)
            throws SQLException {
        originalRoutes.beginRecoveryInspection(a);
        candidateRoutes.beginRecoveryInspection(b);
        var originalDb = physicalDatabase(a, originalRoutes, true).fingerprint();
        var candidateDb = physicalDatabase(b, candidateRoutes, true).fingerprint();
        if (originalDb.equals(candidateDb)) throw new IllegalStateException("CROSS_DATABASE_ROUTE_SAME_DATABASE");
        var journal = original.existingJournalSettings();
        var source = probeScope(a, originalRoutes, scope(originalDb, journal.namespace, original.pipelineId),
                journal.namespace, journal.namespace);
        var target = probeScope(b, candidateRoutes, scope(candidateDb, CANDIDATE_RESERVATION_SCHEMA, "candidate-database"),
                CANDIDATE_RESERVATION_SCHEMA, candidate.targets.getFirst().metadataSchema);

        var sourceReservation = reservation(a, source, null, "PENDING");
        if (sourceReservation == null && source.registryVisible) {
            String currentFingerprint = originalRoutes.currentJournalFingerprint(a,
                    new Relation(journal.namespace, ORIGINAL_JOB), original.pipelineId);
            if (candidate.fingerprint().equals(currentFingerprint)) sourceReservation = reservation(a, source, null, "APPLIED");
        }
        var targetPending = reservation(b, target, null, "PENDING");
        var targetReservation = sourceReservation == null ? null : reservation(b, target, sourceReservation.operation, null);
        boolean foreign = targetPending != null && (sourceReservation == null
                || !targetPending.operation.equals(sourceReservation.operation));
        boolean paired = sourceReservation != null && targetReservation != null
                && sourceReservation.proof.equals(targetReservation.proof);
        boolean conflicting = foreign || targetReservation != null && !paired;
        var sourceStatus = participant(a, source, sourceReservation, false);
        var targetStatus = participant(b, target, paired ? targetReservation : null, foreign || targetReservation != null && !paired);
        String state = conflicting ? "NATIVE_SCOPE_CONFLICT"
                : inconsistent(sourceStatus) || inconsistent(targetStatus) ? "NATIVE_EVIDENCE_CONFLICT"
                : sourceReservation != null || pending(sourceStatus) || pending(targetStatus)
                    ? "NATIVE_RECOVERY_REVIEW_REQUIRED" : "NO_NATIVE_RECOVERY_OBSERVED";
        var report = new Report(state, sourceStatus, targetStatus, paired ? sourceReservation.operation : null, AUTHORITY);
        return new Observation(report, sourceReservation, targetReservation, targetPending);
    }

    private static boolean pending(Participant participant) {
        return "OBSERVED_UNVERIFIED".equals(participant.preparedTransactions());
    }

    private static Scope probeScope(Connection connection, JdbcCrossDatabaseRoutes nativeRoutes, String key,
                                    String namespace, String witnessNamespace) throws SQLException {
        var registry = registryRelation(namespace);
        return new Scope(nativeRoutes, key, registry,
                nativeRoutes.trustedRecoveryTable(connection, registry), witnessNamespace);
    }

    private static boolean inconsistent(Participant participant) {
        return "CONFLICT".equals(participant.commitWitness)
                || "APPLIED".equals(participant.reservation) != "OBSERVED_UNVERIFIED".equals(participant.commitWitness)
                || "NONE".equals(participant.reservation) && pending(participant);
    }

    private static Participant participant(Connection connection, Scope scope, Reservation reservation, boolean foreign) throws SQLException {
        String prefix = preparedPrefix(scope.key);
        boolean prepared = !scope.nativeRoutes.prepared(connection, prefix).isEmpty();
        String witness = "NOT_SCOPED";
        if (reservation != null) {
            var object = witnessRelation(scope.witnessNamespace, reservation.operation);
            witness = switch (scope.nativeRoutes.observeRecoveryWitness(connection, object)) {
                case ABSENT -> "NONE_OBSERVED";
                case OBSERVED -> "OBSERVED_UNVERIFIED";
                case CONFLICT -> "CONFLICT";
            };
        }
        return new Participant(reservation != null ? reservation.state : foreign ? "FOREIGN" : "NONE",
                prepared ? "OBSERVED_UNVERIFIED" : "NONE_OBSERVED", witness);
    }

    private static Reservation reservation(Connection connection, Scope scope, UUID operation, String state) throws SQLException {
        if (!scope.registryVisible) return null;
        var result = scope.nativeRoutes.readIntentReservation(connection, scope.registry, scope.key, operation, state);
        if (result == null) return null;
        if (result.operation() == null || result.proof() == null || !result.proof().matches("[a-f0-9]{64}")
                || result.state() == null || !Set.of("PENDING", "APPLIED", "ABORTED").contains(result.state()))
            throw new SQLException("Invalid native reservation");
        return new Reservation(result.operation(), result.proof(), result.state());
    }

    private static Report unavailable(String state) {
        return new Report(state, UNKNOWN, UNKNOWN, null, AUTHORITY);
    }

    private static long remaining(long deadline) {
        long millis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        if (millis < 1) throw timeout();
        return millis;
    }

    private static IllegalStateException timeout() {
        return new IllegalStateException("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT");
    }
}

package io.github.rivomesh.cdc;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecution.CANDIDATE_RESERVATION_SCHEMA;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecution.preparedPrefix;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecution.registryName;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecution.scope;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecution.witnessName;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflight.connect;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflight.physicalDatabase;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflight.route;

/** Read-only snapshots of native participants. PostgreSQL cannot reveal the standalone coordinator's decision. */
public final class PostgresCrossDatabaseRouteRecovery {
    public record Participant(String reservation, String preparedTransactions, String commitWitness) {}
    public record Report(String state, Participant original, Participant candidate,
                         @JsonInclude(JsonInclude.Include.NON_NULL) UUID operationId,
                         String decisionAuthority) {
        public boolean needsRecoveryReview() {
            return !"NO_NATIVE_RECOVERY_OBSERVED".equals(state);
        }
    }
    private record Reservation(UUID operation, String proof, String state) {}
    private record Scope(String key, String registry, boolean registryVisible, String witnessNamespace) {}
    private record Observation(Report report, Reservation original, Reservation candidate, Reservation candidatePending) {}

    private static final String AUTHORITY = "STANDALONE_CUSTODY_REQUIRED";
    private static final Participant UNKNOWN = new Participant("UNAVAILABLE", "UNAVAILABLE", "UNAVAILABLE");
    private static final String ORIGINAL_JOB = JdbcJournal.OBJECT_PREFIX + "job";

    private PostgresCrossDatabaseRouteRecovery() {}

    public static Report inspect(PipelineConfig original, PipelineConfig candidate, long ownerDeadlineNanos) throws Exception {
        original.validate();
        candidate.validate();
        var routes = route(original, candidate);
        long now = System.nanoTime();
        long deadline = now + Math.min(TimeUnit.SECONDS.toNanos(7), ownerDeadlineNanos - now);
        try (var a = connect(routes.original(), deadline); var b = connect(routes.candidate(), deadline);
             var guardA = new RepairConnectionGuard(a, remaining(deadline));
             var guardB = new RepairConnectionGuard(b, remaining(deadline))) {
            var first = observe(a, b, original, candidate);
            a.rollback();
            b.rollback();
            var second = observe(a, b, original, candidate);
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

    private static Observation observe(Connection a, Connection b, PipelineConfig original, PipelineConfig candidate) throws SQLException {
        begin(a);
        begin(b);
        var originalDb = physicalDatabase(a, true).fingerprint();
        var candidateDb = physicalDatabase(b, true).fingerprint();
        if (originalDb.equals(candidateDb)) throw new IllegalStateException("CROSS_DATABASE_ROUTE_SAME_DATABASE");
        var journal = original.existingJournalSettings();
        var source = probeScope(a, scope(originalDb, journal.namespace, original.pipelineId),
                journal.namespace, journal.namespace);
        var target = probeScope(b, scope(candidateDb, CANDIDATE_RESERVATION_SCHEMA, "candidate-database"),
                CANDIDATE_RESERVATION_SCHEMA, candidate.targets.getFirst().metadataSchema);

        var sourceReservation = reservation(a, source, null, "PENDING");
        if (sourceReservation == null && source.registryVisible) {
            String currentFingerprint = value(a, "SELECT fingerprint FROM ONLY " + Sql.pg(journal.namespace) + "." + Sql.pg(ORIGINAL_JOB)
                    + " WHERE pipeline_id=?", original.pipelineId);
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

    private static Scope probeScope(Connection connection, String key, String namespace, String witnessNamespace)
            throws SQLException {
        String registry = registryName(namespace);
        return new Scope(key, registry, relation(connection, registry), witnessNamespace);
    }

    private static boolean inconsistent(Participant participant) {
        return "CONFLICT".equals(participant.commitWitness)
                || "APPLIED".equals(participant.reservation) != "OBSERVED_UNVERIFIED".equals(participant.commitWitness)
                || "NONE".equals(participant.reservation) && pending(participant);
    }

    private static Participant participant(Connection connection, Scope scope, Reservation reservation, boolean foreign) throws SQLException {
        String prefix = preparedPrefix(scope.key);
        String prepared = value(connection, """
                SELECT EXISTS (SELECT 1 FROM pg_prepared_xacts
                    WHERE database=current_database() AND left(gid,length(?))=?)::text
                """, prefix, prefix);
        String witness = "NOT_SCOPED";
        if (reservation != null) {
            String object = witnessName(scope.witnessNamespace, reservation.operation);
            witness = !relation(connection, object) ? "NONE_OBSERVED"
                    : "true".equals(value(connection, "SELECT (count(*)=1 AND bool_and(proof ~ '^[a-f0-9]{64}$'))::text FROM "
                            + "(SELECT proof FROM ONLY " + object + " LIMIT 2) witness"))
                        ? "OBSERVED_UNVERIFIED" : "CONFLICT";
        }
        return new Participant(reservation != null ? reservation.state : foreign ? "FOREIGN" : "NONE",
                "true".equals(prepared) ? "OBSERVED_UNVERIFIED" : "NONE_OBSERVED", witness);
    }

    private static Reservation reservation(Connection connection, Scope scope, UUID operation, String state) throws SQLException {
        if (!scope.registryVisible) return null;
        String filter = state == null ? "operation=?" : "state=?";
        try (var query = connection.prepareStatement("SELECT operation,proof,state FROM ONLY " + scope.registry
                + " WHERE scope_key=? AND " + filter + " LIMIT 2")) {
            query.setString(1, scope.key);
            query.setObject(2, state == null ? operation : state);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                var result = new Reservation(rows.getObject(1, UUID.class), rows.getString(2), rows.getString(3));
                if (result.operation == null || result.proof == null || !result.proof.matches("[a-f0-9]{64}")
                        || result.state == null || !Set.of("PENDING", "APPLIED", "ABORTED").contains(result.state) || rows.next())
                    throw new SQLException("Invalid native reservation");
                return result;
            }
        }
    }

    private static boolean relation(Connection connection, String object) throws SQLException {
        String kind = value(connection, """
                SELECT relkind::text || relpersistence::text || relrowsecurity::text
                FROM pg_class WHERE oid=to_regclass(?)
                """, object);
        if (kind == null) return false;
        if (!"rpfalse".equals(kind)) throw new SQLException("Invalid native recovery object");
        return true;
    }

    private static String value(Connection connection, String sql, String... arguments) throws SQLException {
        try (var query = connection.prepareStatement(sql)) {
            for (int i = 0; i < arguments.length; i++) query.setString(i + 1, arguments[i]);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                String result = rows.getString(1);
                if (rows.next()) throw new SQLException("Ambiguous native recovery observation");
                return result;
            }
        }
    }

    private static void begin(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        try (var query = connection.createStatement()) {
            query.execute("""
                    SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
                    SET LOCAL search_path TO pg_catalog;
                    SET LOCAL row_security TO off;
                    SET LOCAL statement_timeout='2s';
                    SET LOCAL lock_timeout='250ms'
                    """);
        }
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

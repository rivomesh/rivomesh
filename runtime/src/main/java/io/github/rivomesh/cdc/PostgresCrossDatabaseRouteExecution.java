package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteDecision.Outcome.ABORT;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteDecision.Outcome.COMMIT;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteDecision.Outcome.OPEN;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflight.*;

/** Operator-confirmed 2PC for the pre-copied single-table PostgreSQL profile. */
public final class PostgresCrossDatabaseRouteExecution {
    private static final String PREFIX = "CROSS_DATABASE_ROUTE_";
    static final String CANDIDATE_RESERVATION_SCHEMA = "_rivomesh_cutover";
    private static final Set<String> JOB_FIELDS = Set.of("pipeline_id", "subscription_id", "generation", "epoch",
            "stream_seq", "transaction_id", "transaction_hash");
    private static final Set<String> SNAPSHOT_FIELDS = Set.of("pipeline_id", "subscription_id", "table_id",
            "schema_version", "schema_hash", "snapshot_id", "snapshot_state", "next_part", "row_count", "last_part_hash");

    enum Step { ORIGINAL_PREPARED, BOTH_PREPARED, COMMIT_DECIDED, CANDIDATE_COMMITTED, ORIGINAL_COMMITTED,
        ABORT_DECIDED, CANDIDATE_ROLLED_BACK }
    private enum NativeState { ABSENT, PREPARED, COMMITTED }
    private enum Anchor { ABSENT, PENDING, APPLIED, ABORTED }
    public record Result(String state, UUID operationId, String documentSha256, long sequence) {}

    /** Durable compare-and-set storage, scoped to the approved operation. */
    public interface Coordinator extends AutoCloseable {
        byte[] read(String slot) throws IOException;
        void write(String slot, byte[] expected, byte[] value) throws IOException;
        @Override default void close() throws IOException {}
    }

    private record Participant(Connection connection, String role, String roleOid, String scope, String preparedPrefix,
                               String witness, String reservationNamespace, String registry,
                               PostgresCrossDatabaseRouteDecision state, boolean original) {
        String gid(PostgresCrossDatabaseRouteDecision.Intent intent) {
            return preparedPrefix + intent.coordinator();
        }
        PostgresCrossDatabaseRouteDecision.Attempt attempt(PostgresCrossDatabaseRouteDecision.Intent intent) throws Exception {
            return intent == null ? null : state.attempt(intent, original, gid(intent));
        }
        String roleIdentity() { return Codec.sha256(role + "\n" + roleOid); }
    }
    private record Original(TableSchema schema, PostgresCrossDatabaseRouteDecision.Delivery delivery) {}
    private record Owner(Consumer<Boolean> authorize, Consumer<Boolean> pristine) {
        void require(PostgresCrossDatabaseRouteDecision.Intent intent) { authorize.accept(intent != null); }
    }

    private PostgresCrossDatabaseRouteExecution() {}

    public static Result execute(PipelineConfig original, PipelineConfig candidate, Path planFile, String planDigest,
                                 Path stateDirectory, boolean confirmedOfflineExclusive, boolean abort) throws Exception {
        return execute(original, candidate, planFile, planDigest, stateDirectory, confirmedOfflineExclusive, abort, step -> {});
    }

    static Result execute(PipelineConfig original, PipelineConfig candidate, Path planFile, String planDigest,
                          Path stateDirectory, boolean confirmedOfflineExclusive, boolean abort, Consumer<Step> checkpoint)
            throws Exception {
        if (!confirmedOfflineExclusive) throw refuse("CONFIRM_OFFLINE_EXCLUSIVE_WRITERS_REQUIRED");
        var plan = PostgresCrossDatabaseRoutePlan.read(original, candidate, planFile, planDigest);
        return execute(original, candidate, plan, planDigest, stateDirectory, null, abort, checkpoint, null);
    }

    public static PostgresCrossDatabaseRoutePlan.Plan validateManagedPlan(PipelineConfig original, PipelineConfig candidate,
                                                                         PostgresCrossDatabaseRoutePlan.Approval approval)
            throws Exception {
        route(original, candidate);
        var plan = approval.read(original, candidate);
        if (plan.review().cut().sequence() > 0 && !plan.review().cut().retainedProjectionVerified())
            throw refuse("VERIFIED_RETAINED_PROJECTION_REQUIRED");
        return plan;
    }

    /** The original durable coordinator resumes the two independently identified participants. */
    public static Result executeManaged(PipelineConfig original, PipelineConfig candidate,
                                        PostgresCrossDatabaseRoutePlan.Approval approval, Path stateDirectory,
                                        Consumer<Boolean> authorize, Consumer<Boolean> pristine) throws Exception {
        var plan = approval.read(original, candidate);
        return execute(original, candidate, plan, approval.documentSha256(), stateDirectory, null, false,
                step -> {}, new Owner(authorize, pristine));
    }

    public static Result executeManaged(PipelineConfig original, PipelineConfig candidate,
                                        PostgresCrossDatabaseRoutePlan.Approval approval, Coordinator coordinator,
                                        Consumer<Boolean> authorize, Consumer<Boolean> pristine) throws Exception {
        var plan = approval.read(original, candidate);
        return execute(original, candidate, plan, approval.documentSha256(), null, Objects.requireNonNull(coordinator), false,
                step -> {}, new Owner(authorize, pristine));
    }

    private static Result execute(PipelineConfig original, PipelineConfig candidate, PostgresCrossDatabaseRoutePlan.Plan plan,
                                  String planDigest, Path stateDirectory, Coordinator coordinator, boolean abort,
                                  Consumer<Step> checkpoint, Owner owner)
            throws Exception {
        original.validate();
        candidate.validate();
        var route = route(original, candidate);
        if (CANDIDATE_RESERVATION_SCHEMA.equals(route.to().targetNamespace())
                || CANDIDATE_RESERVATION_SCHEMA.equals(route.candidate().metadataSchema))
            throw refuse("RESERVATION_NAMESPACE_CONFLICT");
        if (plan.review().cut().sequence() > 0 && !plan.review().cut().retainedProjectionVerified())
            throw refuse("VERIFIED_RETAINED_PROJECTION_REQUIRED");
        String originalScope = scope(plan.review().original().databaseSha256(), original.existingJournalSettings().namespace,
                plan.review().pipelineId());
        String candidateScope = scope(plan.review().candidate().databaseSha256(), CANDIDATE_RESERVATION_SCHEMA, "candidate-database");
        try (var state = coordinator == null
                ? new PostgresCrossDatabaseRouteDecision(stateDirectory, originalScope, plan.operationId())
                : new PostgresCrossDatabaseRouteDecision(coordinator)) {
            var intent = state.intent(plan.operationId(), planDigest);
            var decision = state.decision(intent);
            if (abort && decision == COMMIT) throw refuse("COMMIT_DECISION_IRREVERSIBLE");
            if (state.abortSettled(intent, decision)) return result(plan, planDigest, ABORT);
            if (abort && intent == null) throw refuse("COORDINATOR_INTENT_REQUIRED");
            long connectDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            try (var a = connect(route.original(), connectDeadline); var b = connect(route.candidate(), connectDeadline);
                 var journal = new JdbcJournal(original.existingJournalSettings())) {
                if (owner != null) {
                    var sourceDatabase = physicalDatabase(a, false);
                    var targetDatabase = physicalDatabase(b, false);
                    if (sourceDatabase.equals(targetDatabase)) {
                        owner.pristine.accept(intent == null);
                        throw refuse("MANAGED_LOCATION_UNSUPPORTED");
                    }
                }
                var source = participant(a, plan.review().original(), originalScope, journal.settings.namespace,
                        journal.settings.namespace, plan.operationId(), state, true);
                var target = participant(b, plan.review().candidate(), candidateScope, route.candidate().metadataSchema,
                        CANDIDATE_RESERVATION_SCHEMA, plan.operationId(), state, false);
                if (intent != null && (!source.roleIdentity().equals(intent.originalRole()) || !target.roleIdentity().equals(intent.candidateRole())))
                    throw refuse("PARTICIPANT_ROLE_CHANGED");
                return resolve(original, candidate, route, plan, planDigest, journal, source, target, state, intent, decision,
                        abort, checkpoint, owner);
            } catch (SQLException failure) {
                // Winning native statements are determined on retry by durable receipts and prepared transaction identities.
                throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
            }
        }
    }

    private static Result resolve(PipelineConfig original, PipelineConfig candidate, Route route,
                                  PostgresCrossDatabaseRoutePlan.Plan plan, String digest, JdbcJournal journal,
                                  Participant source, Participant target, PostgresCrossDatabaseRouteDecision state,
                                  PostgresCrossDatabaseRouteDecision.Intent intent, PostgresCrossDatabaseRouteDecision.Outcome decision,
                                  boolean abort, Consumer<Step> checkpoint, Owner owner) throws Exception {
        var a = observed(source, intent);
        var b = observed(target, intent);
        var originalAnchor = anchor(source, plan, intent);
        var candidateAnchor = anchor(target, plan, intent);
        if (owner != null) {
            owner.pristine.accept(intent == null && a == NativeState.ABSENT && b == NativeState.ABSENT
                    && originalAnchor == Anchor.ABSENT && candidateAnchor == Anchor.ABSENT);
            owner.require(intent);
        }
        if (intent != null && decision == null) {
            if (a != NativeState.ABSENT || b != NativeState.ABSENT || originalAnchor != Anchor.ABSENT
                    || candidateAnchor != Anchor.ABSENT || source.attempt(intent) != null || target.attempt(intent) != null)
                throw refuse("DECISION_FILE_REQUIRED");
            state.openDecision(intent);
            decision = OPEN;
        }
        if (decision == COMMIT) {
            if (originalAnchor != (a == NativeState.COMMITTED ? Anchor.APPLIED : Anchor.PENDING)
                    || candidateAnchor != (b == NativeState.COMMITTED ? Anchor.APPLIED : Anchor.PENDING))
                throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
            finishCommit(candidate, route, plan, journal, source, target, intent, a, b, checkpoint, owner);
            return result(plan, digest, COMMIT);
        }
        if (a == NativeState.COMMITTED || b == NativeState.COMMITTED) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
        // The participant advisory locks exclude the old sessions. An attempted PREPARE with
        // no native transaction or commit witness can be aborted before any COMMIT decision.
        boolean interruptedPrepare = owner != null && decision == OPEN
                && (a == NativeState.ABSENT && source.attempt(intent) != null
                    || b == NativeState.ABSENT && target.attempt(intent) != null);
        if (abort || decision == ABORT || interruptedPrepare) {
            if (originalAnchor == Anchor.ABORTED && candidateAnchor == Anchor.ABORTED && decision == ABORT
                    && a == NativeState.ABSENT && b == NativeState.ABSENT) {
                state.settleAbort(intent);
                return result(plan, digest, ABORT);
            }
            PostgresCrossDatabaseRoutePlan.verifyCurrent(original, candidate, plan);
            requireCandidateManagementAbsent(target.connection, route);
            var prior = original(original, route, plan.review(), journal, source.connection, false);
            releaseSnapshot(source.connection);
            if (!intent.delivery().equals(prior.delivery)) throw refuse("ORIGINAL_DELIVERY_CHANGED");
            if (decision == OPEN) {
                reserve(source, plan, intent, originalAnchor, a);
                reserve(target, plan, intent, candidateAnchor, b);
                state.decide(intent, ABORT);
                checkpoint.accept(Step.ABORT_DECIDED);
            }
            if (b == NativeState.PREPARED) {
                if (owner != null) owner.require(intent);
                completePrepared(target, intent, ABORT);
                checkpoint.accept(Step.CANDIDATE_ROLLED_BACK);
            }
            if (a == NativeState.PREPARED) {
                if (owner != null) owner.require(intent);
                completePrepared(source, intent, ABORT);
            }
            requireState(source, intent, NativeState.ABSENT);
            requireState(target, intent, NativeState.ABSENT);
            PostgresCrossDatabaseRoutePlan.verifyCurrent(original, candidate, plan);
            var restored = original(original, route, plan.review(), journal, source.connection, false);
            releaseSnapshot(source.connection);
            if (!intent.delivery().equals(restored.delivery)) throw refuse("ORIGINAL_DELIVERY_CHANGED");
            if (candidateAnchor != Anchor.ABORTED) settleIntent(target, plan, intent, Anchor.ABORTED);
            if (originalAnchor != Anchor.ABORTED) settleIntent(source, plan, intent, Anchor.ABORTED);
            state.settleAbort(intent);
            return result(plan, digest, ABORT);
        }
        if (a == NativeState.ABSENT && b == NativeState.PREPARED) throw refuse("ORIGINAL_PREPARED_MISSING");
        PostgresCrossDatabaseRoutePlan.verifyCurrent(original, candidate, plan);
        requireCandidateManagementAbsent(target.connection, route);
        var prior = original(original, route, plan.review(), journal, source.connection, false);
        releaseSnapshot(source.connection);
        if (intent == null) {
            if (owner != null) {
                owner.require(null);
                owner.pristine.accept(false);
            }
            intent = state.saveIntent(plan.operationId(), digest, source.roleIdentity(), target.roleIdentity(), prior.delivery);
            state.openDecision(intent);
        } else if (!intent.delivery().equals(prior.delivery)) {
            throw refuse("ORIGINAL_DELIVERY_CHANGED");
        }
        if (owner != null) owner.require(intent);
        reserve(source, plan, intent, originalAnchor, a);
        if (owner != null) owner.require(intent);
        reserve(target, plan, intent, candidateAnchor, b);
        if (a == NativeState.ABSENT) {
            if (source.attempt(intent) != null) throw refuse("PREPARE_ABSENT_ABORT_REQUIRED");
            var locked = original(original, route, plan.review(), journal, source.connection, true);
            if (!intent.delivery().equals(locked.delivery)) throw refuse("ORIGINAL_DELIVERY_CHANGED");
            prepareOriginal(original, route, plan, journal, source, intent, owner);
            checkpoint.accept(Step.ORIGINAL_PREPARED);
        }
        if (b == NativeState.ABSENT) {
            if (target.attempt(intent) != null) throw refuse("PREPARE_ABSENT_ABORT_REQUIRED");
            prepareCandidate(candidate, route, plan, target, intent, prior.schema, owner);
            checkpoint.accept(Step.BOTH_PREPARED);
        }
        requireState(source, intent, NativeState.PREPARED);
        requireState(target, intent, NativeState.PREPARED);
        if (owner != null) owner.require(intent);
        state.decide(intent, COMMIT);
        checkpoint.accept(Step.COMMIT_DECIDED);
        finishCommit(candidate, route, plan, journal, source, target, intent, NativeState.PREPARED, NativeState.PREPARED, checkpoint, owner);
        return result(plan, digest, COMMIT);
    }

    private static Result result(PostgresCrossDatabaseRoutePlan.Plan plan, String digest, PostgresCrossDatabaseRouteDecision.Outcome outcome) {
        return new Result(outcome == COMMIT ? "CROSS_DATABASE_ROUTE_APPLIED" : "CROSS_DATABASE_ROUTE_ABORTED",
                plan.operationId(), digest, plan.review().cut().sequence());
    }

    private static Participant participant(Connection connection, Relation expected, String scope, String witnessNamespace,
                                           String reservationNamespace, UUID operation, PostgresCrossDatabaseRouteDecision state,
                                           boolean original)
            throws SQLException {
        executeSql(connection, "SET search_path TO pg_catalog");
        executeSql(connection, "SET statement_timeout='5s'");
        executeSql(connection, "SET synchronous_commit TO on");
        if (!physicalDatabase(connection, false).fingerprint().equals(expected.databaseSha256()))
            throw refuse("PHYSICAL_DATABASE_CHANGED");
        String role, roleOid;
        try (var statement = connection.createStatement(); var row = statement.executeQuery("""
                SELECT current_user,session_user,current_setting('fsync'),current_setting('full_page_writes'),
                    current_setting('max_prepared_transactions')::integer,current_setting('wal_level'),
                    (SELECT oid::text FROM pg_roles WHERE rolname=current_user)
                """)) {
            if (!row.next() || !row.getString(1).equals(row.getString(2)) || !"on".equals(row.getString(3))
                    || !"on".equals(row.getString(4)) || row.getInt(5) < 1 || "minimal".equals(row.getString(6)))
                throw refuse("PREPARED_TRANSACTION_PROFILE_UNSUPPORTED");
            role = row.getString(1);
            roleOid = row.getString(7);
            if (roleOid == null) throw refuse("PARTICIPANT_ROLE_CHANGED");
        }
        long advisoryKey = Long.parseUnsignedLong(scope.substring(0, 16), 16);
        if (!"true".equals(text(connection, "SELECT pg_try_advisory_lock(?::bigint)::text", advisoryKey)))
            throw refuse("PARTICIPANT_COORDINATOR_BUSY");
        return new Participant(connection, role, roleOid, scope, preparedPrefix(scope), witnessName(witnessNamespace, operation),
                reservationNamespace, registryName(reservationNamespace), state, original);
    }

    private static Anchor anchor(Participant source, PostgresCrossDatabaseRoutePlan.Plan plan,
                                 PostgresCrossDatabaseRouteDecision.Intent intent) throws Exception {
        var connection = source.connection;
        if (!source.original) requireReservationOwner(source);
        if (text(connection, "SELECT to_regclass(?)::text", source.registry) == null) return Anchor.ABSENT;
        try (var query = statement(connection, "SELECT operation,proof,state FROM " + source.registry
                        + " WHERE scope_key=? AND (operation=? OR state='PENDING') LIMIT 2",
                source.scope, plan.operationId()); var rows = query.executeQuery()) {
            if (!rows.next()) return Anchor.ABSENT;
            if (intent == null || !plan.operationId().equals(rows.getObject(1, UUID.class))
                    || !intent.witness().equals(rows.getString(2))) throw refuse("FOREIGN_ACTIVE_COORDINATOR");
            var status = Anchor.valueOf(rows.getString(3));
            if (status == Anchor.ABSENT || rows.next()) throw refuse("NATIVE_WITNESS_CONFLICT");
            return status;
        }
    }

    private static void reserve(Participant participant, PostgresCrossDatabaseRoutePlan.Plan plan,
                                PostgresCrossDatabaseRouteDecision.Intent intent, Anchor status, NativeState observed)
            throws Exception {
        if (status == Anchor.PENDING) return;
        if (status != Anchor.ABSENT || observed != NativeState.ABSENT) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
        anchorIntent(participant, plan, intent);
    }

    private static void anchorIntent(Participant source, PostgresCrossDatabaseRoutePlan.Plan plan,
                                     PostgresCrossDatabaseRouteDecision.Intent intent) throws Exception {
        var connection = source.connection;
        if (!source.original) {
            executeSql(connection, "CREATE SCHEMA IF NOT EXISTS " + Sql.pg(source.reservationNamespace));
            requireReservationOwner(source);
        }
        executeSql(connection, "CREATE TABLE IF NOT EXISTS " + source.registry
                + " (operation UUID PRIMARY KEY,scope_key VARCHAR(64) NOT NULL,proof VARCHAR(64) NOT NULL,"
                + "state VARCHAR(8) NOT NULL CHECK(state IN ('PENDING','APPLIED','ABORTED')))");
        executeSql(connection, "CREATE UNIQUE INDEX IF NOT EXISTS _rivomesh_route_cutover_one_active ON " + source.registry
                + " (scope_key) WHERE state='PENDING'");
        exactWrite(connection, "INSERT INTO " + source.registry + " VALUES (?,?,?,'PENDING')",
                plan.operationId(), source.scope, intent.witness());
        if (anchor(source, plan, intent) != Anchor.PENDING) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
    }

    private static void requireReservationOwner(Participant participant) throws SQLException {
        String owner = text(participant.connection, "SELECT nspowner::text FROM pg_namespace WHERE nspname=?",
                participant.reservationNamespace);
        if (owner != null && !participant.roleOid.equals(owner)) throw refuse("RESERVATION_NAMESPACE_OWNER_CHANGED");
    }

    private static void settleIntent(Participant source, PostgresCrossDatabaseRoutePlan.Plan plan,
                                     PostgresCrossDatabaseRouteDecision.Intent intent, Anchor status) throws Exception {
        exactWrite(source.connection, "UPDATE " + source.registry + " SET state=?"
                        + " WHERE scope_key=? AND operation=? AND proof=? AND state='PENDING'",
                status.name(), source.scope, plan.operationId(), intent.witness());
    }

    static String scope(String database, String namespace, String id) {
        return Codec.sha256("postgres-cross-database-route\n" + database + "\n" + namespace + "\n" + id);
    }

    static String preparedPrefix(String scope) {
        return "rm_route_" + scope + "_";
    }

    static String witnessName(String namespace, UUID operation) {
        return Sql.pg(namespace) + "." + Sql.pg("rm_route_cut_" + operation.toString().replace("-", ""));
    }

    static String registryName(String namespace) {
        return Sql.pg(namespace) + "._rivomesh_route_cutover_intent";
    }

    private static NativeState observed(Participant participant, PostgresCrossDatabaseRouteDecision.Intent intent) throws Exception {
        var connection = participant.connection;
        var attempt = participant.attempt(intent);
        boolean prepared = false;
        try (var query = statement(connection, """
                SELECT gid,owner,transaction::text FROM pg_prepared_xacts
                WHERE database=current_database() AND left(gid,length(?))=? LIMIT 2
                """, participant.preparedPrefix, participant.preparedPrefix); var rows = query.executeQuery()) {
            if (rows.next()) {
                if (attempt == null || !attempt.gid().equals(rows.getString(1)) || !participant.role.equals(rows.getString(2))
                        || !attempt.xid().equals(rows.getString(3)) || rows.next()) throw refuse("FOREIGN_PREPARED_TRANSACTION");
                prepared = true;
            }
        }
        if (text(connection, "SELECT to_regclass(?)::text", participant.witness) == null)
            return prepared ? NativeState.PREPARED : NativeState.ABSENT;
        if (prepared || attempt == null || !Objects.equals(attempt.witness(),
                text(connection, "SELECT proof FROM " + participant.witness))) throw refuse("NATIVE_WITNESS_CONFLICT");
        return NativeState.COMMITTED;
    }

    private static void requireState(Participant participant, PostgresCrossDatabaseRouteDecision.Intent intent, NativeState expected)
            throws Exception {
        if (observed(participant, intent) != expected) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
    }

    private static Original original(PipelineConfig config, Route route, Review review, JdbcJournal journal,
                                     Connection connection, boolean forPrepare) throws Exception {
        try (var guard = new RepairConnectionGuard(connection, 15_000)) {
            pin(connection, route.from(), !forPrepare);
            if (forPrepare) {
                journal.locked(connection);
                journal.subscription(connection, review.subscriptionId(), true);
            }
            var evidence = cut(config, route, journal, connection);
            if (!evidence.cut().equals(review.cut()) || !evidence.schema().qualifiedName().equals(review.sourceTable()))
                throw refuse("PLAN_CUT_CHANGED");
            var schema = evidence.schema();
            String generation = review.cut().generation();
            if (forPrepare) {
                var snapshot = journal.snapshot(connection, "source", schema.id, true);
                try (var sink = JdbcSink.reviewedMysqlDdl(config.targetSettings(route.original(), generation), connection)) {
                    sink.requireRouteCut(connection, schema, snapshot, review.cut().sequence(), review.cut().journalEpoch());
                }
                TargetOwnership.lockAndVerify(connection, route.from().targetNamespace(), route.from().targetTable(),
                        review.pipelineId(), review.subscriptionId(), generation, TargetOwnership.CURRENT_TABLE);
            } else {
                TargetOwnership.verify(connection, route.from().targetNamespace(), route.from().targetTable(),
                        review.pipelineId(), review.subscriptionId(), generation, TargetOwnership.CURRENT_TABLE);
            }
            requireRelation(connection, route.from(), review.original(), !forPrepare);
            verifyRows(connection, route.from(), schema, review, guard);
            var delivery = delivery(connection, route.original(), review, schema, config.fingerprint(), forPrepare);
            guard.verify();
            return new Original(schema, delivery);
        }
    }

    private static void requireRelation(Connection connection, TableRouting.Rule rule, Relation expected, boolean readOnly)
            throws SQLException {
        if (!relation(connection, physicalDatabase(connection, readOnly), rule).equals(expected))
            throw refuse("NATIVE_RELATION_CHANGED");
    }

    private static PostgresCrossDatabaseRouteDecision.Delivery delivery(Connection connection, PipelineConfig.Target target,
            Review review, TableSchema schema, String expectedFingerprint, boolean lock) throws Exception {
        String clause = " WHERE pipeline_id=? AND subscription_id=?";
        String job = text(connection, "SELECT (to_jsonb(receipt)-'fingerprint')::text FROM " + receipt(target, "job")
                        + " receipt" + clause + " AND fingerprint=?" + (lock ? " FOR UPDATE" : ""),
                review.pipelineId(), review.subscriptionId(), expectedFingerprint);
        String snapshot = text(connection, "SELECT to_jsonb(receipt)::text FROM " + receipt(target, "table")
                        + " receipt" + clause + " AND table_id=?" + (lock ? " FOR UPDATE" : ""),
                review.pipelineId(), review.subscriptionId(), schema.id);
        if (job == null || snapshot == null) throw refuse("NATIVE_RECEIPT_MISSING");
        var jobObject = Codec.JSON.readTree(job);
        Set<String> keys = keys(jobObject);
        if (keys.contains("skip_operation") && keys.contains("skip_hash")) {
            if (!jobObject.get("skip_operation").isNull() || !jobObject.get("skip_hash").isNull())
                throw refuse("NATIVE_RECEIPT_PROFILE_UNSUPPORTED");
            keys.removeAll(Set.of("skip_operation", "skip_hash"));
        }
        var snapshotObject = Codec.JSON.readTree(snapshot);
        var cut = review.cut();
        if (!keys.equals(JOB_FIELDS) || !keys(snapshotObject).equals(SNAPSHOT_FIELDS)
                || cut.targetEpoch() != jobObject.path("epoch").asLong(-1) || cut.sequence() != jobObject.path("stream_seq").asLong(-1)
                || !cut.generation().equals(jobObject.path("generation").asText())
                || !Objects.equals(cut.targetReceiptSha256(), jobObject.path("transaction_hash").asText(null))
                || !cut.snapshotId().equals(snapshotObject.path("snapshot_id").asText())
                || !"COMPLETE".equals(snapshotObject.path("snapshot_state").asText()))
            throw refuse("NATIVE_RECEIPT_PROFILE_UNSUPPORTED");
        return new PostgresCrossDatabaseRouteDecision.Delivery(job, snapshot, Codec.sha256(Codec.encode(schema)));
    }

    private static Set<String> keys(com.fasterxml.jackson.databind.JsonNode object) {
        var keys = new HashSet<String>();
        object.fieldNames().forEachRemaining(keys::add);
        return keys;
    }

    private static void prepareOriginal(PipelineConfig original, Route route, PostgresCrossDatabaseRoutePlan.Plan plan,
                                        JdbcJournal journal, Participant source, PostgresCrossDatabaseRouteDecision.Intent intent, Owner owner)
            throws Exception {
        var connection = source.connection;
        var review = plan.review();
        var cut = review.cut();
        long epoch = Math.addExact(cut.journalEpoch(), 1);
        exactWrite(connection, "UPDATE " + receipt(route.original(), "job")
                        + " SET fingerprint=? WHERE pipeline_id=? AND subscription_id=? AND fingerprint=? AND epoch=?",
                Codec.sha256("retired:" + intent.witness()), review.pipelineId(), review.subscriptionId(), original.fingerprint(), cut.targetEpoch());
        exactWrite(connection, "UPDATE " + journal.table("job")
                        + " SET fingerprint=?,epoch=?,owner=NULL,lease_until=0 WHERE pipeline_id=? AND fingerprint=? AND epoch=?",
                plan.candidateFingerprint(), epoch, review.pipelineId(), plan.originalFingerprint(), cut.journalEpoch());
        settleIntent(source, plan, intent, Anchor.APPLIED);
        prepare(source, intent, owner);
    }

    private static void prepareCandidate(PipelineConfig candidate, Route route, PostgresCrossDatabaseRoutePlan.Plan plan,
                                         Participant target, PostgresCrossDatabaseRouteDecision.Intent intent, TableSchema schema, Owner owner)
            throws Exception {
        var connection = target.connection;
        var review = plan.review();
        var settings = candidate.targetSettings(route.candidate(), review.cut().generation());
        try (var guard = new RepairConnectionGuard(connection, 15_000)) {
            pin(connection, route.to(), false);
            requireRelation(connection, route.to(), review.candidate(), false);
            requireUnclaimed(connection, route);
            requireCandidateManagementAbsent(connection, route);
            verifyRows(connection, route.to(), schema, review, guard);
            executeSql(connection, "CREATE SCHEMA " + Sql.pg(route.candidate().metadataSchema));
            try (var sink = JdbcSink.reviewedMysqlDdl(settings, connection)) {
                sink.validateShape(connection, schema);
                sink.createMetadata(connection);
            }
            TargetOwnership.createUnclaimedPostgres(connection, route.to().targetNamespace());
            TargetOwnership.claim(connection, route.to().targetNamespace(), route.to().targetTable(), review.pipelineId(),
                    review.subscriptionId(), review.cut().generation(), TargetOwnership.CURRENT_TABLE);
            String job = receipt(route.candidate(), "job");
            String snapshot = receipt(route.candidate(), "table");
            if (Codec.JSON.readTree(intent.delivery().job()).has("skip_operation")) {
                executeSql(connection, "ALTER TABLE " + job + " ADD COLUMN skip_operation VARCHAR(128), ADD COLUMN skip_hash VARCHAR(64)");
            }
            exactWrite(connection, "INSERT INTO " + job + " SELECT (jsonb_populate_record(NULL::" + job
                    + ", ?::jsonb || jsonb_build_object('fingerprint', ?::text))).*", intent.delivery().job(), plan.candidateFingerprint());
            exactWrite(connection, "INSERT INTO " + snapshot + " SELECT (jsonb_populate_record(NULL::" + snapshot + ", ?::jsonb)).*",
                    intent.delivery().snapshot());
            if (!intent.delivery().equals(delivery(connection, route.candidate(), review, schema, plan.candidateFingerprint(), true)))
                throw refuse("CANDIDATE_DELIVERY_CHANGED");
            settleIntent(target, plan, intent, Anchor.APPLIED);
            guard.verify();
            prepare(target, intent, owner);
        }
    }

    private static void requireCandidateManagementAbsent(Connection connection, Route route) throws SQLException {
        if (text(connection, "SELECT to_regnamespace(?)::text", Sql.pg(route.candidate().metadataSchema)) != null)
            throw refuse("CANDIDATE_MANAGEMENT_NAMESPACE_MUST_BE_ABSENT");
    }

    private static void finishCommit(PipelineConfig candidate, Route route, PostgresCrossDatabaseRoutePlan.Plan plan,
                                     JdbcJournal journal, Participant source, Participant target,
                                     PostgresCrossDatabaseRouteDecision.Intent intent, NativeState a, NativeState b,
                                     Consumer<Step> checkpoint, Owner owner) throws Exception {
        if (a == NativeState.COMMITTED && b == NativeState.COMMITTED) return;
        if (a != NativeState.PREPARED || b == NativeState.ABSENT) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
        if (b == NativeState.PREPARED) {
            if (owner != null) owner.require(intent);
            completePrepared(target, intent, COMMIT);
            checkpoint.accept(Step.CANDIDATE_COMMITTED);
        }
        var review = plan.review();
        var schemas = journal.currentSchemas(source.connection);
        if (schemas.size() != 1 || !schemas.getFirst().qualifiedName().equals(review.sourceTable()))
            throw refuse("ORIGINAL_DELIVERY_CHANGED");
        var schema = schemas.getFirst();
        var connection = target.connection;
        try (var guard = new RepairConnectionGuard(connection, 15_000)) {
            pin(connection, route.to(), false);
            requireState(target, intent, NativeState.COMMITTED);
            if (anchor(target, plan, intent) != Anchor.APPLIED) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
            requireRelation(connection, route.to(), review.candidate(), false);
            verifyRows(connection, route.to(), schema, review, guard);
            TargetOwnership.lockAndVerify(connection, route.to().targetNamespace(), route.to().targetTable(),
                    review.pipelineId(), review.subscriptionId(), review.cut().generation(), TargetOwnership.CURRENT_TABLE);
            if (!intent.delivery().equals(delivery(connection, route.candidate(), review, schema, candidate.fingerprint(), true)))
                throw refuse("CANDIDATE_DELIVERY_CHANGED");
            requireState(source, intent, NativeState.PREPARED);
            if (owner != null) owner.require(intent);
            guard.verify();
            completePrepared(source, intent, COMMIT);
            checkpoint.accept(Step.ORIGINAL_COMMITTED);
        }
        releaseSnapshot(connection);
        requireState(source, intent, NativeState.COMMITTED);
        requireState(target, intent, NativeState.COMMITTED);
    }

    private static void prepare(Participant participant, PostgresCrossDatabaseRouteDecision.Intent intent, Owner owner) throws Exception {
        var connection = participant.connection;
        if ("false".equals(text(connection, """
                SELECT ((SELECT count(*) FROM pg_prepared_xacts) <
                    current_setting('max_prepared_transactions')::int)::text
                """))) throw refuse("PREPARED_TRANSACTION_CAPACITY");
        String xid = text(connection, "SELECT pg_current_xact_id()::xid::text");
        if (xid == null || !xid.matches("[0-9]{1,10}")) throw refuse("NATIVE_XID_MISSING");
        if (owner != null) owner.require(intent);
        var attempt = participant.state.saveAttempt(intent, participant.original, participant.gid(intent), xid);
        executeSql(connection, "CREATE TABLE " + participant.witness + " (proof VARCHAR(64) PRIMARY KEY)");
        exactWrite(connection, "INSERT INTO " + participant.witness + " VALUES (?)", attempt.witness());
        try {
            executeSql(connection, "PREPARE TRANSACTION '" + attempt.gid() + "'");
        } catch (SQLException failure) {
            if ("53200".equals(failure.getSQLState())) throw refuse("PREPARED_TRANSACTION_CAPACITY");
            throw failure;
        }
        connection.setAutoCommit(true);
        requireState(participant, intent, NativeState.PREPARED);
    }

    private static void completePrepared(Participant participant, PostgresCrossDatabaseRouteDecision.Intent intent,
                                         PostgresCrossDatabaseRouteDecision.Outcome outcome) throws SQLException {
        String action = outcome == COMMIT ? "COMMIT PREPARED " : "ROLLBACK PREPARED ";
        executeSql(participant.connection, action + "'" + participant.gid(intent) + "'");
    }

    private static void releaseSnapshot(Connection connection) throws SQLException {
        connection.rollback();
        connection.setAutoCommit(true);
    }

    private static String receipt(PipelineConfig.Target target, String kind) {
        return Sql.pg(target.metadataSchema) + "." + Sql.pg(PostgresTargetObjectMigration.name(kind));
    }

    private static java.sql.PreparedStatement statement(Connection connection, String sql, Object... values) throws SQLException {
        var statement = connection.prepareStatement(sql);
        try {
            for (int i = 0; i < values.length; i++) statement.setObject(i + 1, values[i]);
            return statement;
        } catch (SQLException failure) {
            statement.close();
            throw failure;
        }
    }

    private static String text(Connection connection, String sql, Object... values) throws SQLException {
        try (var query = statement(connection, sql, values); var rows = query.executeQuery()) {
            if (!rows.next()) return null;
            String result = rows.getString(1);
            if (rows.next()) throw refuse("NATIVE_RECEIPT_AMBIGUOUS");
            return result;
        }
    }

    private static void exactWrite(Connection connection, String sql, Object... values) throws SQLException {
        try (var query = statement(connection, sql, values)) {
            if (query.executeUpdate() != 1) throw refuse("NATIVE_RECEIPT_CHANGED");
        }
    }

    private static void executeSql(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) { statement.execute(sql); }
    }

    private static IllegalStateException refuse(String reason) {
        return new IllegalStateException(PREFIX + reason);
    }
}

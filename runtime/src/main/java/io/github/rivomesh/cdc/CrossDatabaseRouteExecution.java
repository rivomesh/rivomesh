package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.api.JdbcCrossDatabaseRoutes;
import io.github.rivomesh.api.JdbcTargetMaintenance;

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

import static io.github.rivomesh.cdc.CrossDatabaseRouteDecision.Outcome.ABORT;
import static io.github.rivomesh.cdc.CrossDatabaseRouteDecision.Outcome.COMMIT;
import static io.github.rivomesh.cdc.CrossDatabaseRouteDecision.Outcome.OPEN;
import static io.github.rivomesh.cdc.CrossDatabaseRoutePreflight.*;

/** Operator-confirmed 2PC for the pre-copied single-table route profile. */
public final class CrossDatabaseRouteExecution {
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

    private record Participant(Connection connection, JdbcCrossDatabaseRoutes nativeRoutes, String role, String roleOid,
                               String scope, String preparedPrefix, JdbcTargetMaintenance.Relation witness,
                               String reservationNamespace, JdbcTargetMaintenance.Relation registry,
                               CrossDatabaseRouteDecision state, boolean original) {
        String gid(CrossDatabaseRouteDecision.Intent intent) {
            return preparedPrefix + intent.coordinator();
        }
        CrossDatabaseRouteDecision.Attempt attempt(CrossDatabaseRouteDecision.Intent intent) throws Exception {
            return intent == null ? null : state.attempt(intent, original, gid(intent));
        }
        String roleIdentity() { return Codec.sha256(role + "\n" + roleOid); }
    }
    private record Original(TableSchema schema, CrossDatabaseRouteDecision.Delivery delivery) {}
    private record Owner(Consumer<Boolean> authorize, Consumer<Boolean> pristine) {
        void require(CrossDatabaseRouteDecision.Intent intent) { authorize.accept(intent != null); }
    }

    private CrossDatabaseRouteExecution() {}

    public static Result execute(PipelineConfig original, PipelineConfig candidate, Path planFile, String planDigest,
                                 Path stateDirectory, boolean confirmedOfflineExclusive, boolean abort) throws Exception {
        return execute(original, candidate, planFile, planDigest, stateDirectory, confirmedOfflineExclusive, abort, step -> {});
    }

    static Result execute(PipelineConfig original, PipelineConfig candidate, Path planFile, String planDigest,
                          Path stateDirectory, boolean confirmedOfflineExclusive, boolean abort, Consumer<Step> checkpoint)
            throws Exception {
        if (!confirmedOfflineExclusive) throw refuse("CONFIRM_OFFLINE_EXCLUSIVE_WRITERS_REQUIRED");
        var plan = CrossDatabaseRoutePlan.read(original, candidate, planFile, planDigest);
        return execute(original, candidate, plan, planDigest, stateDirectory, null, abort, checkpoint, null);
    }

    public static CrossDatabaseRoutePlan.Plan validateManagedPlan(PipelineConfig original, PipelineConfig candidate,
                                                                         CrossDatabaseRoutePlan.Approval approval)
            throws Exception {
        route(original, candidate);
        var plan = approval.read(original, candidate);
        if (plan.review().cut().sequence() > 0 && !plan.review().cut().retainedProjectionVerified())
            throw refuse("VERIFIED_RETAINED_PROJECTION_REQUIRED");
        return plan;
    }

    /** The original durable coordinator resumes the two independently identified participants. */
    public static Result executeManaged(PipelineConfig original, PipelineConfig candidate,
                                        CrossDatabaseRoutePlan.Approval approval, Path stateDirectory,
                                        Consumer<Boolean> authorize, Consumer<Boolean> pristine) throws Exception {
        var plan = approval.read(original, candidate);
        return execute(original, candidate, plan, approval.documentSha256(), stateDirectory, null, false,
                step -> {}, new Owner(authorize, pristine));
    }

    public static Result executeManaged(PipelineConfig original, PipelineConfig candidate,
                                        CrossDatabaseRoutePlan.Approval approval, Coordinator coordinator,
                                        Consumer<Boolean> authorize, Consumer<Boolean> pristine) throws Exception {
        var plan = approval.read(original, candidate);
        return execute(original, candidate, plan, approval.documentSha256(), null, Objects.requireNonNull(coordinator), false,
                step -> {}, new Owner(authorize, pristine));
    }

    private static Result execute(PipelineConfig original, PipelineConfig candidate, CrossDatabaseRoutePlan.Plan plan,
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
                ? new CrossDatabaseRouteDecision(stateDirectory, originalScope, plan.operationId())
                : new CrossDatabaseRouteDecision(coordinator)) {
            var intent = state.intent(plan.operationId(), planDigest);
            var decision = state.decision(intent);
            if (abort && decision == COMMIT) throw refuse("COMMIT_DECISION_IRREVERSIBLE");
            if (state.abortSettled(intent, decision)) return result(plan, planDigest, ABORT);
            if (abort && intent == null) throw refuse("COORDINATOR_INTENT_REQUIRED");
            long connectDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            try (var a = connect(route.original(), connectDeadline); var b = connect(route.candidate(), connectDeadline);
                 var journal = new JdbcJournal(original.existingJournalSettings())) {
                var originalRoutes = nativeRoutes(route.original());
                var candidateRoutes = nativeRoutes(route.candidate());
                if (owner != null) {
                    var sourceDatabase = physicalDatabase(a, originalRoutes, false);
                    var targetDatabase = physicalDatabase(b, candidateRoutes, false);
                    if (sourceDatabase.equals(targetDatabase)) {
                        owner.pristine.accept(intent == null);
                        throw refuse("MANAGED_LOCATION_UNSUPPORTED");
                    }
                }
                var source = participant(a, originalRoutes, plan.review().original(), originalScope, journal.settings.namespace,
                        journal.settings.namespace, plan.operationId(), state, true);
                var target = participant(b, candidateRoutes, plan.review().candidate(), candidateScope, route.candidate().metadataSchema,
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
                                  CrossDatabaseRoutePlan.Plan plan, String digest, JdbcJournal journal,
                                  Participant source, Participant target, CrossDatabaseRouteDecision state,
                                  CrossDatabaseRouteDecision.Intent intent, CrossDatabaseRouteDecision.Outcome decision,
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
            CrossDatabaseRoutePlan.verifyCurrent(original, candidate, plan);
            requireCandidateManagementAbsent(target, route);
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
            CrossDatabaseRoutePlan.verifyCurrent(original, candidate, plan);
            var restored = original(original, route, plan.review(), journal, source.connection, false);
            releaseSnapshot(source.connection);
            if (!intent.delivery().equals(restored.delivery)) throw refuse("ORIGINAL_DELIVERY_CHANGED");
            if (candidateAnchor != Anchor.ABORTED) settleIntent(target, plan, intent, Anchor.ABORTED);
            if (originalAnchor != Anchor.ABORTED) settleIntent(source, plan, intent, Anchor.ABORTED);
            state.settleAbort(intent);
            return result(plan, digest, ABORT);
        }
        if (a == NativeState.ABSENT && b == NativeState.PREPARED) throw refuse("ORIGINAL_PREPARED_MISSING");
        CrossDatabaseRoutePlan.verifyCurrent(original, candidate, plan);
        requireCandidateManagementAbsent(target, route);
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

    private static Result result(CrossDatabaseRoutePlan.Plan plan, String digest, CrossDatabaseRouteDecision.Outcome outcome) {
        return new Result(outcome == COMMIT ? "CROSS_DATABASE_ROUTE_APPLIED" : "CROSS_DATABASE_ROUTE_ABORTED",
                plan.operationId(), digest, plan.review().cut().sequence());
    }

    private static Participant participant(Connection connection, JdbcCrossDatabaseRoutes routes, Relation expected,
                                           String scope, String witnessNamespace,
                                           String reservationNamespace, UUID operation, CrossDatabaseRouteDecision state,
                                           boolean original)
            throws SQLException {
        routes.configureParticipant(connection);
        if (!physicalDatabase(connection, routes, false).fingerprint().equals(expected.databaseSha256()))
            throw refuse("PHYSICAL_DATABASE_CHANGED");
        var participant = routes.participant(connection);
        long advisoryKey = Long.parseUnsignedLong(scope.substring(0, 16), 16);
        if (!routes.lockCoordinator(connection, advisoryKey)) throw refuse("PARTICIPANT_COORDINATOR_BUSY");
        return new Participant(connection, routes, participant.role(), participant.roleId(), scope, preparedPrefix(scope),
                witnessRelation(witnessNamespace, operation), reservationNamespace, registryRelation(reservationNamespace), state, original);
    }

    private static Anchor anchor(Participant source, CrossDatabaseRoutePlan.Plan plan,
                                 CrossDatabaseRouteDecision.Intent intent) throws Exception {
        var connection = source.connection;
        if (!source.original) requireReservationOwner(source);
        if (!source.nativeRoutes.relationExists(connection, source.registry)) return Anchor.ABSENT;
        var reservations = source.nativeRoutes.cutoverStore().activeReservations(connection, source.registry,
                source.scope, plan.operationId());
        if (reservations.isEmpty()) return Anchor.ABSENT;
        var reservation = reservations.getFirst();
        if (intent == null || !plan.operationId().equals(reservation.operation())
                || !intent.witness().equals(reservation.proof())) throw refuse("FOREIGN_ACTIVE_COORDINATOR");
        var status = Anchor.valueOf(reservation.state());
        if (status == Anchor.ABSENT || reservations.size() > 1) throw refuse("NATIVE_WITNESS_CONFLICT");
        return status;
    }

    private static void reserve(Participant participant, CrossDatabaseRoutePlan.Plan plan,
                                CrossDatabaseRouteDecision.Intent intent, Anchor status, NativeState observed)
            throws Exception {
        if (status == Anchor.PENDING) return;
        if (status != Anchor.ABSENT || observed != NativeState.ABSENT) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
        anchorIntent(participant, plan, intent);
    }

    private static void anchorIntent(Participant source, CrossDatabaseRoutePlan.Plan plan,
                                     CrossDatabaseRouteDecision.Intent intent) throws Exception {
        var connection = source.connection;
        var store = source.nativeRoutes.cutoverStore();
        if (!source.original) {
            store.createNamespace(connection, source.reservationNamespace, true);
            requireReservationOwner(source);
        }
        source.nativeRoutes.createIntentRegistry(connection, source.registry);
        if (store.reserve(connection, source.registry, source.scope, plan.operationId(), intent.witness()) != 1)
            throw refuse("NATIVE_RECEIPT_CHANGED");
        if (anchor(source, plan, intent) != Anchor.PENDING) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
    }

    private static void requireReservationOwner(Participant participant) throws SQLException {
        String owner = participant.nativeRoutes.namespaceOwner(participant.connection,
                participant.reservationNamespace);
        if (owner != null && !participant.roleOid.equals(owner)) throw refuse("RESERVATION_NAMESPACE_OWNER_CHANGED");
    }

    private static void settleIntent(Participant source, CrossDatabaseRoutePlan.Plan plan,
                                     CrossDatabaseRouteDecision.Intent intent, Anchor status) throws Exception {
        if (source.nativeRoutes.cutoverStore().settle(source.connection, source.registry, source.scope,
                plan.operationId(), intent.witness(), status.name()) != 1) throw refuse("NATIVE_RECEIPT_CHANGED");
    }

    static String scope(String database, String namespace, String id) {
        return Codec.sha256(LegacyJdbcOperations.name("crossDatabaseRouteProofDomain", "cross-database-route") + "\n" + database + "\n" + namespace + "\n" + id);
    }

    static String preparedPrefix(String scope) {
        return "rm_route_" + scope + "_";
    }

    static JdbcTargetMaintenance.Relation witnessRelation(String namespace, UUID operation) {
        return new JdbcTargetMaintenance.Relation(namespace, "rm_route_cut_" + operation.toString().replace("-", ""));
    }

    static JdbcTargetMaintenance.Relation registryRelation(String namespace) {
        return new JdbcTargetMaintenance.Relation(namespace, "_rivomesh_route_cutover_intent");
    }

    private static NativeState observed(Participant participant, CrossDatabaseRouteDecision.Intent intent) throws Exception {
        var connection = participant.connection;
        var attempt = participant.attempt(intent);
        var observed = participant.nativeRoutes.prepared(connection, participant.preparedPrefix);
        boolean prepared = !observed.isEmpty();
        if (prepared) {
            var transaction = observed.getFirst();
            if (attempt == null || !attempt.gid().equals(transaction.id()) || !participant.role.equals(transaction.owner())
                    || !attempt.xid().equals(transaction.transactionId()) || observed.size() != 1)
                throw refuse("FOREIGN_PREPARED_TRANSACTION");
        }
        if (!participant.nativeRoutes.relationExists(connection, participant.witness))
            return prepared ? NativeState.PREPARED : NativeState.ABSENT;
        if (prepared || attempt == null || !Objects.equals(attempt.witness(),
                participant.nativeRoutes.readCommitWitness(connection, participant.witness, PREFIX + "NATIVE_RECEIPT_AMBIGUOUS")))
            throw refuse("NATIVE_WITNESS_CONFLICT");
        return NativeState.COMMITTED;
    }

    private static void requireState(Participant participant, CrossDatabaseRouteDecision.Intent intent, NativeState expected)
            throws Exception {
        if (observed(participant, intent) != expected) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
    }

    private static Original original(PipelineConfig config, Route route, Review review, JdbcJournal journal,
                                     Connection connection, boolean forPrepare) throws Exception {
        try (var guard = new RepairConnectionGuard(connection, 15_000)) {
            var nativeRoutes = nativeRoutes(route.original());
            pin(connection, nativeRoutes, route.from(), !forPrepare);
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
                try (var sink = JdbcSink.openSchemaReview(config.targetSettings(route.original(), generation), connection)) {
                    sink.requireRouteCut(connection, schema, snapshot, review.cut().sequence(), review.cut().journalEpoch());
                }
                TargetOwnership.lockAndVerify(connection, route.from().targetNamespace(), route.from().targetTable(),
                        review.pipelineId(), review.subscriptionId(), generation, JdbcTargets.dialect(route.original()).ownershipTable());
            } else {
                TargetOwnership.verify(connection, route.from().targetNamespace(), route.from().targetTable(),
                        review.pipelineId(), review.subscriptionId(), generation, JdbcTargets.dialect(route.original()).ownershipTable());
            }
            requireRelation(connection, nativeRoutes, route.from(), review.original(), !forPrepare);
            verifyRows(connection, route.original(), route.from(), schema, review, guard);
            var delivery = delivery(connection, route.original(), review, schema, config.fingerprint(), forPrepare);
            guard.verify();
            return new Original(schema, delivery);
        }
    }

    private static void requireRelation(Connection connection, JdbcCrossDatabaseRoutes nativeRoutes,
                                        TableRouting.Rule rule, Relation expected, boolean readOnly)
            throws SQLException {
        if (!relation(connection, nativeRoutes, physicalDatabase(connection, nativeRoutes, readOnly), rule).equals(expected))
            throw refuse("NATIVE_RELATION_CHANGED");
    }

    private static CrossDatabaseRouteDecision.Delivery delivery(Connection connection, PipelineConfig.Target target,
            Review review, TableSchema schema, String expectedFingerprint, boolean lock) throws Exception {
        var nativeRoutes = nativeRoutes(target);
        var jobReceipt = nativeRoutes.readReceiptDocument(connection, JdbcTargets.receiptRelation(target, "job"),
                review.pipelineId(), review.subscriptionId(), null, expectedFingerprint, lock, PREFIX + "NATIVE_RECEIPT_AMBIGUOUS");
        var snapshotReceipt = nativeRoutes.readReceiptDocument(connection, JdbcTargets.receiptRelation(target, "table"),
                review.pipelineId(), review.subscriptionId(), schema.id, null, lock, PREFIX + "NATIVE_RECEIPT_AMBIGUOUS");
        if (jobReceipt == null || snapshotReceipt == null) throw refuse("NATIVE_RECEIPT_MISSING");
        String job = jobReceipt.withoutFingerprint();
        String snapshot = snapshotReceipt.row();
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
        return new CrossDatabaseRouteDecision.Delivery(job, snapshot, Codec.sha256(Codec.encode(schema)));
    }

    private static Set<String> keys(com.fasterxml.jackson.databind.JsonNode object) {
        var keys = new HashSet<String>();
        object.fieldNames().forEachRemaining(keys::add);
        return keys;
    }

    private static void prepareOriginal(PipelineConfig original, Route route, CrossDatabaseRoutePlan.Plan plan,
                                        JdbcJournal journal, Participant source, CrossDatabaseRouteDecision.Intent intent, Owner owner)
            throws Exception {
        var connection = source.connection;
        var review = plan.review();
        var cut = review.cut();
        long epoch = Math.addExact(cut.journalEpoch(), 1);
        if (source.nativeRoutes.cutoverStore().retireReceipt(connection, JdbcTargets.receiptRelation(route.original(), "job"),
                review.pipelineId(), review.subscriptionId(), cut.targetEpoch(), original.fingerprint(),
                Codec.sha256("retired:" + intent.witness())) != 1) throw refuse("NATIVE_RECEIPT_CHANGED");
        exactWrite(connection, "UPDATE " + journal.table("job")
                        + " SET fingerprint=?,epoch=?,owner=NULL,lease_until=0 WHERE pipeline_id=? AND fingerprint=? AND epoch=?",
                plan.candidateFingerprint(), epoch, review.pipelineId(), plan.originalFingerprint(), cut.journalEpoch());
        settleIntent(source, plan, intent, Anchor.APPLIED);
        prepare(source, intent, owner);
    }

    private static void prepareCandidate(PipelineConfig candidate, Route route, CrossDatabaseRoutePlan.Plan plan,
                                         Participant target, CrossDatabaseRouteDecision.Intent intent, TableSchema schema, Owner owner)
            throws Exception {
        var connection = target.connection;
        var review = plan.review();
        var settings = candidate.targetSettings(route.candidate(), review.cut().generation());
        try (var guard = new RepairConnectionGuard(connection, 15_000)) {
            pin(connection, target.nativeRoutes, route.to(), false);
            requireRelation(connection, target.nativeRoutes, route.to(), review.candidate(), false);
            requireUnclaimed(connection, route);
            requireCandidateManagementAbsent(target, route);
            verifyRows(connection, route.candidate(), route.to(), schema, review, guard);
            target.nativeRoutes.cutoverStore().createNamespace(connection, route.candidate().metadataSchema, false);
            try (var sink = JdbcSink.openSchemaReview(settings, connection)) {
                sink.validateShape(connection, schema);
                sink.createMetadata(connection);
                sink.createUnclaimedOwnership(connection, route.to().targetNamespace());
            }
            TargetOwnership.claim(connection, route.to().targetNamespace(), route.to().targetTable(), review.pipelineId(),
                    review.subscriptionId(), review.cut().generation(), JdbcTargets.dialect(route.candidate()).ownershipTable());
            var job = JdbcTargets.receiptRelation(route.candidate(), "job");
            var snapshot = JdbcTargets.receiptRelation(route.candidate(), "table");
            if (Codec.JSON.readTree(intent.delivery().job()).has("skip_operation")) {
                target.nativeRoutes.addLegacyGapReceiptFields(connection, job);
            }
            if (target.nativeRoutes.insertReceiptDocument(connection, job, intent.delivery().job(), plan.candidateFingerprint()) != 1
                    || target.nativeRoutes.insertReceiptDocument(connection, snapshot, intent.delivery().snapshot()) != 1)
                throw refuse("NATIVE_RECEIPT_CHANGED");
            if (!intent.delivery().equals(delivery(connection, route.candidate(), review, schema, plan.candidateFingerprint(), true)))
                throw refuse("CANDIDATE_DELIVERY_CHANGED");
            settleIntent(target, plan, intent, Anchor.APPLIED);
            guard.verify();
            prepare(target, intent, owner);
        }
    }

    private static void requireCandidateManagementAbsent(Participant target, Route route) throws SQLException {
        if (target.nativeRoutes.namespaceExists(target.connection, route.candidate().metadataSchema))
            throw refuse("CANDIDATE_MANAGEMENT_NAMESPACE_MUST_BE_ABSENT");
    }

    private static void finishCommit(PipelineConfig candidate, Route route, CrossDatabaseRoutePlan.Plan plan,
                                     JdbcJournal journal, Participant source, Participant target,
                                     CrossDatabaseRouteDecision.Intent intent, NativeState a, NativeState b,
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
            pin(connection, target.nativeRoutes, route.to(), false);
            requireState(target, intent, NativeState.COMMITTED);
            if (anchor(target, plan, intent) != Anchor.APPLIED) throw refuse("NATIVE_OUTCOME_REQUIRES_RECHECK");
            requireRelation(connection, target.nativeRoutes, route.to(), review.candidate(), false);
            verifyRows(connection, route.candidate(), route.to(), schema, review, guard);
            TargetOwnership.lockAndVerify(connection, route.to().targetNamespace(), route.to().targetTable(),
                    review.pipelineId(), review.subscriptionId(), review.cut().generation(), JdbcTargets.dialect(route.candidate()).ownershipTable());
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

    private static void prepare(Participant participant, CrossDatabaseRouteDecision.Intent intent, Owner owner) throws Exception {
        var connection = participant.connection;
        var routes = participant.nativeRoutes;
        if (!routes.hasPrepareCapacity(connection)) throw refuse("PREPARED_TRANSACTION_CAPACITY");
        String xid = routes.transactionId(connection);
        if (xid == null || !xid.matches("[0-9]{1,10}")) throw refuse("NATIVE_XID_MISSING");
        if (owner != null) owner.require(intent);
        var attempt = participant.state.saveAttempt(intent, participant.original, participant.gid(intent), xid);
        if (routes.writeCommitWitness(connection, participant.witness, attempt.witness()) != 1)
            throw refuse("NATIVE_RECEIPT_CHANGED");
        try {
            routes.prepare(connection, attempt.gid());
        } catch (SQLException failure) {
            if (routes.prepareCapacityFailure(failure)) throw refuse("PREPARED_TRANSACTION_CAPACITY");
            throw failure;
        }
        connection.setAutoCommit(true);
        requireState(participant, intent, NativeState.PREPARED);
    }

    private static void completePrepared(Participant participant, CrossDatabaseRouteDecision.Intent intent,
                                         CrossDatabaseRouteDecision.Outcome outcome) throws SQLException {
        participant.nativeRoutes.resolvePrepared(participant.connection, participant.gid(intent), outcome == COMMIT);
    }

    private static void releaseSnapshot(Connection connection) throws SQLException {
        connection.rollback();
        connection.setAutoCommit(true);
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

    private static void exactWrite(Connection connection, String sql, Object... values) throws SQLException {
        try (var query = statement(connection, sql, values)) {
            if (query.executeUpdate() != 1) throw refuse("NATIVE_RECEIPT_CHANGED");
        }
    }

    private static IllegalStateException refuse(String reason) {
        return new IllegalStateException(PREFIX + reason);
    }
}

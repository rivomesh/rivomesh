package io.github.rivomesh.cdc;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.JournalStoreProvider.Maintenance;

import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;

import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.JdbcBucketMaintenance.Operation;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.github.rivomesh.cdc.CrossDatabaseRouteDecision.Outcome.*;
import static io.github.rivomesh.cdc.CrossDatabaseRoutePreflight.*;

/** Offline exchange of two existing shard buckets, with the journal host committing last. */
public final class BucketExchange {
    public record Review(String pipelineId, String sourceTable, String originalFingerprint, String candidateFingerprint,
                         long sequence, String snapshotId, long localRows, long remoteRows, String reviewSha256) {}
    public record Result(String code, UUID operationId, long sequence, String reviewSha256) {}
    private static final String ERROR_PREFIX = "BUCKET_EXCHANGE_";

    private record Exchange(PipelineConfig original, PipelineConfig candidate,
                            PipelineConfig.Target local, PipelineConfig.Target remote) {}
    private enum NativeState { ABSENT, PREPARED, COMMITTED }
    private record Rows(long count, long bytes, String sha256) {}
    private record Data(Rows summary, List<String> image) {}
    private record Delivery(String jobSha256, String snapshotSha256) {}
    private record Approved(String pipelineId, String sourceTable, String originalFingerprint, String candidateFingerprint,
                            String localRole, String remoteRole, Cut cut, Relation local, Relation remote,
                            Rows oldLocal, Rows oldRemote, Delivery remoteDelivery) {
        String digest() { return Codec.sha256(Codec.encode(this)); }
        Review review() {
            return new Review(pipelineId, sourceTable, originalFingerprint, candidateFingerprint, cut.sequence(),
                    cut.snapshotId(), oldLocal.count, oldRemote.count, digest());
        }
    }
    private record Work(Approved approval, Data local, Data remote, String sourceSchemaSha256) {}
    private record Participant(Connection db, PipelineConfig.Target target, boolean journalHost, String role, String roleOid,
                               Database identity, String gidPrefix, JdbcTargetMaintenance.Relation witness) {
        TableRouting.Rule rule() { return target.tableRoutes.getFirst(); }
        JdbcTargetMaintenance.Relation relation() { return targetRelation(rule()); }
        String gid(CrossDatabaseRouteDecision.Intent intent) { return gidPrefix + intent.coordinator(); }
        JdbcTargetMaintenance.Relation receiptRelation(String kind) {
            return JdbcTargets.receiptRelation(target, kind);
        }
        String authorization() { return Codec.sha256(role + "\n" + roleOid); }
    }

    private BucketExchange() {}

    public static Review review(PipelineConfig original, PipelineConfig candidate) throws Exception {
        var exchange = profile(original, candidate);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        try (var a = connect(exchange.local, deadline); var b = connect(exchange.remote, deadline);
             var journal = new JdbcJournal(original.existingJournalSettings());
             var localTimeout = new RepairConnectionGuard(a, 25_000);
             var remoteTimeout = new RepairConnectionGuard(b, 25_000)) {
            Participant left = participant(a, exchange.local, true, new UUID(0, 0));
            Participant right = participant(b, exchange.remote, false, new UUID(0, 0));
            requireIndependent(left, right);
            require(observed(left, null, null) == NativeState.ABSENT
                    && observed(right, null, null) == NativeState.ABSENT, "NATIVE_OUTCOME_REQUIRES_RECHECK");
            var work = inspect(exchange, journal, left, right);
            localTimeout.verify();
            remoteTimeout.verify();
            return work.approval.review();
        }
    }

    public static Result execute(PipelineConfig original, PipelineConfig candidate, Path stateDirectory, UUID operation,
                                 String reviewSha256, boolean confirmOffline, boolean abort) throws Exception {
        return execute(original, candidate, stateDirectory, operation, reviewSha256, confirmOffline, abort, step -> {});
    }

    static Result execute(PipelineConfig original, PipelineConfig candidate, Path stateDirectory, UUID operation,
                          String reviewSha256, boolean confirmOffline, boolean abort, Consumer<String> onStep) throws Exception {
        require(confirmOffline, "CONFIRM_OFFLINE_EXCLUSIVE_READERS_WRITERS_REQUIRED");
        require(operation != null && operation.version() == 4 && operation.variant() == 2
                && reviewSha256 != null && reviewSha256.matches("[0-9a-f]{64}"), "APPROVAL_INVALID");
        var exchange = profile(original, candidate);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        try (var a = connect(exchange.local, deadline); var b = connect(exchange.remote, deadline);
             var journal = new JdbcJournal(original.existingJournalSettings());
             var localTimeout = new RepairConnectionGuard(a, 25_000);
             var remoteTimeout = new RepairConnectionGuard(b, 25_000)) {
            Participant left = participant(a, exchange.local, true, operation);
            Participant right = participant(b, exchange.remote, false, operation);
            requireIndependent(left, right);
            try (var state = new CrossDatabaseRouteDecision(stateDirectory, left.identity.fingerprint(), operation)) {
                String digest = Codec.sha256(Codec.encode(List.of(original.fingerprint(), candidate.fingerprint(), reviewSha256,
                        left.identity, right.identity, left.authorization(), right.authorization())));
                var intent = state.intent(operation, digest);
                var decision = state.decision(intent);
                var observedLeft = observed(left, state, intent);
                var observedRight = observed(right, state, intent);
                if (decision == COMMIT) {
                    require(!abort, "COMMIT_IRREVERSIBLE");
                    var approval = approval(intent, reviewSha256, left, right);
                    if (observedLeft == NativeState.COMMITTED && observedRight == NativeState.COMMITTED) {
                        require(candidate.fingerprint().equals(journal.readJob(a).get("fingerprint")), "OPERATION_SUPERSEDED");
                        return result("ALREADY_APPLIED", operation, approval);
                    }
                    require(observedLeft == NativeState.PREPARED && observedRight != NativeState.ABSENT,
                            "NATIVE_OUTCOME_REQUIRES_RECHECK");
                    commit(left, right, state, intent, approval, onStep);
                    return result("APPLIED", operation, approval);
                }
                if (intent != null) {
                    require(observedLeft != NativeState.COMMITTED && observedRight != NativeState.COMMITTED,
                            "UNDECIDED_COMMIT");
                    var approval = approval(intent, reviewSha256, left, right);
                    if (decision == null) {
                        require(state.attempt(intent, true, left.gid(intent)) == null
                                && state.attempt(intent, false, right.gid(intent)) == null, "DECISION_REQUIRED");
                        state.openDecision(intent);
                    }
                    if (decision != ABORT) state.decide(intent, ABORT);
                    onStep.accept("ABORT_DECIDED");
                    finish(right, state, intent, ABORT);
                    onStep.accept("REMOTE_ROLLED_BACK");
                    finish(left, state, intent, ABORT);
                    if (!state.abortSettled(intent, ABORT)) state.settleAbort(intent);
                    return result("ABORTED", operation, approval);
                }
                require(!abort && observedLeft == NativeState.ABSENT && observedRight == NativeState.ABSENT,
                        "INTENT_REQUIRED");
                var work = inspect(exchange, journal, left, right);
                var approval = work.approval;
                require(approval.digest().equals(reviewSha256), "APPROVAL_CHANGED");
                var cut = approval.cut;
                intent = state.saveIntent(operation, digest, left.authorization(), right.authorization(),
                        new CrossDatabaseRouteDecision.Delivery(Codec.encode(approval), cut.snapshotId(), work.sourceSchemaSha256));
                state.openDecision(intent);
                rewrite(left, work.remote, original, candidate, cut);
                rewrite(right, work.local, original, candidate, cut);
                require(work.remote.summary.equals(rowsAs(left, right.rule().shardBucket()).summary)
                                && work.local.summary.equals(rowsAs(right, left.rule().shardBucket()).summary),
                        "REWRITTEN_ROWS_CHANGED");
                write(a, "UPDATE " + journal.table("job") + " SET fingerprint=?,owner=NULL,lease_until=0"
                                + " WHERE pipeline_id=? AND fingerprint=? AND epoch=?",
                        candidate.fingerprint(), original.pipelineId, original.fingerprint(), cut.journalEpoch());
                prepare(left, state, intent, onStep, "LOCAL");
                prepare(right, state, intent, onStep, "REMOTE");
                localTimeout.verify();
                remoteTimeout.verify();
                state.decide(intent, COMMIT);
                onStep.accept("COMMIT_DECIDED");
                commit(left, right, state, intent, approval, onStep);
                return result("APPLIED", operation, approval);
            }
        }
    }

    private static Result result(String code, UUID operation, Approved approval) {
        return new Result("BUCKET_EXCHANGE_" + code, operation, approval.cut.sequence(), approval.digest());
    }

    private static Approved approval(CrossDatabaseRouteDecision.Intent intent, String reviewSha256,
                                     Participant left, Participant right) {
        var approval = Codec.decode(intent.delivery().job(), Approved.class);
        require(approval.digest().equals(reviewSha256) && left.authorization().equals(intent.originalRole())
                && right.authorization().equals(intent.candidateRole()), "APPROVAL_CHANGED");
        return approval;
    }

    private static Work inspect(Exchange exchange, JdbcJournal journal, Participant left, Participant right) throws Exception {
        var original = exchange.original;
        lock(left);
        lock(right);
        var job = journal.locked(left.db);
        var remoteSub = journal.subscription(left.db, right.target.id, true);
        require("RUNNING".equals(remoteSub.state) && remoteSub.errorCode == null
                && remoteSub.acknowledged == (long) job.get("next") - 1, "REMOTE_SUBSCRIPTION_NOT_DRAINED");
        var captured = cut(original, new Route(left.target, left.target, left.rule(), left.rule()), journal, left.db);
        var cut = captured.cut();
        var table = captured.schema();
        var key = left.rule().shardKey();
        require(table.columns.size() <= 64 && table.primaryKey.equals(List.of(key))
                && table.columns.get(table.column(key)).type == TableSchema.Type.INT64, "BUCKET_KEY_UNSUPPORTED");
        var snapshot = journal.snapshot(left.db, "source", table.id, true);
        require(cut.snapshotId().equals(journal.acknowledgedSnapshot(left.db, right.target.id, table.id,
                "BUCKET_EXCHANGE_SCALAR_AMBIGUOUS")), "REMOTE_SNAPSHOT_CHANGED");
        try (var sink = JdbcSink.openSchemaReview(original.targetSettings(right.target, cut.generation()), right.db)) {
            sink.requireRouteCut(right.db, table, snapshot, cut.sequence(), cut.journalEpoch());
        }
        require(Objects.equals(receiptAtCut(left, original.pipelineId), receiptAtCut(right, original.pipelineId)),
                "REMOTE_RECEIPT_CHANGED");
        for (var p : List.of(left, right)) {
            verifyNativeProfile(p);
            TargetOwnership.lockAndVerify(p.db, p.rule().targetNamespace(), p.rule().targetTable(),
                    original.pipelineId, p.target.id, cut.generation(), JdbcTargets.dialect(p.target).ownershipTable());
        }
        var leftRelation = relation(left.db, nativeRoutes(left.target), left.identity, left.rule());
        var rightRelation = relation(right.db, nativeRoutes(right.target), right.identity, right.rule());
        require(leftRelation.catalogSha256().equals(rightRelation.catalogSha256()), "LAYOUT_CHANGED");
        var fromLeft = rowsAs(left, left.rule().shardBucket());
        var fromRight = rowsAs(right, right.rule().shardBucket());
        require(fromLeft.summary.count + fromRight.summary.count <= BucketRows.MAX_ROWS
                && fromLeft.summary.bytes + fromRight.summary.bytes <= BucketRows.MAX_BYTES, "ROW_LIMIT");
        var approval = new Approved(original.pipelineId, table.qualifiedName(), original.fingerprint(), exchange.candidate.fingerprint(),
                left.authorization(), right.authorization(), cut, leftRelation, rightRelation, fromLeft.summary, fromRight.summary,
                delivery(right, original.pipelineId));
        return new Work(approval, fromLeft, fromRight, Codec.sha256(Codec.encode(table)));
    }

    private static String receiptAtCut(Participant p, String pipeline) throws Exception {
        return nativeRoutes(p.target).buckets().transactionReceipt(p.db, p.receiptRelation("job"),
                pipeline, p.target.id, "BUCKET_EXCHANGE_SCALAR_AMBIGUOUS");
    }

    private static Delivery delivery(Participant participant, String pipeline) throws Exception {
        var routes = nativeRoutes(participant.target);
        var job = routes.readReceiptDocument(participant.db, participant.receiptRelation("job"),
                pipeline, participant.target.id, null, null, true, "BUCKET_EXCHANGE_SCALAR_AMBIGUOUS");
        var snapshot = routes.readReceiptDocument(participant.db, participant.receiptRelation("table"),
                pipeline, participant.target.id, null, null, true, "BUCKET_EXCHANGE_SCALAR_AMBIGUOUS");
        require(job != null && snapshot != null, "REMOTE_DELIVERY_CHANGED");
        return new Delivery(Codec.sha256(job.withoutFingerprint()), Codec.sha256(snapshot.row()));
    }

    private static Exchange profile(PipelineConfig original, PipelineConfig candidate) {
        original.validate();
        candidate.validate();
        require(original.supportsLegacyTask(LegacyTaskFeature.HASH_ROUTING) && "EXTERNAL".equals(original.journal.mode)
                && !original.journal.managedWriter
                && original.journal.writerAssignment == null && !original.journal.splitStoreHandoff
                && !original.journal.replicateLocalJournal && !original.journal.automaticFailover
                && original.targets.size() == 2 && candidate.targets.size() == 2, "PROFILE_UNSUPPORTED");
        int anchor = -1;
        for (int i = 0; i < 2; i++) {
            var before = original.targets.get(i);
            var after = candidate.targets.get(i);
            require(bucketTarget(original.journal, before) && bucketTarget(original.journal, after), "PROFILE_UNSUPPORTED");
            var left = before.tableRoutes.getFirst();
            var right = after.tableRoutes.getFirst();
            require(before.id.equals(after.id) && left.shardBucket() == 1 - right.shardBucket(), "CHANGE_SCOPE");
            if (original.journal.url.equals(before.url) && original.journal.username.equals(before.username)) anchor = i;
        }
        var first = original.targets.getFirst().tableRoutes.getFirst();
        var second = original.targets.getLast().tableRoutes.getFirst();
        require(anchor >= 0 && first.sourceDatabase().equals(second.sourceDatabase())
                && first.sourceTable().equals(second.sourceTable()) && first.shardKey().equals(second.shardKey())
                && invariant(original).equals(invariant(candidate)), "CHANGE_SCOPE");
        return new Exchange(original, candidate, original.targets.get(anchor), original.targets.get(1 - anchor));
    }

    private static boolean bucketTarget(PipelineConfig.Storage journal, PipelineConfig.Target target) {
        if (!JournalStores.supportsTargetMaintenance(journal, target.productId(), Maintenance.CROSS_DATABASE)
                || !JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.CROSS_DATABASE_ROUTES) || !target.explicitTablesOnly || target.existingForeignKeys
                || target.effectiveSyncMode() != PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                || target.tableRoutes.size() != 1) return false;
        var rule = target.tableRoutes.getFirst();
        return rule.shardBucket() != null && rule.shardCount() == 2;
    }

    private static ObjectNode invariant(PipelineConfig config) {
        ObjectNode document = Codec.JSON.valueToTree(config);
        for (var branch : document.path("targets"))
            ((ObjectNode) branch.path("tableRoutes").get(0)).remove("shardBucket");
        return document;
    }

    private static void requireIndependent(Participant left, Participant right) {
        var catalogs = List.of(left.identity.nativeIdentity(), right.identity.nativeIdentity());
        require(nativeRoutes(left.target).buckets().supportsTopology(Operation.EXCHANGE, catalogs),
                "INDEPENDENT_DATABASES_REQUIRED");
    }

    private static void verifyNativeProfile(Participant p) throws Exception {
        JdbcTargets.maintenance(p.target.product, p.target.jdbcPolicy()).verifyPlainRelation(p.db, p.receiptRelation("job"));
        verifyBusinessProfile(p.db, p.target, p.relation(), p.roleOid);
    }

    static void verifyBusinessProfile(Connection connection, PipelineConfig.Target target,
                                      JdbcTargetMaintenance.Relation relation, String roleOid)
            throws java.sql.SQLException {
        require(nativeRoutes(target).buckets().supportsBusinessRelation(connection, relation, roleOid),
                "NATIVE_RELATION_UNSUPPORTED");
    }

    private static Participant participant(Connection c, PipelineConfig.Target target, boolean journalHost, UUID operation)
            throws Exception {
        var routes = nativeRoutes(target);
        var buckets = routes.buckets();
        buckets.configure(c, Operation.EXCHANGE);
        var id = physicalDatabase(c, routes, false);
        var profile = buckets.inspectParticipant(c, 1);
        require(profile.supported(), "PREPARED_TRANSACTIONS_UNSUPPORTED");
        require(routes.lockCoordinator(c, Long.parseUnsignedLong(id.fingerprint().substring(0, 16), 16)), "DATABASE_BUSY");
        require(profile.roleId() != null, "PARTICIPANT_ROLE_CHANGED");
        String prefix = "rm_bucket_x_" + id.fingerprint() + "_";
        var witness = new JdbcTargetMaintenance.Relation(target.metadataSchema,
                "rm_bucket_" + operation.toString().replace("-", ""));
        return new Participant(c, target, journalHost, profile.role(), profile.roleId(), id, prefix, witness);
    }

    private static void lock(Participant p) throws Exception {
        try {
            nativeRoutes(p.target).buckets().pin(p.db, p.relation(), Operation.EXCHANGE);
        } catch (java.sql.SQLException busy) {
            if ("55P03".equals(busy.getSQLState())) throw new IllegalStateException("BUCKET_EXCHANGE_RELATION_BUSY");
            throw busy;
        }
    }

    private static Data rowsAs(Participant p, int bucket) throws SQLException {
        var scanned = new BucketRows(2, bucket, BucketRows.MAX_ROWS, BucketRows.MAX_BYTES, ERROR_PREFIX);
        nativeRoutes(p.target).buckets().visitRows(p.db, p.relation(), p.rule().shardKey(),
                BucketRows.MAX_ROWS + 1, scanned::add);
        var image = scanned.rows().stream().map(BucketRows.Row::image).toList();
        return new Data(new Rows(image.size(), scanned.bytes(), Codec.sha256(Codec.encode(image))), image);
    }

    private static void rewrite(Participant p, Data incoming, PipelineConfig original, PipelineConfig candidate, Cut cut)
            throws Exception {
        nativeRoutes(p.target).buckets().replaceRows(p.db, p.relation(), incoming.image);
        var receipt = Scope.atSequence(original.pipelineId, p.target.id, cut.generation(), cut.sequence());
        require(TargetReceiptFingerprints.replace(p.db, p.target, receipt, original.fingerprint(), candidate.fingerprint()) == 1,
                "RECEIPT_CHANGED");
    }

    private static void commit(Participant left, Participant right, CrossDatabaseRouteDecision state,
                               CrossDatabaseRouteDecision.Intent intent, Approved approved, Consumer<String> onStep) throws Exception {
        finish(right, state, intent, COMMIT);
        onStep.accept("REMOTE_COMMITTED");
        lock(right);
        require(approved.remote.equals(relation(right.db, nativeRoutes(right.target), right.identity, right.rule()))
                        && approved.oldLocal.equals(rowsAs(right, left.rule().shardBucket()).summary)
                        && approved.remoteDelivery.equals(delivery(right, approved.pipelineId))
                        && approved.candidateFingerprint.equals(TargetReceiptFingerprints.read(right.db, right.target,
                                Scope.atSequence(approved.pipelineId, right.target.id, approved.cut.generation(), approved.cut.sequence()),
                                "BUCKET_EXCHANGE_SCALAR_AMBIGUOUS")),
                "REMOTE_COMMIT_CHANGED");
        finish(left, state, intent, COMMIT);
        right.db.rollback();
        right.db.setAutoCommit(true);
    }

    private static void prepare(Participant p, CrossDatabaseRouteDecision state,
                                CrossDatabaseRouteDecision.Intent intent, Consumer<String> onStep, String step) throws Exception {
        var xid = CrossDatabaseRoutePreflight.nativeRoutes(p.target).transactionId(p.db);
        var attempt = state.saveAttempt(intent, p.journalHost, p.gid(intent), xid);
        onStep.accept(step + "_BEFORE_PREPARE");
        require(nativeRoutes(p.target).writeCommitWitness(p.db, p.witness, attempt.witness()) == 1, "RECEIPT_CHANGED");
        CrossDatabaseRoutePreflight.nativeRoutes(p.target).prepare(p.db, attempt.gid());
        p.db.setAutoCommit(true);
        require(observed(p, state, intent) == NativeState.PREPARED, "PREPARE_NOT_OBSERVED");
        onStep.accept(step + "_PREPARED");
    }

    private static NativeState observed(Participant p, CrossDatabaseRouteDecision state,
                                        CrossDatabaseRouteDecision.Intent intent) throws Exception {
        var attempt = intent == null ? null : state.attempt(intent, p.journalHost, p.gid(intent));
        var nativePrepared = CrossDatabaseRoutePreflight.nativeRoutes(p.target).prepared(p.db, p.gidPrefix);
        require(nativePrepared.size() <= 1, "SCALAR_AMBIGUOUS");
        boolean found = !nativePrepared.isEmpty();
        if (found) {
            var tx = nativePrepared.getFirst();
            require(attempt != null && attempt.gid().equals(tx.id()) && p.role.equals(tx.owner())
                    && attempt.xid().equals(tx.transactionId()), "FOREIGN_PREPARED");
        }
        var routes = nativeRoutes(p.target);
        if (!routes.relationExists(p.db, p.witness))
            return found ? NativeState.PREPARED : NativeState.ABSENT;
        require(!found && attempt != null && attempt.witness().equals(
                routes.readCommitWitness(p.db, p.witness, "BUCKET_EXCHANGE_SCALAR_AMBIGUOUS")), "WITNESS_CHANGED");
        return NativeState.COMMITTED;
    }

    private static void finish(Participant p, CrossDatabaseRouteDecision state,
                               CrossDatabaseRouteDecision.Intent intent,
                               CrossDatabaseRouteDecision.Outcome outcome) throws Exception {
        var present = observed(p, state, intent);
        var expected = outcome == COMMIT ? NativeState.COMMITTED : NativeState.ABSENT;
        if (present == NativeState.PREPARED) {
            CrossDatabaseRoutePreflight.nativeRoutes(p.target).resolvePrepared(p.db, p.gid(intent), outcome == COMMIT);
        }
        require(observed(p, state, intent) == expected, "NATIVE_OUTCOME_CHANGED");
    }

    private static void require(boolean condition, String code) {
        if (!condition) throw new IllegalStateException(ERROR_PREFIX + code);
    }

    private static void write(Connection c, String sql, Object... args) throws SQLException {
        require(JdbcJournal.execute(c, sql, args) == 1, "RECEIPT_CHANGED");
    }
}

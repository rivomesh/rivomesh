package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.JournalStoreProvider.Maintenance;

import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.cdc.BucketRows.Row;
import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.JdbcBucketMaintenance;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.github.rivomesh.cdc.CrossDatabaseRouteDecision.Outcome.*;
import static io.github.rivomesh.cdc.CrossDatabaseRoutePreflight.*;

/** Bounded offline 2→4 redistribution on two existing systems with a journal on one original catalog. */
public final class BucketExpansion {
    public record Review(String pipelineId, String sourceTable, long sequence, String snapshotId,
                         List<Integer> candidateRows, String reviewSha256) {}
    public record Result(String code, UUID operationId, long sequence, String reviewSha256) {}

    private record Profile(PipelineConfig before, PipelineConfig after, List<PipelineConfig.Target> originals,
                           List<PipelineConfig.Target> candidates, int anchor) {}
    private record Rows(int count, String sha256) {}
    private record Receipt(String job, String snapshot) {
        String hash() {
            var stableJob = (ObjectNode) Codec.decode(job, ObjectNode.class);
            var stableSnapshot = (ObjectNode) Codec.decode(snapshot, ObjectNode.class);
            stableJob.remove(List.of("fingerprint", "subscription_id"));
            stableSnapshot.remove("subscription_id");
            return Codec.sha256(Codec.encode(List.of(stableJob, stableSnapshot)));
        }
    }
    private record SiteEvidence(String targetId, Database database, String roleHash, Relation relation,
                                Rows before, Rows after, String receiptHash, List<String> originalReceiptObjects) {}
    private record Plan(String originalFingerprint, String candidateFingerprint, String pipeline, String table,
                        Cut cut, List<SiteEvidence> branches, int anchor) {
        String digest() { return Codec.sha256(Codec.encode(this)); }
        Review review() {
            return new Review(pipeline, table, cut.sequence(), cut.snapshotId(),
                    branches.stream().map(site -> site.after.count).toList(), digest());
        }
    }
    private record Inspected(Plan plan, String sourceSchemaHash, String tableId,
                             List<Receipt> originalReceipts, List<List<Row>> stagedRows) {}
    private record Site(Connection db, PipelineConfig.Target target, int bucket, Database identity,
                        String role, String roleOid, String prefix, JdbcTargetMaintenance.Relation witness) {
        TableRouting.Rule rule() { return target.tableRoutes.getFirst(); }
        JdbcTargetMaintenance.Relation relation() { return targetRelation(rule()); }
        JdbcTargetMaintenance.Relation receiptRelation(String kind) {
            return JdbcTargets.receiptRelation(target, kind);
        }
        String slot() { return "expansion-" + bucket; }
        String stageSlot() { return "expansion-native-" + bucket; }
        String gid(CrossDatabaseRouteDecision.Intent intent) { return prefix + intent.coordinator(); }
        String principal() { return Codec.sha256(role + "\n" + roleOid); }
    }
    private enum NativeState { ABSENT, PREPARED, COMMITTED }
    private static final String ERROR_PREFIX = "BUCKET_EXPANSION_";
    private static final String PROFILE = LegacyJdbcOperations.name("bucketExpansionProfile", "BUCKET_EXPANSION_PROFILE");
    public record ManagedApproval(UUID operationId, String reviewSha256, boolean confirmOfflineExclusive) {}
    public record ManagedDocument(int formatVersion, String profile, UUID operationId, String originalFingerprint,
                                  String candidateFingerprint, Review review) {}
    private record Operation(UUID id, String approval, boolean abort, Consumer<String> checkpoint, Runnable authorize,
                             Consumer<Boolean> pristine) {}
    private record ConnectionSet(Connection first, Connection second, Connection third, Connection fourth) implements AutoCloseable {
        static ConnectionSet open(Profile profile) throws SQLException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            List<Connection> opened = new ArrayList<>();
            try {
                for (var target : profile.candidates) opened.add(connect(target, deadline));
                return new ConnectionSet(opened.get(0), opened.get(1), opened.get(2), opened.get(3));
            } catch (SQLException | RuntimeException failure) {
                for (var c : opened) try { c.close(); } catch (SQLException closeFailure) { failure.addSuppressed(closeFailure); }
                throw failure;
            }
        }
        List<Connection> all() { return List.of(first, second, third, fourth); }
        @Override public void close() throws SQLException {
            try (first; second; third; fourth) { }
        }
    }

    private BucketExpansion() {}

    public static boolean supportsManaged(PipelineConfig original, PipelineConfig candidate) {
        try { profile(original, candidate); return true; }
        catch (RuntimeException unsupported) { return false; }
    }

    public static boolean managedProfile(CrossDatabaseRoutePlan.Approval approval) {
        if (approval == null) return false;
        try {
            var document = Codec.JSON.readTree(approval.document());
            return document != null && PROFILE.equals(document.path("profile").asText());
        }
        catch (java.io.IOException malformed) { return false; }
    }

    public static CrossDatabaseRoutePlan.Approval prepareManaged(PipelineConfig original, PipelineConfig candidate, Review review) {
        String document = Codec.encode(new ManagedDocument(1, PROFILE, UUID.randomUUID(), original.fingerprint(),
                candidate.fingerprint(), review));
        return new CrossDatabaseRoutePlan.Approval(document, Codec.sha256(document), true);
    }

    public static ManagedDocument readManaged(PipelineConfig original, PipelineConfig candidate,
                                               CrossDatabaseRoutePlan.Approval approval) {
        approval.validate();
        require(supportsManaged(original, candidate) && managedProfile(approval)
                && Codec.sha256(approval.document()).equals(approval.documentSha256()), "APPROVAL_CHANGED");
        var document = Codec.decode(approval.document(), ManagedDocument.class);
        require(document.formatVersion == 1 && document.operationId != null && document.operationId.version() == 4
                && document.operationId.variant() == 2 && document.review != null
                && original.pipelineId.equals(document.review.pipelineId) && document.review.sequence >= 0
                && document.review.reviewSha256 != null && document.review.reviewSha256.matches("[0-9a-f]{64}")
                && original.fingerprint().equals(document.originalFingerprint)
                && candidate.fingerprint().equals(document.candidateFingerprint)
                && Codec.encode(document).equals(approval.document()), "APPROVAL_CHANGED");
        return document;
    }

    public static Review review(PipelineConfig original, PipelineConfig candidate) throws Exception {
        var profile = profile(original, candidate);
        try (var connections = ConnectionSet.open(profile);
             var journal = new JdbcJournal(original.existingJournalSettings())) {
            var sites = sites(profile, connections, new UUID(0, 0));
            require(inState(sites, null, null, NativeState.ABSENT), "NATIVE_OUTCOME_REQUIRES_RECHECK");
            return inspect(profile, sites, journal).plan.review();
        }
    }

    public static Result execute(PipelineConfig original, PipelineConfig candidate, Path directory, UUID operationId,
                                 String approval, boolean confirmedOffline, boolean abort) throws Exception {
        return execute(original, candidate, directory, operationId, approval, confirmedOffline, abort, step -> {});
    }

    static Result execute(PipelineConfig original, PipelineConfig candidate, Path directory, UUID operationId,
                          String approval, boolean confirmedOffline, boolean abort, Consumer<String> checkpoint) throws Exception {
        require(confirmedOffline, "CONFIRM_OFFLINE_EXCLUSIVE_READERS_WRITERS_REQUIRED");
        return execute(original, candidate, directory, null, new Operation(operationId, approval, abort, checkpoint, () -> {}, unused -> {}));
    }

    public static Result executeManaged(PipelineConfig original, PipelineConfig candidate, ManagedApproval approval,
                                        CrossDatabaseRouteExecution.Coordinator coordinator, Runnable authorize,
                                        Consumer<String> checkpoint) throws Exception {
        return executeManaged(original, candidate, approval, coordinator, authorize, checkpoint, unused -> {});
    }

    public static Result executeManaged(PipelineConfig original, PipelineConfig candidate, ManagedApproval approval,
                                        CrossDatabaseRouteExecution.Coordinator coordinator, Runnable authorize,
                                        Consumer<String> checkpoint, Consumer<Boolean> pristine) throws Exception {
        require(approval != null && approval.confirmOfflineExclusive, "CONFIRM_OFFLINE_EXCLUSIVE_READERS_WRITERS_REQUIRED");
        require(coordinator != null && authorize != null, "RATIS_AUTHORITY_REQUIRED");
        return execute(original, candidate, null, coordinator,
                new Operation(approval.operationId, approval.reviewSha256, false, checkpoint, authorize, pristine));
    }

    private static Result execute(PipelineConfig original, PipelineConfig candidate, Path directory,
                                  CrossDatabaseRouteExecution.Coordinator coordinator, Operation operation) throws Exception {
        require(operation.id != null && operation.id.version() == 4 && operation.id.variant() == 2
                && operation.approval != null && operation.approval.matches("[0-9a-f]{64}"), "APPROVAL_INVALID");
        var profile = profile(original, candidate);
        try (var connections = ConnectionSet.open(profile);
             var journal = new JdbcJournal(original.existingJournalSettings())) {
            var sites = sites(profile, connections, operation.id);
            var anchor = sites.get(profile.anchor);
            try (var state = coordinator == null
                    ? new CrossDatabaseRouteDecision(directory, anchor.identity.fingerprint(), operation.id)
                    : new CrossDatabaseRouteDecision(coordinator)) {
                return resolve(profile, sites, journal, anchor, state, operation);
            }
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState())) throw fail("RELATION_BUSY");
            throw fail("NATIVE_OUTCOME_REQUIRES_RECHECK");
        }
    }

    private static Result resolve(Profile profile, List<Site> sites, JdbcJournal journal, Site anchor,
                                  CrossDatabaseRouteDecision state, Operation operation) throws Exception {
        var scope = scope(sites);
        String review = operation.approval;
        String planDigest = Codec.sha256(Codec.encode(List.of(profile.before.fingerprint(), profile.after.fingerprint(), review, scope)));
        var intent = state.intent(operation.id, planDigest);
        var decision = state.decision(intent);
        if (intent != null) {
            operation.authorize.run();
            var plan = Codec.decode(intent.delivery().job(), Plan.class);
            require(review.equals(plan.digest()) && scope.equals(intent.originalRole()), "APPROVAL_CHANGED");
            if (decision == COMMIT) {
                require(!operation.abort, "COMMIT_IRREVERSIBLE");
                if (inState(sites, state, intent, NativeState.COMMITTED)) {
                    require(plan.candidateFingerprint.equals(journal.readJob(anchor.db).get("fingerprint")), "OPERATION_SUPERSEDED");
                    journal.verifyIdentity(anchor.db, plan.candidateFingerprint, profile.after.subscribers());
                    return result("ALREADY_APPLIED", operation, plan);
                }
                finishCommit(sites, state, intent, operation, plan);
                return result("APPLIED", operation, plan);
            }
            for (var site : sites)
                require(observe(site, state, intent) != NativeState.COMMITTED, "UNDECIDED_COMMIT");
            if (decision == null) {
                for (var site : sites) require(state.attempt(intent, site.slot(), site.gid(intent)) == null, "DECISION_REQUIRED");
                state.openDecision(intent);
            }
            if (decision != ABORT) state.decide(intent, ABORT);
            operation.checkpoint.accept("ABORT_DECIDED");
            for (var site : sites) if (site.bucket != anchor.bucket) finish(site, state, intent, ABORT, operation);
            operation.checkpoint.accept("REMOTE_ROLLED_BACK");
            finish(anchor, state, intent, ABORT, operation);
            if (!state.abortSettled(intent, ABORT)) state.settleAbort(intent);
            return result("ABORTED", operation, plan);
        }
        require(!operation.abort && inState(sites, null, null, NativeState.ABSENT), "INTENT_REQUIRED");
        operation.pristine.accept(true);
        operation.authorize.run();
        var inspection = inspect(profile, sites, journal);
        var plan = inspection.plan;
        require(review.equals(plan.digest()), "APPROVAL_CHANGED");
        operation.pristine.accept(false);
        intent = state.saveIntent(operation.id, planDigest, scope, scope,
                new CrossDatabaseRouteDecision.Delivery(Codec.encode(plan), plan.cut.snapshotId(), inspection.sourceSchemaHash));
        state.openDecision(intent);
        operation.authorize.run();
        stage(profile, sites, journal, anchor, inspection);
        prepare(anchor, state, intent, operation);
        for (var site : sites) if (site.bucket != anchor.bucket) prepare(site, state, intent, operation);
        require(inState(sites, state, intent, NativeState.PREPARED), "PREPARE_NOT_OBSERVED");
        operation.authorize.run();
        state.decide(intent, COMMIT);
        operation.checkpoint.accept("COMMIT_DECIDED");
        finishCommit(sites, state, intent, operation, plan);
        return result("APPLIED", operation, plan);
    }

    private static Inspected inspect(Profile profile, List<Site> sites, JdbcJournal journal) throws Exception {
        for (var site : sites) lock(site);
        var original = profile.before;
        var anchor = sites.get(profile.anchor);
        var source = profile.originals.get(profile.anchor);
        var rule = source.tableRoutes.getFirst();
        var job = journal.locked(anchor.db);
        require((int)job.get("format") == 3, "JOURNAL_PROFILE_UNSUPPORTED");
        var captured = cut(original, new Route(source, source, rule, rule), journal, anchor.db);
        var cut = captured.cut();
        var table = captured.schema();
        require(table.columns.size() <= 64 && table.primaryKey.equals(List.of(rule.shardKey()))
                && table.columns.get(table.column(rule.shardKey())).type == TableSchema.Type.INT64, "SHARD_KEY_UNSUPPORTED");
        var snapshot = journal.snapshot(anchor.db, "source", table.id, true);
        var receipts = new ArrayList<Receipt>();
        var layouts = new ArrayList<Relation>();
        var originalObjects = new ArrayList<List<String>>();
        var originalRows = new ArrayList<Rows>();
        List<List<Row>> afterRows = List.of(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        long remainingBytes = BucketRows.MAX_BYTES;
        int remainingRows = BucketRows.MAX_ROWS;
        for (var site : sites) {
            var db = site.db;
            BucketExchange.verifyBusinessProfile(db, site.target, site.relation(), site.roleOid);
            var layout = relation(db, nativeRoutes(site.target), site.identity, site.rule());
            layouts.add(layout);
            require(layout.catalogSha256().equals(layouts.getFirst().catalogSha256()), "NATIVE_LAYOUT_CHANGED");
            var rows = read(site, site.bucket < 2 ? 2 : 4, site.bucket, remainingRows, remainingBytes);
            remainingRows -= rows.size();
            remainingBytes -= rows.stream().mapToLong(Row::size).sum();
            originalRows.add(summarize(rows));
            if (site.bucket < 2) {
                var old = profile.originals.get(site.bucket);
                var sub = journal.subscription(anchor.db, old.id, true);
                require(sub.acknowledged == cut.sequence() && "RUNNING".equals(sub.state) && sub.errorCode == null, "DRAIN_REQUIRED");
                require(cut.snapshotId().equals(journal.acknowledgedSnapshot(anchor.db, old.id, table.id,
                        "BUCKET_EXPANSION_RECEIPT_AMBIGUOUS")), "SNAPSHOT_ACK_CHANGED");
                var maintenance = JdbcTargets.requireMaintenance(old.productId());
                for (String kind : List.of("job", "table"))
                    maintenance.verifyPlainRelation(db, JdbcTargets.receiptRelation(old, kind));
                try (var sink = JdbcSink.openSchemaReview(original.targetSettings(old, cut.generation()), db)) {
                    sink.requireRouteCut(db, table, snapshot, cut.sequence(), cut.journalEpoch());
                }
                TargetOwnership.lockAndVerify(db, site.rule().targetNamespace(), site.rule().targetTable(),
                        original.pipelineId, old.id, cut.generation(), JdbcTargets.dialect(site.target).ownershipTable());
                var receipt = receipt(site, original.pipelineId);
                var delivery = Codec.JSON.readTree(receipt.job);
                require(Objects.equals(cut.targetReceiptSha256(), delivery.path("transaction_hash").asText(null)), "RECEIPT_CHANGED");
                receipts.add(receipt);
                originalObjects.add(receiptObjects(site));
                for (var row : rows) afterRows.get(Math.floorMod(row.key(), 4)).add(row);
            } else {
                requireNew(site, rows);
                try (var sink = JdbcSink.openSchemaReview(profile.after.targetSettings(site.target, cut.generation()), db)) {
                    sink.validateShape(db, table);
                }
                originalObjects.add(List.of());
            }
        }
        require(Objects.equals(Codec.JSON.readTree(receipts.get(0).job).path("transaction_id"),
                Codec.JSON.readTree(receipts.get(1).job).path("transaction_id")), "RECEIPT_CHANGED");
        var evidence = sites.stream().map(site -> new SiteEvidence(site.target.id, site.identity, site.principal(),
                layouts.get(site.bucket), originalRows.get(site.bucket), summarize(afterRows.get(site.bucket)),
                receipts.get(site.bucket % 2).hash(), originalObjects.get(site.bucket))).toList();
        var plan = new Plan(original.fingerprint(), profile.after.fingerprint(), original.pipelineId, table.qualifiedName(),
                cut, evidence, profile.anchor);
        return new Inspected(plan, Codec.sha256(Codec.encode(table)), table.id, List.copyOf(receipts), afterRows);
    }

    private static void requireNew(Site site, List<Row> rows) throws Exception {
        var routes = nativeRoutes(site.target);
        require(rows.isEmpty() && !routes.namespaceExists(site.db, site.target.metadataSchema), "CANDIDATE_CATALOG_OCCUPIED");
        JdbcTargets.dialect(site.target).checkOwnershipLayout(site.db, site.rule().targetNamespace());
        var ownership = new JdbcTargetMaintenance.Relation(
                site.rule().targetNamespace(), JdbcTargets.dialect(site.target).ownershipTable());
        require(!routes.relationExists(site.db, ownership), "CANDIDATE_OWNERSHIP_EXISTS");
    }

    private static void stage(Profile profile, List<Site> sites, JdbcJournal journal, Site anchor, Inspected inspected) throws Exception {
        var plan = inspected.plan;
        var cut = plan.cut;
        for (var site : sites) {
            var evidence = plan.branches.get(site.bucket);
            rewrite(site, inspected.stagedRows.get(site.bucket));
            if (site.bucket < 2) {
                require(TargetReceiptFingerprints.replace(site.db, site.target, new Scope(plan.pipeline, site.target.id),
                        plan.originalFingerprint, plan.candidateFingerprint) == 1, "RECEIPT_CHANGED");
            } else {
                nativeRoutes(site.target).buckets().reserveNamespace(site.db, site.target.metadataSchema);
                try (var sink = JdbcSink.openSchemaReview(profile.after.targetSettings(site.target, cut.generation()), site.db)) {
                    sink.createMetadata(site.db);
                    sink.createUnclaimedOwnership(site.db, site.rule().targetNamespace());
                }
                TargetOwnership.claim(site.db, site.rule().targetNamespace(), site.rule().targetTable(), plan.pipeline,
                        site.target.id, cut.generation(), JdbcTargets.dialect(site.target).ownershipTable());
                var source = inspected.originalReceipts.get(site.bucket % 2);
                insertReceipt(site, "job", source.job, plan.candidateFingerprint);
                insertReceipt(site, "table", source.snapshot, null);
                write(anchor.db, "INSERT INTO " + journal.table("subscription")
                                + " (pipeline_id,subscription_id,acknowledged,run_state,error_generation) VALUES (?,?,?,'RUNNING',0)",
                        plan.pipeline, site.target.id, cut.sequence());
                write(anchor.db, "INSERT INTO " + journal.table("snapshot_ack")
                                + " (pipeline_id,snapshot_scope,table_id,subscription_id,snapshot_id) VALUES (?,'source',?,?,?)",
                        plan.pipeline, inspected.tableId, site.target.id, cut.snapshotId());
            }
            verifyCandidate(site, evidence, plan);
        }
        write(anchor.db, "UPDATE " + journal.table("job") + " SET fingerprint=?,owner=NULL,lease_until=0"
                        + " WHERE pipeline_id=? AND generation=? AND fingerprint=? AND epoch=?",
                plan.candidateFingerprint, plan.pipeline, cut.generation(), plan.originalFingerprint, cut.journalEpoch());
        journal.verifyIdentity(anchor.db, plan.candidateFingerprint, profile.after.subscribers());
    }

    private static void insertReceipt(Site site, String kind, String value, String fingerprint) throws Exception {
        var receipt = (ObjectNode) Codec.decode(value, ObjectNode.class);
        receipt.put("subscription_id", site.target.id);
        if (fingerprint != null) receipt.put("fingerprint", fingerprint);
        require(nativeRoutes(site.target).insertReceiptDocument(site.db, site.receiptRelation(kind), Codec.encode(receipt)) == 1,
                "RECEIPT_CHANGED");
    }

    private static void verifyCandidate(Site site, SiteEvidence evidence, Plan plan) throws Exception {
        require(evidence.relation.equals(relation(site.db, nativeRoutes(site.target), site.identity, site.rule()))
                        && evidence.after.equals(summarize(read(site, 4, site.bucket, BucketRows.MAX_ROWS, BucketRows.MAX_BYTES))),
                "CANDIDATE_ROWS_OR_IDENTITY_CHANGED");
        var receipt = receipt(site, plan.pipeline);
        require(evidence.receiptHash.equals(receipt.hash()) && plan.candidateFingerprint.equals(
                        Codec.JSON.readTree(receipt.job).path("fingerprint").asText()), "CANDIDATE_RECEIPT_CHANGED");
        require(evidence.originalReceiptObjects.isEmpty() || evidence.originalReceiptObjects.equals(receiptObjects(site)),
                "RECEIPT_RELATION_CHANGED");
        TargetOwnership.lockAndVerify(site.db, site.rule().targetNamespace(), site.rule().targetTable(), plan.pipeline,
                site.target.id, plan.cut.generation(), JdbcTargets.dialect(site.target).ownershipTable());
    }

    private static void finishCommit(List<Site> sites, CrossDatabaseRouteDecision state,
                                     CrossDatabaseRouteDecision.Intent intent, Operation op, Plan plan) throws Exception {
        var anchor = sites.get(plan.anchor);
        require(observe(anchor, state, intent) == NativeState.PREPARED, "NATIVE_OUTCOME_REQUIRES_RECHECK");
        for (int i : new int[]{2, 3, 1 - plan.anchor}) {
            var site = sites.get(i);
            finish(site, state, intent, COMMIT, op);
            op.checkpoint.accept("COMMITTED_" + site.bucket);
            lock(site);
            verifyCandidate(site, plan.branches.get(site.bucket), plan);
        }
        finish(anchor, state, intent, COMMIT, op);
    }

    private static void prepare(Site site, CrossDatabaseRouteDecision state, CrossDatabaseRouteDecision.Intent intent,
                                Operation operation) throws Exception {
        var xid = CrossDatabaseRoutePreflight.nativeRoutes(site.target).transactionId(site.db);
        require(xid != null && xid.matches("[0-9]{1,10}"), "NATIVE_XID_MISSING");
        var attempt = state.saveAttempt(intent, site.slot(), site.gid(intent), xid);
        var prepared = state.saveStaged(attempt, site.stageSlot(), receiptObjects(site));
        operation.checkpoint.accept("BEFORE_PREPARE_" + site.bucket);
        operation.authorize.run();
        require(nativeRoutes(site.target).writeCommitWitness(site.db, site.witness, stageHash(prepared)) == 1,
                "RECEIPT_CHANGED");
        CrossDatabaseRoutePreflight.nativeRoutes(site.target).prepare(site.db, attempt.gid());
        site.db.setAutoCommit(true);
        operation.checkpoint.accept("PREPARED_" + site.bucket);
    }

    private static NativeState observe(Site site, CrossDatabaseRouteDecision state,
                                       CrossDatabaseRouteDecision.Intent intent) throws Exception {
        var attempt = intent == null ? null : state.attempt(intent, site.slot(), site.gid(intent));
        var nativePrepared = CrossDatabaseRoutePreflight.nativeRoutes(site.target).prepared(site.db, site.prefix);
        require(nativePrepared.size() <= 1, "BUCKET_EXPANSION_RECEIPT_AMBIGUOUS");
        boolean prepared = !nativePrepared.isEmpty();
        if (prepared) {
            var tx = nativePrepared.getFirst();
            require(attempt != null && attempt.gid().equals(tx.id()) && site.role.equals(tx.owner())
                    && attempt.xid().equals(tx.transactionId()), "FOREIGN_PREPARED");
        }
        var routes = nativeRoutes(site.target);
        boolean witnessed = routes.relationExists(site.db, site.witness);
        if (!prepared && !witnessed) return NativeState.ABSENT;
        require(attempt != null, "WITNESS_CHANGED");
        var stage = state.staged(attempt, site.stageSlot());
        require(stage != null, "STAGED_IDENTITY_REQUIRED");
        if (!witnessed) return NativeState.PREPARED;
        require(!prepared && stageHash(stage).equals(routes.readCommitWitness(site.db, site.witness,
                        "BUCKET_EXPANSION_RECEIPT_AMBIGUOUS"))
                && stage.relationOids().equals(receiptObjects(site)), "WITNESS_CHANGED");
        return NativeState.COMMITTED;
    }

    private static String stageHash(CrossDatabaseRouteDecision.Staged stage) {
        return Codec.sha256(Codec.encode(stage));
    }

    private static List<String> receiptObjects(Site site) throws SQLException {
        var owner = new JdbcTargetMaintenance.Relation(
                site.rule().targetNamespace(), JdbcTargets.dialect(site.target).ownershipTable());
        var routes = nativeRoutes(site.target);
        List<String> oids = new ArrayList<>();
        for (var name : List.of(site.receiptRelation("job"), site.receiptRelation("table"), owner)) {
            String oid = routes.relationObjectId(site.db, name);
            require(oid != null, "RECEIPT_RELATION_CHANGED");
            oids.add(oid);
        }
        return List.copyOf(oids);
    }

    private static boolean inState(List<Site> sites, CrossDatabaseRouteDecision state,
                                   CrossDatabaseRouteDecision.Intent intent, NativeState expected) throws Exception {
        for (var site : sites) if (observe(site, state, intent) != expected) return false;
        return true;
    }

    private static void finish(Site site, CrossDatabaseRouteDecision state, CrossDatabaseRouteDecision.Intent intent,
                               CrossDatabaseRouteDecision.Outcome decision, Operation operation) throws Exception {
        if (observe(site, state, intent) == NativeState.PREPARED) {
            operation.authorize.run();
            CrossDatabaseRoutePreflight.nativeRoutes(site.target).resolvePrepared(site.db, site.gid(intent), decision == COMMIT);
        }
        require(observe(site, state, intent) == (decision == COMMIT ? NativeState.COMMITTED : NativeState.ABSENT),
                "NATIVE_OUTCOME_REQUIRES_RECHECK");
    }

    private static Profile profile(PipelineConfig before, PipelineConfig after) {
        before.validate();
        after.validate();
        var storage = before.journal;
        require(before.supportsLegacyTask(LegacyTaskFeature.HASH_ROUTING) && "EXTERNAL".equals(storage.mode)
                && !storage.managedWriter && storage.writerAssignment == null && !storage.splitStoreHandoff && !storage.replicateLocalJournal
                && !storage.automaticFailover, "PROFILE_UNSUPPORTED");
        var old = ordered(before, 2);
        var next = ordered(after, 4);
        require(pipelineShape(before).equals(pipelineShape(after)), "CHANGE_SCOPE");
        int anchor = -1;
        for (int i = 0; i < 2; i++) {
            var original = old.get(i);
            require(targetShape(original, false).equals(targetShape(next.get(i), false))
                    && targetShape(original, true).equals(targetShape(next.get(i + 2), true)), "CHANGE_SCOPE");
            if (storage.url.equals(original.url) && storage.username.equals(original.username)) anchor = i;
        }
        require(anchor >= 0, "COLOCATED_JOURNAL_REQUIRED");
        var route0 = old.get(0).tableRoutes.getFirst();
        var route1 = old.get(1).tableRoutes.getFirst();
        require(route0.sourceDatabase().equals(route1.sourceDatabase()) && route0.sourceTable().equals(route1.sourceTable())
                && route0.shardKey().equals(route1.shardKey()), "CHANGE_SCOPE");
        return new Profile(before, after, old, next, anchor);
    }

    private static List<PipelineConfig.Target> ordered(PipelineConfig config, int count) {
        require(config.targets.size() == count, "PROFILE_UNSUPPORTED");
        var result = new PipelineConfig.Target[count];
        for (var target : config.targets) {
            require(JournalStores.supportsTargetMaintenance(config.journal, target.productId(), Maintenance.CROSS_DATABASE)
                    && JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.CROSS_DATABASE_ROUTES) && target.explicitTablesOnly && !target.existingForeignKeys
                    && target.effectiveSyncMode() == PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                    && target.tableRoutes.size() == 1, "PROFILE_UNSUPPORTED");
            var rule = target.tableRoutes.getFirst();
            require(rule.shardBucket() != null && rule.shardCount() == count && result[rule.shardBucket()] == null, "PROFILE_UNSUPPORTED");
            result[rule.shardBucket()] = target;
        }
        return List.of(result);
    }

    private static ObjectNode pipelineShape(PipelineConfig config) {
        ObjectNode node = Codec.JSON.valueToTree(config);
        node.remove("targets");
        return node;
    }

    private static ObjectNode targetShape(PipelineConfig.Target target, boolean sibling) {
        ObjectNode node = Codec.JSON.valueToTree(target);
        var route = (ObjectNode) node.path("tableRoutes").get(0);
        route.remove("shardCount");
        if (sibling) {
            node.remove(List.of("id", "url", "username", "password", "metadataSchema"));
            route.remove("shardBucket");
        }
        return node;
    }

    private static List<Site> sites(Profile profile, ConnectionSet open, UUID operation) throws Exception {
        var connections = open.all();
        var result = new ArrayList<Site>();
        for (int i = 0; i < connections.size(); i++) {
            var c = connections.get(i);
            var target = profile.candidates.get(i);
            var routes = nativeRoutes(target);
            var buckets = routes.buckets();
            buckets.configure(c, JdbcBucketMaintenance.Operation.EXPANSION);
            var identity = physicalDatabase(c, routes, false);
            var profileEvidence = buckets.inspectParticipant(c, 2);
            require(profileEvidence.supported(), "PREPARED_TRANSACTIONS_UNSUPPORTED");
            require(routes.lockCoordinator(c, Long.parseUnsignedLong(identity.fingerprint().substring(0, 16), 16)),
                    "DATABASE_BUSY");
            require(profileEvidence.roleId() != null, "ROLE_CHANGED");
            var witness = new JdbcTargetMaintenance.Relation(target.metadataSchema,
                    "rm_bucket_" + operation.toString().replace("-", ""));
            result.add(new Site(c, target, i, identity, profileEvidence.role(), profileEvidence.roleId(),
                    "rm_bucket_x_" + identity.fingerprint() + "_", witness));
        }
        var catalogs = result.stream().map(site -> site.identity.nativeIdentity()).toList();
        require(nativeRoutes(result.getFirst().target).buckets().supportsTopology(JdbcBucketMaintenance.Operation.EXPANSION,
                catalogs), "CATALOG_TOPOLOGY_CHANGED");
        return List.copyOf(result);
    }

    private static String scope(List<Site> sites) {
        return Codec.sha256(Codec.encode(sites.stream().map(site -> List.of(site.target.id, site.identity, site.principal())).toList()));
    }

    private static void lock(Site site) throws SQLException {
        nativeRoutes(site.target).buckets().pin(site.db, site.relation(),
                JdbcBucketMaintenance.Operation.EXPANSION);
    }

    private static List<Row> read(Site site, int divisor, int remainder, int rowLimit, long byteLimit) throws SQLException {
        var scanned = new BucketRows(divisor, remainder, rowLimit, byteLimit, ERROR_PREFIX);
        nativeRoutes(site.target).buckets().visitRows(site.db, site.relation(), site.rule().shardKey(),
                rowLimit + 1, scanned::add);
        return scanned.rows();
    }

    private static Rows summarize(List<Row> rows) {
        return new Rows(rows.size(), Codec.sha256(Codec.encode(rows.stream().map(Row::image).toList())));
    }

    private static void rewrite(Site site, List<Row> rows) throws SQLException {
        nativeRoutes(site.target).buckets().replaceRows(site.db, site.relation(), rows.stream().map(Row::image).toList());
    }

    private static Receipt receipt(Site site, String pipeline) throws SQLException {
        var routes = nativeRoutes(site.target);
        var job = routes.readReceiptDocument(site.db, site.receiptRelation("job"), pipeline, site.target.id,
                null, null, true, "BUCKET_EXPANSION_RECEIPT_AMBIGUOUS");
        var snapshot = routes.readReceiptDocument(site.db, site.receiptRelation("table"), pipeline, site.target.id,
                null, null, true, "BUCKET_EXPANSION_RECEIPT_AMBIGUOUS");
        require(job != null && snapshot != null, "RECEIPT_MISSING");
        return new Receipt(job.row(), snapshot.row());
    }

    private static Result result(String code, Operation operation, Plan plan) {
        return new Result("BUCKET_EXPANSION_" + code, operation.id, plan.cut.sequence(), operation.approval);
    }

    private static void require(boolean condition, String code) {
        if (!condition) throw fail(code);
    }

    private static IllegalStateException fail(String code) { return new IllegalStateException(ERROR_PREFIX + code); }

    private static void write(Connection c, String sql, Object... values) throws SQLException {
        require(JdbcJournal.execute(c, sql, values) == 1, "RECEIPT_CHANGED");
    }
}

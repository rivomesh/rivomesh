package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteDecision.Outcome.*;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflight.*;

/** Bounded offline 2→4 redistribution on two existing systems with a journal on one original catalog. */
public final class PostgresBucketExpansion {
    public record Review(String pipelineId, String sourceTable, long sequence, String snapshotId,
                         List<Integer> candidateRows, String reviewSha256) {}
    public record Result(String code, UUID operationId, long sequence, String reviewSha256) {}

    private record Profile(PipelineConfig before, PipelineConfig after, List<PipelineConfig.Target> originals,
                           List<PipelineConfig.Target> candidates, int anchor) {}
    private record Rows(int count, String sha256) {}
    private record Row(long key, String data, int size) {}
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
                        String role, String roleOid, String prefix, String witness) {
        TableRouting.Rule rule() { return target.tableRoutes.getFirst(); }
        String table() { return Sql.pg(rule().targetNamespace()) + "." + Sql.pg(rule().targetTable()); }
        String receipt(String kind) { return Sql.pg(target.metadataSchema) + "." + PostgresTargetObjectMigration.name(kind); }
        String slot() { return "expansion-" + bucket; }
        String stageSlot() { return "expansion-native-" + bucket; }
        String gid(PostgresCrossDatabaseRouteDecision.Intent intent) { return prefix + intent.coordinator(); }
        String principal() { return Codec.sha256(role + "\n" + roleOid); }
    }
    private enum NativeState { ABSENT, PREPARED, COMMITTED }
    private static final String PROFILE = "POSTGRES_BUCKET_EXPANSION";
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

    private PostgresBucketExpansion() {}

    public static boolean supportsManaged(PipelineConfig original, PipelineConfig candidate) {
        try { profile(original, candidate); return true; }
        catch (RuntimeException unsupported) { return false; }
    }

    public static boolean managedProfile(PostgresCrossDatabaseRoutePlan.Approval approval) {
        if (approval == null) return false;
        try {
            var document = Codec.JSON.readTree(approval.document());
            return document != null && PROFILE.equals(document.path("profile").asText());
        }
        catch (java.io.IOException malformed) { return false; }
    }

    public static PostgresCrossDatabaseRoutePlan.Approval prepareManaged(PipelineConfig original, PipelineConfig candidate, Review review) {
        String document = Codec.encode(new ManagedDocument(1, PROFILE, UUID.randomUUID(), original.fingerprint(),
                candidate.fingerprint(), review));
        return new PostgresCrossDatabaseRoutePlan.Approval(document, Codec.sha256(document), true);
    }

    public static ManagedDocument readManaged(PipelineConfig original, PipelineConfig candidate,
                                               PostgresCrossDatabaseRoutePlan.Approval approval) {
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
                                        PostgresCrossDatabaseRouteExecution.Coordinator coordinator, Runnable authorize,
                                        Consumer<String> checkpoint) throws Exception {
        return executeManaged(original, candidate, approval, coordinator, authorize, checkpoint, unused -> {});
    }

    public static Result executeManaged(PipelineConfig original, PipelineConfig candidate, ManagedApproval approval,
                                        PostgresCrossDatabaseRouteExecution.Coordinator coordinator, Runnable authorize,
                                        Consumer<String> checkpoint, Consumer<Boolean> pristine) throws Exception {
        require(approval != null && approval.confirmOfflineExclusive, "CONFIRM_OFFLINE_EXCLUSIVE_READERS_WRITERS_REQUIRED");
        require(coordinator != null && authorize != null, "RATIS_AUTHORITY_REQUIRED");
        return execute(original, candidate, null, coordinator,
                new Operation(approval.operationId, approval.reviewSha256, false, checkpoint, authorize, pristine));
    }

    private static Result execute(PipelineConfig original, PipelineConfig candidate, Path directory,
                                  PostgresCrossDatabaseRouteExecution.Coordinator coordinator, Operation operation) throws Exception {
        require(operation.id != null && operation.id.version() == 4 && operation.id.variant() == 2
                && operation.approval != null && operation.approval.matches("[0-9a-f]{64}"), "APPROVAL_INVALID");
        var profile = profile(original, candidate);
        try (var connections = ConnectionSet.open(profile);
             var journal = new JdbcJournal(original.existingJournalSettings())) {
            var sites = sites(profile, connections, operation.id);
            var anchor = sites.get(profile.anchor);
            try (var state = coordinator == null
                    ? new PostgresCrossDatabaseRouteDecision(directory, anchor.identity.fingerprint(), operation.id)
                    : new PostgresCrossDatabaseRouteDecision(coordinator)) {
                return resolve(profile, sites, journal, anchor, state, operation);
            }
        } catch (SQLException failure) {
            if ("55P03".equals(failure.getSQLState())) throw fail("RELATION_BUSY");
            throw fail("NATIVE_OUTCOME_REQUIRES_RECHECK");
        }
    }

    private static Result resolve(Profile profile, List<Site> sites, JdbcJournal journal, Site anchor,
                                  PostgresCrossDatabaseRouteDecision state, Operation operation) throws Exception {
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
                new PostgresCrossDatabaseRouteDecision.Delivery(Codec.encode(plan), plan.cut.snapshotId(), inspection.sourceSchemaHash));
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
        long remainingBytes = 16L * 1024 * 1024;
        int remainingRows = 10_000;
        for (var site : sites) {
            var db = site.db;
            PostgresBucketExchange.verifyBusinessProfile(db, site.table(), site.roleOid);
            var layout = relation(db, site.identity, site.rule());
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
                require(cut.snapshotId().equals(scalar(anchor.db, "SELECT snapshot_id FROM " + journal.table("snapshot_ack")
                        + " WHERE pipeline_id=? AND snapshot_scope='source' AND table_id=? AND subscription_id=?",
                        original.pipelineId, table.id, old.id)), "SNAPSHOT_ACK_CHANGED");
                for (String kind : List.of("job", "table"))
                    RepairDependencies.verifyPostgresRelation(db, old.metadataSchema, PostgresTargetObjectMigration.name(kind));
                try (var sink = JdbcSink.reviewedMysqlDdl(original.targetSettings(old, cut.generation()), db)) {
                    sink.requireRouteCut(db, table, snapshot, cut.sequence(), cut.journalEpoch());
                }
                TargetOwnership.lockAndVerify(db, site.rule().targetNamespace(), site.rule().targetTable(),
                        original.pipelineId, old.id, cut.generation(), TargetOwnership.CURRENT_TABLE);
                var receipt = receipt(site, original.pipelineId);
                var delivery = Codec.JSON.readTree(receipt.job);
                require(Objects.equals(cut.targetReceiptSha256(), delivery.path("transaction_hash").asText(null)), "RECEIPT_CHANGED");
                receipts.add(receipt);
                originalObjects.add(receiptObjects(site));
                for (var row : rows) afterRows.get(Math.floorMod(row.key, 4)).add(row);
            } else {
                requireNew(site, rows);
                try (var sink = JdbcSink.reviewedMysqlDdl(profile.after.targetSettings(site.target, cut.generation()), db)) {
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
        require(rows.isEmpty() && scalar(site.db, "SELECT to_regnamespace(?)::text", Sql.pg(site.target.metadataSchema)) == null,
                "CANDIDATE_CATALOG_OCCUPIED");
        TargetOwnership.requirePostgresLayout(site.db, site.rule().targetNamespace());
        require(scalar(site.db, "SELECT to_regclass(?)::text",
                Sql.pg(site.rule().targetNamespace()) + "." + Sql.pg(TargetOwnership.CURRENT_TABLE)) == null,
                "CANDIDATE_OWNERSHIP_EXISTS");
    }

    private static void stage(Profile profile, List<Site> sites, JdbcJournal journal, Site anchor, Inspected inspected) throws Exception {
        var plan = inspected.plan;
        var cut = plan.cut;
        for (var site : sites) {
            var evidence = plan.branches.get(site.bucket);
            rewrite(site, inspected.stagedRows.get(site.bucket));
            if (site.bucket < 2) {
                write(site.db, "UPDATE " + site.receipt("job") + " SET fingerprint=?"
                                + " WHERE pipeline_id=? AND subscription_id=? AND fingerprint=?",
                        plan.candidateFingerprint, plan.pipeline, site.target.id, plan.originalFingerprint);
            } else {
                execute(site.db, "CREATE SCHEMA " + Sql.pg(site.target.metadataSchema));
                try (var sink = JdbcSink.reviewedMysqlDdl(profile.after.targetSettings(site.target, cut.generation()), site.db)) {
                    sink.createMetadata(site.db);
                }
                TargetOwnership.createUnclaimedPostgres(site.db, site.rule().targetNamespace());
                TargetOwnership.claim(site.db, site.rule().targetNamespace(), site.rule().targetTable(), plan.pipeline,
                        site.target.id, cut.generation(), TargetOwnership.CURRENT_TABLE);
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
        String table = site.receipt(kind);
        write(site.db, "INSERT INTO " + table + " SELECT (jsonb_populate_record(NULL::" + table + ",?::jsonb)).*", Codec.encode(receipt));
    }

    private static void verifyCandidate(Site site, SiteEvidence evidence, Plan plan) throws Exception {
        require(evidence.relation.equals(relation(site.db, site.identity, site.rule()))
                        && evidence.after.equals(summarize(read(site, 4, site.bucket, 10_000, 16L * 1024 * 1024))),
                "CANDIDATE_ROWS_OR_IDENTITY_CHANGED");
        var receipt = receipt(site, plan.pipeline);
        require(evidence.receiptHash.equals(receipt.hash()) && plan.candidateFingerprint.equals(
                        Codec.JSON.readTree(receipt.job).path("fingerprint").asText()), "CANDIDATE_RECEIPT_CHANGED");
        require(evidence.originalReceiptObjects.isEmpty() || evidence.originalReceiptObjects.equals(receiptObjects(site)),
                "RECEIPT_RELATION_CHANGED");
        TargetOwnership.lockAndVerify(site.db, site.rule().targetNamespace(), site.rule().targetTable(), plan.pipeline,
                site.target.id, plan.cut.generation(), TargetOwnership.CURRENT_TABLE);
    }

    private static void finishCommit(List<Site> sites, PostgresCrossDatabaseRouteDecision state,
                                     PostgresCrossDatabaseRouteDecision.Intent intent, Operation op, Plan plan) throws Exception {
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

    private static void prepare(Site site, PostgresCrossDatabaseRouteDecision state, PostgresCrossDatabaseRouteDecision.Intent intent,
                                Operation operation) throws Exception {
        var xid = scalar(site.db, "SELECT pg_current_xact_id()::xid::text");
        require(xid != null && xid.matches("[0-9]{1,10}"), "NATIVE_XID_MISSING");
        var attempt = state.saveAttempt(intent, site.slot(), site.gid(intent), xid);
        var prepared = state.saveStaged(attempt, site.stageSlot(), receiptObjects(site));
        operation.checkpoint.accept("BEFORE_PREPARE_" + site.bucket);
        operation.authorize.run();
        execute(site.db, "CREATE TABLE " + site.witness + " (proof varchar(64) PRIMARY KEY)");
        write(site.db, "INSERT INTO " + site.witness + " VALUES (?)", stageHash(prepared));
        execute(site.db, "PREPARE TRANSACTION '" + attempt.gid() + "'");
        site.db.setAutoCommit(true);
        operation.checkpoint.accept("PREPARED_" + site.bucket);
    }

    private static NativeState observe(Site site, PostgresCrossDatabaseRouteDecision state,
                                       PostgresCrossDatabaseRouteDecision.Intent intent) throws Exception {
        var attempt = intent == null ? null : state.attempt(intent, site.slot(), site.gid(intent));
        var prepared = scalar(site.db, "SELECT gid || ':' || owner || ':' || transaction::text FROM pg_prepared_xacts"
                + " WHERE database=current_database() AND starts_with(gid,?)", site.prefix);
        require(prepared == null || attempt != null && prepared.equals(attempt.gid() + ":" + site.role + ":" + attempt.xid()),
                "FOREIGN_PREPARED");
        boolean witnessed = scalar(site.db, "SELECT to_regclass(?)::text", site.witness) != null;
        if (prepared == null && !witnessed) return NativeState.ABSENT;
        require(attempt != null, "WITNESS_CHANGED");
        var stage = state.staged(attempt, site.stageSlot());
        require(stage != null, "STAGED_IDENTITY_REQUIRED");
        if (!witnessed) return NativeState.PREPARED;
        require(prepared == null && stageHash(stage).equals(scalar(site.db, "SELECT proof FROM " + site.witness))
                && stage.relationOids().equals(receiptObjects(site)), "WITNESS_CHANGED");
        return NativeState.COMMITTED;
    }

    private static String stageHash(PostgresCrossDatabaseRouteDecision.Staged stage) {
        return Codec.sha256(Codec.encode(stage));
    }

    private static List<String> receiptObjects(Site site) throws SQLException {
        String owner = Sql.pg(site.rule().targetNamespace()) + "." + Sql.pg(TargetOwnership.CURRENT_TABLE);
        List<String> oids = new ArrayList<>();
        for (var name : List.of(site.receipt("job"), site.receipt("table"), owner)) {
            String oid = scalar(site.db, "SELECT to_regclass(?)::oid::text", name);
            require(oid != null, "RECEIPT_RELATION_CHANGED");
            oids.add(oid);
        }
        return List.copyOf(oids);
    }

    private static boolean inState(List<Site> sites, PostgresCrossDatabaseRouteDecision state,
                                   PostgresCrossDatabaseRouteDecision.Intent intent, NativeState expected) throws Exception {
        for (var site : sites) if (observe(site, state, intent) != expected) return false;
        return true;
    }

    private static void finish(Site site, PostgresCrossDatabaseRouteDecision state, PostgresCrossDatabaseRouteDecision.Intent intent,
                               PostgresCrossDatabaseRouteDecision.Outcome decision, Operation operation) throws Exception {
        if (observe(site, state, intent) == NativeState.PREPARED) {
            operation.authorize.run();
            String action = decision == COMMIT ? "COMMIT" : "ROLLBACK";
            execute(site.db, action + " PREPARED '" + site.gid(intent) + "'");
        }
        require(observe(site, state, intent) == (decision == COMMIT ? NativeState.COMMITTED : NativeState.ABSENT),
                "NATIVE_OUTCOME_REQUIRES_RECHECK");
    }

    private static Profile profile(PipelineConfig before, PipelineConfig after) {
        before.validate();
        after.validate();
        var storage = before.journal;
        require("MYSQL".equals(before.effectiveSourceType()) && "EXTERNAL".equals(storage.mode) && storage.product == TargetProduct.POSTGRESQL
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
            require(target.product == TargetProduct.POSTGRESQL && target.explicitTablesOnly && !target.postgresExistingForeignKeys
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
            execute(c, "SET search_path=pg_catalog");
            execute(c, "SET statement_timeout='6s'");
            execute(c, "SET synchronous_commit=on");
            var identity = physicalDatabase(c, false);
            require("true".equals(scalar(c, """
                    SELECT (current_user=session_user AND current_setting('fsync')='on'
                        AND current_setting('full_page_writes')='on' AND current_setting('wal_level')<>'minimal'
                        AND current_setting('max_prepared_transactions')::int>=2)::text
                    """)), "PREPARED_TRANSACTIONS_UNSUPPORTED");
            require("true".equals(scalar(c, "SELECT pg_try_advisory_lock(?)::text",
                    Long.parseUnsignedLong(identity.fingerprint().substring(0, 16), 16))), "DATABASE_BUSY");
            var role = scalar(c, "SELECT current_user");
            var roleOid = scalar(c, "SELECT oid::text FROM pg_roles WHERE rolname=current_user");
            require(roleOid != null, "ROLE_CHANGED");
            result.add(new Site(c, target, i, identity, role, roleOid, "rm_bucket_x_" + identity.fingerprint() + "_",
                    Sql.pg(target.metadataSchema) + ".rm_bucket_" + operation.toString().replace("-", "")));
        }
        require(result.stream().map(Site::identity).distinct().count() == 4
                && !result.get(0).identity.system().equals(result.get(1).identity.system())
                && result.get(0).identity.system().equals(result.get(2).identity.system())
                && result.get(1).identity.system().equals(result.get(3).identity.system()), "CATALOG_TOPOLOGY_CHANGED");
        return List.copyOf(result);
    }

    private static String scope(List<Site> sites) {
        return Codec.sha256(Codec.encode(sites.stream().map(site -> List.of(site.target.id, site.identity, site.principal())).toList()));
    }

    private static void lock(Site site) throws SQLException {
        site.db.setAutoCommit(false);
        execute(site.db, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        execute(site.db, "SET LOCAL row_security=off");
        execute(site.db, "SET LOCAL lock_timeout='2s'");
        execute(site.db, "SET LOCAL TIME ZONE 'UTC'");
        execute(site.db, "SET LOCAL DateStyle='ISO, MDY'");
        execute(site.db, "LOCK TABLE ONLY " + site.table() + " IN ACCESS EXCLUSIVE MODE NOWAIT");
    }

    private static List<Row> read(Site site, int divisor, int remainder, int rowLimit, long byteLimit) throws SQLException {
        var key = Sql.pg(site.rule().shardKey());
        List<Row> rows = new ArrayList<>();
        try (var query = site.db.prepareStatement("SELECT " + key + ",to_jsonb(r)::text FROM " + site.table()
                + " r ORDER BY " + key + " LIMIT " + (rowLimit + 1))) {
            query.setFetchSize(64);
            try (var result = query.executeQuery()) {
                while (result.next()) {
                    long value = result.getLong(1);
                    require(!result.wasNull() && Math.floorMod(value, divisor) == remainder, "ROW_IN_WRONG_BUCKET");
                    String json = result.getString(2);
                    int count = json.getBytes(StandardCharsets.UTF_8).length;
                    byteLimit -= count;
                    require(rows.size() < rowLimit && count <= 256 * 1024 && byteLimit >= 0, "ROW_LIMIT");
                    rows.add(new Row(value, json, count));
                }
            }
        }
        return rows;
    }

    private static Rows summarize(List<Row> rows) {
        return new Rows(rows.size(), Codec.sha256(Codec.encode(rows.stream().map(Row::data).toList())));
    }

    private static void rewrite(Site site, List<Row> rows) throws SQLException {
        execute(site.db, "DELETE FROM " + site.table());
        try (var insert = site.db.prepareStatement("INSERT INTO " + site.table()
                + " SELECT (jsonb_populate_record(NULL::" + site.table() + ",?::jsonb)).*")) {
            for (var row : rows) {
                insert.setString(1, row.data);
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    private static Receipt receipt(Site site, String pipeline) throws SQLException {
        String suffix = " WHERE pipeline_id=? AND subscription_id=? FOR UPDATE";
        String job = scalar(site.db, "SELECT to_jsonb(j)::text FROM " + site.receipt("job") + " j" + suffix, pipeline, site.target.id);
        String snapshot = scalar(site.db, "SELECT to_jsonb(s)::text FROM " + site.receipt("table") + " s" + suffix, pipeline, site.target.id);
        require(job != null && snapshot != null, "RECEIPT_MISSING");
        return new Receipt(job, snapshot);
    }

    private static Result result(String code, Operation operation, Plan plan) {
        return new Result("BUCKET_EXPANSION_" + code, operation.id, plan.cut.sequence(), operation.approval);
    }

    private static void require(boolean condition, String code) {
        if (!condition) throw fail(code);
    }

    private static IllegalStateException fail(String code) { return new IllegalStateException("BUCKET_EXPANSION_" + code); }

    private static PreparedStatement statement(Connection c, String sql, Object... values) throws SQLException {
        var query = c.prepareStatement(sql);
        try {
            for (int i = 0; i < values.length; i++) query.setObject(i + 1, values[i]);
            return query;
        } catch (SQLException failure) {
            query.close();
            throw failure;
        }
    }

    private static String scalar(Connection c, String sql, Object... values) throws SQLException {
        try (var query = statement(c, sql, values); var rows = query.executeQuery()) {
            if (!rows.next()) return null;
            String value = rows.getString(1);
            require(!rows.next(), "RECEIPT_AMBIGUOUS");
            return value;
        }
    }

    private static void execute(Connection c, String sql) throws SQLException {
        try (var query = c.createStatement()) { query.execute(sql); }
    }

    private static void write(Connection c, String sql, Object... values) throws SQLException {
        try (var query = statement(c, sql, values)) { require(query.executeUpdate() == 1, "RECEIPT_CHANGED"); }
    }
}

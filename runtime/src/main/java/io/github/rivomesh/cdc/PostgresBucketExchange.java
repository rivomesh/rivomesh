package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.github.rivomesh.cdc.PostgresCrossDatabaseRouteDecision.Outcome.*;
import static io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflight.*;

/** Offline exchange of two existing PostgreSQL shard buckets, with the journal host committing last. */
public final class PostgresBucketExchange {
    public record Review(String pipelineId, String sourceTable, String originalFingerprint, String candidateFingerprint,
                         long sequence, String snapshotId, long localRows, long remoteRows, String reviewSha256) {}
    public record Result(String code, UUID operationId, long sequence, String reviewSha256) {}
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
                               Database identity, String gidPrefix, String witness) {
        TableRouting.Rule rule() { return target.tableRoutes.getFirst(); }
        String relation() { return Sql.pg(rule().targetNamespace()) + "." + Sql.pg(rule().targetTable()); }
        String gid(PostgresCrossDatabaseRouteDecision.Intent intent) { return gidPrefix + intent.coordinator(); }
        String receipt() { return Sql.pg(target.metadataSchema) + "." + PostgresTargetObjectMigration.name("job"); }
        String authorization() { return Codec.sha256(role + "\n" + roleOid); }
    }

    private PostgresBucketExchange() {}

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
            try (var state = new PostgresCrossDatabaseRouteDecision(stateDirectory, left.identity.fingerprint(), operation)) {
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
                        new PostgresCrossDatabaseRouteDecision.Delivery(Codec.encode(approval), cut.snapshotId(), work.sourceSchemaSha256));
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

    private static Approved approval(PostgresCrossDatabaseRouteDecision.Intent intent, String reviewSha256,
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
        require(cut.snapshotId().equals(scalar(left.db, "SELECT snapshot_id FROM " + journal.table("snapshot_ack")
                + " WHERE pipeline_id=? AND subscription_id=? AND snapshot_scope='source' AND table_id=?",
                original.pipelineId, right.target.id, table.id)), "REMOTE_SNAPSHOT_CHANGED");
        try (var sink = JdbcSink.reviewedMysqlDdl(original.targetSettings(right.target, cut.generation()), right.db)) {
            sink.requireRouteCut(right.db, table, snapshot, cut.sequence(), cut.journalEpoch());
        }
        require(Objects.equals(receiptAtCut(left, original.pipelineId), receiptAtCut(right, original.pipelineId)),
                "REMOTE_RECEIPT_CHANGED");
        for (var p : List.of(left, right)) {
            verifyNativeProfile(p);
            TargetOwnership.lockAndVerify(p.db, p.rule().targetNamespace(), p.rule().targetTable(),
                    original.pipelineId, p.target.id, cut.generation(), TargetOwnership.CURRENT_TABLE);
        }
        var leftRelation = relation(left.db, left.identity, left.rule());
        var rightRelation = relation(right.db, right.identity, right.rule());
        require(leftRelation.catalogSha256().equals(rightRelation.catalogSha256()), "LAYOUT_CHANGED");
        var fromLeft = rowsAs(left, left.rule().shardBucket());
        var fromRight = rowsAs(right, right.rule().shardBucket());
        require(fromLeft.summary.count + fromRight.summary.count <= 10_000
                && fromLeft.summary.bytes + fromRight.summary.bytes <= 16L * 1024 * 1024, "ROW_LIMIT");
        var approval = new Approved(original.pipelineId, table.qualifiedName(), original.fingerprint(), exchange.candidate.fingerprint(),
                left.authorization(), right.authorization(), cut, leftRelation, rightRelation, fromLeft.summary, fromRight.summary,
                delivery(right, original.pipelineId));
        return new Work(approval, fromLeft, fromRight, Codec.sha256(Codec.encode(table)));
    }

    private static String receiptAtCut(Participant p, String pipeline) throws Exception {
        return scalar(p.db, "SELECT jsonb_build_array(transaction_id,transaction_hash)::text FROM " + p.receipt()
                + " WHERE pipeline_id=? AND subscription_id=?", pipeline, p.target.id);
    }

    private static Delivery delivery(Participant participant, String pipeline) throws Exception {
        var suffix = " WHERE pipeline_id=? AND subscription_id=? FOR UPDATE";
        var job = scalar(participant.db, "SELECT (to_jsonb(j)-'fingerprint')::text FROM " + participant.receipt()
                + " j" + suffix, pipeline, participant.target.id);
        var snapshot = scalar(participant.db, "SELECT to_jsonb(s)::text FROM " + Sql.pg(participant.target.metadataSchema)
                + "." + PostgresTargetObjectMigration.name("table") + " s" + suffix, pipeline, participant.target.id);
        require(job != null && snapshot != null, "REMOTE_DELIVERY_CHANGED");
        return new Delivery(Codec.sha256(job), Codec.sha256(snapshot));
    }

    private static Exchange profile(PipelineConfig original, PipelineConfig candidate) {
        original.validate();
        candidate.validate();
        require("MYSQL".equals(original.effectiveSourceType()) && "EXTERNAL".equals(original.journal.mode)
                && original.journal.product == TargetProduct.POSTGRESQL && !original.journal.managedWriter
                && original.journal.writerAssignment == null && !original.journal.splitStoreHandoff
                && !original.journal.replicateLocalJournal && !original.journal.automaticFailover
                && original.targets.size() == 2 && candidate.targets.size() == 2, "PROFILE_UNSUPPORTED");
        int anchor = -1;
        for (int i = 0; i < 2; i++) {
            var before = original.targets.get(i);
            var after = candidate.targets.get(i);
            require(bucketTarget(before) && bucketTarget(after), "PROFILE_UNSUPPORTED");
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

    private static boolean bucketTarget(PipelineConfig.Target target) {
        if (target.product != TargetProduct.POSTGRESQL || !target.explicitTablesOnly || target.postgresExistingForeignKeys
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
        require(!left.identity.system().equals(right.identity.system()), "INDEPENDENT_DATABASES_REQUIRED");
    }

    private static void verifyNativeProfile(Participant p) throws Exception {
        RepairDependencies.verifyPostgresRelation(p.db, p.target.metadataSchema, PostgresTargetObjectMigration.name("job"));
        verifyBusinessProfile(p.db, p.relation(), p.roleOid);
    }

    static void verifyBusinessProfile(Connection connection, String relation, String roleOid) throws Exception {
        require("true".equals(scalar(connection, """
                WITH relation AS (SELECT * FROM pg_class WHERE oid=?::regclass)
                SELECT (r.relowner=?::oid AND r.relpersistence='p'
                    AND NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=r.oid AND a.attnum>0
                                    AND (a.attisdropped OR a.attgenerated<>'' OR a.attidentity<>'' OR a.atthasdef OR a.attndims<>0
                                         OR NOT (a.atttypid=ANY(ARRAY[
                                             'int2'::regtype,'int4'::regtype,'int8'::regtype,'bool'::regtype,
                                             'date'::regtype,'timestamp'::regtype,'timestamptz'::regtype,'time'::regtype
                                         ]::oid[])
                                         OR a.atttypid IN ('varchar'::regtype,'bpchar'::regtype) AND a.atttypmod BETWEEN 5 AND 1028
                                         OR a.atttypid='numeric'::regtype AND a.atttypmod>0)))
                    AND NOT EXISTS (SELECT FROM pg_event_trigger WHERE evtenabled<>'D')
                    AND NOT EXISTS (SELECT FROM pg_publication WHERE puballtables)
                    AND NOT EXISTS (SELECT FROM pg_publication_rel WHERE prrelid=r.oid)
                    AND NOT EXISTS (SELECT FROM pg_publication_namespace WHERE pnnspid=r.relnamespace))::text
                  FROM relation r
                """, relation, roleOid)), "NATIVE_RELATION_UNSUPPORTED");
    }

    private static Participant participant(Connection c, PipelineConfig.Target target, boolean journalHost, UUID operation)
            throws Exception {
        execute(c, "SET search_path=pg_catalog");
        execute(c, "SET synchronous_commit=on");
        var id = physicalDatabase(c, false);
        require("true".equals(scalar(c, """
                SELECT (fsync='on' AND full_page_writes='on' AND current_user=session_user
                    AND current_setting('wal_level') <> 'minimal' AND current_setting('max_prepared_transactions')::int > 0)::text
                FROM (SELECT current_setting('fsync') fsync,current_setting('full_page_writes') full_page_writes) settings
                """)), "PREPARED_TRANSACTIONS_UNSUPPORTED");
        require("true".equals(scalar(c, "SELECT pg_try_advisory_lock(?)::text",
                Long.parseUnsignedLong(id.fingerprint().substring(0, 16), 16))), "DATABASE_BUSY");
        String role = scalar(c, "SELECT current_user");
        String roleOid = scalar(c, "SELECT oid::text FROM pg_roles WHERE rolname=current_user");
        require(roleOid != null, "PARTICIPANT_ROLE_CHANGED");
        String prefix = "rm_bucket_x_" + id.fingerprint() + "_";
        return new Participant(c, target, journalHost, role, roleOid, id, prefix,
                Sql.pg(target.metadataSchema) + ".rm_bucket_" + operation.toString().replace("-", ""));
    }

    private static void lock(Participant p) throws Exception {
        p.db.setAutoCommit(false);
        execute(p.db, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        execute(p.db, "SET LOCAL search_path=pg_catalog");
        execute(p.db, "SET LOCAL row_security=off");
        execute(p.db, "SET LOCAL statement_timeout='6s'");
        execute(p.db, "SET LOCAL lock_timeout='2s'");
        execute(p.db, "SET LOCAL TIME ZONE 'UTC'");
        execute(p.db, "SET LOCAL DateStyle='ISO, MDY'");
        execute(p.db, "SET LOCAL synchronous_commit=on");
        try {
            execute(p.db, "LOCK TABLE ONLY " + p.relation() + " IN ACCESS EXCLUSIVE MODE NOWAIT");
        } catch (java.sql.SQLException busy) {
            if ("55P03".equals(busy.getSQLState())) throw new IllegalStateException("BUCKET_EXCHANGE_RELATION_BUSY");
            throw busy;
        }
    }

    private static Data rowsAs(Participant p, int bucket) throws Exception {
        var image = new ArrayList<String>();
        String key = Sql.pg(p.rule().shardKey());
        long bytes = 0;
        try (var query = p.db.prepareStatement("SELECT " + key + ",to_jsonb(r)::text FROM "
                + p.relation() + " r ORDER BY " + key + " LIMIT 10001")) {
            query.setFetchSize(64);
            try (var result = query.executeQuery()) {
                while (result.next()) {
                    require(Math.floorMod(result.getLong(1), 2) == bucket, "ROW_IN_WRONG_BUCKET");
                    var row = result.getString(2);
                    int size = row.getBytes(StandardCharsets.UTF_8).length;
                    bytes += size;
                    require(image.size() < 10_000 && size <= 256 * 1024 && bytes <= 16L * 1024 * 1024, "ROW_LIMIT");
                    image.add(row);
                }
            }
        }
        var hash = new Rows(image.size(), bytes, Codec.sha256(Codec.encode(image)));
        return new Data(hash, List.copyOf(image));
    }

    private static void rewrite(Participant p, Data incoming, PipelineConfig original, PipelineConfig candidate, Cut cut)
            throws Exception {
        execute(p.db, "DELETE FROM " + p.relation());
        try (var insert = p.db.prepareStatement("INSERT INTO " + p.relation()
                + " SELECT (jsonb_populate_record(NULL::" + p.relation() + ",?::jsonb)).*")) {
            for (var row : incoming.image) {
                insert.setString(1, row);
                insert.addBatch();
            }
            insert.executeBatch();
        }
        write(p.db, "UPDATE " + p.receipt() + " SET fingerprint=?"
                        + " WHERE pipeline_id=? AND subscription_id=? AND generation=? AND stream_seq=? AND fingerprint=?",
                candidate.fingerprint(), original.pipelineId, p.target.id, cut.generation(), cut.sequence(), original.fingerprint());
    }

    private static void commit(Participant left, Participant right, PostgresCrossDatabaseRouteDecision state,
                               PostgresCrossDatabaseRouteDecision.Intent intent, Approved approved, Consumer<String> onStep) throws Exception {
        finish(right, state, intent, COMMIT);
        onStep.accept("REMOTE_COMMITTED");
        lock(right);
        require(approved.remote.equals(relation(right.db, right.identity, right.rule()))
                        && approved.oldLocal.equals(rowsAs(right, left.rule().shardBucket()).summary)
                        && approved.remoteDelivery.equals(delivery(right, approved.pipelineId))
                        && approved.candidateFingerprint.equals(scalar(right.db, "SELECT fingerprint FROM " + right.receipt()
                                + " WHERE pipeline_id=? AND subscription_id=? AND stream_seq=? AND generation=?",
                                approved.pipelineId, right.target.id, approved.cut.sequence(), approved.cut.generation())),
                "REMOTE_COMMIT_CHANGED");
        finish(left, state, intent, COMMIT);
        right.db.rollback();
        right.db.setAutoCommit(true);
    }

    private static void prepare(Participant p, PostgresCrossDatabaseRouteDecision state,
                                PostgresCrossDatabaseRouteDecision.Intent intent, Consumer<String> onStep, String step) throws Exception {
        var xid = scalar(p.db, "SELECT pg_current_xact_id()::xid::text");
        var attempt = state.saveAttempt(intent, p.journalHost, p.gid(intent), xid);
        onStep.accept(step + "_BEFORE_PREPARE");
        execute(p.db, "CREATE TABLE " + p.witness + " (proof varchar(64) PRIMARY KEY)");
        write(p.db, "INSERT INTO " + p.witness + " VALUES (?)", attempt.witness());
        execute(p.db, "PREPARE TRANSACTION '" + attempt.gid() + "'");
        p.db.setAutoCommit(true);
        require(observed(p, state, intent) == NativeState.PREPARED, "PREPARE_NOT_OBSERVED");
        onStep.accept(step + "_PREPARED");
    }

    private static NativeState observed(Participant p, PostgresCrossDatabaseRouteDecision state,
                                        PostgresCrossDatabaseRouteDecision.Intent intent) throws Exception {
        var attempt = intent == null ? null : state.attempt(intent, p.journalHost, p.gid(intent));
        String found = scalar(p.db, """
                SELECT gid || ':' || owner || ':' || transaction::text FROM pg_prepared_xacts
                WHERE database=current_database() AND starts_with(gid,?)
                """, p.gidPrefix);
        if (found != null) require(attempt != null
                && found.equals(attempt.gid() + ":" + p.role + ":" + attempt.xid()), "FOREIGN_PREPARED");
        if (scalar(p.db, "SELECT to_regclass(?)::text", p.witness) == null)
            return found == null ? NativeState.ABSENT : NativeState.PREPARED;
        require(found == null && attempt != null && attempt.witness().equals(
                scalar(p.db, "SELECT proof FROM " + p.witness)), "WITNESS_CHANGED");
        return NativeState.COMMITTED;
    }

    private static void finish(Participant p, PostgresCrossDatabaseRouteDecision state,
                               PostgresCrossDatabaseRouteDecision.Intent intent,
                               PostgresCrossDatabaseRouteDecision.Outcome outcome) throws Exception {
        var present = observed(p, state, intent);
        var expected = outcome == COMMIT ? NativeState.COMMITTED : NativeState.ABSENT;
        if (present == NativeState.PREPARED) {
            String sql = outcome == COMMIT ? "COMMIT PREPARED" : "ROLLBACK PREPARED";
            execute(p.db, sql + " '" + p.gid(intent) + "'");
        }
        require(observed(p, state, intent) == expected, "NATIVE_OUTCOME_CHANGED");
    }

    private static void require(boolean condition, String code) {
        if (!condition) throw new IllegalStateException("BUCKET_EXCHANGE_" + code);
    }

    private static void write(Connection c, String sql, Object... args) throws Exception {
        try (var s = statement(c, sql, args)) {
            require(s.executeUpdate() == 1, "RECEIPT_CHANGED");
        }
    }

    private static String scalar(Connection c, String sql, Object... args) throws Exception {
        try (var s = statement(c, sql, args); var r = s.executeQuery()) {
            if (!r.next()) return null;
            String answer = r.getString(1);
            require(!r.next(), "SCALAR_AMBIGUOUS");
            return answer;
        }
    }

    private static PreparedStatement statement(Connection c, String sql, Object... args) throws Exception {
        var s = c.prepareStatement(sql);
        for (int i = 0; i < args.length; i++) s.setObject(i + 1, args[i]);
        return s;
    }

    private static void execute(Connection c, String sql) throws Exception {
        try (var s = c.createStatement()) { s.execute(sql); }
    }
}

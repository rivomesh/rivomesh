package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.nio.file.Path;
import java.sql.Connection;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** Disposable-fixture experiment. Prepared transaction locks survive application and server loss. */
public final class PostgresCrossDatabaseRoutePreparedNative {
    private static final String COLUMNS_JOB = "pipeline_id,subscription_id,generation,epoch,stream_seq,transaction_id,transaction_hash";
    private static final String COLUMNS_TABLE = "pipeline_id,subscription_id,table_id,schema_version,schema_hash,"
            + "snapshot_id,snapshot_state,next_part,row_count,last_part_hash";

    private PostgresCrossDatabaseRoutePreparedNative() {}

    public static void main(String[] args) throws Exception {
        var original = PipelineConfig.load(Path.of(args[1]));
        var candidate = PipelineConfig.load(Path.of(args[2]));
        if ("resume".equals(args[0])) {
            resume(original, candidate, true);
            return;
        }
        if ("resume-original".equals(args[0])) {
            resume(original, original, false);
            return;
        }
        var approved = PostgresCrossDatabaseRoutePlan.verify(original, candidate, Path.of(args[3]), args[4]);
        var plan = approved.plan();
        var proof = plan.review();
        var cut = proof.cut();
        var table = PostgresCrossDatabaseRoutePreflightNative.schema();
        var old = original.targets.getFirst();
        var next = candidate.targets.getFirst();
        try (Connection a = open(old); Connection b = open(next);
             var journal = new JdbcJournal(original.existingJournalSettings())) {
            begin(a);
            var job = journal.locked(a);
            var sub = journal.subscription(a, proof.subscriptionId(), true);
            var snapshot = journal.snapshot(a, "source", table.id, true);
            require(plan.originalFingerprint().equals(job.get("fingerprint"))
                            && cut.generation().equals(job.get("generation"))
                            && cut.journalEpoch() == (long) job.get("epoch") && cut.sequence() == (long) job.get("next") - 1
                            && job.get("owner") == null && sub.acknowledged == cut.sequence()
                            && cut.snapshotId().equals(snapshot.snapshotId)
                            && cut.sourcePositionSha256().equals(Codec.sha256((String) job.get("captured"))),
                    "Original journal checkpoint changed");
            try (var sink = JdbcSink.reviewedMysqlDdl(original.targetSettings(old, cut.generation()), a)) {
                sink.requireRouteCut(a, table, snapshot, cut.sequence(), cut.journalEpoch());
            }
            pinRelation(a, proof.original());
            checkRows(a, "replica.items", table, proof);
            Object[] jobReceipt = one(a, "SELECT " + COLUMNS_JOB + " FROM sync_meta.rm_sink_job FOR UPDATE", 7);
            Object[] tableReceipt = one(a, "SELECT " + COLUMNS_TABLE + " FROM sync_meta.rm_sink_table FOR UPDATE", 10);
            require(cut.targetReceiptSha256().equals(jobReceipt[6]) && cut.snapshotId().equals(tableReceipt[5]),
                    "Original sink receipt changed");
            require(write(a, "UPDATE sync_meta.rm_sink_job SET fingerprint=? WHERE fingerprint=?",
                    Codec.sha256("retired:" + plan.operationId()), plan.originalFingerprint()) == 1, "Old writer was not retired");
            require(write(a, "UPDATE sync_log.rm_job SET fingerprint=?,epoch=epoch+1 WHERE fingerprint=?",
                    plan.candidateFingerprint(), plan.originalFingerprint()) == 1, "Journal was not fenced");
            witness(a, "sync_log", approved);
            prepare(a, plan, "a");
            if ("prepare-original".equals(args[0])) Runtime.getRuntime().halt(86);

            begin(b);
            pinRelation(b, proof.candidate());
            checkRows(b, "copied.ledger", table, proof);
            try (var sink = JdbcSink.reviewedMysqlDdl(candidate.targetSettings(next, cut.generation()), b)) {
                sink.createMetadata(b);
            }
            TargetOwnership.createUnclaimedPostgres(b, "copied");
            TargetOwnership.claim(b, "copied", "ledger", proof.pipelineId(), proof.subscriptionId(), cut.generation(),
                    TargetOwnership.CURRENT_TABLE);
            Object[] candidateJob = Arrays.copyOf(jobReceipt, 8);
            candidateJob[7] = plan.candidateFingerprint();
            require(write(b, "INSERT INTO candidate_meta.rm_sink_job (" + COLUMNS_JOB + ",fingerprint)"
                    + " VALUES (?,?,?,?,?,?,?,?)", candidateJob) == 1, "Candidate job was not copied");
            require(write(b, "INSERT INTO candidate_meta.rm_sink_table (" + COLUMNS_TABLE + ")"
                    + " VALUES (?,?,?,?,?,?,?,?,?,?)", tableReceipt) == 1, "Candidate snapshot was not copied");
            witness(b, "candidate_meta", approved);
            prepare(b, plan, "b");
            Runtime.getRuntime().halt(86);
        }
    }

    private static void resume(PipelineConfig original, PipelineConfig active, boolean oldFenced) throws Exception {
        var table = PostgresCrossDatabaseRoutePreflightNative.schema();
        try (var journal = new JdbcJournal(active.existingJournalSettings())) {
            var generation = (String) journal.status().get("generation");
            if (oldFenced) {
                try {
                    journal.claim("old-fixture", 1_000, original.fingerprint());
                    throw new AssertionError("Old journal writer started");
                } catch (IllegalStateException refused) {
                    require("JOURNAL_IDENTITY_MISMATCH".equals(refused.getMessage()), "Unexpected old writer result");
                }
                try (var old = JdbcSink.existing(original.targetSettings(original.targets.getFirst(), generation))) {
                    old.activate(Long.MAX_VALUE);
                    throw new AssertionError("Old target writer started");
                } catch (IllegalStateException refused) {
                    require("SINK_IDENTITY_MISMATCH".equals(refused.getMessage()), "Unexpected old target result");
                }
            }
            var lease = journal.claim("route-fixture", 5_000, active.fingerprint());
            try (var sink = new JdbcSink(active.targetSettings(active.targets.getFirst(), generation))) {
                var cp = sink.activate(lease.epoch);
                require(cp.sequence == 1 && cp.transactionHash != null, "Candidate did not resume at original receipt");
                sink.prepare(lease.epoch, table);
                var manifest = journal.snapshot("source", table.id);
                var snapshot = sink.beginSnapshot(lease.epoch, table, manifest);
                require("COMPLETE".equals(snapshot.state), "Candidate attempted to redo the snapshot");
                var tx = new SourceTransaction();
                tx.streamGeneration = generation;
                tx.id = cp.transactionId.replaceFirst(":2$", ":3");
                tx.position = PostgresCrossDatabaseRoutePreflightNative.position(3);
                var change = new Change();
                change.tableId = table.id;
                change.eventId = "post-cut-insert";
                change.operation = Change.Operation.INSERT;
                change.after = List.of(Cell.value("3"), Cell.value("after cut"));
                tx.changes.add(change);
                long sequence = journal.append(lease, tx);
                var normalized = journal.normalize(lease, journal.read("pg", 1).getFirst(), Map.of(table.id,table),
                        Map.of(table.id, manifest.baseline), (baseline,id) -> false);
                require(sequence == 2, "Candidate jumped the journal cursor");
                sink.apply(lease.epoch, sequence, normalized);
                journal.acknowledgeApplied(lease, "pg", sequence);
            } finally {
                journal.release(lease);
            }
        }
    }

    private static void witness(Connection connection, String namespace, PostgresCrossDatabaseRoutePlan.Result approved)
            throws Exception {
        var proof = approved.plan().review();
        var cut = proof.cut();
        String table = namespace + ".rm_cross_route_fixture";
        write(connection, "CREATE TABLE " + table + " (operation UUID PRIMARY KEY,plan_sha256 VARCHAR(64) NOT NULL,"
                + "generation VARCHAR(128) NOT NULL,stream_seq BIGINT NOT NULL,receipt VARCHAR(64) NOT NULL)");
        write(connection, "INSERT INTO " + table + " VALUES (?,?,?,?,?)", approved.plan().operationId(),
                approved.documentSha256(), cut.generation(), cut.sequence(), cut.targetReceiptSha256());
    }

    private static Connection open(PipelineConfig.Target target) throws Exception {
        return JdbcConnections.open("org.postgresql.Driver", target.url, target.username, target.password);
    }

    private static void begin(Connection c) throws Exception {
        c.setAutoCommit(false);
        write(c, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        write(c, "SET LOCAL lock_timeout='1s'");
        write(c, "SET LOCAL statement_timeout='4s'");
    }

    private static void pinRelation(Connection c, PostgresCrossDatabaseRoutePreflight.Relation expected) throws Exception {
        String name = Sql.pg(expected.schema()) + "." + Sql.pg(expected.table());
        write(c, "LOCK TABLE ONLY " + name + " IN SHARE MODE NOWAIT");
        Object[] observed = one(c, """
                SELECT c.oid::text,pg_relation_filenode(c.oid)::text
                FROM pg_class c WHERE c.oid=CAST(? AS regclass) AND c.relkind='r' AND c.relpersistence='p'
                """, 2, name);
        require(expected.oid().equals(observed[0]) && expected.fileNode().equals(observed[1]), "Physical relation changed");
    }

    private static void checkRows(Connection c, String name, TableSchema table, PostgresCrossDatabaseRoutePreflight.Review proof)
            throws Exception {
        StringBuilder canonical = new StringBuilder();
        int count = 0;
        try (var query = c.createStatement().executeQuery("SELECT id,note FROM " + name + " ORDER BY id LIMIT 3")) {
            while (query.next()) {
                count++;
                var row = JdbcTargetRead.readRow(query, table, TargetProduct.POSTGRESQL, 256 * 1024, () -> {});
                canonical.append(RowValues.canonical(table, row.values)).append('\n');
            }
        }
        require(count == proof.verifiedRows() && Codec.sha256(canonical.toString()).equals(proof.rowsSha256()),
                "Approved business rows changed");
    }

    private static void prepare(Connection c, PostgresCrossDatabaseRoutePlan.Plan plan, String side) throws Exception {
        write(c, "PREPARE TRANSACTION 'rm_fixture_" + side + "_" + plan.operationId() + "'");
    }

    private static int write(Connection c, String statement, Object... args) throws Exception {
        try (var query = c.prepareStatement(statement)) {
            for (int i = 0; i < args.length; i++) query.setObject(i + 1, args[i]);
            return query.executeUpdate();
        }
    }

    private static Object[] one(Connection c, String statement, int columnCount, Object... args) throws Exception {
        try (var query = c.prepareStatement(statement)) {
            for (int i = 0; i < args.length; i++) query.setObject(i + 1, args[i]);
            try (var rows = query.executeQuery()) {
                require(rows.next(), "Missing " + statement);
                Object[] result = new Object[columnCount];
                for (int i = 0; i < columnCount; i++) result[i] = rows.getObject(i + 1);
                require(!rows.next(), "Unexpected extra row");
                return result;
            }
        }
    }

    private static void require(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
}

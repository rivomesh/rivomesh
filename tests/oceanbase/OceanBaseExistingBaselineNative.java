package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Actual OceanBase CE 4.3.5.6 and a local journal around the incremental-only Worker baseline. */
public final class OceanBaseExistingBaselineNative {
    private static final String ID = "ob", TASK = "ob-baseline-first-positive", GENERATION = "generation";
    private static final String FINGERPRINT = "a".repeat(64);
    private static final String USER = "verify_writer";
    private static final String URL = System.getenv("OB_TEST_URL"), PASSWORD = System.getenv("OB_TEST_PASSWORD");
    private static final String UUID = "21000000-0000-0000-0000-000000000002";

    public static void main(String[] args) throws Exception {
        if (URL == null || !URL.matches("jdbc:mysql://127\\.0\\.0\\.1:[0-9]{1,5}/\\?useSSL=false&connectTimeout=3000&socketTimeout=45000")
                || PASSWORD == null || !PASSWORD.matches("RmT9@[a-f0-9]{20}") || args.length != 2
                || !Set.of("start", "resume", "mismatch").contains(args[1])) throw new IllegalArgumentException("Private native fixture required");
        var work = Path.of(args[0]);
        boolean mismatch = "mismatch".equals(args[1]);
        boolean resume = "resume".equals(args[1]);
        String prefix = mismatch ? "ux11_wrong_" : "ux11_fresh_";
        var a = prefix + "sales";
        var b = prefix + "billing";
        var meta = prefix + "receipts";
        var first = sourceTable("sales", "preloaded");
        var second = sourceTable("billing", "preloaded");
        var models = List.of(first, second);
        var settings = settings(mismatch ? TASK + "-mismatch" : TASK, meta, Map.of("sales", a, "billing", b));
        var js = journalSettings(work);
        js.pipelineId = settings.pipelineId;
        Map<String, Journal.SnapshotState> snapshots = new LinkedHashMap<>();
        try (var root = open("root"); var journal = new JdbcJournal(js);
             var sink = resume ? JdbcSink.existing(settings) : new JdbcSink(settings)) {
            System.out.println("NATIVE_JOB_RECEIPT_AVAILABLE_" + args[1]);
            journal.initialize(FINGERPRINT, GENERATION, List.of(ID));
            var lease = journal.claim("baseline-" + args[1], 180000);
            if (resume) {
                for (var model : models) snapshots.put(model.id, journal.snapshot("source", model.id));
                var cut = java.nio.file.Files.readString(work.resolve("original-snapshots"));
                require(cut.equals(snapshots.get(first.id).snapshotId + "\n" + snapshots.get(second.id).snapshotId)
                    && journal.captured().equals(position(2)) && sink.checkpoint().sequence == 1,
                        "Restart must reopen the exact native checkpoint and original snapshots");
            } else {
                journal.baseline(lease, position(1));
                saveBaseline(journal, lease, first, "1", "first", snapshots);
                saveBaseline(journal, lease, second, "1", "second", snapshots);
                java.nio.file.Files.writeString(work.resolve("original-snapshots"),
                        snapshots.get(first.id).snapshotId + "\n" + snapshots.get(second.id).snapshotId);
            }
            var diagnostic = new SubscriberFailure();
            if (mismatch) {
                rejects("TARGET_BASELINE_ROW_MISMATCH", () -> SnapshotDispatcher.prepareVerifiedBaseline(journal, lease, sink,
                        models, snapshots, () -> {}, diagnostic));
                require(count(root, meta + ".rm_sink_table") == 0 && count(root, a + "._rivomesh_owner") == 0
                        && count(root, b + "._rivomesh_owner") == 0 && sink.checkpoint().sequence == 0
                        && journal.subscriptions().getFirst().acknowledged == 0,
                        "The already processed first table and second mismatching table both leave zero claims/acks");
                require("wrong".equals(payload(root, a + ".preloaded")) && "second".equals(payload(root, b + ".preloaded")),
                        "Target business rows are untouched on mismatch");
                journal.release(lease);
                System.out.println("PASS_EQUAL_ROW_COUNT_CONTENT_MISMATCH_WITH_ATOMIC_ROLLBACK");
                return;
            }
            SnapshotDispatcher.prepareVerifiedBaseline(journal, lease, sink, models, snapshots, () -> {}, diagnostic);
            System.out.println("NATIVE_BASELINE_CUT_ACCEPTED_" + args[1]);
            require(count(root, meta + ".rm_sink_table") == 2 && count(root, a + "._rivomesh_owner") == 1
                    && count(root, b + "._rivomesh_owner") == 1 && "first".equals(payload(root, a + ".preloaded"))
                    && "second".equals(payload(root, b + ".preloaded")),
                    "Adoption certifies both existing rows and does not rewrite them");
            if (resume) {
                sink.apply(lease.epoch, 1, change(first, 2));
                var next = change(second, 3);
                require(journal.append(lease, next) == 2, "Second native sequence");
                sink.apply(lease.epoch, 2, next);
                sink.apply(lease.epoch, 2, next);
                journal.acknowledge(lease, ID, 2);
                require(count(root, a + ".preloaded") == 2 && count(root, b + ".preloaded") == 2
                        && sink.checkpoint().sequence == 2 && journal.subscriptions().getFirst().acknowledged == 2,
                        "Both replayed changes are idempotent and original data intact");
            } else {
                require(count(root, a + ".preloaded") == 1 && count(root, b + ".preloaded") == 1,
                        "No source snapshot rows copied during baseline adoption");
                var tx = change(first, 2);
                require(journal.append(lease, tx) == 1, "First native sequence");
                sink.apply(lease.epoch, 1, tx);
                journal.acknowledge(lease, ID, 1);
            }
            journal.release(lease);
            System.out.println(Codec.encode(Map.of("status", "PASS", "nativeProcess", args[1],
                    "snapshotCount", 2, "sequence", sink.checkpoint().sequence, "profile", OceanBaseProfile.check(root),
                    "javaRuntime", Runtime.version().toString())));
        }
    }

    private static String payload(Connection db, String object) throws SQLException {
        try (var query=db.createStatement(); var rows=query.executeQuery("SELECT payload FROM " + object + " WHERE id=1")) {
            if (!rows.next()) throw new SQLException("Missing native baseline business row");
            return rows.getString(1);
        }
    }

    private static JdbcSink.Settings settings(String pipeline, String metadata, Map<String, String> databases) {
        var settings = new JdbcSink.Settings();
        settings.id = ID;
        settings.pipelineId = pipeline;
        settings.generation = GENERATION;
        settings.fingerprint = FINGERPRINT;
        settings.driver = "com.mysql.cj.jdbc.Driver";
        settings.url = URL;
        settings.username = USER + "@test";
        settings.password = PASSWORD;
        settings.metadataSchema = metadata;
        settings.databases = databases;
        settings.product = TargetProduct.OCEANBASE;
        settings.incrementalOnly = true;
        return settings;
    }

    private static JdbcJournal.Settings journalSettings(Path path) {
        var settings = new JdbcJournal.Settings();
        settings.driver = "org.h2.Driver";
        settings.url = "jdbc:h2:file:" + path.resolve("oceanbase").toAbsolutePath() + ";WRITE_DELAY=0";
        settings.pipelineId = TASK;
        return settings;
    }

    private static TableSchema sourceTable(String database, String name) {
        var table = new TableSchema();
        table.database = database;
        table.name = name;
        table.id = TableSchema.identity(database, "", name);
        table.version = 1;
        table.primaryKey.add("id");
        var key = new TableSchema.Column();
        key.name = "id";
        key.type = TableSchema.Type.INT64;
        key.nullable = false;
        table.columns.add(key);
        var payload = new TableSchema.Column();
        payload.name = "payload";
        payload.type = TableSchema.Type.STRING;
        payload.length = 30;
        payload.nullable = false;
        table.columns.add(payload);
        return table;
    }

    private static void saveBaseline(JdbcJournal journal, Journal.Lease lease, TableSchema table, String id, String value,
                                     Map<String, Journal.SnapshotState> snapshots) throws Exception {
        journal.saveSchema(lease, table);
        var snapshot = journal.beginSnapshot(lease, "source", table, position(1));
        journal.appendSnapshot(lease, snapshot, 0, List.of(List.of(Cell.value(id), Cell.value(value))));
        journal.finishSnapshot(lease, snapshot);
        snapshots.put(table.id, journal.snapshot("source", table.id));
    }

    private static SourcePosition position(int ordinal) {
        return new SourcePosition(1, "MYSQL", "ob-incremental-fixture", Map.of("gtidSet", UUID + (ordinal == 1 ? ":1" : ":1-" + ordinal),
                "file", "bin.000001", "offset", Integer.toString(100 + ordinal), "serverUuid", UUID));
    }

    private static SourceTransaction change(TableSchema table, int ordinal) {
        var tx = new SourceTransaction();
        tx.id = UUID + ":" + ordinal;
        tx.position = position(ordinal);
        tx.streamGeneration = GENERATION;
        var insert = new Change();
        insert.eventId = tx.id + ":0";
        insert.tableId = table.id;
        insert.operation = Change.Operation.INSERT;
        insert.after = List.of(Cell.value(Integer.toString(100 + ordinal)), Cell.value("cdc"));
        tx.changes.add(insert);
        return tx;
    }

    private static Connection open(String user) throws SQLException {
        return JdbcConnections.open("com.mysql.cj.jdbc.Driver", URL, user + "@test", PASSWORD);
    }

    private static long count(Connection db, String table) throws SQLException {
        try (var query = db.createStatement(); var rows = query.executeQuery("SELECT COUNT(*) FROM " + table)) {
            if (!rows.next()) throw new SQLException("Missing count");
            return rows.getLong(1);
        }
    }

    private static void require(boolean checked, String text) { if (!checked) throw new AssertionError(text); }

    private static void rejects(String code, Checked callback) throws Exception {
        try { callback.run(); }
        catch (IllegalStateException refusal) { if (code.equals(refusal.getMessage())) return; throw refusal; }
        throw new AssertionError("Expected " + code);
    }

    @FunctionalInterface private interface Checked { void run() throws Exception; }
}

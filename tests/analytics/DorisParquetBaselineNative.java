package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.AnalyticalBaseline;
import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Native Doris rows and receipts with a retained fixture source snapshot in a separate local H2 journal. */
public final class DorisParquetBaselineNative {
    private static final String ID = "sink";
    private static final String GENERATION = "doris-parquet-native";
    private static final String FINGERPRINT = "b".repeat(64);
    private static final String SOURCE_UUID = "75ac7ab0-2a9f-4a16-a7c8-a6c2e73cb341";

    public static void main(String[] args) throws Exception {
        String phase = args[0];
        Path directory = Path.of(args[1]).toAbsolutePath();
        Files.createDirectories(directory);
        var settings = settings(phase);
        var table = table("source");
        var excluded = table("excluded");
        var journalConfig = new JdbcJournal.Settings();
        journalConfig.pipelineId = settings.pipelineId;
        journalConfig.driver = "org.h2.Driver";
        journalConfig.url = "jdbc:h2:file:" + directory.resolve("journal") + ";WRITE_DELAY=0";
        try (var journal = new JdbcJournal(journalConfig);
             var sql = new DorisSqlClient(settings.jdbcUrl, settings.username, settings.password, 12000)) {
            journal.initialize(FINGERPRINT, GENERATION, List.of(ID));
            var lease = journal.claim(phase, 60000);
            var store = new JdbcPublicationStore(journal, ID, lease);
            try (var sink = MessageSink.analytical("DORIS", DorisTargetProvider.fromNative(settings), store, 1024 * 1024, false)) {
                var snapshot = journal.snapshot("source", table.id);
                if (snapshot == null) {
                    journal.baseline(lease, position(1));
                    snapshot = journal.beginSnapshot(lease, "source", table, position(1));
                    journal.appendSnapshot(lease, snapshot, 0, List.of(row(1, phase.equals("mismatch") ? "wrong same count" : "原始")));
                    journal.appendSnapshot(lease, snapshot, 1, List.of(row(2, "preserve")));
                    journal.finishSnapshot(lease, snapshot);
                    var omitted = journal.beginSnapshot(lease, "source", excluded, position(1));
                    journal.finishSnapshot(lease, omitted);
                    snapshot = journal.snapshot("source", table.id);
                    Files.writeString(directory.resolve("cut"), snapshot.snapshotId);
                }
                var tables = List.of(table, excluded);
                var snapshots = Map.of(table.id, snapshot, excluded.id, journal.snapshot("source", excluded.id));
                check(Files.readString(directory.resolve("cut")).equals(snapshot.snapshotId), "original snapshot identity");
                switch (phase) {
                    case "name-cut-ready" -> {
                        sink.prepareAnalyticalBaseline(journal, lease, tables, snapshots, () -> {}, new SubscriberFailure());
                        check(acknowledgements(journal) == 2, "both source manifests must be acknowledged");
                        check(journal.captured().equals(position(1)) && sink.checkpoint().sequence == 0, "original source cut");
                        check(rows(sql, settings).equals(List.of("1|原始", "2|preserve")), "exact original rows before name cutover");
                        System.out.println("PASS_NAME_CUTOVER_READY_AT_ORIGINAL_CUT");
                    }
                    case "mismatch", "collision", "wrong-backend" -> {
                        String expected = switch (phase) {
                            case "mismatch" -> "CONTENT_MISMATCH";
                            case "collision" -> "OUTPUT_ALREADY_EXISTS";
                            default -> "BACKEND_CHANGED";
                        };
                        reject(() -> sink.prepareAnalyticalBaseline(journal, lease, tables, snapshots, () -> {},
                                new SubscriberFailure()), expected);
                        check(acknowledgements(journal) == 0, "rejected baseline must leave source ack unchanged");
                        check(sql.query("SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA=?",
                                settings.metadataDatabase).isEmpty(), "rejected baseline must not create receipts");
                        if (phase.equals("collision")) check(rows(sql, settings).equals(List.of("99|occupied")), "existing output was modified");
                        System.out.println("PASS_REJECTION_" + expected);
                    }
                    case "after-seal" -> {
                        sink.activate(lease.epoch);
                        try (var materializer = new DorisMaterializer(settings)) {
                            materializer.verifyAndRetainParquetBaseline(journal, store, lease.epoch,
                                    previousReceipt(journal, store), table, snapshot, () -> {});
                        }
                        sink.prepare(lease.epoch, table);
                        sink.beginSnapshot(lease.epoch, table, snapshot);
                        sink.snapshotPart(lease.epoch, table, snapshot.snapshotId, journal.snapshotParts("source", table.id,
                                snapshot.snapshotId, 0, 1).getFirst());
                        check(rows(sql, settings).isEmpty(), "partial copied rows leaked to readers");
                        check(acknowledgements(journal) == 0, "no snapshot ACK before complete copy");
                        halt(journal, lease, "PASS_NATIVE_SEAL_AND_PARTIAL_COPY_NOT_YET_VISIBLE");
                    }
                    case "changed-file" -> {
                        reject(() -> sink.prepareAnalyticalBaseline(journal, lease, tables, snapshots, () -> {},
                                new SubscriberFailure()), "CONTENT_MISMATCH");
                        check(rows(sql, settings).isEmpty() && acknowledgements(journal) == 0, "changed file must not publish");
                        System.out.println("PASS_CHANGED_FILE_AND_ORIGINAL_CUT_REJECTED");
                    }
                    case "after-visible" -> {
                        sink.activate(lease.epoch);
                        try (var materializer = new DorisMaterializer(settings)) {
                            materializer.verifyAndRetainParquetBaseline(journal, store, lease.epoch,
                                    previousReceipt(journal, store), table, snapshot, () -> {});
                        }
                        sink.prepare(lease.epoch, table);
                        var checkpoint = sink.beginSnapshot(lease.epoch, table, snapshot);
                        check(checkpoint.nextPart == 1, "the first physical copy batch must be retained");
                        sink.snapshotPart(lease.epoch, table, snapshot.snapshotId, journal.snapshotParts("source", table.id,
                                snapshot.snapshotId, 1, 1).getFirst());
                        sink.finishSnapshot(lease.epoch, table, snapshot);
                        check(rows(sql, settings).equals(List.of("1|原始", "2|preserve")), "exact and complete native output");
                        check(acknowledgements(journal) == 0, "publication preceded the journal ACK");
                        halt(journal, lease, "PASS_NATIVE_VISIBLE_BEFORE_JOURNAL_ACK");
                    }
                    case "resume", "advance" -> {
                        sink.prepareAnalyticalBaseline(journal, lease, tables, snapshots, () -> {}, new SubscriberFailure());
                        check(acknowledgements(journal) == 2, "both source manifests must be acknowledged");
                        if (phase.equals("resume")) {
                            check(journal.captured().equals(position(1)) && sink.checkpoint().sequence == 0, "first source cut");
                            var move = transaction(2, change(table, "pk-move", Change.Operation.UPDATE, row(1, "原始"), row(3, "更新")));
                            check(journal.append(lease, move) == 1, "first transaction sequence");
                            sink.apply(lease.epoch, 1, move);
                            journal.acknowledge(lease, ID, 1);
                            check(rows(sql, settings).equals(List.of("2|preserve", "3|更新")), "moved key and tombstone");
                            System.out.println("PASS_ORIGINAL_CUT_RESTART_WITH_SEED_FILE_WITHDRAWN");
                        } else {
                            check(journal.captured().equals(position(2)) && sink.checkpoint().sequence == 1, "resumed sequence");
                            var delete = transaction(3, change(table, "remove", Change.Operation.DELETE, row(2, "preserve"), null),
                                    change(table, "insert", Change.Operation.INSERT, null, row(4, "后续")));
                            check(journal.append(lease, delete) == 2, "second transaction sequence");
                            sink.apply(lease.epoch, 2, delete);
                            sink.apply(lease.epoch, 2, delete);
                            journal.acknowledge(lease, ID, 2);
                            check(rows(sql, settings).equals(List.of("3|更新", "4|后续")), "same generation replay and no duplicates");
                            System.out.println("PASS_SECOND_RESTART_AND_EXACT_SEQUENCE_TWO_REPLAY");
                        }
                    }
                    case "lost-native" -> {
                        try {
                            sink.prepareAnalyticalBaseline(journal, lease, tables, snapshots, () -> {}, new SubscriberFailure());
                            throw new AssertionError("Replacement physical table was accepted");
                        } catch (IllegalStateException failure) {
                            check("DORIS_RESOURCE_ID_CHANGED".equals(failure.getMessage()), failure.toString());
                            check(sink.checkpoint().sequence == 2, "replacement must not move the checkpoint");
                        }
                        System.out.println("PASS_PHYSICAL_REPLACEMENT_REFUSED_AFTER_SEQUENCE_TWO");
                    }
                    default -> throw new IllegalArgumentException(phase);
                }
            } finally {
                journal.release(lease);
            }
        }
    }

    private static AnalyticalBaseline.PriorReceipt previousReceipt(JdbcJournal journal, JdbcPublicationStore store)
            throws Exception {
        try (var connection = journal.connect()) {
            var receipt = store.offlineReceipt(connection, GENERATION);
            return new AnalyticalBaseline.PriorReceipt(receipt.progress(), receipt.sequence(), receipt.identityHash(),
                    journal.hasTargetSnapshotReceipt(ID));
        }
    }

    private static DorisMaterializer.Settings settings(String phase) {
        var settings = new DorisMaterializer.Settings();
        settings.rowEncoder = RowValues::canonical;
        settings.jdbcUrl = System.getenv("DORIS_NATIVE_SQL");
        settings.username = "rm_baseline_writer";
        settings.password = System.getenv("DORIS_NATIVE_PASSWORD");
        settings.http = new DorisHttpClient.Settings();
        settings.http.url = System.getenv("DORIS_NATIVE_LOAD");
        settings.http.username = settings.username;
        settings.http.password = settings.password;
        settings.http.requestTimeoutMillis = 12000;
        settings.metadataDatabase = switch (phase) {
            case "mismatch" -> "rm_bad_meta";
            case "collision" -> "rm_collision_meta";
            case "wrong-backend" -> "rm_backend_meta";
            default -> "rm_seed_meta";
        };
        String output = phase.equals("collision") ? "rm_collision_out" : "rm_seed_out";
        settings.pipelineId = "parquet-test-" + settings.metadataDatabase;
        settings.subscriptionId = ID;
        settings.generation = GENERATION;
        settings.fingerprint = FINGERPRINT;
        settings.mappings = Map.of("source", output);
        var target = new PipelineConfig.Target();
        target.setProductId("DORIS");
        target.mappings = settings.mappings;
        target.metadataSchema = settings.metadataDatabase;
        target.tableRoutes = List.of(new TableRouting.Rule("source", "orders", output, "orders"));
        target.explicitTablesOnly = true;
        settings.routing = target.routing();
        settings.replicas = settings.buckets = 1;
        settings.secondaryIndexes = DorisIndexPlan.Mode.NONE;
        long backend = Long.parseLong(System.getenv("DORIS_NATIVE_BACKEND_ID"));
        settings.parquetBaseline = new io.github.rivomesh.cdc.DorisOptions.ParquetBaseline("retained.parquet",
                phase.equals("wrong-backend") ? backend + 1 : backend);
        return settings;
    }

    private static void halt(JdbcJournal journal, Journal.Lease lease, String result) throws Exception {
        journal.heartbeat(lease, 300);
        System.out.println(result);
        System.out.flush();
        Runtime.getRuntime().halt(75);
    }

    @FunctionalInterface private interface Check { void run() throws Exception; }

    private static void reject(Check operation, String code) throws Exception {
        try {
            operation.run();
        } catch (IllegalStateException refused) {
            check(("DORIS_PARQUET_BASELINE_" + code).equals(refused.getMessage()), refused.toString());
            return;
        }
        throw new AssertionError("Expected " + code);
    }

    private static long acknowledgements(JdbcJournal journal) throws Exception {
        try (var conn = journal.connect(); var statement = conn.createStatement();
             var rows = statement.executeQuery("SELECT COUNT(*) FROM " + journal.table("snapshot_ack"))) {
            check(rows.next(), "snapshot acknowledgement count");
            return rows.getLong(1);
        }
    }

    private static List<String> rows(DorisSqlClient sql, DorisMaterializer.Settings settings) throws Exception {
        return sql.query("SELECT id,note FROM " + settings.mappings.get("source") + ".orders ORDER BY id").stream()
                .map(row -> row.get("id") + "|" + row.get("note")).toList();
    }

    private static TableSchema table(String database) {
        var table = new TableSchema();
        table.name = "orders";
        table.database = database;
        table.id = TableSchema.identity(table.database, "", table.name);
        table.sourceEngine = "MYSQL";
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        var note = new TableSchema.Column();
        note.name = "note";
        note.type = TableSchema.Type.STRING;
        table.columns.addAll(List.of(id, note));
        table.primaryKey.add("id");
        return table;
    }

    private static List<Cell> row(long id, String note) {
        return List.of(Cell.value(Long.toString(id)), Cell.value(note));
    }

    private static Change change(TableSchema table, String event, Change.Operation operation,
                                 List<Cell> before, List<Cell> after) {
        var result = new Change();
        result.eventId = event;
        result.tableId = table.id;
        result.operation = operation;
        result.before = before;
        result.after = after;
        return result;
    }

    private static SourceTransaction transaction(int ordinal, Change... changes) {
        var transaction = new SourceTransaction();
        transaction.streamGeneration = GENERATION;
        transaction.id = SOURCE_UUID + ":" + ordinal;
        transaction.position = position(ordinal);
        transaction.changes.addAll(List.of(changes));
        return transaction;
    }

    private static SourcePosition position(int ordinal) {
        return new SourcePosition(1, "MYSQL", "native-doris-test", Map.of("gtidSet",
                SOURCE_UUID + (ordinal == 1 ? ":1" : ":1-" + ordinal), "file", "bin.000001",
                "offset", Integer.toString(100 + ordinal), "serverUuid", SOURCE_UUID));
    }

    private static void check(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
}

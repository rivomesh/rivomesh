package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.api.SourcePosition;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.HexFormat;

/** Exercises the product export baseline against native GBase with a retained local H2 source fixture. */
public final class Gbase8aExportProductNative {
    private static final String ID = "sink";
    private static final String GENERATION = "gbase8a-export-fixture";
    private static final String FINGERPRINT = "76".repeat(32);
    private static final String UUID = "75ac7ab0-2a9f-4a16-a7c8-a6c2e73cb341";
    private static final String NOTE = "原始|\n";
    private static final String META = "rm_stage_meta";
    private static final String DATA = "rm_stage_data";
    private static final int LIMIT = 1024 * 1024;

    private record Seed(String exactFileSha256, long rowCount, String rowSha256) {}
    private record Cut(String generation, String snapshotId, String schemaSha, String positionSha, String originalId, Seed seed) {}
    private record Owned(long ledgerId, long historyId) {}

    public static void main(String[] arguments) throws Exception {
        String phase = arguments[0];
        Path dir = Path.of(arguments[1]).toAbsolutePath();
        Path staged = Path.of(arguments[2]).toAbsolutePath();
        Files.createDirectories(dir);
        String url = System.getenv("GBASE_NATIVE_URL"), password = System.getenv("GBASE_NATIVE_PASSWORD");
        String originalId = System.getenv("GBASE_NATIVE_ORIGINAL_ID");
        check(originalId.matches("[1-9][0-9]{0,18}"), "native original table ID");
        boolean mismatch = phase.equals("mismatch");
        String namespace = mismatch ? "rm_new_bad" : DATA;
        String owner = mismatch ? "rm_new_bad_meta" : META;
        String pipeline = "gbase8a-export-" + namespace;
        var mapping = Map.of("mysource", namespace);
        var routing = new TableRouting(mapping, List.of(new TableRouting.Rule("mysource", "orders", namespace, "orders")),
                true, TargetProduct.PROVIDED_ANALYTICAL, owner, "GBASE_8A");
        var settings = new Gbase8aMaterializer.Settings(url, "rm_seed_worker", password, "9.5.3",
                owner, pipeline, ID, GENERATION, FINGERPRINT, mapping, routing,
                new Gbase8aMaterializer.ExportBaseline("retained.psv",System.getenv("GBASE_NATIVE_FILE_SHA256")),
                RowValues::canonical);
        var table = table();
        var journalConfig = new JdbcJournal.Settings();
        journalConfig.pipelineId = pipeline;
        journalConfig.driver = "org.h2.Driver";
        journalConfig.url = "jdbc:h2:file:" + dir.resolve("journal") + ";WRITE_DELAY=0";
        try (var journal = new JdbcJournal(journalConfig);
             var observer = JdbcConnections.open(Gbase8aMaterializer.DRIVER, url, settings.username(), password)) {
            journal.initialize(FINGERPRINT, GENERATION, List.of(ID));
            var lease = journal.claim(phase, 60000);
            var store = new JdbcPublicationStore(journal, ID, lease);
            try (var sink = MessageSink.analytical("GBASE_8A",
                    new io.github.rivomesh.api.AnalyticalTargetProvider.Settings(
                            new io.github.rivomesh.api.AnalyticalTargetProvider.Login(url, settings.username(), password),
                            pipeline, ID, GENERATION, FINGERPRINT, owner, mapping, routing, RowValues::canonical,
                            Map.of("expectedVersion", settings.version(), "exportBaseline", Codec.encode(settings.exportBaseline()))),
                    store, Gbase8aMaterializer.MAX_MESSAGE_BYTES, true)) {
                var snapshot = journal.snapshot("source", table.id);
                if (snapshot == null) {
                    journal.baseline(lease, position(1));
                    snapshot = journal.beginSnapshot(lease, "source", table, position(1));
                    journal.appendSnapshot(lease, snapshot, 0, List.of(row(1, mismatch ? "wrong-canonical-value" : NOTE)));
                    journal.appendSnapshot(lease, snapshot, 1, List.of(row(2, null), row(3, "")));
                    journal.finishSnapshot(lease, snapshot);
                    snapshot = journal.snapshot("source", table.id);
                }
                var witness = dir.resolve("prepared");
                if (phase.equals("mismatch")) {
                    try {
                        sink.prepareAnalyticalBaseline(journal,lease,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
                        throw new AssertionError("Wrong contents accepted");
                    } catch (IllegalStateException rejected) {
                        check("GBASE8A_SEALED_EXPORT_CONTENT_MISMATCH".equals(rejected.getMessage()),rejected.toString());
                    }
                    check(ids(observer, owner).isEmpty(), "mismatch produced native resources");
                    System.out.println("PASS_SAME_COUNT_DIFFERENT_CONTENT_REFUSED_BEFORE_NATIVE_MD");
                    return;
                }

                if (phase.equals("half")) {
                    var measured = seed(staged, table);
                    check(snapshot.rows == measured.rowCount() && canonicalSource(journal, table, snapshot).equals(measured.rowSha256()),
                            "native export exact canonical equality");
                    var cut = new Cut(GENERATION, snapshot.snapshotId, Codec.sha256(Codec.encode(table)),
                            Codec.sha256(Codec.encode(snapshot.baseline)), originalId, measured);
                    writeNew(witness, Codec.encode(cut));
                    sink.activate(lease.epoch);
                    try(var publisher=new Gbase8aMaterializer(settings)){
                        try (var connection = journal.connect()) {
                            var receipt = store.offlineReceipt(connection, GENERATION);
                            publisher.verifyAndRetainExport(journal, store, lease.epoch,
                                    new io.github.rivomesh.api.AnalyticalBaseline.PriorReceipt(receipt.progress(), receipt.sequence(),
                                            receipt.identityHash(), journal.hasTargetSnapshotReceipt(ID)), table, snapshot, () -> {});
                        }
                    }
                    sink.prepare(lease.epoch, table);
                    sink.beginSnapshot(lease.epoch, table, snapshot);
                    sink.snapshotPart(lease.epoch, table, snapshot.snapshotId,
                            journal.snapshotParts("source", table.id, snapshot.snapshotId, 0, 1).getFirst());
                    check(view(observer).isEmpty(), "partial native snapshot visible");
                    writeNew(dir.resolve("physical"), Codec.encode(owned(observer)));
                    halt(journal, lease, "PASS_EXACT_EXPORT_CUT_AND_FIRST_NATIVE_PART_HIDDEN");
                }

                var cut = Codec.decode(Files.readString(witness), Cut.class);
                check(cut.snapshotId().equals(snapshot.snapshotId) && cut.generation().equals(GENERATION)
                        && cut.schemaSha().equals(Codec.sha256(Codec.encode(table)))
                        && cut.positionSha().equals(Codec.sha256(Codec.encode(snapshot.baseline))) && cut.originalId().equals(originalId), "retained cut");
                var recorded = Codec.decode(Files.readString(dir.resolve("physical")), Owned.class);
                var actualPhysical = owned(observer);
                if (phase.equals("replaced-native")) {
                    check(!recorded.equals(actualPhysical), "same-name fixture replacement must change a native ID");
                    try {
                        sink.prepareAnalyticalBaseline(journal,lease,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
                        throw new AssertionError("Native replacement accepted");
                    } catch (IllegalStateException rejected) {
                        check("GBASE8A_SEALED_EXPORT_HISTORY_REPLACED".equals(rejected.getMessage()),rejected.toString());
                        check(sink.checkpoint().sequence==1,"original sequence retained");
                    }
                    System.out.println("PASS_NATIVE_ID_REPLACEMENT_REFUSED_DESPITE_ORIGINAL_SCHEMA_AND_COMMENT");
                    return;
                }
                check(recorded.equals(actualPhysical), "original native ownership ID");
                if (phase.equals("changed-seed")) {
                    try {
                        sink.prepareAnalyticalBaseline(journal,lease,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
                        throw new AssertionError("Replacement export accepted");
                    } catch (IllegalStateException rejected) {
                        check("GBASE8A_SEALED_EXPORT_FILE_CHANGED".equals(rejected.getMessage()),rejected.toString());
                        check(view(observer).isEmpty(),"replacement must not publish");
                    }
                    System.out.println("PASS_CHANGED_EXPORT_REFUSED_WITH_ORIGINAL_CUT_HELD");
                    return;
                }
                if (phase.equals("visible")) {
                    check(cut.seed().equals(seed(staged, table)), "same sealed export");
                    sink.activate(lease.epoch);
                    try(var publisher=new Gbase8aMaterializer(settings)){
                        try (var connection = journal.connect()) {
                            var receipt = store.offlineReceipt(connection, GENERATION);
                            publisher.verifyAndRetainExport(journal, store, lease.epoch,
                                    new io.github.rivomesh.api.AnalyticalBaseline.PriorReceipt(receipt.progress(), receipt.sequence(),
                                            receipt.identityHash(), journal.hasTargetSnapshotReceipt(ID)), table, snapshot, () -> {});
                        }
                    }
                    sink.prepare(lease.epoch, table);
                    check(sink.beginSnapshot(lease.epoch, table, snapshot).nextPart == 1, "native first part must stay");
                    sink.snapshotPart(lease.epoch, table, snapshot.snapshotId,
                            journal.snapshotParts("source", table.id, snapshot.snapshotId, 1, 1).getFirst());
                    sink.finishSnapshot(lease.epoch, table, snapshot);
                    check(view(observer).equals(List.of("1|" + NOTE,"2|null","3|")) && !journal.hasTargetSnapshotReceipt(ID), "fully materialized before H2 ack");
                    halt(journal, lease, "PASS_NATIVE_COMPLETE_RECEIPT_BEFORE_ACK");
                }
                if (phase.equals("resume")) {
                    check(!Files.exists(staged), "seed file should be withdrawn");
                    check(!journal.hasTargetSnapshotReceipt(ID), "intentional ack gap");
                    sink.prepareAnalyticalBaseline(journal,lease,List.of(table),Map.of(table.id,snapshot),()->{},new SubscriberFailure());
                    check(journal.hasTargetSnapshotReceipt(ID) && journal.captured().equals(position(1)), "same captured cut");
                    var change = new Change();
                    change.eventId = "move";
                    change.tableId = table.id;
                    change.operation = Change.Operation.UPDATE;
                    change.before = row(1, NOTE);
                    change.after = row(4, "更新");
                    var transaction = new SourceTransaction();
                    transaction.streamGeneration = GENERATION;
                    transaction.id = UUID + ":2";
                    transaction.position = position(2);
                    transaction.changes.add(change);
                    check(journal.append(lease, transaction) == 1, "native CDC path");
                    sink.apply(lease.epoch, 1, transaction);
                    sink.apply(lease.epoch, 1, transaction);
                    journal.acknowledge(lease, ID, 1);
                    check(view(observer).equals(List.of("2|null","3|","4|更新")), "PK move and replay");
                    System.out.println("PASS_ORIGINAL_CUT_RESUMES_WITH_NO_SEED_FILE_DEPENDENCE");
                }
            } finally {
                journal.release(lease);
            }
        }
    }

    private static void writeNew(Path path, String body) throws Exception {
        byte[] encoded = body.getBytes(StandardCharsets.UTF_8);
        try (var channel = java.nio.channels.FileChannel.open(path, java.nio.file.StandardOpenOption.CREATE_NEW,
                java.nio.file.StandardOpenOption.WRITE)) {
            var bytes = ByteBuffer.wrap(encoded);
            while (bytes.hasRemaining()) channel.write(bytes);
            channel.force(true);
        }
        try (var directory = java.nio.channels.FileChannel.open(path.getParent(), java.nio.file.StandardOpenOption.READ)) {
            directory.force(true);
        }
    }

    private static Seed seed(Path file, TableSchema table) throws Exception {
        byte[] bytes;
        try (var input = Files.newInputStream(file)) {
            bytes = input.readNBytes(LIMIT + 1);
        }
        check(bytes.length <= LIMIT, "export byte budget");
        String ascii = StandardCharsets.US_ASCII.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes)).toString();
        check(ascii.endsWith("\n"), "native file must have final record separator");
        var rows = new TreeMap<Long,String>();
        for (String line : ascii.substring(0,ascii.length()-1).split("\n",-1)) {
            String[] fields = line.split("\\|", -1);
            check(fields.length == 2 && fields[0].matches("-?(0|[1-9][0-9]{0,18})"), "strict native record");
            String data = fields[1];
            check(data.equals("N") || data.matches("S([0-9A-F]{2})*"), "strict native text or null marker");
            String note = data.equals("N") ? null : StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(HexFormat.of().parseHex(data.substring(1)))).toString();
            long key = Long.parseLong(fields[0]);
            check(rows.putIfAbsent(key, RowValues.canonical(table,row(key,note))) == null && rows.size() <= 4096, "strict PK uniqueness");
        }
        return new Seed(HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes)),
                rows.size(), Codec.sha256(Codec.encode(rows)));
    }

    private static String canonicalSource(JdbcJournal journal, TableSchema table, Journal.SnapshotState snapshot) throws Exception {
        var rows = new TreeMap<Long,String>();
        for (int part = 0; part < snapshot.nextPart; part++) {
            for (var row : journal.snapshotParts("source", table.id, snapshot.snapshotId, part, 1).getFirst().rows)
                check(rows.putIfAbsent(Long.parseLong(row.getFirst().value), RowValues.canonical(table,row)) == null, "source PK uniqueness");
        }
        check(rows.size() == snapshot.rows, "source manifest rows");
        return Codec.sha256(Codec.encode(rows));
    }

    private static Map<String,Long> ids(Connection conn, String schema) throws Exception {
        var result = new TreeMap<String,Long>();
        try (var query = conn.prepareStatement("SELECT table_name,table_id FROM information_schema.tables WHERE table_schema=? AND table_type='BASE TABLE'")) {
            query.setString(1, schema);
            try (var data = query.executeQuery()) {
                while (data.next()) result.put(data.getString(1), data.getLong(2));
            }
        }
        return result;
    }

    private static Owned owned(Connection conn) throws Exception {
        long ledger = 0, history = 0;
        for (var table : ids(conn, META).entrySet()) {
            if (table.getKey().startsWith("rm8a_row_")) history = table.getValue();
            else if (table.getKey().startsWith("rm8a_")) ledger = table.getValue();
        }
        check(ledger != 0 && history != 0, "native ledger and history IDs");
        return new Owned(ledger, history);
    }

    private static List<String> view(Connection conn) throws Exception {
        var rows = new java.util.ArrayList<String>();
        try (var query = conn.createStatement(); var data = query.executeQuery("SELECT id,note FROM " + DATA + ".orders ORDER BY id")) {
            while (data.next()) rows.add(data.getLong(1) + "|" + data.getString(2));
        }
        return rows;
    }

    private static TableSchema table() {
        var result = new TableSchema();
        result.database = "mysource";
        result.name = "orders";
        result.id = TableSchema.identity(result.database, "", result.name);
        result.sourceEngine = "MYSQL";
        var id = new TableSchema.Column();
        id.name = "id";
        id.nullable = false;
        id.type = TableSchema.Type.INT64;
        var note = new TableSchema.Column();
        note.name = "note";
        note.length = 96;
        note.type = TableSchema.Type.STRING;
        result.columns.addAll(List.of(id, note));
        result.primaryKey.add("id");
        return result;
    }

    private static SourcePosition position(int ordinal) {
        return new SourcePosition(1,"MYSQL","gbase8a-native-test",Map.of("gtidSet",
                UUID+(ordinal == 1 ? ":1" : ":1-"+ordinal),"file","bin.000001",
                "offset",Integer.toString(100+ordinal),"serverUuid",UUID));
    }

    private static void halt(JdbcJournal journal, Journal.Lease lease, String marker) throws Exception {
        journal.heartbeat(lease,300);
        System.out.println(marker);
        System.out.flush();
        Runtime.getRuntime().halt(75);
    }

    private static List<Cell> row(long id, String note) {
        return List.of(Cell.value(Long.toString(id)),Cell.value(note));
    }

    private static void check(boolean ok, String reason) {
        if (!ok) throw new AssertionError(reason);
    }
}

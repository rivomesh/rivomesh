import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleTcpsAddress;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Runs the Oracle destination against a disposable ADB Free PDB.
 * Invoke initialize and resume in separate JVMs with the same TLS and schema settings.
 */
public final class AdbFreeSinkNative {
    private static final String CONTROL = "RIVOADBFIX";
    private static final String BUSINESS = "RIVOADBBIZ";
    private static final String GENERATION = "adb-free-native-sink";
    private static final String SOURCE = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final String TARGET = BUSINESS + ".RIVOADB_RESTART";
    private static final String DRIVER = "oracle.jdbc.OracleDriver";

    private AdbFreeSinkNative() {}

    public static void main(String[] args) throws Exception {
        require(args.length == 1 && ("initialize".equals(args[0]) || "resume".equals(args[0])),
                "Expected initialize or resume");
        String url = System.getenv("RIVOMESH_ADB_URL");
        String writer = System.getenv("RIVOMESH_ADB_PASSWORD");
        String owner = System.getenv("RIVOMESH_ADB_BUSINESS_PASSWORD");
        require(OracleTcpsAddress.isValid(url) && writer != null && owner != null, "Fixture environment is incomplete");

        var settings = new JdbcSink.Settings();
        settings.id = "adb-native";
        settings.pipelineId = "adb-native-process-receipts";
        settings.generation = GENERATION;
        settings.fingerprint = Codec.sha256(GENERATION);
        settings.url = url;
        settings.driver = DRIVER;
        settings.product = TargetProduct.ORACLE;
        settings.username = CONTROL;
        settings.password = writer;
        settings.metadataSchema = CONTROL;
        settings.databases.put("origin", BUSINESS);

        var table = new TableSchema();
        table.database = "origin";
        table.name = "RIVOADB_RESTART";
        table.id = TableSchema.identity(table.database, "", table.name);
        table.primaryKey.add("ID");
        var id = new TableSchema.Column();
        id.name = "ID";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        table.columns.add(id);

        var first = tx(table, 1, List.of(102));
        var interrupted = tx(table, 2, List.of(103, 104));
        String firstHash = Codec.sha256(Codec.encode(first));
        if ("initialize".equals(args[0])) {
            initialize(settings, table, first, interrupted, firstHash, owner);
        } else {
            resume(settings, table, first, interrupted, firstHash, owner);
        }
    }

    private static void initialize(JdbcSink.Settings settings, TableSchema table, SourceTransaction first,
                                   SourceTransaction interrupted, String firstHash, String owner) throws Exception {
        String url = settings.url;
        var snapshot = new Journal.SnapshotState();
        snapshot.snapshotId = UUID.randomUUID().toString();
        snapshot.tableId = table.id;
        snapshot.schemaVersion = table.version;
        snapshot.state = "COMPLETE";
        snapshot.nextPart = 1;
        snapshot.rows = 1;
        var part = new Journal.SnapshotPart();
        part.rows = List.of(List.of(Cell.value("101")));

        try (var sink = new JdbcSink(settings)) {
            require(sink.activate(1).sequence == 0, "Expected an unused native receipt");
            sink.prepare(1, table);
            sink.beginSnapshot(1, table, snapshot);
            sink.snapshotPart(1, table, snapshot.snapshotId, part);
            sink.finishSnapshot(1, table, snapshot);
            sink.apply(1, 1, first);
            require(sink.checkpoint().sequence == 1 && firstHash.equals(sink.checkpoint().transactionHash),
                    "First business transaction and receipt must commit");
            require(rows(url, owner).equals(List.of(101, 102)), "Snapshot and first commit not visible");

            businessDdl(url, owner, "ALTER TABLE " + TARGET + " ADD CONSTRAINT RIVOADB_BLOCK CHECK (ID <> 104)");
            try {
                sink.apply(1, 2, interrupted);
                throw new AssertionError("Invalid second row unexpectedly committed");
            } catch (SQLException expected) {
                require(expected.getErrorCode() == 2290, "Expected check constraint rejection");
            }
            var unchanged = sink.checkpoint();
            require(unchanged.sequence == 1 && first.id.equals(unchanged.transactionId)
                    && firstHash.equals(unchanged.transactionHash), "Aborted write changed native receipt");
            require(rows(url, owner).equals(List.of(101, 102)), "Aborted write left partial business rows");
        }
        System.out.println("PASS ADB Free destination snapshot and atomic native receipt rollback on ORA-02290");
    }

    private static void resume(JdbcSink.Settings settings, TableSchema table, SourceTransaction first,
                               SourceTransaction interrupted, String firstHash, String owner) throws Exception {
        String url = settings.url;
        businessDdl(url, owner, "ALTER TABLE " + TARGET + " DROP CONSTRAINT RIVOADB_BLOCK");
        try (var reopened = JdbcSink.existing(settings)) {
            var original = reopened.activate(2);
            require(original.sequence == 1 && first.id.equals(original.transactionId)
                    && firstHash.equals(original.transactionHash), "Restart did not resume original native receipt");
            reopened.prepare(2, table);
            reopened.apply(2, 1, first);
            reopened.apply(2, 2, interrupted);
            reopened.apply(2, 2, interrupted);
            var finalReceipt = reopened.checkpoint();
            require(finalReceipt.sequence == 2 && interrupted.id.equals(finalReceipt.transactionId)
                    && Codec.sha256(Codec.encode(interrupted)).equals(finalReceipt.transactionHash),
                    "Replayed transaction did not advance native receipt once");
            require(rows(url, owner).equals(List.of(101, 102, 103, 104)), "Unexpected replay or snapshot duplicates");
        }
        System.out.println("PASS ADB Free destination fresh JVM resumed original receipt and retried identical transaction");
    }

    private static SourceTransaction tx(TableSchema table, int sequence, List<Integer> ids) {
        var tx = new SourceTransaction();
        tx.id = SOURCE + ":" + sequence;
        tx.streamGeneration = GENERATION;
        tx.position = new SourcePosition(1, "MYSQL", "adb-native", Map.of(
                "gtidSet", SOURCE + (sequence == 1 ? ":1" : ":1-2"), "file", "bin.000001",
                "offset", Integer.toString(100 + sequence), "serverUuid", SOURCE));
        for (int id : ids) {
            var change = new Change();
            change.tableId = table.id;
            change.eventId = tx.id + ":" + tx.changes.size();
            change.operation = Change.Operation.INSERT;
            change.after = List.of(Cell.value(Integer.toString(id)));
            tx.changes.add(change);
        }
        return tx;
    }

    private static List<Integer> rows(String url, String owner) throws SQLException {
        var ids = new ArrayList<Integer>();
        try (var session = JdbcConnections.open(DRIVER, url, BUSINESS, owner);
             var sql = session.createStatement();
             var records = sql.executeQuery("SELECT ID FROM " + TARGET + " ORDER BY ID")) {
            while (records.next()) ids.add(records.getInt(1));
        }
        return List.copyOf(ids);
    }

    private static void businessDdl(String url, String owner, String ddl) throws SQLException {
        try (var session = JdbcConnections.open(DRIVER, url, BUSINESS, owner); var sql = session.createStatement()) {
            sql.setQueryTimeout(15);
            sql.execute(ddl);
        }
    }

    private static void require(boolean satisfied, String reason) {
        if (!satisfied) throw new AssertionError(reason);
    }
}

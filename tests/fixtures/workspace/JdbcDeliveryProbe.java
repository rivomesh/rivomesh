import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;

/** Run only against a disposable target. Uses fresh namespaces for every run. */
class JdbcDeliveryProbe {
    static List<Cell> row(int id, String text) {
        return List.of(Cell.value(Integer.toString(id)), Cell.value(text));
    }

    static SourceTransaction transaction(TableSchema table, int sequence, Change.Operation operation,
                                         List<Cell> before, List<Cell> after) {
        var tx = new SourceTransaction();
        tx.id = "tx:" + sequence;
        tx.streamGeneration = "generation";
        tx.position = new SourcePosition(1,"MYSQL","source",Map.of("gtidSet","aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-"+sequence));
        var change = new Change();
        change.eventId = tx.id + ":0";
        change.tableId = table.id;
        change.operation = operation;
        if (before != null) change.before = before;
        if (after != null) change.after = after;
        tx.changes.add(change);
        return tx;
    }

    private static String readback(Connection db,String product,String namespace) throws SQLException {
        if (product.equals("GBASE_8S")) return "SELECT * FROM items";
        String quote=db.getMetaData().getIdentifierQuoteString().trim();
        return "SELECT * FROM "+quote+namespace+quote+"."+quote+"items"+quote;
    }

    public static void main(String[] args) throws Exception {
        var settings = new JdbcSink.Settings();
        settings.pipelineId = "pipeline";
        settings.id = "target";
        settings.generation = "generation";
        settings.fingerprint = Codec.sha256("config");
        String namespace = "sink_" + UUID.randomUUID().toString().substring(0,8);
        if (args[0].equals("DM")) namespace = namespace.toUpperCase(Locale.ROOT);
        settings.metadataSchema = namespace + (args[0].equals("DM") ? "_META" : "_meta");
        if (args[0].equals("GBASE_8S")) {
            // SQLI requires one logged database for both business rows and receipts.
            namespace = "rm_delivery";
            settings.metadataSchema = namespace;
        }
        settings.databases.put("sales",namespace);
        settings.sourceProduct = "MYSQL";
        if (JdbcTargets.external(args[0])) {
            settings.product = TargetProduct.PROVIDED_JDBC;
            settings.jdbcPolicy = new JdbcTargets.Policy(JdbcTargets.require(args[0]),Map.of());
            settings.driver = settings.jdbcPolicy.entry().provider().jdbcDriver();
        } else {
            settings.setWireProduct(args[0]);
            settings.driver = io.github.rivomesh.PipelineConfig.driver(settings.product,args[0]);
        }
        if (settings.product.mppCatalog()) settings.mppProduct = args[0];
        settings.url = args[1];
        settings.username = args[2];
        settings.password = System.getenv("OUTBOX_PASSWORD");
        var table = new TableSchema();
        table.database = "sales";
        table.sourceEngine = "InnoDB";
        table.name = "items";
        table.id = TableSchema.identity("sales","","items");
        for (String name : List.of("id","note")) {
            var column = new TableSchema.Column();
            column.name = name;
            column.type = name.equals("id") ? TableSchema.Type.INT64 : TableSchema.Type.STRING;
            column.length = args[0].equals("GBASE_8S") ? 40 : 80;
            column.nullable = false;
            table.columns.add(column);
        }
        table.primaryKey.add("id");
        var manifest = new Journal.SnapshotState();
        manifest.tableId = table.id;
        manifest.schemaVersion = table.version;
        manifest.snapshotId = UUID.randomUUID().toString();
        manifest.state = "COMPLETE";
        manifest.nextPart = 1;
        manifest.rows = 1;
        var part = new Journal.SnapshotPart();
        part.rows = List.of(row(1,"first"));
        try (var sink = new JdbcSink(settings)) {
            sink.activate(1);
            sink.prepare(1,table);
            sink.beginSnapshot(1,table,manifest);
            sink.snapshotPart(1,table,manifest.snapshotId,part);
            sink.finishSnapshot(1,table,manifest);
            var insert = transaction(table,1,Change.Operation.INSERT,null,row(2,"second"));
            sink.apply(1,1,insert);
            sink.apply(1,1,insert);
            var invalid = transaction(table,2,Change.Operation.INSERT,null,row(3,"rollback"));
            var duplicate = transaction(table,2,Change.Operation.INSERT,null,row(2,"duplicate")).changes.getFirst();
            duplicate.eventId = "tx:2:1";
            invalid.changes.add(duplicate);
            try {
                sink.apply(1,2,invalid);
                throw new AssertionError("Duplicate key accepted");
            } catch (SQLException expected) {
                if (expected.getSQLState() == null || !expected.getSQLState().startsWith("23")
                        || sink.checkpoint().sequence != 1) throw expected;
            }
            sink.apply(1,2,transaction(table,2,Change.Operation.UPDATE,row(2,"second"),row(2,"updated")));
            sink.apply(1,3,transaction(table,3,Change.Operation.DELETE,row(1,"first"),null));
        }
        try (var sink = new JdbcSink(settings);
             var db = DriverManager.getConnection(settings.url,settings.username,settings.password);
             var sql = db.createStatement();
             var rows = sql.executeQuery(readback(db,args[0],namespace))) {
            if (sink.checkpoint().sequence != 3 || !rows.next() || rows.getLong(1)!=2
                    || !"updated".equals(rows.getString(2)) || rows.next()) throw new AssertionError();
        }
        System.out.println("PASS " + args[0] + " target snapshot, replay, rollback, update, delete, restart");
    }
}

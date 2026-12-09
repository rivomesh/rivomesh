package io.github.rivomesh;

import com.mongodb.ConnectionString;
import com.mongodb.client.model.Filters;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import org.bson.BsonDocument;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.sql.Connection;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Disposable PostgreSQL 17 and authenticated MongoDB 8.0 replica set. */
public final class MongoSinkNative {
    private static final String PASSWORD = System.getenv().getOrDefault("RIVOMESH_MONGO_FIXTURE_PASSWORD", "rivoSinkFixture");

    public static void main(String[] args) throws Exception {
        String pg = args[0], mongo = args[1], recovery = args[2], storage = args[3], writer = args[4];
        var config = configure(pg, mongo, storage, writer);
        setupPg(pg, config);
        var target = config.targets.getFirst();
        PipelineEngine.check(config);
        try (var client = MongoConnections.open(mongo, writer, PASSWORD, 5_000)) {
            var db = client.getDatabase(target.mappings.values().iterator().next());
            var orders = db.getCollection("orders", BsonDocument.class);
            var lines = db.getCollection("lines", BsonDocument.class);
            withWorker(config, () -> {
                await(() -> orders.countDocuments() == 2 && lines.countDocuments() == 1);
                var order = orders.find(Filters.eq("row.id", 1L)).first();
                if (order == null || order.getDocument("row").getDecimal128("amount").getValue()
                        .bigDecimalValue().compareTo(new BigDecimal("10.25")) != 0
                        || !Arrays.equals(order.getDocument("row").getBinary("payload").getData(), new byte[]{0, -1}))
                    throw new AssertionError("snapshot did not preserve decimal or binary BSON");
                try (var source = pg(pg)) {
                    source.setAutoCommit(false);
                    String namespace = config.databases.getFirst();
                    sql(source, "UPDATE " + namespace + ".orders SET id=11, note='更新' WHERE id=1");
                    sql(source, "DELETE FROM " + namespace + ".orders WHERE id=2");
                    sql(source, "INSERT INTO " + namespace + ".lines VALUES (2,'second line')");
                    source.commit();
                }
                await(() -> orders.countDocuments(Filters.eq("row.id", 11L)) == 1 && orders.countDocuments() == 1
                        && lines.countDocuments() == 2);
                var updated = orders.find(Filters.eq("row.id", 11L)).first().getDocument("row");
                if (!"更新".equals(updated.getString("note").getValue()) || updated.getString("large").getValue().length() != 32000)
                    throw new AssertionError("update lost text or unchanged columns");
                var structure = DatabaseStructure.read(config, new DatabaseStructure.Selection("mongo", db.getName(), null, null));
                if (!List.of("lines", "orders").equals(structure.get("tables")))
                    throw new AssertionError("receipt collection leaked into business structure");
            });
            var pause = PipelineControls.pause(config);
            if (!Map.of(target.id, "FENCED").equals(pause.get("targetFences")))
                throw new AssertionError("MongoDB did not confirm the native pause fence");
            try (var journal = new JdbcJournal(config.existingJournalSettings())) {
                var state = (Journal.PipelineState) pause.get("pipeline");
                journal.resumePipeline(state.errorGeneration, config.fingerprint());
            }
            try (var source = pg(pg)) {
                sql(source, "INSERT INTO " + config.databases.getFirst() + ".orders(id,note) VALUES(3,'while stopped')");
            }
            withWorker(config, () -> await(() -> orders.countDocuments(Filters.eq("row.id", 3L)) == 1
                    && orders.countDocuments() == 2));
        }
        directRecovery(configure(pg, recovery, storage, writer));
        System.out.println("MONGODB_TARGET_FULL_CDC_RESTART_AND_COMMIT_RECOVERY_VERIFIED");
    }

    private static PipelineConfig configure(String pg, String mongo, String storage, String writer) throws Exception {
        String id = "rivo_" + UUID.randomUUID().toString().substring(0, 8);
        var config = new PipelineConfig();
        config.pipelineId = id;
        config.nodeId = "mongo-fixture";
        config.source.clusterId = id;
        config.source.type = "POSTGRESQL";
        config.source.topology = "SINGLE";
        config.source.database = "postgres";
        config.source.username = "postgres";
        config.source.password = PASSWORD;
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", pg);
        config.source.structuredSourceOptions("postgresql").put("publication", id);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", id);
        config.databases = List.of(id);
        config.sourceTables.put(id, List.of("orders", "lines"));
        config.chunkSize = 1;
        if ("LOCAL".equals(storage)) {
            config.journal.path = Files.createTempDirectory("rivomesh-mongo-sink-").toString();
        } else {
            config.journal.mode = "EXTERNAL";
            config.journal.product = TargetProduct.fromName("POSTGRESQL");
            config.journal.url = storage;
            config.journal.username = "postgres";
            config.journal.password = PASSWORD;
        }
        config.journal.namespace = id + "_log";
        var target = new PipelineConfig.Target();
        target.id = "mongo";
        target.setProductId("MONGODB");
        target.url = mongo;
        target.username = writer;
        target.password = PASSWORD;
        target.metadataSchema = id + "_receipts";
        target.mappings.put(id, new ConnectionString(mongo).getDatabase());
        config.targets.add(target);
        config.validate();
        return config;
    }

    private static void setupPg(String pg, PipelineConfig config) throws Exception {
        try (var source = pg(pg)) {
            String schema = config.databases.getFirst();
            sql(source, "CREATE SCHEMA " + schema);
            sql(source, "CREATE TABLE " + schema + ".orders (id BIGINT PRIMARY KEY, note TEXT, amount NUMERIC(12,2), payload BYTEA, large TEXT)");
            sql(source, "CREATE TABLE " + schema + ".lines (id BIGINT PRIMARY KEY, note TEXT)");
            sql(source, "ALTER TABLE " + schema + ".orders REPLICA IDENTITY FULL");
            sql(source, "ALTER TABLE " + schema + ".lines REPLICA IDENTITY FULL");
            sql(source, "INSERT INTO " + schema + ".orders VALUES (1,'original',10.25,decode('00ff','hex'),"
                    + "(SELECT string_agg(md5(n::text),'') FROM generate_series(1,1000) n)), (2,NULL,NULL,NULL,NULL)");
            sql(source, "INSERT INTO " + schema + ".lines VALUES (1,'initial line')");
            sql(source, "CREATE PUBLICATION " + config.source.structuredSourceOptions("postgresql").path("publication").textValue() + " FOR TABLE " + schema + ".orders," + schema + ".lines");
        }
    }

    private static void directRecovery(PipelineConfig config) throws Exception {
        var target = config.targets.getFirst();
        String namespace = config.databases.getFirst();
        TableSchema table = table(namespace, "owned_orders");
        var position = new SourcePosition(1, "POSTGRESQL", config.source.clusterId, Map.of("lsn","0/10"));
        try (var journal = new JdbcJournal(config.journalSettings());
             var client = MongoConnections.open(target.url, target.username, PASSWORD, 5_000)) {
            journal.initialize(config.fingerprint(), null, config.subscribers());
            String generation = (String)journal.status().get("generation");
            var first = journal.claim("first", 60_000);
            var tx = transaction(table, generation, position);
            journal.baseline(first, position);
            journal.append(first, tx);
            var db = client.getDatabase(target.mappings.get(namespace));
            try (var sink = PipelineSinks.open(config, target, generation, journal, first, 0)) {
                sink.activate(first.epoch);
                sink.prepare(first.epoch, table);
                var snapshot = manifest(table);
                sink.beginSnapshot(first.epoch, table, snapshot);
                var part = new Journal.SnapshotPart();
                part.part = 0;
                part.rows = List.of(List.of(Cell.value("1"), Cell.value("retained text")));
                sink.snapshotPart(first.epoch, table, snapshot.snapshotId, part);
                sink.snapshotPart(first.epoch, table, snapshot.snapshotId, part);
                sink.finishSnapshot(first.epoch, table, snapshot);
                sink.finishSnapshot(first.epoch, table, snapshot);
                var interrupted = dispatcher(journal, first, failAfterCommit(sink), table);
                if (interrupted.drain(1) != 0 || journal.subscriptions().getFirst().acknowledged != 0
                        || sink.checkpoint().sequence != 1)
                    throw new AssertionError("destination receipt did not advance ahead of the journal");
                var documents = db.getCollection(table.name, BsonDocument.class);
                if (documents.countDocuments() != 1
                        || !"retained text".equals(documents.find(Filters.eq("row.id", 10L)).first()
                                .getDocument("row").getString("note").getValue()))
                    throw new AssertionError("missing-field update or snapshot replay changed data");
                journal.release(first);
                var second = journal.claim("second", 60_000);
                try (var resumed = PipelineSinks.open(config, target, generation, journal, second, 0)) {
                    resumed.activate(second.epoch);
                    resumed.prepare(second.epoch, table);
                    var reconciled = dispatcher(journal, second, resumed, table);
                    if (reconciled.drain(1) != 1 || journal.subscriptions().getFirst().acknowledged != 1 || documents.countDocuments() != 1)
                        throw new AssertionError("native commit was not reconciled exactly once");
                    try {
                        sink.apply(first.epoch, 1, tx);
                        throw new AssertionError("stale worker completed a target write");
                    } catch (JdbcJournal.Fenced expected) { }
                    assertRollback(resumed, second.epoch, tx, table);
                    if (documents.countDocuments() != 1 || resumed.checkpoint().sequence != 1)
                        throw new AssertionError("part of a failed commit became visible");
                    var replacementOptions = db.listCollections(BsonDocument.class).filter(Filters.eq("name", table.name))
                            .first().getDocument("options").getDocument("validator");
                    documents.drop();
                    db.createCollection(table.name, new com.mongodb.client.model.CreateCollectionOptions().validationOptions(
                            new com.mongodb.client.model.ValidationOptions().validator(replacementOptions)));
                    try {
                        resumed.prepare(second.epoch, table);
                        throw new AssertionError("replaced collection was adopted");
                    } catch (IllegalStateException expected) {
                        if (!"MONGODB_TARGET_COLLECTION_REPLACED".equals(expected.getMessage())) throw expected;
                    }
                } finally { journal.release(second); }
            }
        }
    }

    private static void assertRollback(SinkAdapter sink, long epoch, SourceTransaction original, TableSchema table) throws Exception {
        var transaction = new SourceTransaction();
        transaction.id = "must-abort";
        transaction.position = original.position;
        transaction.streamGeneration = original.streamGeneration;
        var insert = new Change();
        insert.eventId = "first-write";
        insert.tableId = table.id;
        insert.operation = Change.Operation.INSERT;
        insert.after = List.of(Cell.value("40"), Cell.value("should roll back"));
        var missing = new Change();
        missing.eventId = "second-write";
        missing.tableId = table.id;
        missing.operation = Change.Operation.DELETE;
        missing.before = List.of(Cell.value("99"), Cell.value("absent"));
        transaction.changes = List.of(insert, missing);
        try {
            sink.apply(epoch, 2, transaction);
            throw new AssertionError("partial transaction was accepted");
        } catch (IllegalStateException expected) {
            if (!"MONGODB_TARGET_ROW_MISSING".equals(expected.getMessage())) throw expected;
        }
    }

    private static TableSchema table(String namespace, String name) {
        var table = new TableSchema();
        table.database = namespace;
        table.name = name;
        table.id = TableSchema.identity(namespace, "", name);
        table.sourceEngine = "POSTGRESQL";
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        var note = new TableSchema.Column();
        note.name = "note";
        note.type = TableSchema.Type.STRING;
        table.columns = List.of(id, note);
        table.primaryKey = List.of("id");
        return table;
    }

    private static Journal.SnapshotState manifest(TableSchema table) {
        var value = new Journal.SnapshotState();
        value.tableId = table.id;
        value.snapshotId = UUID.randomUUID().toString();
        value.schemaVersion = table.version;
        value.state = "COMPLETE";
        value.nextPart = 1;
        value.rows = 1;
        return value;
    }

    private static SourceTransaction transaction(TableSchema table, String generation, SourcePosition position) {
        var tx = new SourceTransaction();
        tx.id = "native-commit";
        tx.streamGeneration = generation;
        tx.position = position;
        var change = new Change();
        change.eventId = "native-update";
        change.tableId = table.id;
        change.operation = Change.Operation.UPDATE;
        change.before = List.of(Cell.value("1"), Cell.value("retained text"));
        change.after = List.of(Cell.value("10"), Cell.missing());
        tx.changes.add(change);
        return tx;
    }

    private static FanoutDispatcher dispatcher(JdbcJournal journal, Journal.Lease lease, SinkAdapter sink, TableSchema table) {
        return new FanoutDispatcher(journal, lease, List.of(sink), Map.of(table.id, table), record -> record.transaction);
    }

    private static SinkAdapter failAfterCommit(SinkAdapter sink) {
        return (SinkAdapter) Proxy.newProxyInstance(SinkAdapter.class.getClassLoader(), new Class<?>[]{SinkAdapter.class},
                (proxy, method, args) -> {
                    try {
                        Object value = method.invoke(sink, args);
                        if ("apply".equals(method.getName()))
                            throw new SyncFailure("INJECTED_UNCERTAIN_RESULT", "MONGODB_TARGET", true, "INJECTED_UNCERTAIN_RESULT");
                        return value;
                    } catch (InvocationTargetException failure) { throw failure.getCause(); }
                });
    }

    private static Connection pg(String url) throws Exception {
        return JdbcConnections.open("org.postgresql.Driver", url, "postgres", PASSWORD);
    }

    private static void sql(Connection connection, String sql) throws Exception {
        try (var statement = connection.createStatement()) { statement.execute(sql); }
    }

    private static void await(Probe condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (System.nanoTime() < deadline) {
            if (condition.ready()) return;
            Thread.sleep(100);
        }
        throw new AssertionError("pipeline did not reach expected MongoDB state");
    }

    private static void withWorker(PipelineConfig config, Checked operation) throws Exception {
        try (var engine = new PipelineEngine(config); var executor = Executors.newSingleThreadExecutor()) {
            var running = executor.submit(() -> { engine.run(); return null; });
            try { operation.run(); }
            finally {
                engine.close();
                running.get(20, TimeUnit.SECONDS);
            }
        }
    }

    @FunctionalInterface private interface Checked { void run() throws Exception; }
    @FunctionalInterface private interface Probe { boolean ready() throws Exception; }
}

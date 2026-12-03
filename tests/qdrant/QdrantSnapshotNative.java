package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.QdrantSnapshotSink;
import io.github.rivomesh.cdc.TableSchema;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.QdrantHttp;
import io.github.rivomesh.cdc.TargetProduct;

import java.nio.file.Files;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Run with disposable Qdrant 1.16.3 and PostgreSQL 17.12 databases. */
public final class QdrantSnapshotNative {
    private static final String PASSWORD = "rivoOpenSearchFixture";
    private static final String READ = "rivoFixtureReadOnlyKey";
    private static final String WRITE = "rivoFixtureWriteKey";
    private static final List<Number> VECTOR = List.of(0.5F, 0, -0.75F);
    private static final Map<String,Object> PAYLOAD = Map.of("note", "向量验收", "nested", Map.of("boolean", true));
    private static final int ROWS = 35;
    private static final String INTERRUPTED = "FIXTURE_INTERRUPTED";

    public static void main(String[] args) throws Exception {
        var vector = new QdrantHttp(args[0], WRITE);
        if (!"1.16.3".equals(vector.version())) throw new AssertionError("wrong fixture");
        for (String log : new String[] {null, args[3]}) {
            source(args[0], vector, args[2], log);
            sink(args[0], vector, args[1], log);
        }
        System.out.println("QDRANT_BOTH_DIRECTIONS_LOCAL_EXTERNAL_JOURNALS_AND_NATIVE_KEYS_VERIFIED");
    }

    private static void source(String endpoint, QdrantHttp server, String pgTarget, String log) throws Exception {
        String ns = name();
        String name = ns + "_points";
        server.json("PUT", "/collections/" + name, Map.of("vectors", Map.of("size", 3, "distance", "Dot"),
                "metadata", Map.of("rivomesh_identity", UUID.randomUUID().toString())));
        var points = new ArrayList<Map<String,Object>>();
        for (int i = 0; i < ROWS - 1; i++) points.add(Map.of("id", i, "payload", PAYLOAD, "vector", VECTOR));
        String uuid = "11111111-1111-1111-1111-111111111111";
        points.add(Map.of("id", uuid, "vector", VECTOR));
        server.json("PUT", "/collections/" + name + "/points?wait=true", Map.of("points", points));
        var config = config(ns, log);
        config.source.type = "QDRANT";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = endpoint;
        config.source.password = READ;
        config.databases = List.of("collections");
        config.sourceTables.put("collections", List.of(name));
        var target = target(TargetProduct.POSTGRESQL, pgTarget, "collections", ns);
        target.username = "postgres";
        target.password = PASSWORD;
        target.metadataSchema = ns + "_meta";
        config.targets.add(target);
        check(config);
        String table;
        try (var source = new QdrantSnapshotSource(config)) { table = source.discover().getFirst().id; }
        var persisted = new AtomicBoolean();
        try (var worker = new PipelineEngine(config, (journal, lease) -> {
            var snapshot = journal.snapshot("source", table);
            if (snapshot != null && "COMPLETE".equals(snapshot.state)) {
                if (snapshot.rows != ROWS) throw new AssertionError("point count changed");
                persisted.set(true);
                throw new InterruptedException("durable cut test");
            }
        })) {
            try { worker.run(); }
            catch (InterruptedException expected) { }
        }
        if (!persisted.get()) throw new AssertionError("checkpoint not received");
        server.json("POST", "/collections/" + name + "/points/delete?wait=true", Map.of("points", List.of(uuid)));
        run(config);
        run(config);
        try (var db = pg(pgTarget); var query = db.createStatement();
             var rows = query.executeQuery("SELECT count(*), count(*) FILTER (WHERE point_id='" + uuid
                     + "' AND payload='{}'::jsonb AND vector='[0.5,0,-0.75]'::jsonb) FROM " + ns + "." + name)) {
            if (!rows.next() || rows.getLong(1) != ROWS || rows.getLong(2) != 1)
                throw new AssertionError("resumed source rows did not match");
        }
    }

    private static void sink(String endpoint, QdrantHttp server, String pgSource, String log) throws Exception {
        String ns = name();
        String prefix = ns.replace("_", "");
        String table = ns + ".vectors";
        try (var db = pg(pgSource); var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA " + ns);
            sql.execute("CREATE TABLE " + table + "(point_id text PRIMARY KEY, vector jsonb NOT NULL,payload jsonb NOT NULL)");
            sql.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
            sql.execute("CREATE PUBLICATION " + ns + " FOR TABLE " + table);
            try (var insert = db.prepareStatement("INSERT INTO " + table + " VALUES (?,?::jsonb,?::jsonb)")) {
                for (int i = 0; i < ROWS; i++) {
                    insert.setString(1, Integer.toString(i));
                    insert.setString(2, Codec.encode(VECTOR));
                    insert.setString(3, Codec.encode(i == 0 ? Map.of() : PAYLOAD));
                    insert.addBatch();
                }
                insert.executeBatch();
            }
        }
        var config = config(ns, log);
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.username = "postgres";
        config.source.password = PASSWORD;
        config.source.postgresql = new Config.PostgresqlSource();
        config.source.postgresql.url = pgSource;
        config.source.postgresql.publication = ns;
        config.source.postgresql.slotPrefix = ns;
        config.databases = List.of(ns);
        config.sourceTables.put(ns, List.of("vectors"));
        var target = target(TargetProduct.QDRANT, endpoint, ns, prefix);
        target.password = WRITE;
        target.qdrant = new PipelineConfig.Qdrant();
        target.qdrant.dimensions = 3;
        config.targets.add(target);
        check(config);
        run(config);
        run(config);
        String alias = prefix + "__vectors";
        var result = server.scroll(alias, 2, null).path("points");
        var second = result.get(1);
        if (server.count(alias) != ROWS || !second.path("payload").equals(Codec.JSON.valueToTree(PAYLOAD))
                || second.path("vector").get(2).floatValue() != -0.75F
                || !server.collections(true).contains(alias)
                || server.collections(true).stream().anyMatch(collection -> collection.startsWith("rivo_qd_")))
            throw new AssertionError("published collection did not match");
        interruptedSink(config, endpoint, server, ns, prefix + "r", log);
    }

    private static void interruptedSink(PipelineConfig config, String endpoint, QdrantHttp server,
                                        String ns, String prefix, String log) throws Exception {
        var target = target(TargetProduct.QDRANT, endpoint, ns, prefix);
        target.password = WRITE;
        target.qdrant = new PipelineConfig.Qdrant();
        target.qdrant.dimensions = 3;
        config.targets = List.of(target);
        config.pipelineId = ns + "_replay";
        config.journal.namespace = config.pipelineId + "_journal";
        if (log == null) config.journal.path = Files.createTempDirectory("rivo-qdrant-interrupt").toString();
        config.prepareLocalDirectory();
        var table = new TableSchema();
        table.id = TableSchema.identity(ns, "", "retry");
        table.database = ns;
        table.name = "retry";
        var key = new TableSchema.Column();
        key.name = "point_id";
        key.type = TableSchema.Type.STRING;
        key.nullable = false;
        var value = new TableSchema.Column();
        value.name = "vector";
        value.type = TableSchema.Type.JSON;
        value.nullable = false;
        var payload = new TableSchema.Column();
        payload.name = "payload";
        payload.type = TableSchema.Type.JSON;
        payload.nullable = false;
        table.columns = List.of(key, value, payload);
        table.primaryKey = List.of("point_id");
        var snapshot = new Journal.SnapshotState();
        snapshot.tableId = table.id;
        snapshot.snapshotId = UUID.randomUUID().toString();
        snapshot.schemaVersion = table.version;
        snapshot.state = "COMPLETE";
        snapshot.nextPart = 1;
        snapshot.rows = 1;
        var part = new Journal.SnapshotPart();
        part.part = 0;
        part.rows = List.of(List.of(Cell.value("1"), Cell.value(Codec.encode(VECTOR)), Cell.value(Codec.encode(PAYLOAD))));
        try (var journal = new JdbcJournal(config.journalSettings())) {
            String fingerprint = config.fingerprint();
            journal.initialize(fingerprint, null, config.subscribers());
            var first = journal.claim("part", 60_000, fingerprint);
            var pendingPart = new JdbcPublicationStore(journal, target.id, first);
            try (var worker = new QdrantSnapshotSink(target, failAt(pendingPart, "part"), fingerprint)) {
                worker.activate(first.epoch);
                worker.prepare(first.epoch, table);
                worker.beginSnapshot(first.epoch, table, snapshot);
                interrupt(() -> worker.snapshotPart(first.epoch, table, snapshot.snapshotId, part));
                if (server.collections(true).contains(prefix + "__retry")
                        || pendingPart.snapshot(table.id).nextPart != 0)
                    throw new AssertionError("partial publication became visible");
            }
            journal.release(first);
            var second = journal.claim("seal", 60_000, fingerprint);
            var pendingSeal = new JdbcPublicationStore(journal, target.id, second);
            try (var worker = new QdrantSnapshotSink(target, failAt(pendingSeal, "finish"), fingerprint)) {
                worker.activate(second.epoch);
                worker.prepare(second.epoch, table);
                worker.beginSnapshot(second.epoch, table, snapshot);
                worker.snapshotPart(second.epoch, table, snapshot.snapshotId, part);
                interrupt(() -> worker.finishSnapshot(second.epoch, table, snapshot));
                if (server.count(prefix + "__retry") != 1
                        || !"BUILDING".equals(pendingSeal.snapshot(table.id).state))
                    throw new AssertionError("publication or checkpoint out of order");
            }
            journal.release(second);
            var last = journal.claim("recover", 60_000, fingerprint);
            var resumed = new JdbcPublicationStore(journal, target.id, last);
            try (var worker = new QdrantSnapshotSink(target, resumed, fingerprint)) {
                worker.activate(last.epoch);
                worker.prepare(last.epoch, table);
                worker.beginSnapshot(last.epoch, table, snapshot);
                worker.finishSnapshot(last.epoch, table, snapshot);
            }
            if (!"COMPLETE".equals(resumed.snapshot(table.id).state))
                throw new AssertionError("seal recovery failed");
            journal.release(last);
        }
    }

    private static PublicationStore failAt(PublicationStore delegate, String stop) {
        return (PublicationStore) Proxy.newProxyInstance(PublicationStore.class.getClassLoader(),
                new Class<?>[] {PublicationStore.class}, (proxy, method, args) -> {
                    if (stop.equals(method.getName())) throw new IllegalStateException(INTERRUPTED);
                    try { return method.invoke(delegate, args); }
                    catch (InvocationTargetException failure) { throw failure.getCause(); }
                });
    }

    private static void interrupt(Checked action) throws Exception {
        try { action.run(); throw new AssertionError("interruption missing"); }
        catch (IllegalStateException failure) { if (!INTERRUPTED.equals(failure.getMessage())) throw failure; }
    }

    @FunctionalInterface private interface Checked { void run() throws Exception; }

    private static void check(PipelineConfig config) throws Exception {
        config.validate();
        PipelineEngine.check(config);
        var preview = PipelineEngine.previewProjection(config, true);
        if (!(preview.get("wizardChecks") instanceof List<?> checks) || checks.toString().contains("state=BLOCKED"))
            throw new AssertionError(preview);
    }

    private static PipelineConfig config(String name, String log) throws Exception {
        var result = new PipelineConfig();
        result.pipelineId = name;
        result.nodeId = "fixture";
        result.source.clusterId = name;
        result.source.topology = "SINGLE";
        result.chunkSize = 5;
        result.journal.namespace = name + "_journal";
        if (log == null) result.journal.path = Files.createTempDirectory("rivo-qdrant-log").toString();
        else {
            result.journal.mode = "EXTERNAL";
            result.journal.url = log;
            result.journal.username = "postgres";
            result.journal.password = PASSWORD;
        }
        return result;
    }

    private static PipelineConfig.Target target(TargetProduct product, String url, String source, String name) {
        var target = new PipelineConfig.Target();
        target.id = "target";
        target.url = url;
        target.product = product;
        target.mappings.put(source, name);
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        return target;
    }

    private static void run(PipelineConfig config) throws Exception {
        try (var worker = new PipelineEngine(config)) { worker.run(); }
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            if (!journal.snapshotPipelineComplete(config.fingerprint(), config.subscribers()))
                throw new AssertionError("pipeline did not complete");
        }
    }

    private static Connection pg(String url) throws Exception {
        return JdbcConnections.open("org.postgresql.Driver", url, "postgres", PASSWORD);
    }

    private static String name() { return "qd_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8); }
}

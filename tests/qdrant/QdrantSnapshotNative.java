package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.QdrantHttp;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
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
    private static final String POINT_UUID = "11111111-1111-1111-1111-111111111111";
    private static final String INTERRUPTED = "FIXTURE_INTERRUPTED";

    private enum Phase { ALL, SEED, RESUME }

    public static void main(String[] args) throws Exception {
        var vector = new QdrantHttp(args[0], WRITE);
        if (!"1.16.3".equals(vector.version())) throw new AssertionError("wrong fixture");
        if (args.length == 4) {
            for (String log : new String[] {null, args[3]}) {
                source(args[0], vector, args[2], log, null, Phase.ALL);
                sink(args[0], vector, args[1], log, null, Phase.ALL);
            }
            System.out.println("QDRANT_BOTH_DIRECTIONS_LOCAL_EXTERNAL_JOURNALS_AND_NATIVE_KEYS_VERIFIED");
            return;
        }
        Path evidence = Path.of(args[4]);
        Phase phase = Phase.valueOf(args[5].toUpperCase(Locale.ROOT));
        for (String journal : List.of("local", "external")) {
            Path fixture = evidence.resolve(journal);
            if (phase == Phase.SEED) Files.createDirectories(fixture);
            String log = "local".equals(journal) ? null : args[3];
            source(args[0], vector, args[2], log, fixture, phase);
            sink(args[0], vector, args[1], log, fixture, phase);
        }
        System.out.println("QDRANT_CROSS_ARTIFACT_" + phase.name()
                + "_FINGERPRINT_GENERATION_SNAPSHOT_AND_RECEIPT_CHECKED");
    }

    private static void source(String endpoint, QdrantHttp server, String pgTarget, String log,
                               Path fixture, Phase phase) throws Exception {
        String ns = fixture == null ? name() : fixtureName(fixture, "source", phase);
        String name = ns + "_points";
        if (phase != Phase.RESUME) {
            server.json("PUT", "/collections/" + name, Map.of("vectors", Map.of("size", 3, "distance", "Dot"),
                    "metadata", Map.of("rivomesh_identity", UUID.randomUUID().toString())));
            var points = new ArrayList<Map<String,Object>>();
            for (int i = 0; i < ROWS - 1; i++) points.add(Map.of("id", i, "payload", PAYLOAD, "vector", VECTOR));
            points.add(Map.of("id", POINT_UUID, "vector", VECTOR));
            server.json("PUT", "/collections/" + name + "/points?wait=true", Map.of("points", points));
            if (phase == Phase.ALL) ProviderFixture.verifyWorkspace(endpoint, name);
        }
        var config = config(ns, log, fixture);
        config.source.type = "QDRANT";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = endpoint;
        config.source.password = READ;
        config.databases = List.of("collections");
        config.sourceTables.put("collections", List.of(name));
        var target = target("POSTGRESQL", pgTarget, "collections", ns);
        target.username = "postgres";
        target.password = PASSWORD;
        target.metadataSchema = ns + "_meta";
        config.targets.add(target);
        String table = TableSchema.identity(ns, "collections", name);
        if (phase != Phase.RESUME) {
            check(config);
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
            server.json("POST", "/collections/" + name + "/points/delete?wait=true", Map.of("points", List.of(POINT_UUID)));
            if (phase == Phase.SEED) {
                recordEvidence(fixture.resolve("source-checkpoint.json"), sourceEvidence(config, table), phase);
                return;
            }
        } else {
            if (server.count(name) != ROWS - 1) throw new AssertionError("source point was restored before the upgrade");
            recordEvidence(fixture.resolve("source-checkpoint.json"), sourceEvidence(config, table), phase);
        }
        run(config);
        run(config);
        try (var db = pg(pgTarget); var query = db.createStatement();
             var rows = query.executeQuery("SELECT count(*), count(*) FILTER (WHERE point_id='" + POINT_UUID
                     + "' AND payload='{}'::jsonb AND vector='[0.5,0,-0.75]'::jsonb) FROM " + ns + "." + name)) {
            if (!rows.next() || rows.getLong(1) != ROWS || rows.getLong(2) != 1)
                throw new AssertionError("resumed source rows did not match");
        }
    }

    private static void sink(String endpoint, QdrantHttp server, String pgSource, String log,
                             Path fixture, Phase phase) throws Exception {
        String ns = fixture == null ? name() : fixtureName(fixture, "sink", phase);
        String prefix = ns.replace("_", "");
        String table = ns + ".vectors";
        if (phase != Phase.RESUME) try (var db = pg(pgSource); var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA " + ns);
            sql.execute("CREATE TABLE " + table + "(point_id text PRIMARY KEY, vector jsonb NOT NULL,payload jsonb NOT NULL)");
            sql.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
            sql.execute("CREATE PUBLICATION " + ns + " FOR TABLE " + table);
            try (var insert = db.prepareStatement("INSERT INTO " + table + " VALUES (?,?::jsonb,?::jsonb)")) {
                for (int i = 0; i < ROWS; i++) {
                    insert.setString(1, i == ROWS - 1 ? POINT_UUID : Integer.toString(i));
                    insert.setString(2, Codec.encode(VECTOR));
                    insert.setString(3, Codec.encode(i == 0 ? Map.of() : PAYLOAD));
                    insert.addBatch();
                }
                insert.executeBatch();
            }
        }
        var config = config(ns, log, fixture);
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.username = "postgres";
        config.source.password = PASSWORD;
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", pgSource);
        config.source.structuredSourceOptions("postgresql").put("publication", ns);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", ns);
        config.databases = List.of(ns);
        config.sourceTables.put(ns, List.of("vectors"));
        var target = target("QDRANT", endpoint, ns, prefix);
        target.password = WRITE;
        Model.JSON.updateValue(target, Map.of("qdrant", Map.of("dimensions", 3)));
        config.targets.add(target);
        if (phase != Phase.RESUME) {
            check(config);
            if (phase == Phase.ALL) {
                run(config);
                run(config);
            }
        }
        if (phase != Phase.ALL) {
            interruptedSink(config, endpoint, server, ns, prefix + "p", log, fixture, phase, "part");
            interruptedSink(config, endpoint, server, ns, prefix + "s", log, fixture, phase, "seal");
            return;
        }
        String alias = prefix + "__vectors";
        var result = server.scroll(alias, 2, null).path("points");
        var second = result.get(1);
        var uuid = server.json("POST", "/collections/" + alias + "/points",
                Map.of("ids", List.of(POINT_UUID), "with_payload", true, "with_vector", true)).get(0);
        if (server.count(alias) != ROWS || !second.path("payload").equals(Codec.JSON.valueToTree(PAYLOAD))
                || second.path("vector").get(2).floatValue() != -0.75F
                || !POINT_UUID.equals(uuid.path("id").asText()) || !uuid.path("payload").equals(second.path("payload"))
                || !uuid.path("vector").equals(second.path("vector"))
                || !server.collections(true).contains(alias)
                || server.collections(true).stream().anyMatch(collection -> collection.startsWith("rivo_qd_")))
            throw new AssertionError("published collection did not match");
        interruptedSink(config, endpoint, server, ns, prefix + "r", log, fixture, phase, "part");
    }

    private static void interruptedSink(PipelineConfig config, String endpoint, QdrantHttp server,
                                        String ns, String prefix, String log, Path fixture, Phase phase, String upgradeAfter) throws Exception {
        var target = target("QDRANT", endpoint, ns, prefix);
        target.password = WRITE;
        Model.JSON.updateValue(target, Map.of("qdrant", Map.of("dimensions", 3)));
        config.targets = List.of(target);
        config.pipelineId = ns + "_replay_" + upgradeAfter;
        config.journal.namespace = config.pipelineId + "_journal";
        if (log == null) config.journal.path = (fixture == null
                ? Files.createTempDirectory("rivo-qdrant-interrupt") : fixture.resolve(config.pipelineId)).toString();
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
        snapshot.snapshotId = UUID.nameUUIDFromBytes(ns.getBytes(StandardCharsets.UTF_8)).toString();
        snapshot.schemaVersion = table.version;
        snapshot.state = "COMPLETE";
        snapshot.nextPart = 1;
        snapshot.rows = 1;
        var part = new Journal.SnapshotPart();
        part.part = 0;
        part.rows = List.of(List.of(Cell.value(POINT_UUID), Cell.value(Codec.encode(VECTOR)), Cell.value(Codec.encode(PAYLOAD))));
        Path cutEvidence = fixture == null ? null : fixture.resolve("sink-" + upgradeAfter + "-checkpoint.json");
        try (var journal = new JdbcJournal(config.journalSettings())) {
            String fingerprint = config.fingerprint();
            journal.initialize(fingerprint, null, config.subscribers());
            if (phase != Phase.RESUME) {
                var first = journal.claim("part", 60_000, fingerprint);
                var pendingPart = new JdbcPublicationStore(journal, target.id, first);
                try (var worker = openSink(target, failAt(pendingPart, "part"), fingerprint, phase)) {
                    worker.activate(first.epoch);
                    worker.prepare(first.epoch, table);
                    worker.beginSnapshot(first.epoch, table, snapshot);
                    interrupt(() -> worker.snapshotPart(first.epoch, table, snapshot.snapshotId, part));
                    if (server.collections(true).contains(prefix + "__retry")
                            || pendingPart.snapshot(table.id).nextPart != 0)
                        throw new AssertionError("partial publication became visible");
                }
                journal.release(first);
                if (phase == Phase.SEED && "part".equals(upgradeAfter)) {
                    recordEvidence(cutEvidence, nativeEvidence(journal, server, prefix, table.id, fingerprint, false), phase);
                    return;
                }
            } else {
                recordEvidence(cutEvidence, nativeEvidence(journal, server, prefix, table.id, fingerprint, "seal".equals(upgradeAfter)), phase);
            }
            if (phase != Phase.RESUME || "part".equals(upgradeAfter)) {
                var second = journal.claim("seal", 60_000, fingerprint);
                var pendingSeal = new JdbcPublicationStore(journal, target.id, second);
                try (var worker = openSink(target, failAt(pendingSeal, "finish"), fingerprint, phase)) {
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
                if (phase == Phase.SEED) {
                    recordEvidence(cutEvidence, nativeEvidence(journal, server, prefix, table.id, fingerprint, true), phase);
                    return;
                }
            }
            var last = journal.claim("recover", 60_000, fingerprint);
            var resumed = new JdbcPublicationStore(journal, target.id, last);
            try (var worker = openSink(target, resumed, fingerprint, phase)) {
                worker.activate(last.epoch);
                worker.prepare(last.epoch, table);
                worker.beginSnapshot(last.epoch, table, snapshot);
                worker.finishSnapshot(last.epoch, table, snapshot);
            }
            var point = server.json("POST", "/collections/" + prefix + "__retry/points",
                    Map.of("ids", List.of(POINT_UUID), "with_payload", true, "with_vector", true)).get(0);
            if (!POINT_UUID.equals(point.path("id").asText()) || !point.path("payload").equals(Codec.JSON.valueToTree(PAYLOAD))
                    || point.path("vector").get(2).floatValue() != -0.75F)
                throw new AssertionError("native UUID point, payload or vector changed during receipt recovery");
            if (!"COMPLETE".equals(resumed.snapshot(table.id).state))
                throw new AssertionError("seal recovery failed");
            journal.release(last);
            if (phase == Phase.RESUME && "seal".equals(upgradeAfter)) {
                var previous = Codec.JSON.readTree(Files.readString(cutEvidence));
                var completed = Codec.JSON.readTree(Codec.encode(nativeEvidence(journal, server, prefix, table.id, fingerprint, true)));
                for (String field : List.of("generation", "fingerprint", "alias", "identity", "receipts"))
                    if (!previous.get(field).equals(completed.get(field)))
                        throw new AssertionError("durable target evidence changed after completion: " + field);
            }
        }
    }

    private static Map<String, Object> sourceEvidence(PipelineConfig config, String table) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            return Map.of("fingerprint", config.fingerprint(), "generation", journal.status().get("generation"),
                    "manifest", journal.snapshot("source", table));
        }
    }

    private static Map<String, Object> nativeEvidence(JdbcJournal journal, QdrantHttp server, String prefix, String table,
                                                      String fingerprint, boolean sealed) throws Exception {
        String control = "rivo_qd_" + prefix + "_receipts";
        var page = server.scroll(control, 16, null).path("points");
        var alias = new ArrayList<JsonNode>();
        for (var entry : server.json("GET", "/aliases", null).path("aliases"))
            if ((prefix + "__retry").equals(entry.path("alias_name").asText())) alias.add(entry);
        if (page.size() != (sealed ? 3 : 2) || alias.size() != (sealed ? 1 : 0))
            throw new AssertionError("unexpected schema, part or seal receipts before journal acknowledgement");
        return Map.of("fingerprint", fingerprint, "generation", journal.status().get("generation"),
                "alias", alias, "identity", server.collection(control),
                "checkpoint", new JdbcPublicationStore(journal, "target", null).snapshot(table), "receipts", page);
    }

    private static void recordEvidence(Path path, Map<String, Object> value, Phase phase) throws Exception {
        var json = Codec.JSON.valueToTree(value);
        if (phase == Phase.SEED) Files.writeString(path, json.toString());
        else if (!Codec.JSON.readTree(Files.readString(path)).equals(Codec.JSON.readTree(json.toString())))
            throw new AssertionError("previous artifact's persisted evidence changed: " + path.getFileName());
    }

    private static String fixtureName(Path fixture, String role, Phase phase) throws Exception {
        var path = fixture.resolve(role + "-name");
        if (phase == Phase.RESUME) return Files.readString(path);
        String ns = name();
        Files.writeString(path, ns);
        return ns;
    }

    private static SinkAdapter openSink(PipelineConfig.Target target, PublicationStore store, String fingerprint,
                                        Phase phase) throws Exception {
        if (phase == Phase.SEED) {
            try {
                Class.forName("io.github.rivomesh.api.NativeSnapshotProvider");
            } catch (ClassNotFoundException preProviderRuntime) {
                var type = Class.forName("io.github.rivomesh.cdc.QdrantSnapshotSink");
                return (SinkAdapter) type.getConstructor(PipelineConfig.Target.class, PublicationStore.class, String.class)
                        .newInstance(target, store, fingerprint);
            }
        }
        return ProviderFixture.open(target, store, fingerprint);
    }

    private static final class ProviderFixture {
        private static NativeSnapshotProvider provider() {
            return ServiceLoader.load(NativeSnapshotProvider.class).stream().map(ServiceLoader.Provider::get)
                    .filter(candidate -> "QDRANT".equals(candidate.profile().product())).findFirst().orElseThrow();
        }

        static SinkAdapter open(PipelineConfig.Target target, PublicationStore store, String fingerprint) throws Exception {
            var login = new NativeSnapshotProvider.Login(target.url, target.username, target.password, null);
            var options = Map.of("vectorDimensions", Model.JSON.valueToTree(target).path("qdrant").path("dimensions").asText());
            return provider().openSink(new NativeSnapshotProvider.SinkSettings(login, target.id, fingerprint,
                    target.metadataSchema, target.mappings, options), store);
        }

        static void verifyWorkspace(String endpoint, String collection) throws Exception {
            var provider = provider();
            var login = new NativeSnapshotProvider.Login(endpoint, null, READ, null);
            var level = new NativeSnapshotProvider.CatalogSelection(null, null, null, null, 20);
            var selected = new NativeSnapshotProvider.CatalogSelection("collections", null, null, null, 50);
            var entry = new NativeSnapshotProvider.CatalogItem(collection, "TABLE", null);
            if (!"Qdrant 1.16.3".equals(provider.probe(login))
                    || !provider.catalog(login, level).getFirst().name().equals("collections")
                    || !provider.catalog(login, selected).contains(entry))
                throw new AssertionError("native catalog or probe did not match");
            var query = Codec.JSON.createObjectNode().put("operation", "scroll").put("collection", collection).put("offset", "1");
            var result = provider.query(login, query, 2);
            var columns = List.of("point_id", "vector", "payload", "next_offset");
            if (!columns.equals(result.columns()) || !result.truncated() || result.rows().size() != 2
                    || !"1".equals(result.rows().getFirst().getFirst())
                    || !Codec.JSON.readTree(result.rows().getFirst().get(2)).equals(Codec.JSON.valueToTree(PAYLOAD)))
                throw new AssertionError("native workspace scrolling or paging did not match");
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

    private static PipelineConfig config(String name, String log, Path fixture) throws Exception {
        var result = new PipelineConfig();
        result.pipelineId = name;
        result.nodeId = "fixture";
        result.source.clusterId = name;
        result.source.topology = "SINGLE";
        result.chunkSize = 5;
        result.journal.namespace = name + "_journal";
        if (log == null) result.journal.path = (fixture == null
                ? Files.createTempDirectory("rivo-qdrant-log") : fixture.resolve(name)).toString();
        else {
            result.journal.mode = "EXTERNAL";
            result.journal.url = log;
            result.journal.username = "postgres";
            result.journal.password = PASSWORD;
        }
        return result;
    }

    private static PipelineConfig.Target target(String product, String url, String source, String name) {
        var target = new PipelineConfig.Target();
        target.id = "target";
        target.url = url;
        target.setProductId(product);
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

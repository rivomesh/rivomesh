package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.OpenSearchHttp;
import io.github.rivomesh.cdc.OpenSearchSnapshotSink;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Run with disposable OpenSearch 2.19.3 and PostgreSQL 17.12 (source, target and journal databases). */
public final class OpenSearchSnapshotNative {
    private static final String PASSWORD = "rivoOpenSearchFixture";
    private static final Map<String, Object> PAYLOAD = Map.of("title", "中文 \" title", "enabled", true, "labels", List.of("a", "b"));
    private static final int DOCUMENTS = 37;
    private static final String INTERRUPTED = "FIXTURE_INTERRUPTED";

    public static void main(String[] args) throws Exception {
        var server = new OpenSearchHttp(args[0], null, null);
        if (!"2.19.3".equals(server.cluster().version())) throw new AssertionError("incorrect fixture server");
        for (String log : new String[] {null, args[3]}) {
            source(args[0], server, args[2], log);
            sink(args[0], server, args[1], log);
        }
        System.out.println("OPENSEARCH_NATIVE_BOTH_DIRECTIONS_LOCAL_AND_EXTERNAL_JOURNAL_RECOVERY_VERIFIED");
    }

    private static void source(String endpoint, OpenSearchHttp server, String pgTarget, String log) throws Exception {
        String namespace = name();
        String index = namespace + "_docs";
        server.json("PUT", "/" + index, Map.of("settings", Map.of("number_of_shards", 2, "number_of_replicas", 0)));
        var bulk = new StringBuilder();
        for (int number = 0; number < DOCUMENTS; number++) {
            bulk.append(Codec.encode(Map.of("create", Map.of("_index", index, "_id", "doc-" + number)))).append('\n');
            bulk.append(Codec.encode(PAYLOAD)).append('\n');
        }
        if (server.bulk("/_bulk?refresh=true", bulk.toString()).path("errors").asBoolean(true))
            throw new AssertionError("index seed failed");
        var config = newConfig(namespace, log);
        config.source.type = "OPENSEARCH";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = endpoint;
        config.databases = List.of("indices");
        config.sourceTables.put("indices", List.of(index));
        var target = target(TargetProduct.POSTGRESQL, pgTarget, "indices", namespace);
        target.username = "postgres";
        target.password = PASSWORD;
        target.metadataSchema = namespace + "_meta";
        config.targets.add(target);
        config.validate();
        PipelineEngine.check(config);
        verifyDraft(config);
        String tableId;
        try (var adapter = new OpenSearchSnapshotSource(config)) { tableId = adapter.discover().getFirst().id; }
        var captured = new AtomicBoolean();
        try (var worker = new PipelineEngine(config, (journal, lease) -> {
            var snapshot = journal.snapshot("source", tableId);
            if (snapshot != null && "COMPLETE".equals(snapshot.state)) {
                if (snapshot.rows != DOCUMENTS) throw new AssertionError("incomplete scroll");
                captured.set(true);
                throw new InterruptedException(INTERRUPTED);
            }
        })) {
            try { worker.run(); }
            catch (InterruptedException expected) { }
        }
        if (!captured.get()) throw new AssertionError("missing durable snapshot");
        server.json("DELETE", "/" + index + "/_doc/doc-0?refresh=true", null);
        run(config);
        run(config);
        try (var connection = pg(pgTarget); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT count(*),count(*) FILTER (WHERE doc_id='doc-0' AND document->>'title' IS NOT NULL)"
                     + " FROM " + namespace + "." + index)) {
            if (!rows.next() || rows.getLong(1) != DOCUMENTS || rows.getLong(2) != 1)
                throw new AssertionError("resumed snapshot lost its original index cut");
        }
    }

    private static void sink(String endpoint, OpenSearchHttp server, String pgSource, String log) throws Exception {
        String namespace = name();
        String prefix = namespace.replace("_", "");
        String source = namespace + ".documents";
        try (var connection = pg(pgSource); var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + namespace);
            statement.execute("CREATE TABLE " + source + " (doc_id text PRIMARY KEY, document jsonb NOT NULL)");
            statement.execute("ALTER TABLE " + source + " REPLICA IDENTITY FULL");
            statement.execute("CREATE PUBLICATION " + namespace + " FOR TABLE " + source);
            try (var insert = connection.prepareStatement("INSERT INTO " + source + " VALUES (?,?::jsonb)")) {
                for (int id = 0; id < DOCUMENTS; id++) {
                    insert.setString(1, "doc-" + id);
                    insert.setString(2, Codec.encode(PAYLOAD));
                    insert.addBatch();
                }
                insert.executeBatch();
            }
        }
        var config = newConfig(namespace, log);
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.username = "postgres";
        config.source.password = PASSWORD;
        config.source.postgresql = new Config.PostgresqlSource();
        config.source.postgresql.url = pgSource;
        config.source.postgresql.publication = namespace;
        config.source.postgresql.slotPrefix = namespace;
        config.databases = List.of(namespace);
        config.sourceTables.put(namespace, List.of("documents"));
        config.targets.add(target(TargetProduct.OPENSEARCH, endpoint, namespace, prefix));
        config.validate();
        PipelineEngine.check(config);
        verifyDraft(config);
        run(config);
        run(config);
        var count = server.json("GET", "/" + prefix + "__documents/_count", null).path("count").asInt();
        var first = server.json("GET", "/" + prefix + "__documents/_doc/doc-0", null).path("_source");
        if (count != DOCUMENTS || !first.equals(Codec.JSON.valueToTree(PAYLOAD)))
            throw new AssertionError("sealed target documents mismatch");
        if (!server.indices(true).contains(prefix + "__documents")
                || server.indices(true).stream().anyMatch(index -> index.startsWith("rivo-os-")))
            throw new AssertionError("workspace exposes the wrong index names");
        interruptedSink(config, endpoint, server, namespace, prefix + "r", log);
    }

    private static void interruptedSink(PipelineConfig config, String endpoint, OpenSearchHttp server,
                                        String ns, String prefix, String log) throws Exception {
        var target = target(TargetProduct.OPENSEARCH, endpoint, ns, prefix);
        config.targets = List.of(target);
        config.pipelineId = ns + "_replay";
        storage(config, log);
        config.prepareLocalDirectory();
        var table = new TableSchema();
        table.id = TableSchema.identity(ns, "", "retry");
        table.database = ns;
        table.name = "retry";
        var key = new TableSchema.Column();
        key.name = "doc_id";
        key.type = TableSchema.Type.STRING;
        key.nullable = false;
        var value = new TableSchema.Column();
        value.name = "document";
        value.type = TableSchema.Type.JSON;
        value.nullable = false;
        table.columns = List.of(key, value);
        table.primaryKey = List.of("doc_id");
        var snapshot = new Journal.SnapshotState();
        snapshot.tableId = table.id;
        snapshot.snapshotId = UUID.randomUUID().toString();
        snapshot.schemaVersion = table.version;
        snapshot.state = "COMPLETE";
        snapshot.nextPart = 1;
        snapshot.rows = 1;
        var part = new Journal.SnapshotPart();
        part.part = 0;
        part.rows = List.of(List.of(Cell.value("r1"), Cell.value(Codec.encode(PAYLOAD))));
        try (var journal = new JdbcJournal(config.journalSettings())) {
            String fingerprint = config.fingerprint();
            journal.initialize(fingerprint, null, config.subscribers());
            var first = journal.claim("part", 60_000, fingerprint);
            var pendingPart = new JdbcPublicationStore(journal, target.id, first);
            try (var worker = new OpenSearchSnapshotSink(target, failAt(pendingPart, "part"), fingerprint)) {
                worker.activate(first.epoch);
                worker.prepare(first.epoch, table);
                worker.beginSnapshot(first.epoch, table, snapshot);
                interrupt(() -> worker.snapshotPart(first.epoch, table, snapshot.snapshotId, part));
                if (server.request("GET", "/_alias/" + prefix + "__retry", null, 200, 404).status() != 404
                        || pendingPart.snapshot(table.id).nextPart != 0)
                    throw new AssertionError("partial publication became visible");
            }
            journal.release(first);
            var second = journal.claim("seal", 60_000, fingerprint);
            var pendingSeal = new JdbcPublicationStore(journal, target.id, second);
            try (var worker = new OpenSearchSnapshotSink(target, failAt(pendingSeal, "finish"), fingerprint)) {
                worker.activate(second.epoch);
                worker.prepare(second.epoch, table);
                worker.beginSnapshot(second.epoch, table, snapshot);
                worker.snapshotPart(second.epoch, table, snapshot.snapshotId, part);
                interrupt(() -> worker.finishSnapshot(second.epoch, table, snapshot));
                if (server.json("GET", "/" + prefix + "__retry/_count", null).path("count").asInt() != 1
                        || !"BUILDING".equals(pendingSeal.snapshot(table.id).state))
                    throw new AssertionError("publication or checkpoint out of order");
            }
            journal.release(second);
            var last = journal.claim("recover", 60_000, fingerprint);
            var resumed = new JdbcPublicationStore(journal, target.id, last);
            try (var worker = new OpenSearchSnapshotSink(target, resumed, fingerprint)) {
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

    private static void verifyDraft(PipelineConfig config) throws Exception {
        var preview = PipelineEngine.previewProjection(config, true);
        if (!(preview.get("wizardChecks") instanceof List<?> checks) || checks.toString().contains("state=BLOCKED"))
            throw new AssertionError("draft failed: " + preview);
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

    private static String name() { return "os_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8); }

    private static PipelineConfig newConfig(String id, String log) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = id;
        config.nodeId = "fixture";
        config.source.clusterId = id;
        config.source.topology = "SINGLE";
        config.chunkSize = 5;
        storage(config, log);
        return config;
    }

    private static void storage(PipelineConfig config, String log) throws Exception {
        config.journal.namespace = config.pipelineId + "_log";
        if (log == null) config.journal.path = Files.createTempDirectory("rivo-open-search-log").toString();
        else {
            config.journal.mode = "EXTERNAL";
            config.journal.url = log;
            config.journal.username = "postgres";
            config.journal.password = PASSWORD;
        }
    }

    private static PipelineConfig.Target target(TargetProduct product, String url, String source, String target) {
        var settings = new PipelineConfig.Target();
        settings.id = "target";
        settings.product = product;
        settings.url = url;
        settings.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        settings.mappings.put(source, target);
        return settings;
    }

    private static Connection pg(String url) throws Exception {
        return JdbcConnections.open("org.postgresql.Driver", url, "postgres", PASSWORD);
    }

    private static void run(PipelineConfig config) throws Exception {
        try (var worker = new PipelineEngine(config)) { worker.run(); }
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            if (!journal.snapshotPipelineComplete(config.fingerprint(), config.subscribers()))
                throw new AssertionError("pipeline did not reach full-load completion");
        }
    }
}

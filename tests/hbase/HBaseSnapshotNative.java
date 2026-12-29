package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.TargetProduct;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Run only against disposable HBase 2.6 and PostgreSQL instances. */
public final class HBaseSnapshotNative {
    private static final byte[] BINARY_KEY = {0, 1, (byte) 255};
    private static final byte[] BINARY_VALUE = {(byte) 254, 0, 35};
    private static final int COLUMNS = 70;
    private static final String PASSWORD = "rivoHBaseFixture";

    public static void main(String[] args) throws Exception {
        if ("--resume".equals(args[0])) {
            for (String store : List.of("local", "external")) {
                Path taskPath = Path.of(args[1]).resolve(store + ".yml");
                var config = PipelineConfig.load(taskPath);
                var expected = Files.readString(Path.of(taskPath + ".identity"));
                if (!expected.equals(snapshotIdentity(config)))
                    throw new AssertionError("original fingerprint, snapshot or source position changed");
                resume(config, config.sourceTables.get("default").getFirst());
                if (!expected.equals(snapshotIdentity(config)))
                    throw new AssertionError("resume replaced the original checkpoint");
            }
            System.out.println("HBASE_V1_CROSS_ARTIFACT_CHECKPOINT_AND_TARGET_REPLAY_VERIFIED");
            return;
        }
        Path handoff = args.length == 4 ? Files.createDirectories(Path.of(args[3])) : null;
        for (String journal : new String[] {null, args[2]}) {
            var config = configuration(args[0], args[1], journal);
            var provider = io.github.rivomesh.cdc.NativeSnapshots.find("HBASE");
            if (provider != null && (!provider.supportsSink() || !provider.catalogColumns()
                    || !"HBASE CELL SNAPSHOT".equals(provider.profile().objectKind())))
                throw new AssertionError("unexpected HBase snapshot profile");
            String table = config.sourceTables.get("default").getFirst();
            request(args[0], "PUT", "/" + table + "/schema", "text/xml",
                    "<TableSchema name=\"" + table + "\"><ColumnSchema name=\"f\" VERSIONS=\"2\"/></TableSchema>", 201);
            seed(args[0], table);
            PipelineEngine.check(config);
            var preview = PipelineEngine.previewProjection(config, true);
            if (!(preview.get("wizardChecks") instanceof List<?> checks) || !checks.toString().contains("WIZARD_RESOURCE_OBSERVED"))
                throw new AssertionError(preview);
            var structure = DatabaseStructure.read(config, new DatabaseStructure.Selection(null, "default", table, null));
            if (!(structure.get("table") instanceof Map<?,?> details) || !"HBASE CELL SNAPSHOT".equals(details.get("type")))
                throw new AssertionError("missing HBase source schema: " + structure);
            String tableId;
            try (var source = PipelineSources.open(config, null)) { tableId = source.discover().getFirst().id; }
            var interrupted = new AtomicBoolean();
            try (var worker = new PipelineEngine(config, (log, lease) -> {
                var state = log.snapshot("source", tableId);
                if (state != null && "COMPLETE".equals(state.state)) {
                    if (state.rows != 2) throw new AssertionError("incorrect snapshot row count " + state.rows);
                    interrupted.set(true);
                    throw new InterruptedException("fixture stopped after a durable snapshot");
                }
            })) {
                try { worker.run(); }
                catch (InterruptedException expected) { }
            }
            if (!interrupted.get()) throw new AssertionError("did not stop after persisting the snapshot");
            request(args[0], "DELETE", "/" + table + "/second", "application/json", null, 200);
            if (handoff != null) {
                Path taskPath = handoff.resolve(journal == null ? "local.yml" : "external.yml");
                Files.writeString(taskPath, taskDocument(config));
                Files.writeString(Path.of(taskPath + ".identity"), snapshotIdentity(config));
            } else {
                resume(config, table);
            }
        }
        System.out.println(handoff == null ? "HBASE_NATIVE_SNAPSHOT_LOCAL_AND_EXTERNAL_JOURNAL_RECOVERY_VERIFIED"
                : "HBASE_V1_LEGACY_CHECKPOINTS_READY");
    }

    private static void resume(PipelineConfig config, String table) throws Exception {
        try (var worker = new PipelineEngine(config)) { worker.run(); }
        verifyTarget(config, table);
        try (var log = new JdbcJournal(config.existingJournalSettings())) {
            if (!log.snapshotsComplete()) throw new AssertionError("snapshot is not durable");
        }
        try (var worker = new PipelineEngine(config)) { worker.run(); }
        verifyTarget(config, table);
    }

    private static String snapshotIdentity(PipelineConfig config) throws Exception {
        String tableId;
        try (var source = PipelineSources.open(config, null)) { tableId = source.discover().getFirst().id; }
        try (var log = new JdbcJournal(config.existingJournalSettings())) {
            var snapshot = log.snapshot("source", tableId);
            return Codec.encode(Map.of("fingerprint", config.fingerprint(), "tableId", tableId,
                    "snapshotId", snapshot.snapshotId, "baseline", snapshot.baseline, "rows", snapshot.rows));
        }
    }

    private static String taskDocument(PipelineConfig config) {
        var target = config.targets.getFirst();
        var journal = new java.util.LinkedHashMap<String,Object>(Map.of("mode", config.journal.mode,
                "namespace", config.journal.namespace));
        if ("LOCAL".equals(config.journal.mode)) {
            journal.put("path", config.journal.path);
        } else {
            journal.putAll(Map.of("url", config.journal.url, "username", config.journal.username,
                    "password", config.journal.password));
        }
        return Codec.encode(Map.of("formatVersion", 1, "pipelineId", config.pipelineId, "nodeId", config.nodeId,
                "chunkSize", config.chunkSize, "source", Map.of("type", "HBASE", "clusterId", config.source.clusterId,
                        "topology", "SINGLE", "jdbc", Map.of("url", config.source.jdbc.url)),
                "databases", config.databases, "sourceTables", config.sourceTables, "journal", journal,
                "targets", List.of(Map.of("id", target.id, "product", "POSTGRESQL", "url", target.url,
                        "username", target.username, "password", target.password, "metadataSchema", target.metadataSchema,
                        "mappings", target.mappings, "syncMode", "SNAPSHOT_ONLY"))));
    }

    private static void seed(String endpoint, String table) throws Exception {
        var payload = Codec.JSON.createObjectNode().putArray("Row");
        var cells = payload.addObject().put("key", base64(BINARY_KEY)).putArray("Cell");
        for (int i = 0; i < COLUMNS; i++)
            cells.addObject().put("column", base64(("f:c" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                    .put("timestamp", 1000 + i).put("$", base64(BINARY_VALUE));
        cells.addObject().put("column", base64(new byte[] {'f', ':', 'c', '0'}))
                .put("timestamp", 999).put("$", base64(new byte[] {0}));
        payload.addObject().put("key", base64(new byte[] {'s','e','c','o','n','d'})).putArray("Cell").addObject()
                .put("column", base64(new byte[] {'f', ':', (byte) 255})).put("timestamp", 1000).put("$", "");
        request(endpoint, "PUT", "/" + table + "/false-row-key", "application/json", Codec.encode(Map.of("Row", payload)), 200);
    }

    private static String base64(byte[] bytes) { return Base64.getEncoder().encodeToString(bytes); }

    private static void request(String endpoint, String method, String path, String type, String body, int status)
            throws Exception {
        var request = HttpRequest.newBuilder(URI.create(endpoint + path)).timeout(java.time.Duration.ofSeconds(10))
                .header("Content-Type", type).method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body)).build();
        var result = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        if (result.statusCode() != status) throw new AssertionError(method + " " + path + " " + result.statusCode() + " " + result.body());
    }

    private static PipelineConfig configuration(String endpoint, String postgres, String journal) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = "hb_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        config.nodeId = "native";
        config.chunkSize = 1;
        config.source.type = "HBASE";
        config.source.clusterId = config.pipelineId;
        config.source.topology = "SINGLE";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = endpoint;
        config.databases = List.of("default");
        config.sourceTables = Map.of("default", List.of(config.pipelineId + "_orders"));
        config.journal.namespace = config.pipelineId + "_log";
        if (journal == null) {
            config.journal.path = Files.createTempDirectory("rivo-hbase-source-log").toString();
        } else {
            config.journal.mode = "EXTERNAL";
            config.journal.url = journal;
            config.journal.username = "postgres";
            config.journal.password = PASSWORD;
        }
        var target = new PipelineConfig.Target();
        target.id = "pg";
        target.product = TargetProduct.fromName("POSTGRESQL");
        target.url = postgres;
        target.username = "postgres";
        target.password = PASSWORD;
        target.metadataSchema = config.pipelineId + "_meta";
        target.mappings.put("default", config.pipelineId);
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        config.targets.add(target);
        config.validate();
        return config;
    }

    private static void verifyTarget(PipelineConfig config, String table) throws Exception {
        try (var db = JdbcConnections.open("org.postgresql.Driver", config.targets.getFirst().url, "postgres", PASSWORD);
             var query = db.createStatement();
             var rows = query.executeQuery("SELECT row_key, cells FROM " + config.pipelineId + "." + table + " ORDER BY row_key")) {
            if (!rows.next() || !java.util.Arrays.equals(rows.getBytes(1), BINARY_KEY))
                throw new AssertionError("binary row key was not preserved");
            var cells = Codec.JSON.readTree(rows.getString(2));
            if (cells.size() != COLUMNS || !base64(BINARY_VALUE).equals(cells.get(0).path("value_base64").asText())
                    || cells.get(0).path("timestamp").asLong() != 1000)
                throw new AssertionError("page-split row or latest version was not preserved: " + cells);
            if (!rows.next() || !"second".equals(new String(rows.getBytes(1), java.nio.charset.StandardCharsets.UTF_8)))
                throw new AssertionError("original journaled row was not restored");
            var empty = Codec.JSON.readTree(rows.getString(2)).get(0);
            if (!"".equals(empty.path("value_base64").asText()) || !base64(new byte[] {'f', ':', (byte) 255})
                    .equals(empty.path("column_base64").asText()) || rows.next())
                throw new AssertionError("empty value or binary column not preserved");
        }
    }
}

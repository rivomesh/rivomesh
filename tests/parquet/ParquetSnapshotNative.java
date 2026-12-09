package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.ParquetFiles;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.TableSchema;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Run only against disposable PostgreSQL databases and a writable temporary RIVOMESH_PARQUET_ROOT. */
public final class ParquetSnapshotNative {
    private static final String PASS = "rivoOpenSearchFixture";
    private static final String SOURCE = "parquet://local/source";
    private static final String EXPORT = "parquet://local/export";
    private static final String JSON = "{\"title\":\"文件验收\",\"nested\":[1,null,true]}";
    private static final String INTERRUPTED = "fixture stopped after file publication";

    public static void main(String[] args) throws Exception {
        var root = Path.of(System.getenv("RIVOMESH_PARQUET_ROOT"));
        Files.createDirectories(root.resolve("source"));
        Files.createDirectories(root.resolve("export"));
        if (args.length > 3 && args[3].startsWith("upgrade-")) {
            var mode = args[3];
            for (String log : new String[] {null, args[2]}) upgrade(root, args[0], log, mode);
            return;
        }
        for (String log : new String[] {null, args[2]}) {
            source(args[1], log);
            sink(args[0], log);
            if (args.length > 3 && "relational".equals(args[3])) relationalSink(args[0], log);
        }
        System.out.println("PARQUET_NATIVE_READ_WRITE_ATOMIC_PUBLICATION_AND_JOURNAL_RECOVERY_VERIFIED");
    }

    private static void source(String target, String log) throws Exception {
        String ns = key(), file = ns + "_docs";
        try (var db = ParquetFiles.engine(); var sql = db.createStatement()) {
            sql.execute("CREATE TABLE docs (record_id VARCHAR, \"document\" VARCHAR)");
            try (var add = db.prepareStatement("INSERT INTO docs VALUES (?,?)")) {
                for (String id : List.of("id-1", "id-2", "中文-3")) {
                    add.setString(1, id); add.setString(2, JSON); add.addBatch();
                }
                add.executeBatch();
            }
            sql.execute("COPY (SELECT * FROM docs) TO "
                    + ParquetFiles.literal(ParquetFiles.directory(SOURCE).resolve(file + ".parquet")) + " (FORMAT PARQUET)");
        }
        var config = config(ns, log);
        config.source.type = "PARQUET";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = SOURCE;
        config.databases = List.of("parquet");
        config.sourceTables.put("parquet", List.of(file));
        var settings = destination("POSTGRESQL", target, "parquet", ns);
        settings.metadataSchema = ns + "_meta";
        config.targets.add(settings);
        check(config);
        String table;
        try (var adapter = PipelineSources.open(config, "fixture")) { table = adapter.discover().getFirst().id; }
        var stopped = new AtomicBoolean();
        try (var worker = new PipelineEngine(config, (journal, lease) -> {
            var snapshot = journal.snapshot("source", table);
            if (snapshot != null && "COMPLETE".equals(snapshot.state)) {
                if (snapshot.rows != 3) throw new AssertionError("wrong Parquet snapshot row count");
                stopped.set(true);
                throw new InterruptedException("durable file snapshot");
            }
        })) {
            try { worker.run(); }
            catch (InterruptedException expected) { }
        }
        if (!stopped.get()) throw new AssertionError("missing snapshot interruption");
        run(config);
        run(config);
        try (var db = pg(target); var sql = db.createStatement();
             var rows = sql.executeQuery("SELECT record_id,document->>'title' FROM " + ns + "." + file + " WHERE record_id='中文-3'")) {
            if (!rows.next() || !"文件验收".equals(rows.getString(2)) || rows.next()) throw new AssertionError("incorrect PostgreSQL snapshot");
        }
    }

    private static void sink(String source, String log) throws Exception {
        String ns = key(), prefix = ns.replace("_", "");
        String table = ns + ".docs";
        try (var db = pg(source); var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA " + ns);
            sql.execute("CREATE TABLE " + table + " (record_id text primary key, document jsonb not null)");
            sql.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
            sql.execute("CREATE PUBLICATION " + ns + " FOR TABLE " + table);
            try (var add = db.prepareStatement("INSERT INTO " + table + " VALUES (?,?::jsonb)")) {
                for (String id : List.of("id-1", "id-2", "中文-3")) {
                    add.setString(1, id); add.setString(2, JSON); add.addBatch();
                }
                add.executeBatch();
            }
        }
        var config = config(ns, log);
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", source);
        config.source.structuredSourceOptions("postgresql").put("publication", ns);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", ns);
        config.databases = List.of(ns);
        config.sourceTables.put(ns, List.of("docs"));
        config.targets.add(destination("PARQUET", EXPORT, ns, prefix));
        verifyInvalidMapping(config);
        check(config);
        run(config);
        var output = ParquetFiles.file(ParquetFiles.directory(EXPORT), prefix + "__docs");
        String digest = ParquetFiles.digest(output);
        run(config);
        if (!digest.equals(ParquetFiles.digest(output))) throw new AssertionError("published file changed on recovery");
        try (var db = ParquetFiles.engine(); var sql = ParquetFiles.select(db, output); var rows = sql.executeQuery()) {
            int count = 0;
            while (rows.next()) {
                if (!io.github.rivomesh.cdc.Codec.JSON.readTree(JSON).equals(
                        io.github.rivomesh.cdc.Codec.JSON.readTree(rows.getString(2)))) throw new AssertionError("document changed");
                count++;
            }
            if (count != 3) throw new AssertionError("incorrect native Parquet rows");
        }
        try (var adapter = PipelineSources.open(config, "fixture")) {
            var schema = adapter.discover().getFirst();
            var row = schema.column("record_id") == 0
                    ? List.of(Cell.value("id-1"), Cell.value(JSON))
                    : List.of(Cell.value(JSON), Cell.value("id-1"));
            replayPublication(config, schema, ns, prefix + "retry", log, row);
        }
    }

    private static void relationalSink(String source, String log) throws Exception {
        String ns = key(), prefix = ns.replace("_", "");
        String table = ns + ".orders";
        try (var db = pg(source); var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA " + ns);
            sql.execute("CREATE TABLE " + table + " (id bigint, item text, amount numeric(38,4), paid boolean, "
                    + "shipping date, ordered timestamp, attachment bytea, extra jsonb, ratio real, score double precision, "
                    + "PRIMARY KEY (id, item))");
            sql.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
            sql.execute("CREATE PUBLICATION " + ns + " FOR TABLE " + table);
            sql.execute("INSERT INTO " + table + " VALUES "
                    + "(2,'第二笔',NULL,false,NULL,NULL,NULL,NULL,NULL,NULL), "
                    + "(1,'验收',1234567890123456789012345678901234.5678,true,'2026-12-03',"
                    + "'2026-12-03 08:09:10.123456',decode('00ff','hex'),'{\"k\":1}',0.125,1.5)");
        }
        var config = config(ns, log);
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", source);
        config.source.structuredSourceOptions("postgresql").put("publication", ns);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", ns);
        config.databases = List.of(ns);
        config.sourceTables.put(ns, List.of("orders"));
        config.targets.add(destination("PARQUET", EXPORT, ns, prefix));
        check(config);
        run(config);
        var output = ParquetFiles.file(ParquetFiles.directory(EXPORT), prefix + "__orders");
        String digest = ParquetFiles.digest(output);
        run(config);
        if (!digest.equals(ParquetFiles.digest(output))) throw new AssertionError("relational file changed on restart");
        try (var db = ParquetFiles.engine(); var sql = db.prepareStatement(
                "SELECT *, typeof(amount), typeof(shipping), typeof(ordered), typeof(attachment), hex(attachment) "
                + "FROM read_parquet(?) ORDER BY id")) {
            sql.setString(1, output.toString());
            try (var rows = sql.executeQuery()) {
                if (!rows.next() || rows.getLong("id") != 1 || !"验收".equals(rows.getString("item"))
                        || !"1234567890123456789012345678901234.5678".equals(rows.getBigDecimal("amount").toPlainString())
                        || !rows.getBoolean("paid") || !"2026-12-03".equals(rows.getString("shipping"))
                        || !"2026-12-03T08:09:10.123456".equals(rows.getObject("ordered", java.time.LocalDateTime.class).toString())
                        || !"00FF".equals(rows.getString(15))
                        || !io.github.rivomesh.cdc.Codec.JSON.readTree(rows.getString("extra")).path("k").isInt()
                        || rows.getFloat("ratio") != 0.125f || rows.getDouble("score") != 1.5
                        || !"DECIMAL(38,4)".equals(rows.getString(11)) || !"DATE".equals(rows.getString(12))
                        || !"TIMESTAMP".equals(rows.getString(13)) || !"BLOB".equals(rows.getString(14)))
                    throw new AssertionError("typed relational Parquet values");
                if (!rows.next() || rows.getLong("id") != 2 || rows.getBigDecimal("amount") != null
                        || rows.getString("shipping") != null || rows.getString("ordered") != null
                        || rows.getString(15) != null || rows.next())
                    throw new AssertionError("relational Parquet nulls or row count");
            }
        }
        try (var adapter = PipelineSources.open(config, "fixture")) {
            var schema = adapter.discover().getFirst();
            var values = java.util.Map.of("id", "1", "item", "验收", "paid", "true", "amount", "1.2345");
            var row = schema.columns.stream().map(column -> Cell.value(values.get(column.name))).toList();
            replayPublication(config, schema, ns, prefix + "retry", log, row);
        }
        System.out.println("PARQUET_RELATIONAL_READBACK " + prefix + "__orders");
    }

    private static void replayPublication(PipelineConfig config, TableSchema table, String schema, String prefix,
                                          String log, List<Cell> row) throws Exception {
        config.pipelineId += "_retry";
        config.journal.namespace = config.pipelineId + "_journal";
        if (log == null) config.journal.path = Files.createTempDirectory("rivo-parquet-retry").toString();
        config.prepareLocalDirectory();
        var target = destination("PARQUET", EXPORT, schema, prefix);
        config.targets = List.of(target);
        String fingerprint = config.fingerprint();
        var snapshot = new Journal.SnapshotState();
        snapshot.tableId = table.id;
        snapshot.snapshotId = UUID.randomUUID().toString();
        snapshot.schemaVersion = table.version;
        snapshot.state = "COMPLETE";
        snapshot.nextPart = 1;
        snapshot.rows = 1;
        var part = new Journal.SnapshotPart();
        part.part = 0;
        part.rows = List.of(row);
        try (var journal = new JdbcJournal(config.journalSettings())) {
            journal.initialize(fingerprint, null, config.subscribers());
            var first = journal.claim("interrupted", 60_000, fingerprint);
            var store = new JdbcPublicationStore(journal, target.id, first);
            var interrupted = interruptFinish(store);
            var root = ParquetFiles.directory(EXPORT);
            try (var worker = openSink(target, interrupted, fingerprint)) {
                worker.activate(first.epoch);
                worker.prepare(first.epoch, table);
                worker.beginSnapshot(first.epoch, table, snapshot);
                worker.snapshotPart(first.epoch, table, snapshot.snapshotId, part);
                if (Files.exists(root.resolve(prefix + "__" + table.name + ".parquet")))
                    throw new AssertionError("partial file was visible");
                try {
                    worker.finishSnapshot(first.epoch, table, snapshot);
                    throw new AssertionError("expected interruption before receipt");
                } catch (IllegalStateException failure) {
                    if (!INTERRUPTED.equals(failure.getMessage())) throw failure;
                }
            }
            var path = ParquetFiles.file(root, prefix + "__" + table.name);
            String digest = ParquetFiles.digest(path);
            if (!"BUILDING".equals(store.snapshot(table.id).state)) throw new AssertionError("receipt committed early");
            journal.release(first);
            var recovered = journal.claim("recovered", 60_000, fingerprint);
            var next = new JdbcPublicationStore(journal, target.id, recovered);
            try (var worker = openSink(target, next, fingerprint)) {
                worker.activate(recovered.epoch);
                worker.prepare(recovered.epoch, table);
                worker.beginSnapshot(recovered.epoch, table, snapshot);
                worker.finishSnapshot(recovered.epoch, table, snapshot);
            }
            if (!"COMPLETE".equals(next.snapshot(table.id).state) || !digest.equals(ParquetFiles.digest(path)))
                throw new AssertionError("file publication was not recovered");
            journal.release(recovered);
        }
    }

    private static void upgrade(Path root, String source, String log, String mode) throws Exception {
        boolean seed = "upgrade-seed".equals(mode);
        String job = log == null ? "upgrade_local" : "upgrade_external";
        String prefix = job.replace("_", "");
        var config = config(job, log);
        if (log == null) config.journal.path = root.resolve(job).toString();
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", source);
        config.source.structuredSourceOptions("postgresql").put("publication", job);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", job);
        config.databases = List.of(job);
        config.sourceTables.put(job, List.of("docs"));
        var target = destination("PARQUET", EXPORT, job, prefix);
        config.targets = List.of(target);
        config.validate();
        config.prepareLocalDirectory();
        String fingerprint = config.fingerprint();

        var table = new TableSchema();
        table.id = TableSchema.identity(job, job, "docs");
        table.database = job;
        table.name = "docs";
        table.sourceEngine = "POSTGRESQL";
        var id = new TableSchema.Column();
        id.name = "record_id"; id.type = TableSchema.Type.STRING; id.nullable = false;
        var document = new TableSchema.Column();
        document.name = "document"; document.type = TableSchema.Type.JSON; document.nullable = false;
        table.columns = List.of(id, document);
        table.primaryKey.add(id.name);
        table.validate();
        var snapshot = new Journal.SnapshotState();
        snapshot.tableId = table.id;
        snapshot.snapshotId = UUID.nameUUIDFromBytes(job.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
        snapshot.schemaVersion = table.version;
        snapshot.state = "COMPLETE";
        snapshot.nextPart = 1;
        snapshot.rows = 1;
        var part = new Journal.SnapshotPart();
        part.part = 0;
        part.rows = List.of(List.of(Cell.value("upgrade"), Cell.value(JSON)));
        String file = prefix + "__docs";
        try (var journal = new JdbcJournal(config.journalSettings())) {
            journal.initialize(fingerprint, null, config.subscribers());
            var lease = journal.claim(mode, 60_000, fingerprint);
            try {
                var store = new JdbcPublicationStore(journal, target.id, lease);
                var sinkStore = seed ? interruptFinish(store) : store;
                try (var sink = openSink(target, sinkStore, fingerprint)) {
                    sink.activate(lease.epoch);
                    sink.prepare(lease.epoch, table);
                    var before = sink.beginSnapshot(lease.epoch, table, snapshot);
                    if (before.nextPart != (seed ? 0 : 1)) throw new AssertionError("wrong restart part");
                    if (seed) sink.snapshotPart(lease.epoch, table, snapshot.snapshotId, part);
                    try {
                        sink.finishSnapshot(lease.epoch, table, snapshot);
                        if (seed) throw new AssertionError("expected pending publication receipt");
                    } catch (IllegalStateException interrupted) {
                        if (!seed || !INTERRUPTED.equals(interrupted.getMessage())) throw interrupted;
                    }
                }
                var committed = store.snapshot(table.id);
                if (!snapshot.snapshotId.equals(committed.snapshotId)
                        || !(seed ? "BUILDING" : "COMPLETE").equals(committed.state))
                    throw new AssertionError("did not reuse publication receipt");
                var input = config(job + "_input", log);
                input.source.type = "PARQUET";
                input.source.jdbc = new Config.JdbcSource();
                input.source.jdbc.url = EXPORT;
                input.databases = List.of("parquet");
                input.sourceTables.put("parquet", List.of(file));
                input.targets.add(destination("POSTGRESQL", source, "parquet", "upgrade_read"));
                input.validate();
                try (var adapter = PipelineSources.open(input, "fixture")) {
                    if (adapter.discover().size() != 1) throw new AssertionError("snapshot file missing");
                    System.out.println("PARQUET_UPGRADE_IDENTITY " + job + " " + fingerprint + " "
                            + input.fingerprint() + " " + io.github.rivomesh.cdc.Codec.sha256(io.github.rivomesh.cdc.Codec.encode(adapter.position())) + " " + store.generation()
                            + " " + store.progress() + " " + committed.snapshotId + " "
                            + ParquetFiles.digest(ParquetFiles.file(ParquetFiles.directory(EXPORT), file)));
                }
            } finally { journal.release(lease); }
        }
    }

    private static PublicationStore interruptFinish(PublicationStore store) {
        return (PublicationStore) Proxy.newProxyInstance(PublicationStore.class.getClassLoader(),
                new Class<?>[] {PublicationStore.class}, (proxy, method, args) -> {
                    if ("finish".equals(method.getName())) throw new IllegalStateException(INTERRUPTED);
                    try { return method.invoke(store, args); }
                    catch (InvocationTargetException failure) { throw failure.getCause(); }
                });
    }

    private static SinkAdapter openSink(PipelineConfig.Target target, PublicationStore store, String fingerprint)
            throws Exception {
        var entry = SnapshotFiles.find("PARQUET");
        if (entry != null) return entry.provider().openSink(target.fileSettings(fingerprint), store);
        // Previous runtime artifacts construct the mounted sink directly.
        return (SinkAdapter) Class.forName("io.github.rivomesh.cdc.ParquetSnapshotSink")
                .getConstructor(PipelineConfig.Target.class, PublicationStore.class, String.class)
                .newInstance(target, store, fingerprint);
    }

    private static PipelineConfig config(String id, String log) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = id;
        config.nodeId = "fixture";
        config.source.clusterId = id;
        config.source.topology = "SINGLE";
        config.source.username = "postgres";
        config.source.password = PASS;
        config.chunkSize = 1;
        config.journal.namespace = id + "_journal";
        if (log == null) config.journal.path = Files.createTempDirectory("rivo-parquet-log").toString();
        else {
            config.journal.mode = "EXTERNAL";
            config.journal.url = log;
            config.journal.username = "postgres";
            config.journal.password = PASS;
        }
        return config;
    }

    private static PipelineConfig.Target destination(String type, String url, String source, String target) {
        var out = new PipelineConfig.Target();
        out.id = "target";
        out.setProductId(type);
        out.url = url;
        out.username = "postgres";
        out.password = PASS;
        out.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        out.mappings.put(source, target);
        return out;
    }

    private static void verifyInvalidMapping(PipelineConfig config) {
        var target = config.targets.getFirst();
        var mappings = target.mappings;
        target.mappings = new java.util.HashMap<>(mappings);
        target.mappings.replaceAll((key, value) -> null);
        try {
            config.validate();
            throw new AssertionError("Expected invalid file target prefix");
        } catch (IllegalArgumentException expected) {
            if (!"PARQUET_TARGET_PREFIX_REQUIRED".equals(expected.getMessage())) throw expected;
        } finally {
            target.mappings = mappings;
        }
    }

    private static void check(PipelineConfig config) throws Exception {
        config.validate();
        var preflight = PipelineEngine.check(config);
        if ("PARQUET".equals(config.targets.getFirst().productId())) {
            var tables = Model.JSON.valueToTree(preflight.get("projectionPreview")).path("tables");
            if (tables.isEmpty()) throw new AssertionError("Expected a legacy file projection");
            for (var table : tables) {
                for (var column : table.path("columns")) {
                    if (!"Parquet UTF8".equals(column.path("targetType").asText()))
                        throw new AssertionError(column);
                }
            }
        }
        var preview = PipelineEngine.previewProjection(config, true);
        if (!(preview.get("wizardChecks") instanceof List<?> checks) || checks.toString().contains("state=BLOCKED"))
            throw new AssertionError(preview);
    }

    private static void run(PipelineConfig config) throws Exception {
        try (var worker = new PipelineEngine(config)) { worker.run(); }
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            if (!journal.snapshotPipelineComplete(config.fingerprint(), config.subscribers()))
                throw new AssertionError("file snapshot did not complete");
        }
    }

    private static String key() { return "pq_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8); }
    private static Connection pg(String url) throws Exception {
        return JdbcConnections.open("org.postgresql.Driver", url, "postgres", PASS);
    }
}

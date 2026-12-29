package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.OpenSearchHttp;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.TableSchema;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Run with disposable OpenSearch 2.19.3 and PostgreSQL 17.12 (source, target and journal databases). */
public final class OpenSearchSnapshotNative {
    private static final boolean ELASTIC = Boolean.getBoolean("fixture.elastic");
    private static final String PRODUCT = ELASTIC ? "ELASTICSEARCH" : "OPENSEARCH";
    private static final String VERSION = ELASTIC ? "8.17.4" : "2.19.3";
    private static final String PASSWORD = "rivoOpenSearchFixture";
    private static final Map<String, Object> PAYLOAD = Map.of("title", "中文 \" title", "enabled", true, "labels", List.of("a", "b"));
    private static final int DOCUMENTS = 37;
    private static final String INTERRUPTED = "FIXTURE_INTERRUPTED";

    public static void main(String[] args) throws Exception {
        var server = new OpenSearchHttp(args[0], null, null, ELASTIC);
        if (!VERSION.equals(server.cluster().version())) throw new AssertionError("incorrect fixture server");
        String phase = args[4];
        if (!Set.of("legacy", "resume", "normal").contains(phase)) throw new IllegalArgumentException("unknown fixture phase");
        Path state = Path.of(args[5]);
        String runId = args[6];
        for (String log : new String[] {null, args[3]}) {
            String storage = log == null ? "local" : "external";
            String id = "os_" + runId + "_" + (log == null ? "l" : "e");
            if ("normal".equals(phase)) {
                source(args[0], server, args[2], log, id + "_newsrc", state, phase);
                incremental(args[0],server,args[2],log,id+"_delta",state);
                sink(args[0], server, args[1], log, id + "_normal", state);
            } else {
                source(args[0], server, args[2], log, id + "_src", state, phase);
                targetUpgrade(args[0], server, log, id + "_part", state, phase, "part");
                targetUpgrade(args[0], server, log, id + "_seal", state, phase, "finish");
            }
            System.out.println(PRODUCT+"_NATIVE_" + phase.toUpperCase(java.util.Locale.ROOT)
                    + "_" + storage.toUpperCase(java.util.Locale.ROOT) + "_VERIFIED");
        }
    }

    private static void source(String endpoint, OpenSearchHttp server, String pgTarget, String log,
                               String namespace, Path state, String phase) throws Exception {
        String index = namespace + "_docs";
        if (!"resume".equals(phase)) seedIndex(server, index);
        var config = newConfig(namespace, log, state);
        config.source.type = PRODUCT;
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = endpoint;
        config.source.expectedVersion = VERSION;
        config.databases = List.of("indices");
        config.sourceTables.put("indices", List.of(index));
        var target = target("POSTGRESQL", pgTarget, "indices", namespace);
        target.username = "postgres";
        target.password = PASSWORD;
        target.metadataSchema = namespace + "_meta";
        config.targets.add(target);
        config.validate();
        PipelineEngine.check(config);
        verifyDraft(config);
        if ("normal".equals(phase)) {
            verifySourceRows(config, pgTarget, namespace, index);
            return;
        }
        String tableId;
        String position;
        try (var adapter = PipelineSources.open(config, null)) {
            tableId = adapter.discover().getFirst().id;
            position = Codec.encode(adapter.position());
        }
        var retained = state.resolve(namespace + ".properties");
        if ("legacy".equals(phase)) {
            var captured = new AtomicBoolean();
            try (var worker = new PipelineEngine(config, (journal, lease) -> {
                var snapshot = journal.snapshot("source", tableId);
                if (snapshot != null && "COMPLETE".equals(snapshot.state)) {
                    if (snapshot.rows != DOCUMENTS) throw new AssertionError("incomplete scroll");
                    writeProof(retained, Map.of("fingerprint", config.fingerprint(), "generation", (String) journal.status().get("generation"),
                            "position", position, "table", tableId, "snapshot", snapshot.snapshotId,
                            "parts", Integer.toString(snapshot.nextPart), "baseline", Codec.encode(snapshot.baseline)));
                    captured.set(true);
                    throw new InterruptedException(INTERRUPTED);
                }
            })) {
                try { worker.run(); }
                catch (InterruptedException expected) { }
            }
            if (!captured.get()) throw new AssertionError("missing durable snapshot");
            server.json("DELETE", "/" + index + "/_doc/doc-0?refresh=true", null);
            return;
        }

        var proof = readProof(retained);
        equal(proof, "fingerprint", config.fingerprint());
        equal(proof, "table", tableId);
        equal(proof, "position", position);
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            var snapshot = journal.snapshot("source", tableId);
            equal(proof, "generation", (String) journal.status().get("generation"));
            equal(proof, "snapshot", snapshot.snapshotId);
            equal(proof, "parts", Integer.toString(snapshot.nextPart));
            equal(proof, "baseline", Codec.encode(snapshot.baseline));
            if (!"COMPLETE".equals(snapshot.state) || snapshot.rows != DOCUMENTS)
                throw new AssertionError("original durable cut missing during upgrade");
        }
        verifySourceRows(config, pgTarget, namespace, index);
    }

    private static void verifySourceRows(PipelineConfig config, String pgTarget, String namespace, String index) throws Exception {
        run(config);
        run(config);
        try (var connection = pg(pgTarget); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT count(*),count(*) FILTER (WHERE doc_id='doc-0'"
                     + " AND document->>'title' IS NOT NULL) FROM " + namespace + "." + index)) {
            if (!rows.next() || rows.getLong(1) != DOCUMENTS || rows.getLong(2) != 1)
                throw new AssertionError("resumed snapshot lost its original index cut");
        }
    }

    private static void incremental(String endpoint,OpenSearchHttp server,String pgTarget,String log,
                                    String namespace,Path state)throws Exception{
        String index=namespace+"_base";
        seedIndex(server,index);
        var config=newConfig(namespace,log,state);
        config.source.type=PRODUCT;
        config.source.jdbc=new Config.JdbcSource();
        config.source.jdbc.url=endpoint;
        config.source.expectedVersion=VERSION;
        config.databases=List.of("indices");
        config.sourceTables.put("indices",List.of(index));
        var dest=target("POSTGRESQL",pgTarget,"indices",namespace);
        dest.username="postgres";
        dest.password=PASSWORD;
        dest.metadataSchema=namespace+"_meta";
        dest.syncMode=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
        config.targets.add(dest);
        String tableId=TableSchema.identity(config.source.clusterId,
                server.json("GET","/"+index,null).path(index).at("/settings/index/uuid").asText(),index);
        String feed="/rm_feed_"+index;
        server.json("PUT",feed,Map.of("settings",Map.of("number_of_replicas",0)));
        String path=feed+"/_doc/";
        var inserted=Map.of("id","extra","document",Map.of("title","first"));
        var updated=Map.of("id","extra","document",Map.of("title","changed"));
        for(int step=1;step<=3;step++){
            var change=switch(step){
                case 1 -> Map.of("op","I","after",inserted);
                case 2 -> Map.of("op","U","before",inserted,"after",updated);
                default -> Map.of("op","D","before",updated);
            };
            server.json("PUT",path+"run-"+step+"?op_type=create",Map.of("tableId",tableId,"changes",List.of(change)));
            server.json("PUT",path+"head",Map.of("tableId",tableId,"sequence",step,"epoch","run"));
            config.validate();
            try(var db=pg(pgTarget);var statement=db.createStatement();var worker=new PipelineEngine(config)){
                var result=new java.util.concurrent.FutureTask<Void>(()->{worker.run();return null;});
                var thread=Thread.ofPlatform().daemon().start(result);
                boolean matched=false;
                try{
                    for(int attempt=0;attempt<150&&!matched;attempt++){
                        if(result.isDone()){result.get();throw new AssertionError("unexpected worker exit");}
                        Thread.sleep(100);
                        try(var rs=statement.executeQuery("SELECT count(*),max(document->>'title') FILTER (WHERE doc_id='extra') FROM "+namespace+"."+index)){
                            matched=rs.next()&&rs.getInt(1)==DOCUMENTS+(step==3?0:1)
                                    &&java.util.Objects.equals(rs.getString(2),step==3?null:step==1?"first":"changed");
                        }catch(java.sql.SQLException e){if(!"42P01".equals(e.getSQLState()))throw e;}
                    }
                }finally{worker.requestStop();}
                result.get(20,java.util.concurrent.TimeUnit.SECONDS);
                if(!matched)throw new AssertionError("missing change "+step);
            }
        }
        System.out.println(PRODUCT+" full, published I/U/D and restart verified by PostgreSQL readback");
    }

    private static void seedIndex(OpenSearchHttp server, String index) throws Exception {
        server.json("PUT", "/" + index, Map.of("settings", Map.of("number_of_shards", 2, "number_of_replicas", 0)));
        var bulk = new StringBuilder();
        for (int number = 0; number < DOCUMENTS; number++) {
            bulk.append(Codec.encode(Map.of("create", Map.of("_index", index, "_id", "doc-" + number)))).append('\n');
            bulk.append(Codec.encode(PAYLOAD)).append('\n');
        }
        if (server.bulk("/_bulk?refresh=true", bulk.toString()).path("errors").asBoolean(true))
            throw new AssertionError("index seed failed");
    }

    private static void sink(String endpoint, OpenSearchHttp server, String pgSource, String log,
                             String namespace, Path state) throws Exception {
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
        var config = newConfig(namespace, log, state);
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.username = "postgres";
        config.source.password = PASSWORD;
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", pgSource);
        config.source.structuredSourceOptions("postgresql").put("publication", namespace);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", namespace);
        config.databases = List.of(namespace);
        config.sourceTables.put(namespace, List.of("documents"));
        config.targets.add(target(PRODUCT, endpoint, namespace, prefix));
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
    }

    private static void targetUpgrade(String endpoint, OpenSearchHttp server, String log, String namespace,
                                      Path state, String phase, String boundary) throws Exception {
        String prefix = namespace.replace("_", "");
        String alias = prefix + "__retry";
        var config = newConfig(namespace, log, state);
        var target = target(PRODUCT, endpoint, namespace, prefix);
        config.targets = List.of(target);
        config.prepareLocalDirectory();
        var table = new TableSchema();
        table.id = TableSchema.identity(namespace, "", "retry");
        table.database = namespace;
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
        var retained = state.resolve(namespace + ".properties");
        boolean legacy = "legacy".equals(phase);
        var proof = legacy ? new Properties() : readProof(retained);
        var snapshot = new Journal.SnapshotState();
        snapshot.tableId = table.id;
        snapshot.snapshotId = legacy ? UUID.randomUUID().toString() : proof.getProperty("snapshot");
        snapshot.schemaVersion = table.version;
        snapshot.state = "COMPLETE";
        snapshot.nextPart = 1;
        snapshot.rows = 1;
        var part = new Journal.SnapshotPart();
        part.part = 0;
        part.rows = List.of(List.of(Cell.value("r1"), Cell.value(Codec.encode(PAYLOAD))));
        try (var journal = new JdbcJournal(config.journalSettings())) {
            String fingerprint = config.fingerprint();
            if (legacy) journal.initialize(fingerprint, null, config.subscribers());
            else equal(proof, "fingerprint", fingerprint);
            var lease = journal.claim(phase, 60_000, fingerprint);
            try {
                var store = new JdbcPublicationStore(journal, target.id, lease);
                boolean partPending = "part".equals(boundary);
                try (var worker = nativeSink(target, legacy ? failAt(store, boundary) : store, fingerprint)) {
                    worker.activate(lease.epoch);
                    worker.prepare(lease.epoch, table);
                    var checkpoint = worker.beginSnapshot(lease.epoch, table, snapshot);
                    if (legacy) {
                        if (partPending) interrupt(() -> worker.snapshotPart(lease.epoch, table, snapshot.snapshotId, part));
                        else {
                            worker.snapshotPart(lease.epoch, table, snapshot.snapshotId, part);
                            interrupt(() -> worker.finishSnapshot(lease.epoch, table, snapshot));
                        }
                        observedNative(server, prefix, alias, partPending, proof, true);
                        var pending = store.snapshot(table.id);
                        if (!"BUILDING".equals(pending.state) || pending.nextPart != (partPending ? 0 : 1))
                            throw new AssertionError("publication or checkpoint out of order");
                        proof.setProperty("fingerprint", fingerprint);
                        proof.setProperty("generation", store.generation());
                        proof.setProperty("progress", store.progress());
                        proof.setProperty("snapshot", snapshot.snapshotId);
                        writeProof(retained, proof);
                    } else {
                        equal(proof, "generation", store.generation());
                        equal(proof, "progress", store.progress());
                        if (!"BUILDING".equals(checkpoint.state) || checkpoint.nextPart != (partPending ? 0 : 1))
                            throw new AssertionError("original target receipt was lost");
                        observedNative(server, prefix, alias, partPending, proof, false);
                        if (partPending) worker.snapshotPart(lease.epoch, table, snapshot.snapshotId, part);
                        worker.finishSnapshot(lease.epoch, table, snapshot);
                        observedNative(server, prefix, alias, false, proof, false);
                        if (!"COMPLETE".equals(store.snapshot(table.id).state))
                            throw new AssertionError("seal recovery failed");
                    }
                }
            } finally {
                journal.release(lease);
            }
        }
    }

    private static void observedNative(OpenSearchHttp server, String prefix, String alias, boolean hidden,
                                       Properties proof, boolean legacy) throws Exception {
        var response = server.json("GET", "/rivo-os-" + prefix + "-*", null);
        var names = response.fieldNames();
        String physical = null;
        while (names.hasNext()) {
            String name = names.next();
            if (!name.endsWith("-receipts")) {
                if (physical != null) throw new AssertionError("multiple staged indexes");
                physical = name;
            }
        }
        if (physical == null) throw new AssertionError("staged index absent");
        String uuid = response.path(physical).path("settings").path("index").path("uuid").asText();
        if (legacy) {
            proof.setProperty("physical", physical);
            proof.setProperty("physicalUuid", uuid);
        } else {
            equal(proof, "physical", physical);
            equal(proof, "physicalUuid", uuid);
        }
        String receipts = "rivo-os-" + prefix + "-receipts";
        server.json("POST", "/" + receipts + "/_refresh", null);
        var page = server.json("POST", "/" + receipts + "/_search", Map.of("size", 8, "track_total_hits", true));
        OpenSearchHttp.completeSearch(page);
        var nativeReceipts = new java.util.TreeMap<String, String>();
        for (var receipt : page.path("hits").path("hits"))
            nativeReceipts.put(receipt.path("_id").asText(), receipt.path("_source").path("value").asText());
        if (nativeReceipts.size() != (hidden ? 2 : 3))
            throw new AssertionError("missing or duplicate native receipts");
        if (legacy) {
            for (var entry : nativeReceipts.entrySet()) proof.setProperty("receipt." + entry.getKey(), entry.getValue());
        } else {
            for (String property : proof.stringPropertyNames()) {
                if (property.startsWith("receipt.")) equal(proof, property, nativeReceipts.get(property.substring(8)));
            }
        }
        var document = server.json("GET", "/" + physical + "/_doc/r1", null);
        if (!document.path("_source").equals(Codec.JSON.valueToTree(PAYLOAD)))
            throw new AssertionError("native part missing or content changed");
        var visible = server.request("GET", "/_alias/" + alias, null, 200, 404);
        if (hidden) {
            if (visible.status() != 404) throw new AssertionError("partial publication became visible");
        } else if (visible.status() != 200 || !visible.body().path(physical).path("aliases").has(alias)
                || server.json("GET", "/" + alias + "/_count", null).path("count").asInt() != 1) {
            throw new AssertionError("published alias did not preserve the staged index and exact rows");
        }
    }

    // The same bytecode uses the predecessor's direct constructor and the candidate's registered provider.
    @SuppressWarnings({"rawtypes", "unchecked"})
    private static SinkAdapter nativeSink(PipelineConfig.Target target, PublicationStore store, String fingerprint) throws Exception {
        Class<?> spi;
        try {
            spi = Class.forName("io.github.rivomesh.api.NativeSnapshotProvider");
        } catch (ClassNotFoundException legacy) {
            return (SinkAdapter) Class.forName("io.github.rivomesh.cdc.OpenSearchSnapshotSink")
                    .getConstructor(PipelineConfig.Target.class, PublicationStore.class, String.class)
                    .newInstance(target, store, fingerprint);
        }
        var loginType = Class.forName(spi.getName() + "$Login");
        var accessType = Class.forName(spi.getName() + "$JdbcAccess");
        var login = loginType.getConstructor(String.class, String.class, String.class, accessType)
                .newInstance(target.url, target.username, target.password, null);
        var settingsType = Class.forName(spi.getName() + "$SinkSettings");
        var settings = settingsType.getConstructor(loginType, String.class, String.class, String.class, Map.class, Map.class)
                .newInstance(login, target.id, fingerprint, target.metadataSchema, target.mappings, Map.of());
        for (var provider : ServiceLoader.load((Class) spi)) {
            var profile = spi.getMethod("profile").invoke(provider);
            if (PRODUCT.equals(profile.getClass().getMethod("product").invoke(profile)))
                return (SinkAdapter) spi.getMethod("openSink", settingsType, PublicationStore.class).invoke(provider, settings, store);
        }
        throw new AssertionError("OpenSearch provider missing");
    }

    private static Properties readProof(Path source) throws Exception {
        var proof = new Properties();
        try (var input = Files.newInputStream(source)) { proof.load(input); }
        return proof;
    }

    private static void writeProof(Path path, Map<String, String> entries) throws Exception {
        var proof = new Properties();
        proof.putAll(entries);
        writeProof(path, proof);
    }

    private static void writeProof(Path path, Properties entries) throws Exception {
        try (var output = Files.newOutputStream(path)) { entries.store(output, null); }
    }

    private static void equal(Properties proof, String name, String actual) {
        if (actual == null || !actual.equals(proof.getProperty(name)))
            throw new AssertionError("old-to-new " + name + " changed");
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

    private static PipelineConfig newConfig(String id, String log, Path state) {
        var config = new PipelineConfig();
        config.pipelineId = id;
        config.nodeId = "fixture";
        config.source.clusterId = id;
        config.source.topology = "SINGLE";
        config.chunkSize = 5;

        config.journal.namespace = config.pipelineId + "_log";
        if (log == null) config.journal.path = state.resolve(id + "-journal").toString();
        else {
            config.journal.mode = "EXTERNAL";
            config.journal.url = log;
            config.journal.username = "postgres";
            config.journal.password = PASSWORD;
        }
        return config;
    }

    private static PipelineConfig.Target target(String product, String url, String source, String target) {
        var settings = new PipelineConfig.Target();
        settings.id = "target";
        settings.setProductId(product);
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

package io.github.rivomesh;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.JdbcPublicationStore;
import io.github.rivomesh.cdc.SnapshotDispatcher;
import io.github.rivomesh.cdc.SubscriberFailure;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Run only against disposable Apache AGE 1.6.0/PostgreSQL 16 and PostgreSQL 17 databases. */
public final class ApacheAgeSnapshotNative {
    private static final String PASSWORD_ENV = "RIVOMESH_AGE_FIXTURE_PASSWORD";
    private static final String PASS = System.getenv().getOrDefault(PASSWORD_ENV, "rivoOpenSearchFixture");
    private static final String INTERRUPTED_ACK = "age_fixture_no_complete";

    private record NativeReceipt(String owner, String instance, String graphId, String seal) {}
    private record Cut(String tableId, String snapshotId, SourcePosition baseline, String generation, String fingerprint,
                       NativeReceipt receipt, String publicationIdentity) {}

    public static void main(String[] args) throws Exception {
        if (args.length == 6) {
            Path output = Path.of(args[5]);
            if ("retain".equals(args[4])) retain(args[0], args[1], args[2], args[3], output);
            else if ("resume".equals(args[4])) resume(output);
            else throw new IllegalArgumentException("Unknown Apache AGE fixture action");
            return;
        }
        for (String journal : new String[] {null, args[3]}) {
            source(args[0], args[2], journal);
            sink(args[1], args[0], journal);
        }
        System.out.println("AGE_NATIVE_VERTEX_EDGE_BOTH_DIRECTIONS_AND_JOURNAL_RECOVERY_VERIFIED");
    }

    private static PipelineConfig sourceFixture(String age, String target, String journal) throws Exception {
        String graph = key(), ns = key();
        try (var db = age(age); var sql = db.createStatement()) {
            sql.execute("SELECT ag_catalog.create_graph('" + graph + "')");
            sql.execute("SELECT * FROM ag_catalog.cypher('" + graph + "', $$ CREATE (:Person {name:'王'})"
                    + "-[:KNOWS {weight:2}]->(:Named {name:'B'}) $$) AS (none ag_catalog.agtype)");
        }
        var config = config(ns, journal);
        config.source.type = "APACHE_AGE";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = age;
        config.databases = List.of(graph);
        config.sourceTables.put(graph, List.of("graph_entities"));
        var sink = target("POSTGRESQL", target, graph, ns);
        sink.metadataSchema = ns + "_meta";
        config.targets.add(sink);
        return config;
    }

    private static void source(String age, String target, String journal) throws Exception {
        var config = sourceFixture(age, target, journal);
        check(config);
        retainCapture(config);
        run(config);
        run(config);
        verifyRelationalGraph(config);
    }

    private static Cut retainCapture(PipelineConfig config) throws Exception {
        String tableId;
        try (var source = PipelineSources.open(config, "fixture")) { tableId = source.discover().getFirst().id; }
        var stopped = new AtomicBoolean();
        try (var worker = new PipelineEngine(config, (log, lease) -> {
            var snapshot = log.snapshot("source", tableId);
            if (snapshot != null && "COMPLETE".equals(snapshot.state)) {
                if (snapshot.rows != 3) throw new AssertionError("wrong snapshot count");
                stopped.set(true);
                throw new InterruptedException("durable graph snapshot interruption");
            }
        })) {
            try { worker.run(); }
            catch (InterruptedException expected) { }
        }
        if (!stopped.get()) throw new AssertionError("graph capture interruption missing");
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            var snapshot = journal.snapshot("source", tableId);
            return new Cut(tableId, snapshot.snapshotId, snapshot.baseline, (String) journal.status().get("generation"),
                    config.fingerprint(), null, null);
        }
    }

    private static void verifyRelationalGraph(PipelineConfig config) throws Exception {
        var target = config.targets.getFirst();
        String graph = config.databases.getFirst(), scope = Sql.pg(target.mappings.get(graph));
        String relation = scope + ".graph_entities";
        List<String> expected;
        try (var db = age(config.source.jdbc.url); var query = db.createStatement();
             var row = query.executeQuery("SELECT start_id::text,end_id::text,id::text FROM " + Sql.pg(graph) + "." + Sql.pg("KNOWS"))) {
            if (!row.next()) throw new AssertionError("source edge missing");
            expected = List.of(row.getString(1), row.getString(2), row.getString(3));
            if (row.next()) throw new AssertionError("source edge duplicated");
        }
        try (var db = pg(target.url); var sql = db.createStatement();
             var rows = sql.executeQuery("SELECT a.properties->>'name',b.properties->>'name',r.properties->>'weight',a.entity_id,b.entity_id,r.entity_id"
                     + " FROM " + relation + " r JOIN " + relation + " a ON a.entity_id=r.start_id JOIN "
                     + relation + " b ON b.entity_id=r.end_id WHERE r.kind='e' AND r.label='KNOWS'")) {
            if (!rows.next() || !"王".equals(rows.getString(1)) || !"B".equals(rows.getString(2))
                    || !"2".equals(rows.getString(3))
                    || !expected.equals(List.of(rows.getString(4), rows.getString(5), rows.getString(6))) || rows.next())
                throw new AssertionError("graph native IDs, endpoints or attributes changed");
        }
    }

    private static PipelineConfig sinkFixture(String pgSource, String age, String journal) throws Exception {
        String ns = key(), graph = key();
        String table = ns + ".graph_entities";
        try (var db = pg(pgSource); var query = db.createStatement()) {
            query.execute("CREATE SCHEMA " + ns);
            query.execute("CREATE TABLE " + table + " (entity_id text PRIMARY KEY, kind text NOT NULL,"
                    + " label text NOT NULL, start_id text, end_id text, properties jsonb NOT NULL)");
            query.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
            query.execute("CREATE PUBLICATION " + ns + " FOR TABLE " + table);
            query.execute("INSERT INTO " + table + " VALUES ('a','v','Person',null,null,'{\"name\":\"王\"}'),"
                    + "('b','v','Other',null,null,'{\"name\":\"B\"}'),('r','e','KNOWS','a','b','{\"weight\":2}')");
        }
        var config = config(ns, journal);
        config.source.type = "POSTGRESQL";
        config.source.database = "source";
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", pgSource);
        config.source.structuredSourceOptions("postgresql").put("publication", ns);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", ns);
        config.databases = List.of(ns);
        config.sourceTables.put(ns, List.of("graph_entities"));
        config.targets.add(target("APACHE_AGE", age, ns, graph));
        return config;
    }

    private static void sink(String pgSource, String age, String journal) throws Exception {
        var config = sinkFixture(pgSource, age, journal);
        check(config);
        run(config);
        run(config);
        verifyNativeGraph(config);
    }

    private static void verifyNativeGraph(PipelineConfig config) throws Exception {
        var target = config.targets.getFirst();
        String graph = target.mappings.get(config.databases.getFirst());
        try (var db = age(target.url); var query = db.createStatement();
             var rows = query.executeQuery("SELECT a::text,b::text,w::text FROM (SELECT "
                     + "start_name AS a,end_name AS b,weight AS w FROM ag_catalog.cypher('" + graph
                     + "', $$ MATCH (a:Person)-[r:KNOWS]->(b:Other) RETURN a.name,b.name,r.weight $$)"
                     + " AS (start_name ag_catalog.agtype,end_name ag_catalog.agtype,weight ag_catalog.agtype)) s")) {
            if (!rows.next() || !"王".equals(rows.getString(1)) || !"B".equals(rows.getString(2))
                    || !rows.getString(3).equals("2") || rows.next()) throw new AssertionError("native graph projection mismatch");
        }
    }

    private static void retain(String age, String pgSource, String pgTarget, String journal, Path output) throws Exception {
        for (String store : new String[]{null, journal}) {
            String mode = store == null ? "local" : "external";
            var capture = sourceFixture(age, pgTarget, store);
            check(capture);
            save(output, "source-" + mode, capture, retainCapture(capture));

            var publish = sinkFixture(pgSource, age, store);
            check(publish);
            save(output, "sink-" + mode, publish, retainUnacknowledgedNativeGraph(publish));
        }
        System.out.println("AGE_PREVIOUS_WORKERS_LEFT_RETAINED_SOURCE_CUT_AND_NATIVE_GRAPH_RECEIPTS");
    }

    private static Cut retainUnacknowledgedNativeGraph(PipelineConfig config) throws Exception {
        var cut = retainCapture(config);
        var target = config.targets.getFirst();
        changeJournalConstraint(config, true);
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            var lease = journal.claim("age-fixture-original-publication", config.leaseMillis);
            try (var sink = PipelineSinks.open(config, target, cut.generation(), journal, lease, 0)) {
                var snapshot = journal.snapshot("source", cut.tableId());
                try {
                    SnapshotDispatcher.prepare(journal, lease, sink, journal.schemas(),
                            Map.of(cut.tableId(), snapshot), () -> {}, new SubscriberFailure());
                    throw new AssertionError("expected interruption after the target graph committed");
                } catch (SQLException signal) {
                    if (!List.of("23513", "23514").contains(signal.getSQLState())) throw signal;
                }
            } finally { journal.release(lease); }
            var store = new JdbcPublicationStore(journal, target.id, null);
            var checkpoint = store.snapshot(cut.tableId());
            if (!"BUILDING".equals(checkpoint.state) || checkpoint.rows != 3 || store.progress() == null)
                throw new AssertionError("target committed graph but journal progress was not held");
            verifyNativeGraph(config);
            return new Cut(cut.tableId(), cut.snapshotId(), cut.baseline(), cut.generation(), cut.fingerprint(),
                    readNativeReceipt(config), store.progress());
        }
    }

    private static void changeJournalConstraint(PipelineConfig config, boolean install) throws Exception {
        var settings = config.existingJournalSettings();
        String table = Sql.pg(settings.namespace) + "." + Sql.pg("rm_publication_snapshot");
        String action = install ? " ADD CONSTRAINT " + INTERRUPTED_ACK + " CHECK (run_state<>'COMPLETE')"
                : " DROP CONSTRAINT " + INTERRUPTED_ACK;
        try (var connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
             var query = connection.createStatement()) {
            query.execute("ALTER TABLE " + table + action);
        }
    }

    private static NativeReceipt readNativeReceipt(PipelineConfig config) throws Exception {
        var target = config.targets.getFirst();
        String graph = target.mappings.get(config.databases.getFirst());
        try (var db = age(target.url); var query = db.createStatement();
             var row = query.executeQuery("SELECT owner,instance,graph_id,seal FROM "
                     + Sql.pg("rivo_age_" + graph) + ".ownership")) {
            if (!row.next()) throw new AssertionError("native graph receipt missing");
            var receipt = new NativeReceipt(row.getString(1), row.getString(2), row.getString(3), row.getString(4));
            if (receipt.graphId() == null || receipt.seal() == null || row.next())
                throw new AssertionError("native graph receipt invalid");
            return receipt;
        }
    }

    private static void save(Path output, String label, PipelineConfig config, Cut cut) throws Exception {
        ObjectNode data = Codec.JSON.valueToTree(config);
        String password = "$" + "{" + PASSWORD_ENV + "}";
        ((ObjectNode) data.path("source")).put("password", password);
        ((ObjectNode) data.path("targets").get(0)).put("password", password);
        if ("EXTERNAL".equals(config.journal.mode)) ((ObjectNode) data.path("journal")).put("password", password);
        Files.writeString(output.resolve(label + ".json"), Codec.encode(data));
        Files.writeString(output.resolve(label + "-cut.json"), Codec.encode(cut));
    }

    private static void resume(Path output) throws Exception {
        for (String mode : List.of("local", "external")) {
            for (String role : List.of("source", "sink")) {
                String label = role + "-" + mode;
                var config = PipelineConfig.load(output.resolve(label + ".json"));
                var cut = Codec.decode(Files.readString(output.resolve(label + "-cut.json")), Cut.class);
                check(config);
                verifyCut(config, cut, false);
                try (var source = PipelineSources.open(config, cut.generation())) {
                    if (!source.discover().getFirst().id.equals(cut.tableId()))
                        throw new AssertionError("source table identity changed after provider migration");
                    if ("source".equals(role) && !source.position().equals(cut.baseline()))
                        throw new AssertionError("Apache AGE native graph position changed after migration");
                }
                if ("sink".equals(role)) {
                    if (!cut.receipt().equals(readNativeReceipt(config)))
                        throw new AssertionError("retained native graph receipt changed");
                    changeJournalConstraint(config, false);
                }
                run(config);
                run(config);
                verifyCut(config, cut, true);
                if ("source".equals(role)) verifyRelationalGraph(config);
                else {
                    verifyNativeGraph(config);
                    if (!cut.receipt().equals(readNativeReceipt(config)))
                        throw new AssertionError("native graph was recreated instead of resuming its receipt");
                }
            }
        }
        System.out.println("AGE_CROSS_ARTIFACT_RETAINED_SOURCE_AND_TARGET_RECEIPTS_VERIFIED");
    }

    private static void verifyCut(PipelineConfig config, Cut cut, boolean complete) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            journal.verifyIdentity(cut.fingerprint(), config.subscribers());
            var snapshot = journal.snapshot("source", cut.tableId());
            if (!cut.fingerprint().equals(config.fingerprint()) || !cut.snapshotId().equals(snapshot.snapshotId)
                    || !cut.baseline().equals(snapshot.baseline) || !cut.generation().equals(journal.status().get("generation"))
                    || journal.snapshotPipelineComplete(config.fingerprint(), config.subscribers()) != complete)
                throw new AssertionError("journal fingerprint, generation, or source snapshot changed");
            if (cut.publicationIdentity() != null) {
                var store = new JdbcPublicationStore(journal, config.targets.getFirst().id, null);
                var checkpoint = store.snapshot(cut.tableId());
                String expected = complete ? "COMPLETE" : "BUILDING";
                if (!cut.publicationIdentity().equals(store.progress()) || !cut.snapshotId().equals(checkpoint.snapshotId)
                        || !expected.equals(checkpoint.state) || checkpoint.rows != 3)
                    throw new AssertionError("journal target receipt changed");
            }
        }
    }

    private static PipelineConfig config(String id, String journal) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = id;
        config.nodeId = "fixture";
        config.source.clusterId = id;
        config.source.topology = "SINGLE";
        config.source.username = "postgres";
        config.source.password = PASS;
        config.chunkSize = 1;
        config.journal.namespace = id + "_journal";
        if (journal == null) config.journal.path = Files.createTempDirectory("rivo-age-log").toString();
        else {
            config.journal.mode = "EXTERNAL";
            config.journal.url = journal;
            config.journal.username = "postgres";
            config.journal.password = PASS;
        }
        return config;
    }

    private static PipelineConfig.Target target(String type, String url, String sourceScope, String targetScope) {
        var target = new PipelineConfig.Target();
        target.id = "target";
        target.setProductId(type);
        target.url = url;
        target.username = "postgres";
        target.password = PASS;
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        target.mappings.put(sourceScope, targetScope);
        return target;
    }

    private static void check(PipelineConfig config) throws Exception {
        config.validate();
        PipelineEngine.check(config);
        var preview = PipelineEngine.previewProjection(config, true);
        if (!(preview.get("wizardChecks") instanceof List<?> checks) || checks.toString().contains("state=BLOCKED"))
            throw new AssertionError(preview);
    }

    private static void run(PipelineConfig config) throws Exception {
        try (var worker = new PipelineEngine(config)) { worker.run(); }
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            if (!journal.snapshotPipelineComplete(config.fingerprint(), config.subscribers()))
                throw new AssertionError("graph snapshot did not reach completion");
        }
    }

    private static String key() { return "gr_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8); }
    private static Connection age(String url) throws Exception {
        var db = pg(url);
        try (var query = db.createStatement()) {
            query.execute("LOAD 'age'");
            query.execute("SET search_path = pg_catalog, ag_catalog, public");
            return db;
        } catch (Exception failure) {
            try { db.close(); } catch (Exception close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private static Connection pg(String url) throws Exception {
        return JdbcConnections.open("org.postgresql.Driver", url, "postgres", PASS);
    }
}

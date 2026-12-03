package io.github.rivomesh;

import io.github.rivomesh.cdc.ApacheAgeJdbc;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.TargetProduct;

import java.nio.file.Files;
import java.sql.Connection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Run only against disposable Apache AGE 1.6.0/PostgreSQL 16 and PostgreSQL 17 databases. */
public final class ApacheAgeSnapshotNative {
    private static final String PASS = "rivoOpenSearchFixture";

    public static void main(String[] args) throws Exception {
        for (String journal : new String[] {null, args[3]}) {
            source(args[0], args[2], journal);
            sink(args[1], args[0], journal);
        }
        System.out.println("AGE_NATIVE_VERTEX_EDGE_BOTH_DIRECTIONS_AND_JOURNAL_RECOVERY_VERIFIED");
    }

    private static void source(String age, String target, String journal) throws Exception {
        String graph = key(), ns = key();
        try (var db = ApacheAgeJdbc.open(age, "postgres", PASS); var sql = db.createStatement()) {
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
        var sink = target(TargetProduct.POSTGRESQL, target, graph, ns);
        sink.metadataSchema = ns + "_meta";
        config.targets.add(sink);
        check(config);
        String tableId;
        try (var source = new ApacheAgeSnapshotSource(config)) { tableId = source.discover().getFirst().id; }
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
        run(config);
        run(config);
        try (var db = pg(target); var sql = db.createStatement();
             var rows = sql.executeQuery("SELECT a.properties->>'name',b.properties->>'name',r.properties->>'weight'"
                     + " FROM " + ns + ".graph_entities r JOIN " + ns + ".graph_entities a ON a.entity_id=r.start_id JOIN "
                     + ns + ".graph_entities b ON b.entity_id=r.end_id WHERE r.kind='e' AND r.label='KNOWS'")) {
            if (!rows.next() || !"王".equals(rows.getString(1)) || !"B".equals(rows.getString(2)) || !rows.getString(3).equals("2") || rows.next())
                throw new AssertionError("graph endpoints or attributes missing");
        }
    }

    private static void sink(String pgSource, String age, String journal) throws Exception {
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
        config.source.postgresql = new Config.PostgresqlSource();
        config.source.postgresql.url = pgSource;
        config.source.postgresql.publication = ns;
        config.source.postgresql.slotPrefix = ns;
        config.databases = List.of(ns);
        config.sourceTables.put(ns, List.of("graph_entities"));
        config.targets.add(target(TargetProduct.APACHE_AGE, age, ns, graph));
        check(config);
        run(config);
        run(config);
        try (var db = ApacheAgeJdbc.open(age, "postgres", PASS); var query = db.createStatement();
             var rows = query.executeQuery("SELECT a::text,b::text,w::text FROM (SELECT "
                     + "start_name AS a,end_name AS b,weight AS w FROM ag_catalog.cypher('" + graph
                     + "', $$ MATCH (a:Person)-[r:KNOWS]->(b:Other) RETURN a.name,b.name,r.weight $$)"
                     + " AS (start_name ag_catalog.agtype,end_name ag_catalog.agtype,weight ag_catalog.agtype)) s")) {
            if (!rows.next() || !"王".equals(rows.getString(1)) || !"B".equals(rows.getString(2))
                    || !rows.getString(3).equals("2") || rows.next()) throw new AssertionError("native graph projection mismatch");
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

    private static PipelineConfig.Target target(TargetProduct type, String url, String sourceScope, String targetScope) {
        var target = new PipelineConfig.Target();
        target.id = "target";
        target.product = type;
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
    private static Connection pg(String url) throws Exception {
        return JdbcConnections.open("org.postgresql.Driver", url, "postgres", PASS);
    }
}

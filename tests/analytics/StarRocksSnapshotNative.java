import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rivomesh.*;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.*;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import java.util.function.Predicate;

/**
 * Run against disposable PostgreSQL 17 and StarRocks 3.5.8 databases using the packaged runtime JAR.
 * The destination requires CREATE TABLE/VIEW and SELECT/INSERT on the fixture databases.
 * Arguments are the fixture URLs, the phase (prepare or resume), and the persisted V1 configuration path.
 */
public class StarRocksSnapshotNative {
    private static final String BUSINESS = "star_app";
    private static final String METADATA = "star_meta";
    private static final String INTERRUPTED = "INJECTED_JOURNAL_INTERRUPTION";

    private static final long FIXTURE_LEASE_MILLIS = 150_000;

    public static void main(String[] args) throws Exception {
        System.setProperty("h2.bindAddress", "127.0.0.1");
        String pg = args[0], journal = args[1], star = args[2];
        String phase = args[3];
        Path saved = Path.of(args[4]);
        String pass = "rivoStarFixture";
        boolean prepare = switch (phase) {
            case "prepare" -> true;
            case "resume" -> false;
            default -> throw new IllegalArgumentException(phase);
        };
        if (prepare) new ObjectMapper().writeValue(saved.toFile(), configuration(pg, journal, star, pass));
        var config = PipelineConfig.load(saved);
        String src = config.pipelineId;
        var target = config.targets.getFirst();
        Path identity = saved.resolveSibling(saved.getFileName() + ".fingerprint");
        if (prepare) Files.writeString(identity, config.fingerprint());
        else if (!Files.readString(identity).equals(config.fingerprint())) throw new AssertionError("V1 fingerprint changed");
        System.out.println("CHECK " + PipelineEngine.check(config).get("targets"));
        new PipelineEngine(config).run();
        new PipelineEngine(config).run();
        try (var log = new JdbcJournal(config.journalSettings())) {
            if (!log.snapshotPipelineComplete(config.fingerprint(),config.subscribers())) throw new AssertionError("not complete");
        }
        try (var connection = JdbcConnections.open("com.mysql.cj.jdbc.Driver",star,"rivo_star",pass); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id,note,total,b FROM " + BUSINESS + ".row_" + src + " ORDER BY id")) {
            if (!rows.next() || rows.getLong(1)!=1 || !"中文 ' backslash \\".equals(rows.getString(2))
                    || rows.getBigDecimal(3).compareTo(new java.math.BigDecimal("12.34")) != 0 || !"AP8=".equals(rows.getString(4))
                    || !rows.next() || rows.getLong(1)!=2 || rows.getString(2)!=null || rows.getString(4)!=null || rows.next())
                throw new AssertionError("data mismatch");
        }
        String destination = "row_" + src;
        if (!AnalyticalStructure.tables(target, BUSINESS, null, 200).contains(destination)
                || AnalyticalStructure.tables(target, BUSINESS, null, 200).stream().anyMatch(name -> name.startsWith("_rm_"))
                || !"VIEW".equals(AnalyticalStructure.describe(target, BUSINESS, destination).get("type")))
            throw new AssertionError("StarRocks business view structure");
        testInterruptedReceipts(config, target, src, prepare, saved);
        if (!prepare) testNativeSource(pg, journal, star, pass, src);
        System.out.println(prepare ? "STARROCKS_OLD_RECEIPT_PREPARED" : "STARROCKS_PIPELINE_AND_RECEIPT_RECOVERY_VERIFIED");
    }

    private static PipelineConfig configuration(String pg, String journal, String star, String pass) throws Exception {
        String src = "stage_" + UUID.randomUUID().toString().substring(0, 8);
        try (var connection = JdbcConnections.open("org.postgresql.Driver",pg,"postgres",pass); var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + src);
            statement.execute("CREATE TABLE " + src + ".row_" + src + " (id BIGINT PRIMARY KEY, note TEXT, total NUMERIC(12,2), b BYTEA)");
            statement.execute("ALTER TABLE " + src + ".row_" + src + " REPLICA IDENTITY FULL");
            statement.execute("CREATE PUBLICATION " + src + " FOR TABLE " + src + ".row_" + src);
            statement.execute("INSERT INTO " + src + ".row_" + src + " VALUES (1, '中文 '' backslash ' || chr(92),12.34, decode('00ff','hex')), (2,NULL,-7.50,NULL)");
        }
        var config = new PipelineConfig();
        config.pipelineId = src;
        config.nodeId = "fixture";
        config.source.clusterId = src;
        config.source.type = "POSTGRESQL";
        config.source.topology = "SINGLE";
        config.source.database = "postgres";
        config.source.username = "postgres";
        config.source.password = pass;
        config.source.initializeStructuredSourceOptions("postgresql");
        config.source.structuredSourceOptions("postgresql").put("url", pg);
        config.source.structuredSourceOptions("postgresql").put("publication", src);
        config.source.structuredSourceOptions("postgresql").put("slotPrefix", src);
        config.databases = List.of(src);
        config.sourceTables.put(src,List.of("row_" + src));
        config.chunkSize = 1;
        if (journal.startsWith("jdbc:")) {
            config.journal.mode = "EXTERNAL";
            config.journal.product = TargetProduct.fromName("POSTGRESQL");
            config.journal.url = journal;
            config.journal.username = "postgres";
            config.journal.password = pass;
        } else {
            config.journal.mode = "LOCAL";
            config.journal.path = journal;
        }
        config.journal.namespace = src+"_log";
        var target = new PipelineConfig.Target();
        target.id = "star";
        target.setProductId("STARROCKS");
        target.url = star;
        target.username = "rivo_star";
        target.password = pass;
        target.metadataSchema = METADATA;
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        target.mappings.put(src, BUSINESS);
        config.targets.add(target);
        config.validate();
        return config;
    }

    private static void testNativeSource(String pg, String journal, String star, String pass, String fixture) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = fixture + "_source";
        config.nodeId = "fixture";
        config.source.clusterId = config.pipelineId;
        config.source.type = "STARROCKS";
        config.source.topology = "SINGLE";
        config.source.username = "rivo_star";
        config.source.password = pass;
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = star;
        config.databases = List.of("star_source");
        config.sourceTables.put("star_source", List.of("events"));
        config.journal.namespace = config.pipelineId + "_log";
        if (journal.startsWith("jdbc:")) {
            config.journal.mode = "EXTERNAL";
            config.journal.url = journal;
            config.journal.username = "postgres";
            config.journal.password = pass;
        } else {
            config.journal.path = journal + "-source";
        }
        var output = new PipelineConfig.Target();
        output.product = TargetProduct.fromName("POSTGRESQL");
        output.id = "pg";
        output.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        output.url = pg;
        output.username = "postgres";
        output.password = pass;
        output.metadataSchema = fixture + "_pg_meta";
        output.mappings.put("star_source", fixture + "_pg");
        config.targets.add(output);
        config.validate();
        new PipelineEngine(config).run();
        try (var connection = JdbcConnections.open("org.postgresql.Driver", pg, "postgres", pass);
             var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT id, note FROM " + fixture + "_pg.events ORDER BY id")) {
            if (!rows.next() || rows.getLong(1) != 1 || !"original".equals(rows.getString(2))
                    || !rows.next() || rows.getLong(1) != 2 || rows.getString(2) != null || rows.next())
                throw new AssertionError("StarRocks source rows changed");
        }
    }

    private static void testInterruptedReceipts(PipelineConfig config, PipelineConfig.Target target, String source, boolean prepare, Path saved) throws Exception {
        config.pipelineId = source + "_recovery";
        config.journal.namespace = config.pipelineId + "_log";
        if ("LOCAL".equals(config.journal.mode)) config.journal.path += "-recovery";
        config.prepareLocalDirectory();
        var table = new TableSchema();
        table.database = source;
        table.name = "recovery_" + source;
        table.id = TableSchema.identity(source, "", table.name);
        var description = new TableSchema.Column();
        description.name = "description";
        description.type = TableSchema.Type.STRING;
        table.columns = List.of(description);
        var manifest = new Journal.SnapshotState();
        manifest.tableId = table.id;
        manifest.snapshotId = UUID.nameUUIDFromBytes(table.id.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
        manifest.schemaVersion = table.version;
        manifest.state = "COMPLETE";
        manifest.nextPart = 1;
        manifest.rows = 2;
        var part = new Journal.SnapshotPart();
        part.part = 0;
        part.rows = List.of(List.of(Cell.value("duplicate")), List.of(Cell.value("duplicate")));
        String fingerprint = config.fingerprint();
        try (var journal = new JdbcJournal(config.journalSettings())) {
            if (prepare) {
                journal.initialize(fingerprint, null, config.subscribers());
                interruptPublication(journal, target, table, manifest, part, fingerprint, saved);
                return;
            }
            journal.verifyIdentity(fingerprint, config.subscribers());
            var resumed = journal.claim("resume", FIXTURE_LEASE_MILLIS, fingerprint);
            var finalStore = new JdbcPublicationStore(journal, target.id, resumed);
            if (!Files.readString(saved.resolveSibling(saved.getFileName() + ".generation")).equals(finalStore.generation()))
                throw new AssertionError("publication generation changed");
            var pending = finalStore.snapshot(table.id);
            if (!"BUILDING".equals(pending.state) || pending.nextPart != 1 || !manifest.snapshotId.equals(pending.snapshotId))
                throw new AssertionError("previous publication checkpoint changed");
            try (var retry = openSink(target, finalStore, fingerprint)) {
                retry.activate(resumed.epoch);
                retry.prepare(resumed.epoch, table);
                if (retry.beginSnapshot(resumed.epoch, table, manifest).nextPart != 1)
                    throw new AssertionError("committed part was lost");
                retry.finishSnapshot(resumed.epoch, table, manifest);
                if (!"COMPLETE".equals(finalStore.snapshot(table.id).state)) throw new AssertionError("seal did not recover");
                checkCount(target, table, 2);
            }
            journal.release(resumed);
        }
    }

    private static void interruptPublication(JdbcJournal journal, PipelineConfig.Target target, TableSchema table,
            Journal.SnapshotState manifest, Journal.SnapshotPart part, String fingerprint, Path saved) throws Exception {
        var first = journal.claim("interrupted-part", FIXTURE_LEASE_MILLIS, fingerprint);
        var firstStore = new JdbcPublicationStore(journal, target.id, first);
        Files.writeString(saved.resolveSibling(saved.getFileName() + ".generation"), firstStore.generation());
        try (var sink = openSink(target, failsAt(firstStore, "part"), fingerprint)) {
            sink.activate(first.epoch);
            sink.prepare(first.epoch, table);
            sink.beginSnapshot(first.epoch, table, manifest);
            expectInterrupted(() -> sink.snapshotPart(first.epoch, table, manifest.snapshotId, part));
            checkCount(target, table, 0);
            if (firstStore.snapshot(table.id).nextPart != 0) throw new AssertionError("journal part advanced");
            journal.release(first);
            var second = journal.claim("interrupted-seal", FIXTURE_LEASE_MILLIS, fingerprint);
            try {
                sink.snapshotPart(first.epoch, table, manifest.snapshotId, part);
                throw new AssertionError("stale worker was allowed to write");
            } catch (JdbcJournal.Fenced expected) { }
            var secondStore = new JdbcPublicationStore(journal, target.id, second);
            try (var retry = openSink(target, failsAt(secondStore, "finish"), fingerprint)) {
                retry.activate(second.epoch);
                retry.prepare(second.epoch, table);
                retry.beginSnapshot(second.epoch, table, manifest);
                retry.snapshotPart(second.epoch, table, manifest.snapshotId, part);
                checkCount(target, table, 0);
                expectInterrupted(() -> retry.finishSnapshot(second.epoch, table, manifest));
                checkCount(target, table, 2);
                if (!"BUILDING".equals(secondStore.snapshot(table.id).state)) throw new AssertionError("journal seal advanced");
            }
            journal.release(second);
        }
    }

    private static StarRocksSnapshotSink openSink(PipelineConfig.Target target, PublicationStore store, String fingerprint)
            throws ReflectiveOperationException {
        var type = StarRocksSnapshotSink.class;
        try {
            return type.getConstructor(PipelineConfig.Target.class, PublicationStore.class, String.class)
                    .newInstance(target, store, fingerprint);
        } catch (NoSuchMethodException migrated) {
            Predicate<SQLException> retry = Sql::retryable;
            return type.getConstructor(NativeSnapshotProvider.SinkSettings.class, PublicationStore.class, Predicate.class)
                    .newInstance(target.nativeSettings(fingerprint), store, retry);
        }
    }

    private static void checkCount(PipelineConfig.Target target, TableSchema table, long count) throws Exception {
        try (var db = JdbcConnections.open("com.mysql.cj.jdbc.Driver", target.url, target.username, target.password);
             var statement = db.createStatement();
             var rows = statement.executeQuery("SELECT count(*) FROM " + BUSINESS + "." + table.name)) {
            if (!rows.next() || rows.getLong(1) != count) throw new AssertionError("unexpected published row count");
        }
    }

    private static PublicationStore failsAt(PublicationStore store, String methodName) {
        return (PublicationStore) Proxy.newProxyInstance(PublicationStore.class.getClassLoader(),
                new Class<?>[]{PublicationStore.class}, (proxy, method, arguments) -> {
                    if (methodName.equals(method.getName())) throw new IllegalStateException(INTERRUPTED);
                    try { return method.invoke(store, arguments); }
                    catch (InvocationTargetException failure) { throw failure.getCause(); }
                });
    }

    private static void expectInterrupted(Checked action) throws Exception {
        try {
            action.run();
            throw new AssertionError("expected the journal interruption");
        } catch (IllegalStateException failure) {
            if (!INTERRUPTED.equals(failure.getMessage())) throw failure;
        }
    }

    private interface Checked { void run() throws Exception; }
}

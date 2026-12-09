package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** PostgreSQL 17 and disposable, password-protected Redis 7.4 with an append-only file. */
public final class RedisKeyValueSinkNative {
    private static final String PASSWORD = System.getenv()
            .getOrDefault("RIVOMESH_REDIS_FIXTURE_PASSWORD", "rivoRedisFixture");

    public static void main(String[] args) throws Exception {
        String pg = args[0], redis = args[1], storage = args[2];
        String writer = args.length > 4 ? args[4] : "default";
        var config = configure(pg, redis, storage, writer);
        setupPg(pg, config);
        PipelineEngine.check(config);
        String prefix = RedisKeyValueSink.prefix(config.pipelineId);
        withWorker(config, () -> {
            await(() -> keys(redis, prefix + "row:orders:*").size() == 2
                    && keys(redis, prefix + "row:lines:*").size() == 1000);
            try (var connection = redis(redis)) {
                boolean preserved = false;
                for (String key : connection.keys(prefix + "row:orders:*")) {
                    var row = Codec.JSON.readTree(connection.get(key));
                    if ("1".equals(row.path("id").asText()))
                        preserved = "10.25".equals(row.path("amount").asText()) && "AP8=".equals(row.path("payload").asText());
                }
                if (!preserved) throw new AssertionError("snapshot did not preserve decimal and binary data");
            }
            try (var source = pg(pg)) {
                source.setAutoCommit(false);
                String schema = config.databases.getFirst();
                sql(source, "UPDATE " + schema + ".orders SET id=11,note='更新' WHERE id=1");
                sql(source, "DELETE FROM " + schema + ".orders WHERE id=2");
                sql(source, "INSERT INTO " + schema + ".lines VALUES (1001,'incremental line')");
                source.commit();
            }
            await(() -> {
                var orders = keys(redis, prefix + "row:orders:*");
                if (orders.size() != 1 || keys(redis, prefix + "row:lines:*").size() != 1001) return false;
                try (var client = redis(redis)) {
                    var row = Codec.JSON.readTree(client.get(orders.getFirst()));
                    return "11".equals(row.path("id").asText()) && "更新".equals(row.path("note").asText())
                            && row.path("large").asText().length() == 32000;
                }
            });
        });
        var pause = PipelineControls.pause(config);
        if (!Map.of("redis","FENCED").equals(pause.get("targetFences"))) throw new AssertionError("target pause fence missing");
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            journal.resumePipeline(((Journal.PipelineState) pause.get("pipeline")).errorGeneration, config.fingerprint());
        }
        try (var source = pg(pg)) {
            sql(source, "INSERT INTO " + config.databases.getFirst() + ".orders(id,note) VALUES (3,'while stopped')");
        }
        withWorker(config, () -> await(() -> keys(redis, prefix + "row:orders:*").size() == 2));
        recover(configure(pg, redis, storage, writer), redis,
                args.length > 3 && !"-".equals(args[3]) ? args[3] : null);
        verifyUnsafePolicyRejected(config, redis);
        System.out.println("REDIS_KEY_VALUE_TARGET_SNAPSHOT_CDC_AND_AOF_RECOVERY_VERIFIED");
    }

    private static void verifyUnsafePolicyRejected(PipelineConfig config, String url) throws Exception {
        try (var admin = redis(url)) {
            admin.configSet("appendfsync", "everysec");
            try {
                StatefulTargets.probe("REDIS", config.statefulSettings(config.targets.getFirst(), "connection-check"));
                throw new AssertionError("an unsafe AOF policy passed preflight");
            } catch (IllegalStateException expected) {
                if (!"REDIS_TARGET_DURABILITY_REQUIRED".equals(expected.getMessage())) throw expected;
            } finally {
                admin.configSet("appendfsync", "always");
            }
        }
    }

    private static PipelineConfig configure(String pg, String redis, String storage, String writer) throws Exception {
        String id = "rivo_" + UUID.randomUUID().toString().substring(0, 8);
        var config = new PipelineConfig();
        config.pipelineId = id;
        config.nodeId = "redis-fixture";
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
        if ("LOCAL".equals(storage)) {
            config.journal.path = Files.createTempDirectory("rivo-redis-sink-").toString();
        } else {
            config.journal.mode = "EXTERNAL";
            config.journal.product = TargetProduct.fromName("POSTGRESQL");
            config.journal.url = storage;
            config.journal.username = "postgres";
            config.journal.password = PASSWORD;
        }
        config.journal.namespace = id + "_log";
        var target = new PipelineConfig.Target();
        target.id = "redis";
        target.setProductId("REDIS");
        target.url = redis;
        target.username = writer;
        target.password = PASSWORD;
        target.mappings.put(id, id);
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
            sql(source, "INSERT INTO " + schema + ".lines SELECT n,'initial line' FROM generate_series(1,1000) n");
            sql(source, "CREATE PUBLICATION " + config.source.structuredSourceOptions("postgresql").path("publication").textValue() + " FOR TABLE " + schema + ".orders," + schema + ".lines");
        }
    }

    private static void recover(PipelineConfig config, String redis, String container) throws Exception {
        var target = config.targets.getFirst();
        var table = new TableSchema();
        table.database = config.databases.getFirst();
        table.name = "orders";
        table.id = TableSchema.identity(table.database, "", table.name);
        var id = new TableSchema.Column();
        id.name = "id";
        id.type = TableSchema.Type.INT64;
        id.nullable = false;
        var text = new TableSchema.Column();
        text.name = "note";
        text.type = TableSchema.Type.STRING;
        table.columns = List.of(id, text);
        table.primaryKey = List.of("id");
        var pos = new SourcePosition(1, "POSTGRESQL", config.source.clusterId, Map.of("lsn", "0/10"));
        config.prepareLocalDirectory();
        try (var journal = new JdbcJournal(config.journalSettings())) {
            journal.initialize(config.fingerprint(), null, config.subscribers());
            String generation = (String) journal.status().get("generation");
            var first = journal.claim("first", 60_000);
            journal.baseline(first, pos);
            var tx = transaction(generation, pos, table);
            journal.append(first, tx);
            String pattern = RedisKeyValueSink.prefix(config.pipelineId) + "row:orders:*";
            try (var sink = PipelineSinks.open(config, target, generation, journal, first, 0)) {
                sink.activate(first.epoch);
                sink.prepare(first.epoch, table);
                var snapshot = new Journal.SnapshotState();
                snapshot.tableId = table.id;
                snapshot.snapshotId = UUID.randomUUID().toString();
                snapshot.schemaVersion = table.version;
                snapshot.state = "COMPLETE";
                snapshot.nextPart = 1;
                snapshot.rows = 1;
                sink.beginSnapshot(first.epoch, table, snapshot);
                var part = new Journal.SnapshotPart();
                part.part = 0;
                part.rows = List.of(List.of(Cell.value("1"), Cell.value("retained text")));
                sink.snapshotPart(first.epoch, table, snapshot.snapshotId, part);
                sink.snapshotPart(first.epoch, table, snapshot.snapshotId, part);
                sink.finishSnapshot(first.epoch, table, snapshot);
                var broken = dispatcher(journal, first, failAfterCommit(sink), table);
                if (broken.drain(1) != 0 || sink.checkpoint().sequence != 1L || journal.subscriptions().getFirst().acknowledged != 0)
                    throw new AssertionError("the commit ambiguity was not exercised");
                journal.release(first);
            }
            if (container != null) {
                requireDisposableContainer(container);
                runDocker("kill", "--signal", "KILL", container);
                runDocker("start", container);
                await(() -> {
                    try (var client = redis(redis)) { return "PONG".equals(client.ping()); }
                    catch (redis.clients.jedis.exceptions.JedisException loading) { return false; }
                });
            }
            var second = journal.claim("second", 60_000);
            try (var sink = PipelineSinks.open(config, target, generation, journal, second, 0)) {
                sink.activate(second.epoch);
                try (var stale = PipelineSinks.open(config, target, generation, journal, first, 0)) {
                    try {
                        stale.activate(first.epoch);
                        throw new AssertionError("the previous lease reacquired the Redis target");
                    } catch (JdbcJournal.Fenced expected) {
                        if (sink.checkpoint().epoch != second.epoch)
                            throw new AssertionError("the stale worker changed the native fence");
                    }
                }
                sink.prepare(second.epoch, table);
                if (dispatcher(journal, second, sink, table).drain(1) != 1 || journal.subscriptions().getFirst().acknowledged != 1)
                    throw new AssertionError("commit was not recovered exactly once");
                var rowKeys = keys(redis, pattern);
                try (var client = redis(redis)) {
                    if (rowKeys.size() != 1) throw new AssertionError("key change left duplicate Redis records");
                    var row = Codec.JSON.readTree(client.get(rowKeys.getFirst()));
                    if (!"9".equals(row.path("id").asText()) || !"retained text".equals(row.path("note").asText()))
                        throw new AssertionError("AOF did not preserve the committed row");
                }
                assertNoPartialCommit(sink, second.epoch, tx, table);
                if (keys(redis, pattern).size() != 1 || sink.checkpoint().sequence != 1)
                    throw new AssertionError("a partial commit was applied");
                var root = RedisKeyValueSink.prefix(config.pipelineId) + "control";
                try (var client = redis(redis)) { client.del(root); }
                try (var lost = PipelineSinks.open(config, target, generation, journal, second, 1)) {
                    try {
                        lost.activate(second.epoch);
                        throw new AssertionError("a missing receipt was silently created");
                    } catch (IllegalStateException expected) {
                        if (!"REDIS_TARGET_RECEIPT_MISSING".equals(expected.getMessage())) throw expected;
                    }
                }
            } finally { journal.release(second); }
        }
    }

    private static SourceTransaction transaction(String generation, SourcePosition pos, TableSchema table) {
        var transaction = new SourceTransaction();
        transaction.streamGeneration = generation;
        transaction.id = "fixture-transaction";
        transaction.position = pos;
        var change = new Change();
        change.eventId = "fixture-update";
        change.tableId = table.id;
        change.operation = Change.Operation.UPDATE;
        change.before = List.of(Cell.value("1"), Cell.value("retained text"));
        change.after = List.of(Cell.value("9"), Cell.missing());
        transaction.changes = List.of(change);
        return transaction;
    }

    private static void assertNoPartialCommit(SinkAdapter sink, long epoch, SourceTransaction prior, TableSchema table) throws Exception {
        var tx = new SourceTransaction();
        tx.id = "fixture-rejected-transaction";
        tx.streamGeneration = prior.streamGeneration;
        tx.position = prior.position;
        var insert = new Change();
        insert.eventId = "first-write";
        insert.tableId = table.id;
        insert.operation = Change.Operation.INSERT;
        insert.after = List.of(Cell.value("51"), Cell.value("should not exist"));
        var missing = new Change();
        missing.eventId = "second-write";
        missing.tableId = table.id;
        missing.operation = Change.Operation.DELETE;
        missing.before = List.of(Cell.value("55"), Cell.value("absent"));
        tx.changes = List.of(insert, missing);
        try {
            sink.apply(epoch, 2, tx);
            throw new AssertionError("transaction with missing delete was accepted");
        } catch (IllegalStateException expected) {
            if (!"REDIS_TARGET_ROW_MISSING".equals(expected.getMessage())) throw expected;
        }
    }

    private static FanoutDispatcher dispatcher(JdbcJournal journal, Journal.Lease lease, SinkAdapter sink, TableSchema table) {
        return new FanoutDispatcher(journal, lease, List.of(sink), Map.of(table.id, table), record -> record.transaction);
    }

    private static SinkAdapter failAfterCommit(SinkAdapter sink) {
        return (SinkAdapter) Proxy.newProxyInstance(SinkAdapter.class.getClassLoader(), new Class<?>[]{SinkAdapter.class},
                (proxy, method, values) -> {
                    try {
                        Object output = method.invoke(sink, values);
                        if ("apply".equals(method.getName()))
                            throw new SyncFailure("INJECTED_ACK_LOST", "REDIS_TARGET", true, "INJECTED_ACK_LOST");
                        return output;
                    } catch (InvocationTargetException failure) { throw failure.getCause(); }
                });
    }

    private static void requireDisposableContainer(String container) throws Exception {
        if ("rivo-redis-target-verify".equals(container)) return;
        if (!container.matches("rivo-redis-spi-kv-[a-f0-9]{8}"))
            throw new IllegalArgumentException("Use a named disposable Redis fixture.");
        Process inspect = new ProcessBuilder("docker", "inspect", "--format",
                "{{ index .Config.Labels \"io.github.rivomesh.fixture\" }}", container).start();
        if (!inspect.waitFor(10, TimeUnit.SECONDS)) {
            inspect.destroyForcibly();
            throw new AssertionError("could not inspect disposable Redis fixture");
        }
        String label = new String(inspect.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).trim();
        if (inspect.exitValue() != 0 || !"redis-target-provider".equals(label))
            throw new IllegalArgumentException("Use a labeled disposable Redis fixture.");
    }

    private static void runDocker(String... command) throws Exception {
        var args = new java.util.ArrayList<>(List.of("docker"));
        args.addAll(List.of(command));
        Process child = new ProcessBuilder(args).inheritIO().start();
        if (!child.waitFor(20, TimeUnit.SECONDS) || child.exitValue() != 0) {
            child.destroyForcibly();
            throw new AssertionError("could not restart disposable Redis fixture");
        }
    }

    private static List<String> keys(String url, String pattern) {
        try (var client = redis(url)) { return client.keys(pattern).stream().sorted().toList(); }
    }
    private static Jedis redis(String url) {
        var address = RedisKeyValueSink.address(url);
        int database = address.getPath().isEmpty() ? 0 : Integer.parseInt(address.getPath().substring(1));
        return new Jedis(new HostAndPort(address.getHost(), address.getPort()),
                DefaultJedisClientConfig.builder().password(PASSWORD).database(database).autoNegotiateProtocol(false).build());
    }
    private static Connection pg(String url) throws Exception { return JdbcConnections.open("org.postgresql.Driver", url, "postgres", PASSWORD); }
    private static void sql(Connection connection, String sql) throws Exception { try (var query = connection.createStatement()) { query.execute(sql); } }
    private static void await(Probe probe) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
        while (System.nanoTime() < until) {
            if (probe.ready()) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Redis target did not reach expected state");
    }
    private static void withWorker(PipelineConfig config, Checked run) throws Exception {
        try (var worker = new PipelineEngine(config); var executor = Executors.newSingleThreadExecutor()) {
            var running = executor.submit(() -> { worker.run(); return null; });
            try { run.run(); }
            finally {
                worker.close();
                running.get(15, TimeUnit.SECONDS);
            }
        }
    }
    @FunctionalInterface private interface Checked { void run() throws Exception; }
    @FunctionalInterface private interface Probe { boolean ready() throws Exception; }
}

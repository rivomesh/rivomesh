package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.RedisKeyValueSource;
import io.github.rivomesh.cdc.TargetProduct;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Use exclusively disposable Redis 7.4.2 (with the named read-only user) and PostgreSQL 17. */
public final class RedisKeyValueSourceNative {
    private static final String PASSWORD = "rivoRedisSourceFixture";
    private static final byte[] BINARY_KEY = {0, 13, (byte) 0xff};
    private static final byte[] BINARY_VALUE = {(byte) 0xfe, 0, 12};
    private static final int SEED_ROWS = 600;

    private record Cut(String fingerprint, String generation, String tableId, String snapshotId,
                       SourcePosition baseline, int nextPart, long rows, long expires) {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3 && (args.length != 5 || !List.of("capture", "resume").contains(args[3])))
            throw new IllegalArgumentException("expected Redis port, PostgreSQL target URL, journal URL and optional capture/resume directory");
        String mode = args.length == 3 ? "capture-and-resume" : args[3];
        Path directory = args.length == 5 ? Path.of(args[4]) : null;
        for (int database : List.of(5, 6)) {
            Path task = directory == null ? null : directory.resolve("task-" + database + ".json");
            Path proof = directory == null ? null : directory.resolve("cut-" + database + ".json");
            if ("resume".equals(mode)) {
                var config = PipelineConfig.load(task);
                resume(config, Model.JSON.readValue(proof.toFile(), Cut.class));
                continue;
            }
            String journal = database == 5 ? args[2] : null;
            var config = configuration(args[0], database, args[1], journal);
            try (var client = new Jedis(new HostAndPort("127.0.0.1", Integer.parseInt(args[0])),
                    DefaultJedisClientConfig.builder().database(database).autoNegotiateProtocol(false).password(PASSWORD).build())) {
                if (client.dbSize() != 0) throw new AssertionError("use an empty disposable fixture database");
                long expires = seed(client);
                if (database == 5) verifyPreflight(config, client);
                var cut = interruptAfterSnapshot(config, client, expires);
                if ("capture".equals(mode)) {
                    Model.JSON.writeValue(task.toFile(), config);
                    Model.JSON.writeValue(proof.toFile(), cut);
                } else resume(config, cut);
            }
        }
        System.out.println("capture".equals(mode) ? "REDIS_KEY_VALUE_SOURCE_SNAPSHOT_CAPTURED"
                : "REDIS_KEY_VALUE_SOURCE_ATOMIC_SNAPSHOT_AND_RESTART_VERIFIED");
    }

    private static void resume(PipelineConfig config, Cut cut) throws Exception {
        verifyCut(config, cut);
        for (int restart = 0; restart < 2; restart++) {
            try (var worker = new PipelineEngine(config)) { worker.run(); }
            verifyTarget(config, cut.expires());
            verifyCut(config, cut);
            try (var log = new JdbcJournal(config.existingJournalSettings())) {
                if (!log.snapshotsComplete()) throw new AssertionError("verified snapshot was not durable");
            }
            try (var db = JdbcConnections.open("org.postgresql.Driver", config.targets.getFirst().url, "postgres", PASSWORD);
                 var query = db.createStatement();
                 var receipt = query.executeQuery("SELECT snapshot_id, snapshot_state, next_part, row_count FROM "
                         + config.targets.getFirst().metadataSchema + "." + PostgresqlTargetProtocol.receiptName("table"))) {
                if (!receipt.next() || !cut.snapshotId().equals(receipt.getString(1))
                        || !"COMPLETE".equals(receipt.getString(2)) || cut.nextPart() != receipt.getInt(3)
                        || cut.rows() != receipt.getLong(4) || receipt.next())
                    throw new AssertionError("changed PostgreSQL snapshot receipt");
            }
        }
    }

    private static void verifyCut(PipelineConfig config, Cut cut) throws Exception {
        try (var log = new JdbcJournal(config.existingJournalSettings())) {
            var snapshot = log.snapshot("source", cut.tableId());
            if (!cut.fingerprint().equals(config.fingerprint()) || !cut.generation().equals(log.status().get("generation"))
                    || snapshot == null || !cut.snapshotId().equals(snapshot.snapshotId)
                    || !cut.baseline().equals(snapshot.baseline) || snapshot.rows != cut.rows()
                    || snapshot.nextPart != cut.nextPart())
                throw new AssertionError("changed snapshot identity or source position");
        }
    }

    private static long seed(Jedis client) {
        for (int i = 0; i < SEED_ROWS; ++i) client.set("string:" + i, "值:" + i);
        client.set(BINARY_KEY, BINARY_VALUE);
        client.set(new byte[0], new byte[0]);
        client.set("temporary", "expiring");
        long expires = System.currentTimeMillis() + 600_000;
        client.pexpireAt("temporary", expires);
        client.psetex("expired", 1, "missing");
        client.hset("ignored-hash", "field", "value");
        client.lpush("ignored-list", "value");
        return expires;
    }

    private static void verifyPreflight(PipelineConfig config, Jedis client) throws Exception {
        PipelineEngine.check(config);
        var structure = DatabaseStructure.read(config, new DatabaseStructure.Selection(null, "redis", "redis_strings", null));
        if (!(structure.get("table") instanceof Map<?,?> table) || !"REDIS STRING SNAPSHOT".equals(table.get("type")))
            throw new AssertionError("synthetic source schema missing");
        client.set(new byte[513], new byte[] {42});
        expectPreflightError(config, "REDIS_SOURCE_ROW_LIMIT");
        client.del(new byte[513]);
        client.set(new byte[] {42}, new byte[262145]);
        expectPreflightError(config, "REDIS_SOURCE_ROW_LIMIT");
        client.del(new byte[] {42});
        byte[] payload = new byte[262144];
        for (int i = 0; i < 17; ++i) client.set(new byte[] {43, (byte) i}, payload);
        expectPreflightError(config, "REDIS_SOURCE_BYTES_LIMIT");
        for (int i = 0; i < 17; ++i) client.del(new byte[] {43, (byte) i});
        try (var pipeline = client.pipelined()) {
            for (int i = 0; i < 10_000; ++i) pipeline.set("overflow:" + i, "");
            pipeline.sync();
            expectPreflightError(config, "REDIS_SOURCE_KEY_LIMIT");
            for (int i = 0; i < 10_000; ++i) pipeline.del("overflow:" + i);
            pipeline.sync();
        }
        client.aclSetUser("rivo_source", "-get");
        try { expectPreflightError(config, "REDIS_SOURCE_PERMISSION_DENIED"); }
        finally { client.aclSetUser("rivo_source", "+get"); }
        PipelineEngine.check(config);
    }

    private static void expectPreflightError(PipelineConfig config, String code) throws Exception {
        try (var source = (RedisKeyValueSource) PipelineSources.open(config, "fixture")) {
            source.checkRead();
            throw new AssertionError("unsafe snapshot preflight passed");
        } catch (SyncFailure failure) {
            if (!code.equals(failure.code)) throw failure;
        }
    }

    private static Cut interruptAfterSnapshot(PipelineConfig config, Jedis client, long expires) throws Exception {
        String table;
        try (var source = (RedisKeyValueSource) PipelineSources.open(config, "fixture")) {
            table = source.discover().getFirst().id;
        }
        var interrupted = new AtomicBoolean();
        try (var worker = new PipelineEngine(config, (journal, lease) -> {
            var snapshot = journal.snapshot("source", table);
            if (snapshot != null && "COMPLETE".equals(snapshot.state)) {
                if (snapshot.rows != SEED_ROWS + 3 || snapshot.nextPart < 2) throw new AssertionError("wrong snapshot cut");
                interrupted.set(true);
                throw new InterruptedException("fixture worker interruption after the journal commit");
            }
        })) {
            try { worker.run(); }
            catch (InterruptedException expected) {
                // The durable source snapshot has not been delivered yet.
            }
        }
        if (!interrupted.get()) throw new AssertionError("did not interrupt after a committed snapshot");
        client.del(BINARY_KEY);
        client.set("post_snapshot", "should not reach the target");
        try (var log = new JdbcJournal(config.existingJournalSettings())) {
            var snapshot = log.snapshot("source", table);
            return new Cut(config.fingerprint(), (String) log.status().get("generation"), table, snapshot.snapshotId,
                    snapshot.baseline, snapshot.nextPart, snapshot.rows, expires);
        }
    }

    private static void verifyTarget(PipelineConfig config, long expires) throws Exception {
        try (var db = JdbcConnections.open("org.postgresql.Driver", config.targets.getFirst().url, "postgres", PASSWORD);
             var query = db.createStatement()) {
            String table = config.pipelineId + ".redis_strings";
            try (var rows = query.executeQuery("SELECT count(*) FROM " + table)) {
                if (!rows.next() || rows.getLong(1) != SEED_ROWS + 3) throw new AssertionError("wrong row count");
            }
            try (var rows = query.executeQuery("SELECT redis_value, expires_at_ms FROM " + table
                    + " WHERE redis_key = decode('000dff', 'hex')")) {
                if (!rows.next() || !Arrays.equals(BINARY_VALUE, rows.getBytes(1)) || rows.getObject(2) != null)
                    throw new AssertionError("binary value or persistent expiry changed");
            }
            try (var rows = query.executeQuery("SELECT redis_value, expires_at_ms FROM " + table
                    + " WHERE redis_key = convert_to('temporary', 'UTF8')")) {
                if (!rows.next() || rows.getLong(2) != expires) throw new AssertionError("absolute expiry was not preserved");
            }
            try (var rows = query.executeQuery("SELECT length(redis_value) FROM " + table + " WHERE redis_key = decode('', 'hex')")) {
                if (!rows.next() || rows.getInt(1) != 0) throw new AssertionError("empty key or empty value lost");
            }
        }
    }

    private static PipelineConfig configuration(String redisPort, int database, String postgres, String journal) throws Exception {
        var config = new PipelineConfig();
        config.pipelineId = "redis_" + UUID.randomUUID().toString().substring(0, 8);
        config.nodeId = "native";
        config.chunkSize = 100;
        config.source.type = "REDIS";
        config.source.clusterId = config.pipelineId;
        config.source.topology = "SINGLE";
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = "redis://127.0.0.1:" + redisPort + "/" + database;
        config.source.username = "rivo_source";
        config.source.password = PASSWORD;
        config.databases = List.of("redis");
        config.journal.namespace = config.pipelineId + "_log";
        if (journal == null) {
            config.journal.path = Files.createTempDirectory("rivo-redis-source-log").toString();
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
        target.mappings.put("redis", config.pipelineId);
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        config.targets.add(target);
        config.validate();
        return config;
    }
}

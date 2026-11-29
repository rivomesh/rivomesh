package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import redis.clients.jedis.Jedis;

import java.net.URI;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.rivomesh.cdc.RedisIngressStream.binary;

public final class RedisStreamsCdcSource implements SourceAdapter {
    private final Config.Source source;
    private final Config.RedisStreamsSource settings;
    private final String generation, group;
    private RedisStreamPosition origin;
    private volatile Capture capture;

    public RedisStreamsCdcSource(PipelineConfig config, String generation) {
        source = config.source;
        settings = source.redisStreams;
        this.generation = generation;
        group = settings.groupId + "." + Codec.sha256(config.pipelineId + "\u0000" + generation);
    }

    public static void validate(PipelineConfig config) {
        Config.Source source = config.source;
        Config.RedisStreamsSource settings = source.redisStreams;
        if (settings == null || settings.stream == null || !settings.stream.matches("[A-Za-z][A-Za-z0-9_.:-]{0,127}")
                || settings.groupId == null || !settings.groupId.matches("[A-Za-z][A-Za-z0-9_.-]{0,62}")
                || settings.start == null || !Set.of("EARLIEST", "LATEST").contains(settings.start)
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
                || source.healthCheckMillis < 100 || config.maxTransactionRows < 1
                || !config.databases.equals(List.of(RedisIngressStream.DATABASE)))
            throw new IllegalArgumentException("REDIS_SOURCE_CONFIG_INVALID");
        validateEndpoint(settings.url);
        if (source.username != null && !source.username.isBlank() && (source.password == null || source.password.isEmpty()))
            throw new IllegalArgumentException("REDIS_SOURCE_CREDENTIAL_REQUIRED");
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || target.product != TargetProduct.POSTGRESQL
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.postgresExistingForeignKeys || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.explicitTablesOnly)
                throw new IllegalArgumentException("REDIS_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    public static void validateEndpoint(String url) {
        try {
            URI address = URI.create(url);
            String host = address.getHost(), path = address.getRawPath();
            int port = address.getPort();
            if (("redis".equals(address.getScheme()) || "rediss".equals(address.getScheme())) && host != null
                    && port != 0 && port <= 65535 && address.getRawUserInfo() == null && address.getRawFragment() == null
                    && address.getRawQuery() == null
                    && address.getRawAuthority().equals(host + (port < 0 ? "" : ":" + port))
                    && (path.isEmpty() || path.matches("/(0|[1-9][0-9]{0,4})")))
                return;
        } catch (NullPointerException | IllegalArgumentException invalid) {
            // Connection settings may include private data. Report the validation code only.
        }
        throw new IllegalArgumentException("REDIS_SOURCE_ENDPOINT_INVALID");
    }

    public static void probeConnection(Config.Source source) throws Exception {
        validateEndpoint(source.redisStreams.url);
        try (var client = RedisIngressStream.connect(source)) {
            RedisIngressStream.checkProfile(client);
        }
    }

    @Override public String type() { return "REDIS_STREAMS"; }

    @Override public boolean hasRelationalSnapshot() { return false; }

    @Override public List<TableSchema> discover() throws Exception {
        try (Jedis client = RedisIngressStream.connect(source)) {
            RedisIngressStream.checkProfile(client);
            RedisIngressStream.metadata(client, settings.stream);
            return List.of(RedisIngressStream.table());
        } catch (Exception failure) {
            throw RedisIngressStream.failure(failure);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (Jedis client = RedisIngressStream.connect(source)) {
            RedisIngressStream.checkProfile(client);
            var observed = RedisIngressStream.metadata(client, settings.stream);
            var start = "LATEST".equals(settings.start) ? observed.last() : RedisStreamPosition.Id.ZERO;
            return new RedisStreamPosition(source.clusterId, settings.stream, group, observed.anchor(), observed.deleted(),
                    start, start).encode();
        } catch (Exception failure) {
            throw RedisIngressStream.failure(failure);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var client = RedisIngressStream.connect(source)) {
            RedisIngressStream.checkProfile(client);
            var observed = RedisIngressStream.metadata(client, settings.stream);
            var groupState = RedisIngressStream.group(client, settings.stream, group);
            if (captured == null) {
                if (groupState != null || !dependencies.isEmpty())
                    throw new IllegalStateException("REDIS_SOURCE_GROUP_WITHOUT_JOURNAL");
                return;
            }
            var durable = decode(captured);
            requireStream(durable, observed);
            requireGroup(durable, groupState);
            for (SourcePosition dependency : dependencies) {
                if (!durable.covers(decode(dependency)))
                    throw new IllegalStateException("REDIS_SOURCE_DEPENDENCY_CHANGED");
            }
        } catch (Exception failure) {
            throw RedisIngressStream.failure(failure);
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var client = RedisIngressStream.connect(source)) {
            RedisIngressStream.checkProfile(client);
            var observed = RedisIngressStream.metadata(client, settings.stream);
            if (captured != null) {
                var durable = decode(captured);
                requireStream(durable, observed);
                for (SourcePosition dependency : dependencies) {
                    if (!durable.covers(decode(dependency)))
                        throw new IllegalStateException("REDIS_SOURCE_DEPENDENCY_CHANGED");
                }
            }
        } catch (Exception failure) {
            throw RedisIngressStream.failure(failure);
        }
    }

    private static void requireStream(RedisStreamPosition durable, RedisIngressStream.Metadata observed) {
        if (!durable.anchor().equals(observed.anchor()))
            throw new IllegalStateException("REDIS_SOURCE_STREAM_IDENTITY_CHANGED");
        if (durable.deleted() != observed.deleted())
            throw new IllegalStateException("REDIS_SOURCE_RETENTION_CHANGED");
        if (durable.last().compareTo(observed.last()) > 0)
            throw new IllegalStateException("REDIS_SOURCE_DURABLE_ID_UNAVAILABLE");
    }

    private static void requireGroup(RedisStreamPosition durable, RedisIngressStream.Group observed) {
        if (observed == null) {
            if (!durable.last().equals(durable.origin()))
                throw new IllegalStateException("REDIS_SOURCE_GROUP_MISSING");
        } else if (observed.delivered().compareTo(durable.origin()) < 0
                || observed.delivered().compareTo(durable.last()) > 0 && observed.pending() == 0) {
            throw new IllegalStateException("REDIS_SOURCE_GROUP_POSITION_CHANGED");
        }
    }

    private RedisStreamPosition decode(SourcePosition position) {
        return RedisStreamPosition.decode(position, source.clusterId, settings.stream, group);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        return position != null && decode(position).includes(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema table) {
        if (origin == null || !RedisIngressStream.table().id.equals(table.id))
            throw new IllegalStateException("REDIS_SOURCE_BASELINE_REQUIRED");
        SourcePosition initial = origin.encode();
        return new Snapshot() {
            @Override public SourcePosition baseline() { return initial; }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        var current = decode(captured);
        origin = current.initial();
        var result = new Capture(current, receiver);
        capture = result;
        result.thread.start();
        return result;
    }

    @Override public void close() throws Exception {
        var current = capture;
        if (current != null) current.close();
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile Exception failure;
        private RedisStreamPosition durable;

        private Capture(RedisStreamPosition durable, Receiver receiver) {
            this.durable = durable;
            this.receiver = receiver;
            thread = new Thread(this::run, "rivomesh-redis-stream-capture");
            thread.setDaemon(true);
        }

        private void run() {
            try (Jedis client = RedisIngressStream.connect(source)) {
                RedisIngressStream.checkProfile(client);
                requireStream(durable, RedisIngressStream.metadata(client, settings.stream));
                var observed = RedisIngressStream.group(client, settings.stream, group);
                requireGroup(durable, observed);
                if (observed == null) {
                    // Engine has retained the starting position before this creates broker state.
                    client.xgroupCreate(binary(settings.stream), binary(group), binary(durable.origin().toString()), false);
                }
                boolean pending = true;
                while (!closed.get()) {
                    var records = RedisIngressStream.read(client, settings.stream, group, pending);
                    if (pending && records.isEmpty()) {
                        var remaining = RedisIngressStream.group(client, settings.stream, group);
                        if (remaining == null || remaining.pending() != 0
                                || remaining.delivered().compareTo(durable.last()) > 0)
                            throw new IllegalStateException("REDIS_SOURCE_PENDING_HISTORY_UNAVAILABLE");
                        pending = false;
                    }
                    if (!records.isEmpty()) apply(client, records);
                }
            } catch (Exception interrupted) {
                if (!closed.get()) failure = RedisIngressStream.failure(interrupted);
            }
        }

        private void apply(Jedis client, List<RedisIngressStream.Entry> records) throws Exception {
            requireStream(durable, RedisIngressStream.metadata(client, settings.stream));
            var expected = RedisIngressStream.range(client, settings.stream, "(" + durable.last());
            var fresh = records.stream().filter(entry -> entry.id().compareTo(durable.last()) > 0).toList();
            if (fresh.size() > expected.size() || !fresh.equals(expected.subList(0, fresh.size())))
                throw new IllegalStateException("REDIS_SOURCE_GROUP_HISTORY_GAP");
            for (var record : records) {
                if (closed.get()) return;
                if (record.id().compareTo(durable.last()) > 0) {
                    var following = durable.following(record.id());
                    receiver.committed(RedisIngressStream.transaction(generation, following, record));
                    durable = following;
                }
                if (!closed.get() && client.xack(binary(settings.stream), binary(group), binary(record.id().toString())) != 1)
                    throw new IllegalStateException("REDIS_SOURCE_PENDING_ACK_CHANGED");
            }
        }

        @Override public void check() throws Exception {
            Exception error = failure;
            if (error != null) throw error;
        }

        @Override public void close() throws InterruptedException {
            if (closed.compareAndSet(false, true)) {
                receiver.cancelled();
                thread.interrupt();
            }
            thread.join(5_000);
            if (thread.isAlive()) throw new IllegalStateException("REDIS_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

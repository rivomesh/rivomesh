package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider.Login;
import io.github.rivomesh.api.MessageSourceProvider.Settings;
import io.github.rivomesh.api.SourcePosition;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.rivomesh.cdc.RedisIngressStream.binary;

public final class RedisStreamsCdcSource implements SourceAdapter {
    private final Login login;
    private final String sourceId, stream, start;
    private final String generation, group;
    private RedisStreamPosition origin;
    private volatile Capture capture;

    RedisStreamsCdcSource(Settings settings, String pipelineId, String generation) {
        login = settings.login();
        sourceId = settings.sourceId();
        stream = settings.options().get("stream");
        start = settings.options().get("start");
        this.generation = generation;
        group = settings.options().get("groupId") + "." + Codec.sha256(pipelineId + "\u0000" + generation);
    }

    @Override public String type() { return "REDIS_STREAMS"; }

    @Override public boolean hasRelationalSnapshot() { return false; }

    @Override public List<TableSchema> discover() throws Exception {
        try (Jedis client = RedisIngressStream.connect(login)) {
            RedisIngressStream.checkProfile(client);
            RedisIngressStream.metadata(client, stream);
            return List.of(RedisIngressStream.table());
        } catch (Exception failure) {
            throw RedisIngressStream.failure(failure);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (Jedis client = RedisIngressStream.connect(login)) {
            RedisIngressStream.checkProfile(client);
            var observed = RedisIngressStream.metadata(client, stream);
            var first = "LATEST".equals(start) ? observed.last() : RedisStreamPosition.Id.ZERO;
            return new RedisStreamPosition(sourceId, stream, group, observed.anchor(), observed.deleted(),
                    first, first).encode();
        } catch (Exception failure) {
            throw RedisIngressStream.failure(failure);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var client = RedisIngressStream.connect(login)) {
            RedisIngressStream.checkProfile(client);
            var observed = RedisIngressStream.metadata(client, stream);
            var groupState = RedisIngressStream.group(client, stream, group);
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
        try (var client = RedisIngressStream.connect(login)) {
            RedisIngressStream.checkProfile(client);
            var observed = RedisIngressStream.metadata(client, stream);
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
        return RedisStreamPosition.decode(position, sourceId, stream, group);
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
            try (Jedis client = RedisIngressStream.connect(login)) {
                RedisIngressStream.checkProfile(client);
                requireStream(durable, RedisIngressStream.metadata(client, stream));
                var observed = RedisIngressStream.group(client, stream, group);
                requireGroup(durable, observed);
                if (observed == null) {
                    // Engine has retained the starting position before this creates broker state.
                    client.xgroupCreate(binary(stream), binary(group), binary(durable.origin().toString()), false);
                }
                boolean pending = true;
                while (!closed.get()) {
                    var records = RedisIngressStream.read(client, stream, group, pending);
                    if (pending && records.isEmpty()) {
                        var remaining = RedisIngressStream.group(client, stream, group);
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
            requireStream(durable, RedisIngressStream.metadata(client, stream));
            var expected = RedisIngressStream.range(client, stream, "(" + durable.last());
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
                if (!closed.get() && client.xack(binary(stream), binary(group), binary(record.id().toString())) != 1)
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

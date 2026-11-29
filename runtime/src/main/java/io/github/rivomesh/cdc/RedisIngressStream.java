package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol.Command;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.exceptions.JedisRedirectionException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.RedisStreamPosition.Id;

final class RedisIngressStream {
    static final String DATABASE = "redis";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");
    static final String CONSUMER = "rivomesh";
    static final int BATCH = 32;

    record Field(String name, String value) {}
    record Entry(Id id, List<Field> fields) {
        String anchor() { return Codec.sha256(Codec.encode(this)); }
    }

    record Metadata(String anchor, long deleted, Id last) {}
    record Group(Id delivered, long pending) {}

    private RedisIngressStream() {}

    static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = "REDIS_STREAMS";
        table.columns = List.of(column("source_id", TableSchema.Type.STRING), column("stream_name", TableSchema.Type.STRING),
                column("message_id", TableSchema.Type.STRING), column("message_fields", TableSchema.Type.JSON));
        table.primaryKey = List.of("source_id", "stream_name", "message_id");
        table.identityKey = table.primaryKey;
        table.validate();
        return table;
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = type.name();
        column.nullable = false;
        return column;
    }

    static Jedis connect(Config.Source source) throws Exception {
        var target = new PipelineConfig.Target();
        target.url = source.redisStreams.url;
        target.username = source.username;
        target.password = source.password;
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.connectTimeoutMillis = 1_500;
        target.messaging.requestTimeoutMillis = 1_500;
        return RedisMessagePublisher.connect(target);
    }

    static void checkProfile(Jedis client) throws Exception {
        String version = info(client, "server", "redis_version");
        if (!version.matches("7[.][4-9][.][0-9]+|[89][.][0-9]+[.][0-9]+"))
            throw new IllegalStateException("REDIS_SOURCE_VERSION_PROFILE_UNSUPPORTED");
        if (!"0".equals(info(client, "cluster", "cluster_enabled"))
                || !"1".equals(info(client, "persistence", "aof_enabled"))
                || !"noeviction".equals(client.configGet("maxmemory-policy").get("maxmemory-policy")))
            throw new IllegalStateException("REDIS_SOURCE_DIRECT_PERSISTENT_PROFILE_REQUIRED");
        if (!"master".equals(info(client, "replication", "role")))
            throw new SyncFailure("REDIS_SOURCE_PRIMARY_UNAVAILABLE", "REDIS_CAPTURE", true,
                    "The endpoint is not a writable Redis primary");
    }

    private static String info(Jedis client, String section, String name) {
        String prefix = name + ":";
        return client.info(section).lines().filter(line -> line.startsWith(prefix))
                .findFirst().map(line -> line.substring(prefix.length())).orElse("");
    }

    static Metadata metadata(Jedis client, String stream) {
        if (!"stream".equals(client.type(stream)) || client.pttl(stream) != -1)
            throw new IllegalStateException("REDIS_SOURCE_PERSISTENT_STREAM_REQUIRED");
        var info = attributes(client.xinfoStream(binary(stream)));
        Object first = info.get("first-entry");
        if (first == null) throw new IllegalStateException("REDIS_SOURCE_STREAM_ANCHOR_REQUIRED");
        if (!(info.get("entries-added") instanceof Long total) || !(info.get("length") instanceof Long length)
                || length < 1 || total < length)
            throw new IllegalStateException("REDIS_SOURCE_STREAM_COUNT_UNAVAILABLE");
        return new Metadata(entries(List.of(first)).getFirst().anchor(), total - length,
                Id.parse(ascii(info.get("last-generated-id"))));
    }

    static Group group(Jedis client, String stream, String name) {
        for (Object value : client.xinfoGroups(binary(stream))) {
            var group = attributes(value);
            if (!name.equals(ascii(group.get("name")))) continue;
            if (!(group.get("consumers") instanceof Long count) || !(group.get("pending") instanceof Long pending))
                throw invalid();
            if (count > 1 || count == 1 && client.xinfoConsumers(binary(stream), binary(name)).stream()
                    .map(RedisIngressStream::attributes).anyMatch(c -> !CONSUMER.equals(ascii(c.get("name")))))
                throw new IllegalStateException("REDIS_SOURCE_GROUP_CONSUMER_CHANGED");
            return new Group(Id.parse(ascii(group.get("last-delivered-id"))), pending);
        }
        return null;
    }

    static List<Entry> range(Jedis client, String stream, String from) {
        return entries(client.xrange(binary(stream), binary(from), binary("+"), BATCH));
    }

    static List<Entry> read(Jedis client, String stream, String group, boolean pending) {
        Object response = pending
                ? client.sendCommand(Command.XREADGROUP, binary("GROUP"), binary(group), binary(CONSUMER),
                        binary("COUNT"), binary("32"), binary("STREAMS"), binary(stream), binary("0-0"))
                : client.sendCommand(Command.XREADGROUP, binary("GROUP"), binary(group), binary(CONSUMER),
                        binary("COUNT"), binary("32"), binary("BLOCK"), binary("500"),
                        binary("STREAMS"), binary(stream), binary(">"));
        if (response == null) return List.of();
        var streams = list(response);
        if (streams.isEmpty()) return List.of();
        var result = list(streams.getFirst());
        if (streams.size() != 1 || result.size() != 2 || !Arrays.equals(binary(stream), bytes(result.getFirst())))
            throw invalid();
        return entries(result.get(1));
    }

    private static List<Entry> entries(Object value) {
        var result = new ArrayList<Entry>();
        for (Object row : list(value)) {
            var entry = list(row);
            if (entry.size() != 2) throw invalid();
            if (entry.get(1) == null) throw new IllegalStateException("REDIS_SOURCE_PENDING_PAYLOAD_UNAVAILABLE");
            List<?> fields = list(entry.get(1));
            if (fields.isEmpty() || fields.size() % 2 != 0) throw invalid();
            List<Field> captured = new ArrayList<>();
            var encoder = Base64.getEncoder();
            for (int i = 0; i < fields.size(); i += 2) {
                captured.add(new Field(encoder.encodeToString(bytes(fields.get(i))), encoder.encodeToString(bytes(fields.get(i + 1)))));
            }
            result.add(new Entry(Id.parse(ascii(entry.getFirst())), captured));
        }
        return result;
    }

    static SourceTransaction transaction(String generation, RedisStreamPosition position, Entry record) {
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId(record.id());
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var event = new Change();
        event.eventId = transaction.id + "/0";
        event.tableId = TABLE_ID;
        event.operation = Change.Operation.INSERT;
        event.after = List.of(Cell.value(position.sourceId()), Cell.value(position.stream()),
                Cell.value(record.id().toString()), Cell.value(Codec.encode(record.fields())));
        transaction.changes.add(event);
        return transaction;
    }

    static byte[] binary(String value) { return value.getBytes(StandardCharsets.US_ASCII); }

    private static String ascii(Object value) { return new String(bytes(value), StandardCharsets.US_ASCII); }

    private static Map<String, Object> attributes(Object response) {
        List<?> fields = list(response);
        if (fields.size() % 2 != 0) throw invalid();
        var result = new LinkedHashMap<String, Object>();
        for (int index = 0; index < fields.size(); index += 2)
            result.put(ascii(fields.get(index)), fields.get(index + 1));
        return result;
    }

    private static List<?> list(Object value) {
        if (value instanceof List<?> list) return list;
        throw invalid();
    }

    private static byte[] bytes(Object value) {
        if (value instanceof byte[] binary) return binary;
        throw invalid();
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("REDIS_SOURCE_NATIVE_RESPONSE_INVALID");
    }

    static Exception failure(Exception cause) {
        if (cause instanceof SyncFailure failure) {
            return new SyncFailure(failure.code, "REDIS_CAPTURE", failure.retryable,
                    "Redis source request failed", failure, null, 0, null);
        }
        if (cause instanceof JedisRedirectionException)
            return new IllegalStateException("REDIS_SOURCE_CLUSTER_PROFILE_UNSUPPORTED");
        if (cause instanceof JedisConnectionException)
            return new SyncFailure("REDIS_SOURCE_CONNECTION_UNAVAILABLE", "REDIS_CAPTURE", true,
                    "The connection to Redis was interrupted", cause, null, 0, null);
        if (cause instanceof JedisDataException) {
            String message = cause.getMessage();
            if (message != null && (message.startsWith("READONLY ") || message.startsWith("LOADING ")))
                return new SyncFailure("REDIS_SOURCE_PRIMARY_UNAVAILABLE", "REDIS_CAPTURE", true,
                        "The Redis primary is unavailable", cause, null, 0, null);
            return new SyncFailure("REDIS_SOURCE_COMMAND_REJECTED", "REDIS_CAPTURE", false,
                    "Redis rejected a capture request", cause, null, 0, null);
        }
        return cause;
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SourcePosition;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisException;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Atomic full load of Redis strings from one bounded standalone logical database. */
public final class RedisKeyValueSource implements SourceAdapter {
    public static final String TYPE = "REDIS";
    public static final String DATABASE = "redis";
    public static final String TABLE = "redis_strings";
    // Standalone only. Redis runs the bounded cursor traversal and reads without
    // interleaving client writes. All values are empty or binary-safe RESP bulk strings.
    private static final byte[] READ = """
            if redis.call('DBSIZE') > 10000 then
                return redis.error_reply('REDIS_SOURCE_KEY_LIMIT')
            end
            local cursor, pages, bytes = '0', 0, 0
            local rows, seen = {}, {}
            repeat
                pages = pages + 1
                if pages > 1024 then return redis.error_reply('REDIS_SOURCE_SCAN_LIMIT') end
                local native = ARGV[2] == 'native'
                local page = native and redis.call('SCAN',cursor,'COUNT',256) or redis.call('SCAN', cursor, 'COUNT', 256, 'TYPE', 'string')
                cursor = page[1]
                for _, key in ipairs(page[2]) do
                    if not seen[key] and not (native and key=='rm_feed_redis_strings' and ARGV[3]=='feed') then
                        if native then
                            local types={string=true,hash=true,list=true,set=true,zset=true,stream=true}
                            if not types[redis.call('TYPE',key).ok] then return redis.error_reply('REDIS_SOURCE_MODULE_UNSUPPORTED') end
                        end
                        local size = native and redis.call('MEMORY','USAGE',key) or redis.call('STRLEN', key)
                        if #key > 512 or size > 262144 then
                            return redis.error_reply('REDIS_SOURCE_ROW_LIMIT')
                        end
                        local value = native and redis.call('DUMP',key) or redis.call('GET', key)
                        if value and #value>262144 then return redis.error_reply('REDIS_SOURCE_ROW_LIMIT') end
                        if value then
                            seen[key] = true
                            bytes = bytes + #key + #value
                            if bytes > 4194304 then return redis.error_reply('REDIS_SOURCE_BYTES_LIMIT') end
                            local expires = redis.call('PEXPIRETIME', key)
                            if expires >= -1 and ARGV[1] == 'rows' then
                                rows[#rows + 1] = {key, value, expires}
                            end
                        end
                    end
                end
            until cursor == '0'
            return rows
            """.getBytes(StandardCharsets.UTF_8);
    private static final List<byte[]> ROWS = List.of("rows".getBytes(StandardCharsets.UTF_8));
    private static final Set<String> LIMITS = Set.of("REDIS_SOURCE_KEY_LIMIT", "REDIS_SOURCE_SCAN_LIMIT",
            "REDIS_SOURCE_ROW_LIMIT", "REDIS_SOURCE_BYTES_LIMIT");

    private final String expectedVersion;
    private final SourcePosition baseline;
    private final TableSchema table;
    private final Jedis client;

    public record Settings(String clusterId, String endpoint, String username, String password, String expectedVersion) {
        @Override public String toString() { return "Redis key-value source settings"; }
    }

    public static URI address(String endpoint) {
        try {
            return RedisConnections.endpoint(endpoint, "REDIS_SOURCE_ENDPOINT_INVALID");
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("REDIS_SOURCE_ENDPOINT_INVALID");
        }
    }

    private final boolean original;
    private boolean feed;
    public RedisKeyValueSource(Settings settings) throws SyncFailure { this(settings,false); }
    RedisKeyValueSource(Settings settings,boolean original) throws SyncFailure {
        this.original=original;
        expectedVersion = settings.expectedVersion();
        URI endpoint = address(settings.endpoint());
        String path = endpoint.getPath();
        String database = path.isEmpty() ? "0" : Integer.toString(Integer.parseInt(path.substring(1)));
        baseline = new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), TYPE, settings.clusterId(),
                Map.of("mode", "string-snapshot-v1", "database", database));
        table = new TableSchema();
        table.database = DATABASE;
        table.name = TABLE;
        table.sourceEngine = TYPE;
        table.id = TableSchema.identity(settings.clusterId(), database, TABLE);
        table.columns.add(column("redis_key", TableSchema.Type.BYTES, false));
        table.columns.add(column("redis_value", TableSchema.Type.BYTES, false));
        table.columns.add(column("expires_at_ms", TableSchema.Type.INT64, true));
        table.primaryKey.add("redis_key");
        if(original) table.properties.put("redis.encoding","DUMP");
        table.validate();

        client = RedisConnections.direct(endpoint, settings.username(), settings.password(), 3000, 8000);
        try {
            checkProfile();
        } catch (SyncFailure failure) {
            client.close();
            throw failure;
        }
    }

    private static TableSchema.Column column(String name, TableSchema.Type type, boolean nullable) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.nullable = nullable;
        return column;
    }

    synchronized String replicationId() throws SyncFailure {
        try {
            var info = RedisConnections.info(client.info("replication"));
            if (!"master".equals(info.get("role"))) throw failure("REDIS_SOURCE_STANDALONE_74_REQUIRED", null);
            return info.get("master_replid");
        } catch (JedisException failure) {
            throw classified(failure);
        }
    }

    private synchronized void checkProfile() throws SyncFailure {
        try {
            String version = RedisConnections.info(client.info("server")).getOrDefault("redis_version", "");
            if (!version.matches("7\\.4\\.[0-9]+")
                    || expectedVersion != null && !version.equals(expectedVersion)
                    || !"0".equals(RedisConnections.info(client.info("cluster")).get("cluster_enabled"))
                    || !"master".equals(RedisConnections.info(client.info("replication")).get("role")))
                throw failure("REDIS_SOURCE_STANDALONE_74_REQUIRED", null);
        } catch (JedisException failure) {
            throw classified(failure);
        }
    }

    @Override
    public SnapshotStructure projectedSnapshotStructure() {
        return new SnapshotStructure("REDIS STRING SNAPSHOT", baseline.getPayload().get("database"));
    }

    /** Read-only preflight checks the same limits and commands without returning values. */
    @Override
    public DraftReadAccess draftReadAccess() {
        return DraftReadAccess.CHECK_RESOURCE;
    }

    @Override
    public void checkReadAccess() throws SyncFailure {
        checkRead();
    }

    public void checkRead() throws SyncFailure {
        read(List.of());
    }

    private synchronized List<?> read(List<byte[]> arguments) throws SyncFailure {
        try {
            if(original) arguments=List.of(arguments.isEmpty()?new byte[0]:arguments.getFirst(),
                    "native".getBytes(StandardCharsets.UTF_8),(feed?"feed":"").getBytes(StandardCharsets.UTF_8));
            if (client.evalReadonly(READ, List.of(), arguments) instanceof List<?> rows) return rows;
            throw failure("REDIS_SOURCE_RESPONSE_INVALID", null);
        } catch (JedisException failure) {
            throw classified(failure);
        }
    }

    SourceAdapter publishedChanges(String cluster,int maximumRows)throws Exception {
        feed=true;
        return new PublishedAppendSource(this,cluster,maximumRows,new PublishedBatchFeed(){
            @Override protected com.fasterxml.jackson.databind.JsonNode fetch(TableSchema table,String record)throws Exception {
                String value;
                synchronized(RedisKeyValueSource.this){value=client.hget("rm_feed_redis_strings",record);}
                if(value==null||value.length()>1048576)throw new IllegalStateException("SOURCE_LOG_GAP");
                return Codec.JSON.readTree(value);
            }
        });
    }

    @Override public String type() { return TYPE; }
    @Override public List<TableSchema> discover() { return List.of(table); }
    @Override public SourcePosition position() { return baseline; }
    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }

    @Override public Snapshot snapshot(TableSchema expected) throws SyncFailure {
        if (!table.id.equals(expected.id)) throw failure("REDIS_SOURCE_DATABASE_SCOPE_INVALID", null);
        List<?> rows = read(ROWS);
        var encoder = Base64.getEncoder();
        return new Snapshot() {
            private int offset;

            @Override public SourcePosition baseline() { return baseline; }

            @Override public List<List<Cell>> next(int maximumRows) throws SyncFailure {
                var result = new ArrayList<List<Cell>>();
                int bytes = 0;
                while (offset < rows.size() && result.size() < maximumRows) {
                    if (!(rows.get(offset) instanceof List<?> row) || row.size() != 3
                            || !(row.get(0) instanceof byte[] key) || !(row.get(1) instanceof byte[] value)
                            || !(row.get(2) instanceof Long expires) || expires < -1)
                        throw failure("REDIS_SOURCE_RESPONSE_INVALID", null);
                    if (bytes + key.length + value.length > 1024 * 1024) break;
                    result.add(List.of(Cell.value(encoder.encodeToString(key)), Cell.value(encoder.encodeToString(value)),
                            Cell.value(expires == -1 ? null : expires.toString())));
                    bytes += key.length + value.length;
                    ++offset;
                }
                return result;
            }

            @Override public void close() { }
        };
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws SyncFailure {
        checkProfile();
        if (captured != null && !baseline.equals(captured) || dependencies.stream().anyMatch(value -> !baseline.equals(value)))
            throw failure("REDIS_SOURCE_POSITION_CHANGED", null);
    }
    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws SyncFailure {
        validateFailover(captured, dependencies);
    }
    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) { }
    @Override public boolean includes(SourcePosition position, String transactionId) { return false; }
    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("REDIS_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
    }
    @Override public void close() { client.close(); }

    private static SyncFailure classified(JedisException failure) {
        String message = String.valueOf(failure.getMessage());
        if (failure instanceof JedisConnectionException || message.startsWith("BUSY ") || message.startsWith("LOADING "))
            return new SyncFailure("REDIS_SOURCE_CONNECTION_RETRY", "REDIS_SOURCE", true,
                    "REDIS_SOURCE_CONNECTION_RETRY", failure, null, 0, null);
        for (String limit : LIMITS) if (message.contains(limit)) return failure(limit, failure);
        if (message.contains("NOPERM") || message.contains("WRONGPASS") || message.contains("NOAUTH")
                || message.startsWith("ERR ACL failure in script"))
            return failure("REDIS_SOURCE_PERMISSION_DENIED", failure);
        return failure("REDIS_SOURCE_READ_REJECTED", failure);
    }

    private static SyncFailure failure(String code, Throwable cause) {
        return new SyncFailure(code, "REDIS_SOURCE", false, code, cause, null, 0, null);
    }
}

package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.github.rivomesh.api.DataWorkspaceProvider.allowFields;
import static io.github.rivomesh.api.DataWorkspaceProvider.invalidRequest;
import static io.github.rivomesh.api.DataWorkspaceProvider.requiredText;

/** Restricted, read-only workspace for Redis key-value connections. */
public final class RedisKeyValueWorkspace {
    private static final java.util.Set<String> COLLECTIONS = java.util.Set.of("hscan", "sscan", "listPage", "sortedPage", "streamPage");
    private static final int SOCKET_MILLIS = 1_500;
    private RedisKeyValueWorkspace() {}

    public static void validateEndpoint(String endpoint) {
        RedisConnections.endpoint(endpoint, "CONNECTION_EXPLORER_PROFILE_MISMATCH");
    }

    public static String probe(String endpoint, String username, String password) throws SyncFailure {
        try (var client = connect(endpoint, username, password)) {
            return "PONG".equals(client.ping()) ? "CONNECTION_REACHABLE" : "CONNECTION_PROFILE_MISMATCH";
        }
    }

    public static Preview query(String endpoint, String username, String password, JsonNode request, int limit)
            throws SyncFailure {
        allowFields(request, "operation", "key", "cursor", "pattern", "type", "database", "fields");
        String operation = requiredText(request, "operation");
        if(request.has("fields") && !"hmget".equals(operation)) throw invalidRequest();
        try (var client = RedisPrimaryScan.forKey(endpoint, username, password,request.path("key").textValue())) {
            if ("slowlog".equals(operation)) {
                allowFields(request,"operation");
                return slowLog(client,limit);
            }
            if ("metrics".equals(operation) || "databases".equals(operation)) {
                allowFields(request, "operation");
                return "metrics".equals(operation) ? metrics(client) : databases(client);
            }
            if (request.has("database")) {
                String database = requiredText(request, "database");
                if (!database.matches("0|[1-9][0-9]{0,4}")) throw invalidRequest();
                if (!standalone(client)) throw invalidRequest();
                client.select(Integer.parseInt(database));
            }
            if ("scan".equals(operation)) {
                if (request.has("key")) throw invalidRequest();
                String cursor = request.has("cursor") ? requiredText(request, "cursor") : "0";

                var scan = new ScanParams().count(Math.min(48, limit));
                if (request.has("pattern")) scan.match(requiredText(request, "pattern"));
                String type = request.has("type") ? requiredText(request, "type") : null;
                if (type != null && !List.of("string", "hash", "list", "set", "zset", "stream").contains(type))
                    throw invalidRequest();
                return RedisPrimaryScan.scan(client,endpoint,username,password,cursor,scan,type);
            }
            if (request.has("pattern") || request.has("type")) throw invalidRequest();
            if (COLLECTIONS.contains(operation))
                return collection(client, request, operation, limit);
            if (request.has("cursor")) throw invalidRequest();
            String key = requiredText(request, "key");
            if ("hmget".equals(operation)) {
                var fields=request.path("fields");
                if(!fields.isArray() || fields.isEmpty() || fields.size()>Math.min(64,limit)) throw invalidRequest();
                var names=new ArrayList<String>();
                for(var field:fields){
                    if(!field.isTextual() || field.textValue().length()>512)throw invalidRequest();
                    names.add(field.textValue());
                }
                var values=client.hmget(key,names.toArray(String[]::new));
                var rows=new ArrayList<List<String>>();
                boolean clipped=false;
                for(int i=0;i<names.size();i++){
                    String value=values.get(i);
                    clipped |= value!=null && value.length()>Preview.CELL_LIMIT;
                    rows.add(Arrays.asList(names.get(i),Preview.clipCell(value)));
                }
                return new Preview(List.of("field","value"),rows,clipped);
            }
            if ("type".equals(operation)) {
                String kind=client.type(key);
                String ttl=null,bytes=null;
                try { ttl=Long.toString(client.ttl(key)); } catch(redis.clients.jedis.exceptions.JedisDataException denied) { }
                try { bytes=java.util.Objects.toString(client.memoryUsage(key),null); }
                catch(redis.clients.jedis.exceptions.JedisDataException denied) { }
                return new Preview(List.of("key","value","ttl","bytes"),
                        List.of(Arrays.asList(key,kind,ttl,bytes)),false);
            }
            String result = switch (operation) {
                case "get" -> {
                    if (!client.exists(key)) yield null;
                    yield client.getrange(key, 0, Preview.CELL_LIMIT);
                }
                case "hex" -> {
                    if (!client.exists(key)) yield null;
                    byte[] bytes = client.getrange(key.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                            0, Preview.CELL_LIMIT / 2);
                    yield java.util.HexFormat.of().formatHex(bytes);
                }

                case "ttl" -> String.valueOf(client.ttl(key));
                case "exists" -> String.valueOf(client.exists(key));
                case "strlen" -> String.valueOf(client.strlen(key));
                case "hlen" -> String.valueOf(client.hlen(key));
                case "llen" -> String.valueOf(client.llen(key));
                case "scard" -> String.valueOf(client.scard(key));
                case "zcard" -> String.valueOf(client.zcard(key));
                case "xlen" -> String.valueOf(client.xlen(key));
                default -> throw invalidRequest();
            };
            return new Preview(List.of("key", "value"),
                    List.of(Arrays.asList(key, Preview.clipCell(result))), result != null && result.length() > Preview.CELL_LIMIT);
        }
    }

    // Only return known command names. Arguments, client labels and addresses stay out of the response.
    private static final java.util.Set<String> COMMAND_NAMES=java.util.Set.of(
            "GET","SET","DEL","UNLINK","EXPIRE","TTL","MGET","MSET","HGET","HSET","HGETALL","HSCAN",
            "KEYS","SCAN","TYPE","LRANGE","LPUSH","RPUSH","SMEMBERS","SSCAN","ZRANGE","ZSCAN",
            "XREAD","XADD","EVAL","EVALSHA","SORT","INFO","SLOWLOG","PING","CONFIG","MEMORY");
    private static Preview slowLog(Jedis client, int limit) {
        List<List<String>> rows=new ArrayList<>();
        for(var event:client.slowlogGet(Math.max(1,Math.min(20,limit)))){
            var args=event.getArgs();
            String command=args.isEmpty()?"":args.getFirst().toUpperCase(java.util.Locale.ROOT);
            rows.add(List.of(Long.toString(event.getId()),java.time.Instant.ofEpochSecond(event.getTimeStamp()).toString(),
                    COMMAND_NAMES.contains(command)?command:"OTHER",Long.toString(event.getExecutionTime())));
        }
        return new Preview(List.of("id","timestamp","command","duration_us"),rows,false);
    }

    private static boolean standalone(Jedis client) {
        return "0".equals(RedisConnections.info(client.info("cluster")).get("cluster_enabled"));
    }

    private static Preview databases(Jedis client) {
        boolean single = standalone(client);
        var info = RedisConnections.info(client.info("keyspace"));
        int configured=client.getDB();
        var ids = new java.util.TreeSet<Integer>();
        ids.add(0);
        if (single) {
            ids.add(configured);
            for (String name : info.keySet())
                if (name.matches("db[1-9][0-9]{0,4}")) ids.add(Integer.parseInt(name.substring(2)));
        }
        var rows=new ArrayList<List<String>>();
        for(int id:ids){
            if(rows.size()==100)break;
            var counters=new java.util.HashMap<String,String>();
            for(String pair:info.getOrDefault("db"+id,"").split(",")){
                var parts=pair.split("=",2);
                if(parts.length==2)counters.put(parts[0],parts[1]);
            }
            rows.add(Arrays.asList(String.valueOf(id),single?"standalone":"db0-only",String.valueOf(configured),
                    counters.isEmpty()?"0":counter(counters,"keys"),counters.isEmpty()?"0":counter(counters,"expires"),counter(counters,"avg_ttl")));
        }
        return new Preview(List.of("database","scope","configured","keys","expires","avg_ttl_ms"),rows,ids.size()>100);
    }

    private static String counter(java.util.Map<String,String> info, String key) {
        String value = info.get(key);
        return value != null && value.matches("[0-9]{1,20}") ? value : null;
    }

    private static Preview metrics(Jedis client) {
        var memory = RedisConnections.info(client.info("memory"));
        var clients = RedisConnections.info(client.info("clients"));
        var stats = RedisConnections.info(client.info("stats"));
        String hits = counter(stats, "keyspace_hits");
        String misses = counter(stats, "keyspace_misses");
        String percent = null;
        if (hits != null && misses != null) {
            var count = new java.math.BigDecimal(hits);
            var total = count.add(new java.math.BigDecimal(misses));
            if (total.signum()>0) percent = count.movePointRight(2)
                    .divide(total, 2, java.math.RoundingMode.HALF_UP).toPlainString();
        }
        return new Preview(List.of("observed_at", "used_memory_bytes", "connected_clients", "hit_rate_percent",
                        "ops_per_sec","hits","misses","expired","evicted","blocked_clients","peak_bytes","rss_bytes","max_bytes",
                        "in_bytes","out_bytes","commands"),
                List.of(Arrays.asList(java.time.Instant.now().toString(), counter(memory, "used_memory"),
                        counter(clients, "connected_clients"), percent,
                        counter(stats,"instantaneous_ops_per_sec"),hits,misses,counter(stats,"expired_keys"),
                        counter(stats,"evicted_keys"),counter(clients,"blocked_clients"),counter(memory,"used_memory_peak"),
                        counter(memory,"used_memory_rss"),counter(memory,"maxmemory"),counter(stats,"total_net_input_bytes"),
                        counter(stats,"total_net_output_bytes"),counter(stats,"total_commands_processed"))), false);
    }

    private static Preview collection(Jedis client, JsonNode request, String operation, int limit)
            throws SyncFailure {
        String key = requiredText(request, "key");
        String cursor = request.has("cursor") ? requiredText(request, "cursor") : "0";
        if ("streamPage".equals(operation)) {
            if (limit < 1 || !cursor.matches("0|[0-9]{1,20}-[0-9]{1,20}")) throw invalidRequest();
            int size = Math.min(limit, 32);
            // Resume inclusively at the first unseen ID. XRANGE does not create a consumer or advance its offset.
            var entries = client.xrange(key, cursor.equals("0") ? "-" : cursor, "+", size + 1);
            String next = entries.size() > size ? entries.get(size).getID().toString() : "0";
            var rows = new ArrayList<List<String>>();
            boolean clipped = false;
            for (var entry : entries.subList(0, Math.min(entries.size(), size))) {
                var fields = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
                entry.getFields().forEach(fields::put);
                String value = fields.toString();
                clipped |= value.length() > Preview.CELL_LIMIT;
                rows.add(List.of(next, entry.getID().toString(), Preview.clipCell(value)));
            }
            if (rows.isEmpty()) rows.add(Arrays.asList(next, null, null));
            return new Preview(List.of("cursor", "entryId", "fields"), rows, clipped);
        }
        // Compact Redis collections ignore COUNT. Resume within the same scan response.
        int skip = 0;
        if (cursor.contains(":")) {
            if (!operation.equals("hscan") && !operation.equals("sscan")) throw invalidRequest();
            if (!cursor.matches("[0-9]{1,20}:[1-9][0-9]{0,3}")) throw invalidRequest();
            skip = Integer.parseInt(cursor.substring(cursor.indexOf(':') + 1));
            cursor = cursor.substring(0, cursor.indexOf(':'));
        }
        if (!cursor.matches("0|[1-9][0-9]{0,19}") || limit < 1) throw invalidRequest();
        try {
            Long.parseUnsignedLong(cursor);
        } catch (NumberFormatException invalid) {
            throw invalidRequest();
        }
        int size = Math.min(limit, 32);
        var params = new ScanParams().count(size);
        var rows = new ArrayList<List<String>>();
        String next;
        List<String> columns;
        switch (operation) {
            case "hscan" -> {
                var page = client.hscan(key, cursor, params);
                next = page.getCursor();
                columns = List.of("cursor", "field", "value");
                var entries = page.getResult();
                int end = pageEnd(entries.size(), skip, size);
                if (end < entries.size()) next = cursor + ":" + end;
                for (var entry : entries.subList(skip, end)) rows.add(List.of(next, entry.getKey(), entry.getValue()));
            }
            case "sscan" -> {
                var page = client.sscan(key, cursor, params);
                next = page.getCursor();
                columns = List.of("cursor", "member");
                var members = page.getResult();
                int end = pageEnd(members.size(), skip, size);
                if (end < members.size()) next = cursor + ":" + end;
                for (var member : members.subList(skip, end)) rows.add(List.of(next, member));
            }
            case "listPage", "sortedPage" -> {
                // Never accept negative Redis indexes or unbounded ranges from a client.
                if (cursor.length() > 9) throw invalidRequest();
                long start = Long.parseLong(cursor);
                if (operation.equals("listPage")) {
                    var values = client.lrange(key, start, start + size);
                    columns = List.of("cursor", "index", "value");
                    next = values.size() > size ? Long.toString(start + size) : "0";
                    for (int i = 0; i < Math.min(size, values.size()); i++)
                        rows.add(List.of(next, Long.toString(start + i), values.get(i)));
                } else {
                    var values = client.zrangeWithScores(key, start, start + size);
                    columns = List.of("cursor", "member", "score");
                    next = values.size() > size ? Long.toString(start + size) : "0";
                    for (int i = 0; i < Math.min(size, values.size()); i++) {
                        var tuple = values.get(i);
                        rows.add(List.of(next, tuple.getElement(), Double.toString(tuple.getScore())));
                    }
                }
            }
            default -> throw invalidRequest();
        }
        // A scan can return an empty page while still requiring another request.
        if (rows.isEmpty()) rows.add(columns.size() == 2 ? Arrays.asList(next, null) : Arrays.asList(next, null, null));
        boolean clipped = false;
        for (int i = 0; i < rows.size(); i++) {
            var row = rows.get(i);
            if (row.stream().anyMatch(value -> value != null && value.length() > Preview.CELL_LIMIT)) {
                rows.set(i, row.stream().map(Preview::clipCell).toList());
                clipped = true;
            }
        }
        return new Preview(columns, rows, clipped);
    }

    private static int pageEnd(int length, int skip, int size) throws SyncFailure {
        if (length > 4096) throw refused("SQL_WORKSPACE_RESPONSE_LIMIT");
        if (skip > length) throw invalidRequest();
        return Math.min(length, skip + size);
    }

    static Jedis connect(String endpoint, String username, String password) throws SyncFailure {
        URI uri;
        try {
            uri = RedisConnections.endpoint(endpoint, "CONNECTION_EXPLORER_PROFILE_MISMATCH");
        } catch (IllegalArgumentException invalid) {
            throw refused("CONNECTION_EXPLORER_PROFILE_MISMATCH");
        }
        if (!username.isEmpty() && password == null)
            throw refused("CONNECTION_EXPLORER_AUTHENTICATION_REJECTED");
        return RedisConnections.direct(uri, username, password, SOCKET_MILLIS, SOCKET_MILLIS);
    }

    static SyncFailure refused(String code) {
        return new SyncFailure(code, "REDIS_WORKSPACE", false, code);
    }
}

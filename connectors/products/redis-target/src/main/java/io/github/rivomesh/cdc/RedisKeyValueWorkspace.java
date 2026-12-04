package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/** Restricted, read-only workspace for Redis key-value connections. */
public final class RedisKeyValueWorkspace {
    private static final int CELL_LIMIT = 8_192;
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
        fields(request, "operation", "key", "cursor", "pattern");
        String operation = arg(request, "operation");
        try (var client = connect(endpoint, username, password)) {
            if ("scan".equals(operation)) {
                if (request.has("key")) throw invalid();
                String cursor = request.has("cursor") ? arg(request, "cursor") : "0";
                if (!cursor.matches("[0-9]{1,20}")) throw invalid();
                var scan = new ScanParams().count(Math.min(48, limit));
                if (request.has("pattern")) scan.match(arg(request, "pattern"));
                var page = client.scan(cursor, scan);
                // Never discard entries from a cursor page. Redis COUNT is a hint.
                if (page.getResult().size() > 200) throw refused("SQL_WORKSPACE_RESPONSE_LIMIT");
                return new Preview(List.of("cursor", "key"), page.getResult().isEmpty()
                        ? List.of(Arrays.asList(page.getCursor(), null))
                        : page.getResult().stream().map(key -> List.of(page.getCursor(), bounded(key))).toList(), false);
            }
            if (request.has("cursor") || request.has("pattern")) throw invalid();
            String key = arg(request, "key");
            String result = switch (operation) {
                case "get" -> {
                    if (!client.exists(key)) yield null;
                    yield client.getrange(key, 0, CELL_LIMIT);
                }
                case "type" -> client.type(key);
                case "ttl" -> String.valueOf(client.ttl(key));
                case "exists" -> String.valueOf(client.exists(key));
                case "strlen" -> String.valueOf(client.strlen(key));
                case "hlen" -> String.valueOf(client.hlen(key));
                case "llen" -> String.valueOf(client.llen(key));
                case "scard" -> String.valueOf(client.scard(key));
                case "zcard" -> String.valueOf(client.zcard(key));
                case "xlen" -> String.valueOf(client.xlen(key));
                default -> throw invalid();
            };
            return new Preview(List.of("key", "value"),
                    List.of(Arrays.asList(key, bounded(result))), result != null && result.length() > CELL_LIMIT);
        }
    }

    private static Jedis connect(String endpoint, String username, String password) throws SyncFailure {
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

    private static String bounded(String text) {
        return text == null || text.length() <= CELL_LIMIT ? text : text.substring(0, CELL_LIMIT);
    }

    private static String arg(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalid();
        return value;
    }

    private static void fields(JsonNode request, String... allowed) {
        var names = Set.of(allowed);
        var fields = request.fieldNames();
        while (fields.hasNext()) if (!names.contains(fields.next())) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }

    private static SyncFailure refused(String code) {
        return new SyncFailure(code, "REDIS_WORKSPACE", false, code);
    }
}

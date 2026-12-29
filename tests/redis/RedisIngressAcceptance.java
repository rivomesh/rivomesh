package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol.Command;

import java.nio.file.Path;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class RedisIngressAcceptance {
    private static final String STREAM = "events";
    private static final byte[] NAME = {(byte) 0xff, 0, 'a'};
    private static final byte[] BINARY = {0, (byte) 0x80};
    private static final String EXPECTED_JSON = "[{\"name\":\"/wBh\",\"value\":\"AIA=\"},{\"name\":\"/wBh\",\"value\":\"\"}]";

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "seed" -> seed(args[1]);
            case "receipt" -> receipt();
            case "verify" -> await(() -> postgres(Integer.parseInt(args[1])), "PostgreSQL rows");
            case "captured" -> await(() -> groupConfirmed(args[1]), "Redis group receipt");
            case "retention" -> retention();
            case "source-api" -> sourceApi(args[1]);
            default -> throw new AssertionError("Unknown fixture phase");
        }
    }

    private static Jedis connect() {
        return new Jedis(new HostAndPort("redis", 6379), DefaultJedisClientConfig.builder().autoNegotiateProtocol(false)
                .password("stream-fixture-auth").timeoutMillis(2_000).build());
    }

    private static void seed(String id) throws Exception {
        try (var client = connect()) {
            await(() -> "PONG".equals(client.ping()), "Redis");
            client.sendCommand(Command.XADD, RedisIngressStream.binary(STREAM), RedisIngressStream.binary(id),
                    NAME, BINARY, NAME, new byte[0]);
        }
    }

    private static PipelineConfig configuration() throws Exception {
        return PipelineConfig.load(Path.of("/fixture/task.yml"));
    }

    private static void receipt() throws Exception {
        var config = configuration();
        config.pipelineId = "relay-receipt-probe";
        String generation = "receipt-generation";
        String group = config.source.messageSource(config.source.type).consumer + "." + Codec.sha256(config.pipelineId + "\u0000" + generation);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicReference<SourceTransaction> first = new AtomicReference<>();
        SourcePosition captured;
        try (var source = MessageSourceTasks.open(config, generation); var client = connect()) {
            source.validateFailover(null, List.of());
            captured = source.position();
            try (var stream = source.stream(captured, transaction -> {
                first.set(transaction);
                entered.countDown();
                if (!release.await(15, TimeUnit.SECONDS)) throw new IllegalStateException("FIXTURE_TIMEOUT");
                throw new IllegalStateException("FIXTURE_JOURNAL_REJECTED");
            })) {
                if (!entered.await(15, TimeUnit.SECONDS)) {
                    stream.check();
                    throw new AssertionError("Did not reach capture callback");
                }
                try {
                    require(RedisIngressStream.group(client, STREAM, group).pending() == 1,
                            "Entry was acknowledged before durable journal");
                } finally {
                    release.countDown();
                }
                await(() -> {
                    try {
                        stream.check();
                        return false;
                    } catch (IllegalStateException rejected) {
                        require("FIXTURE_JOURNAL_REJECTED".equals(rejected.getMessage()), rejected.getMessage());
                        return true;
                    }
                }, "journal rejection");
                require(RedisIngressStream.group(client, STREAM, group).pending() == 1,
                        "Failed entry left the pending list");
            }
        }
        try (var source = MessageSourceTasks.open(config, generation); var client = connect()) {
            source.validateFailover(captured, List.of(captured));
            var replayed = new AtomicReference<SourceTransaction>();
            try (var stream = source.stream(captured, replayed::set)) {
                await(() -> {
                    stream.check();
                    return RedisIngressStream.group(client, STREAM, group).pending() == 0;
                }, "pending replay");
                require(replayed.get() != null
                        && Codec.encode(first.get()).equals(Codec.encode(replayed.get())), "Redis retransmission changed");
            }
        }
        System.out.println("REDIS_SOURCE_PEL_REPLAY_AND_POST_JOURNAL_ACK_OK");
    }

    private static boolean groupConfirmed(String id) {
        try (var client = connect()) {
            String prefix = "rivomesh-ingress.";
            return client.xinfoGroups(STREAM).stream().filter(g -> g.getName().startsWith(prefix))
                    .anyMatch(g -> g.getLastDeliveredId().toString().equals(id) && g.getPending() == 0);
        }
    }

    private static boolean postgres(int expected) throws Exception {
        try (var c = DriverManager.getConnection("jdbc:postgresql://postgres:5432/postgres", "postgres", "fixture");
                var statement = c.prepareStatement("""
                        SELECT source_id, stream_name, message_id, message_fields = ?::jsonb
                        FROM landing.messages ORDER BY message_id
                        """)) {
            statement.setString(1, EXPECTED_JSON);
            try (var rows = statement.executeQuery()) {
                int count = 0;
                while (rows.next()) {
                    require("redis-orders".equals(rows.getString(1)) && STREAM.equals(rows.getString(2)),
                            "Redis row source identity changed");
                    require((++count + "-0").equals(rows.getString(3)) && rows.getBoolean(4), "Redis row ID or binary fields changed");
                }
                return count == expected;
            }
        }
    }

    private static void retention() throws Exception {
        var config = configuration();
        config.source.messageSource(config.source.type).start = "LATEST";
        try (var source = MessageSourceTasks.open(config, "trim-check"); var client = connect()) {
            var position = source.position();
            require("2-0".equals(position.getPayload().get("last")), "LATEST rewound");
            client.sendCommand(Command.XDEL, RedisIngressStream.binary(STREAM), RedisIngressStream.binary("2-0"));
            try {
                source.validateFailover(position, List.of());
                throw new AssertionError("Redis history loss accepted");
            } catch (IllegalStateException failure) {
                require("REDIS_SOURCE_RETENTION_CHANGED".equals(failure.getMessage()), failure.getMessage());
            }
            client.sendCommand(Command.DEL, RedisIngressStream.binary(STREAM));
            seed("3-0");
            try {
                source.validateFailover(position, List.of());
                throw new AssertionError("Replacement stream accepted");
            } catch (IllegalStateException changed) {
                require("REDIS_SOURCE_STREAM_IDENTITY_CHANGED".equals(changed.getMessage()), changed.getMessage());
            }
            System.out.println("REDIS_SOURCE_STREAM_IDENTITY_CHANGED_REFUSED");
        }
        System.out.println("REDIS_SOURCE_RETENTION_REFUSAL_OK");
    }

    private static void sourceApi(String token) throws Exception {
        try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            await(() -> request(http, "GET", "/api/v1/connections", token, null).statusCode() == 200, "console API");
            var source = Map.of("id", "redis-source", "name", "Redis Source", "product", "REDIS_STREAMS",
                    "endpoint", "redis://redis:6379", "credential", "stream-fixture-auth", "roles", Map.of("SOURCE", Map.of()));
            var pg = Map.of("id", "pg-target", "name", "PostgreSQL Target", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://postgres:5432/postgres", "username", "postgres", "credential", "fixture", "roles", Map.of("SINK", Map.of()));
            String sourceRevision = register(http, token, source);
            String targetRevision = register(http, token, pg);
            var probe = request(http, "POST", "/api/connections/redis-source/test", token,
                    Map.of("expectedRevision", sourceRevision, "role", "SOURCE"));
            require(probe.statusCode() == 200 && "REACHABLE".equals(Codec.JSON.readTree(probe.body())
                    .at("/lastTest/status").asText()), "Redis source login probe failed: " + probe.statusCode());
            for (boolean valid : List.of(true, false)) {
                String sinkId = valid ? "redis-destination" : "redis-destination-rejected";
                String credential = valid ? "stream-fixture-auth" : "incorrect-fixture";
                String sinkRevision = register(http, token, Map.of("id", sinkId, "name", sinkId, "product", "REDIS_STREAMS",
                        "endpoint", "redis://redis:6379", "credential", credential, "roles", Map.of("SINK", Map.of())));
                var targetProbe = request(http, "POST", "/api/connections/" + sinkId + "/test", token,
                        Map.of("expectedRevision", sinkRevision, "role", "SINK"));
                var observation = Codec.JSON.readTree(targetProbe.body()).path("lastTest");
                require(targetProbe.statusCode() == 200 && !targetProbe.body().contains(credential)
                        && "SINK".equals(observation.path("role").asText()) && (valid ? "CONNECTION_REACHABLE"
                        : "CONNECTION_AUTHENTICATION_FAILED").equals(observation.path("code").asText()),
                        "Redis destination probe returned an unexpected status");
            }
            var catalog = request(http, "GET", "/api/v1/connections/redis-source/catalog?role=SOURCE&revision=" + sourceRevision,
                    token, null);
            require(catalog.statusCode() == 200 && Codec.JSON.readTree(catalog.body()).path("items")
                    .findValuesAsText("name").contains(STREAM), "Redis source stream picker failed: " + catalog.statusCode());

            var bindings = Map.of("source", Map.of("id", "redis-source", "revision", sourceRevision), "targets",
                    Map.of("postgres", Map.of("id", "pg-target", "revision", targetRevision)));
            var task = Map.of("formatVersion", 1, "pipelineId", "redis-source-from-registry", "databases", List.of("redis"),
                    "source", Map.of("type", "REDIS_STREAMS", "clusterId", "redis-catalog", "redisStreams",
                            Map.of("stream", STREAM, "groupId", "registry-catalog", "start", "LATEST")),
                    "targets", List.of(Map.of("id", "postgres", "product", "POSTGRESQL", "syncMode", "INCREMENTAL_ONLY",
                            "mappings", Map.of("redis", "landing"))));
            var created = request(http, "POST", "/api/v1/tasks", token, Map.of("config", task, "bindings", bindings));
            require(created.statusCode() == 201, "Redis reference task rejected: " + created.body());
            var exported = request(http, "GET", "/api/v1/tasks/redis-source-from-registry/configuration/export", token, null);
            require(exported.statusCode() == 200 && exported.body().contains("registry-catalog")
                    && !exported.body().contains("redis://redis:6379") && !exported.body().contains("stream-fixture-auth"),
                    "Redis source configuration export did not isolate its connection profile");
        }
        System.out.println("REDIS_SOURCE_ROLE_TEST_PICKER_AND_REFERENCE_EXPORT_OK");
    }

    private static String register(HttpClient http, String token, Map<String, Object> definition) throws Exception {
        var registered = request(http, "POST", "/api/connections", token, definition);
        require(registered.statusCode() == 201 && !registered.body().contains("stream-fixture-auth"),
                "Connection registration failed: " + registered.statusCode());
        return Codec.JSON.readTree(registered.body()).path("revision").asText();
    }

    private static HttpResponse<String> request(HttpClient http, String method, String path, String token, Object body)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://console:18080" + path)).timeout(Duration.ofSeconds(12))
                .header("Authorization", "Bearer " + token);
        if (body != null) builder.header("Content-Type", "application/json");
        if (method.equals("POST") && path.equals("/api/v1/tasks")) builder.header("X-Request-ID", "redis_ingress_fixture");
        return http.send(builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(Codec.encode(body))).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void require(boolean condition, String failure) {
        if (!condition) throw new AssertionError(failure);
    }

    private interface Check { boolean ready() throws Exception; }

    private static void await(Check check, String label) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (check.ready()) return;
            } catch (Exception error) {
                last = error;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("Timed out waiting for " + label, last);
    }
}

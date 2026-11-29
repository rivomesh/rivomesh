package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.rocketmq.RocketIngressTransport;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;

import java.nio.file.Path;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class RocketIngressAcceptance {
    private static final String NAMESERVER = "rocketnamesrv:9876", BROKER = "rivomesh-broker";
    private static final String TOPIC = "rm_ingress";
    private static final String CLUSTER = "RivomeshTest";

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "initialize" -> initialize();
            case "seed" -> seed(Integer.parseInt(args[1]));
            case "receipt" -> receipt();
            case "verify" -> await(() -> postgres(Integer.parseInt(args[1])), "PostgreSQL rows");
            case "check-offset" -> await(() -> confirmed(args[1]) == Long.parseLong(args[2]), "RocketMQ group offset");
            case "source-api" -> sourceApi(args[1]);
            default -> throw new IllegalArgumentException("Unknown fixture phase");
        }
    }

    private static DefaultMQProducer producer() throws Exception {
        var producer = new DefaultMQProducer("ingress_fixture_" + UUID.randomUUID().toString().replace("-", ""));
        producer.setInstanceName(UUID.randomUUID().toString());
        producer.setNamesrvAddr(NAMESERVER);
        producer.setVipChannelEnabled(false);
        producer.setClientCallbackExecutorThreads(1);
        producer.setSendMsgTimeout(4_000);
        producer.start();
        return producer;
    }

    private static void initialize() throws Exception {
        var producer = producer();
        try {
            var api = producer.getDefaultMQProducerImpl().getMqClientFactory().getMQClientAPIImpl();
            await(() -> api.getBrokerClusterInfo(4_000).getBrokerAddrTable().containsKey(BROKER), "RocketMQ broker");
            String address = api.getBrokerClusterInfo(4_000).getBrokerAddrTable().get(BROKER).getBrokerAddrs().get(0L);
            api.createTopic(address, "TBW102", new TopicConfig(TOPIC, 1, 1, 6), 4_000);
            await(() -> api.getTopicRouteInfoFromNameServer(TOPIC, 4_000).getQueueDatas().size() == 1, "source topic");
        } finally {
            producer.shutdown();
        }
    }

    private static byte[] value(int ordinal) { return new byte[]{0, (byte) ordinal, (byte) 0xff}; }

    private static void seed(int ordinal) throws Exception {
        var producer = producer();
        try {
            var payload = new Message(TOPIC, "fixture-tag", "record-" + ordinal, value(ordinal));
            payload.putUserProperty("fixture_property", Integer.toString(ordinal));
            var receipt = producer.send(payload, new MessageQueue(TOPIC, BROKER, 0), 4_000);
            require(receipt.getSendStatus() == SendStatus.SEND_OK, "RocketMQ seed was not confirmed");
        } finally {
            producer.shutdown();
        }
    }

    private static long confirmed(String group) throws Exception {
        try (var broker = new RocketIngressTransport(NAMESERVER, CLUSTER, BROKER, TOPIC, group)) {
            return broker.confirmed();
        }
    }

    private static PipelineConfig config() throws Exception { return PipelineConfig.load(Path.of("/fixture/task.yml")); }

    private static void receipt() throws Exception {
        var config = config();
        config.pipelineId = "rocket-receipt";
        config.source.rocketmq.groupId = "receipt";
        String generation = "receipt-generation";
        String group = "receipt_" + Codec.sha256(config.pipelineId + "\u0000" + generation);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var first = new AtomicReference<SourceTransaction>();
        SourcePosition original;
        try (var source = new RocketMqCdcSource(config, generation)) {
            source.validateFailover(null, List.of());
            original = source.position();
            try (var stream = source.stream(original, transaction -> {
                first.set(transaction);
                entered.countDown();
                if (!release.await(20, TimeUnit.SECONDS)) throw new IllegalStateException("FIXTURE_TIMEOUT");
                throw new IllegalStateException("FIXTURE_PERSISTENCE_REJECTED");
            })) {
                if (!entered.await(20, TimeUnit.SECONDS)) {
                    stream.check();
                    throw new AssertionError("Did not pull a native message");
                }
                try {
                    require(confirmed(group) == 0, "Broker offset advanced before journaling");
                } finally {
                    release.countDown();
                }
                await(() -> {
                    try {
                        stream.check();
                        return false;
                    } catch (IllegalStateException rejected) {
                        require("FIXTURE_PERSISTENCE_REJECTED".equals(rejected.getMessage()), rejected.getMessage());
                        return true;
                    }
                }, "injected failure");
                require(confirmed(group) == 0, "Broker offset advanced after journal rejection");
            }
        }
        try (var source = new RocketMqCdcSource(config, generation)) {
            var restored = new AtomicReference<SourceTransaction>();
            source.validateFailover(original, List.of(original));
            try (var stream = source.stream(original, restored::set)) {
                await(() -> {
                    stream.check();
                    return confirmed(group) == 1;
                }, "replayed source offset");
                require(restored.get() != null && Codec.encode(first.get()).equals(Codec.encode(restored.get())),
                        "RocketMQ original data changed during replay");
                source.validateFailover(restored.get().position, List.of(original));
            }
            try {
                source.validateFailover(original, List.of(original));
                throw new AssertionError("Broker offset ahead of restored journal was accepted");
            } catch (IllegalStateException rejected) {
                require("ROCKETMQ_SOURCE_BROKER_OFFSET_CHANGED".equals(rejected.getMessage()), rejected.getMessage());
            }
        }
        config.source.rocketmq.start = "LATEST";
        try (var source = new RocketMqCdcSource(config, "latest-fixture")) {
            require("1".equals(source.position().getPayload().get("next")), "LATEST rewound existing records");
        }
        System.out.println("ROCKETMQ_SOURCE_NATIVE_ACK_AFTER_JOURNAL_REPLAY_AND_OFFSET_GUARD_OK");
    }

    private static boolean postgres(int expected) throws Exception {
        try (var c = DriverManager.getConnection("jdbc:postgresql://postgres:5432/postgres", "postgres", "fixture");
                var statement = c.createStatement();
                var rows = statement.executeQuery("""
                        SELECT source_id, broker_name, topic_name, anchor_hash, queue_offset, commitlog_offset,
                               message_id, born_time_ms, store_time_ms, message_keys, message_tags,
                               message_value, message_properties ->> 'fixture_property'
                        FROM landing.messages ORDER BY queue_offset
                        """)) {
            int count = 0;
            long previous = -1;
            while (rows.next()) {
                int ordinal = ++count;
                require("rocket-source".equals(rows.getString(1)) && BROKER.equals(rows.getString(2))
                        && TOPIC.equals(rows.getString(3)) && rows.getString(4).matches("[a-f0-9]{64}")
                        && rows.getLong(5) == ordinal - 1 && rows.getLong(6) > previous && !rows.getString(7).isEmpty(),
                        "RocketMQ native identity changed");
                previous = rows.getLong(6);
                require(rows.getLong(8) > 0 && rows.getLong(9) > 0 && ("record-" + ordinal).equals(rows.getString(10))
                        && "fixture-tag".equals(rows.getString(11)) && Arrays.equals(value(ordinal), rows.getBytes(12))
                        && Integer.toString(ordinal).equals(rows.getString(13)), "RocketMQ message content changed");
            }
            return count == expected;
        }
    }

    private static void sourceApi(String token) throws Exception {
        try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            await(() -> request(http, "GET", "/api/v1/connections", token, null).statusCode() == 200, "console API");
            var rocket = Map.of("id", "rocket-source", "name", "RocketMQ Source", "product", "ROCKETMQ",
                    "endpoint", "rocketmq://" + NAMESERVER,
                    "roles", Map.of("SOURCE", Map.of("rocketmq", Map.of("cluster", CLUSTER, "broker", BROKER))));
            var pg = Map.of("id", "pg-target", "name", "PostgreSQL Target", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://postgres:5432/postgres", "roles", Map.of("SINK",
                            Map.of("username", "postgres", "credential", "fixture")));
            var savedSource = request(http, "POST", "/api/connections", token, rocket);
            var savedTarget = request(http, "POST", "/api/connections", token, pg);
            require(savedSource.statusCode() == 201 && savedTarget.statusCode() == 201, "RocketMQ source registration failed");
            String sourceRevision = Codec.JSON.readTree(savedSource.body()).path("revision").asText();
            String targetRevision = Codec.JSON.readTree(savedTarget.body()).path("revision").asText();
            var probe = request(http, "POST", "/api/connections/rocket-source/test", token,
                    Map.of("expectedRevision", sourceRevision, "role", "SOURCE"));
            require(probe.statusCode() == 200 && "REACHABLE".equals(Codec.JSON.readTree(probe.body())
                    .at("/lastTest/status").asText()), "RocketMQ source probe failed: " + probe.statusCode());
            var products = request(http, "GET", "/api/connection-products", token, null);
            require(products.statusCode() == 200 && products.body().contains("PLAINTEXT_NO_ACL"),
                    "RocketMQ security profile missing from the capability API");

            var bindings = Map.of("source", Map.of("id", "rocket-source", "revision", sourceRevision), "targets",
                    Map.of("postgres", Map.of("id", "pg-target", "revision", targetRevision)));
            var task = Map.of("formatVersion", 1, "pipelineId", "rocket-source-from-registry", "databases", List.of("rocketmq"),
                    "source", Map.of("type", "ROCKETMQ", "clusterId", "rocket-catalog", "rocketmq",
                            Map.of("topic", TOPIC, "groupId", "identity-from-pinned-connection", "start", "LATEST")),
                    "targets", List.of(Map.of("id", "postgres", "product", "POSTGRESQL", "syncMode", "INCREMENTAL_ONLY",
                            "mappings", Map.of("rocketmq", "landing"))));
            var created = request(http, "POST", "/api/v1/tasks", token, Map.of("config", task, "bindings", bindings));
            require(created.statusCode() == 201, "RocketMQ reference task rejected: " + created.body());
            var exported = request(http, "GET", "/api/v1/tasks/rocket-source-from-registry/configuration/export", token, null);
            require(exported.statusCode() == 200 && exported.body().contains("identity-from-pinned-connection")
                    && !exported.body().contains(NAMESERVER) && !exported.body().contains(CLUSTER) && !exported.body().contains(BROKER),
                    "RocketMQ task export exposed its saved source profile");
        }
        System.out.println("ROCKETMQ_SOURCE_ROLE_NATIVE_PROBE_AND_REFERENCE_EXPORT_OK");
    }

    private static HttpResponse<String> request(HttpClient http, String method, String path, String token, Object body)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://console:18080" + path)).timeout(Duration.ofSeconds(12))
                .header("Authorization", "Bearer " + token);
        if (body != null) builder.header("Content-Type", "application/json");
        if (method.equals("POST") && path.equals("/api/v1/tasks")) builder.header("X-Request-ID", "rocket_ingress_fixture");
        return http.send(builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(Codec.encode(body))).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void require(boolean condition, String error) {
        if (!condition) throw new AssertionError(error);
    }

    private interface Check { boolean ready() throws Exception; }

    private static void await(Check check, String label) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (check.ready()) return;
            } catch (Exception error) {
                last = error;
            }
            Thread.sleep(250);
        }
        throw new IllegalStateException("Timed out waiting for " + label, last);
    }
}

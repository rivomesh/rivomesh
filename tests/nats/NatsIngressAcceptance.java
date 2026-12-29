package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.nats.client.Connection;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class NatsIngressAcceptance {
    private static final String STREAM = "INGRESS";
    private static final String SUBJECT = "orders.*";
    private static final String TOKEN = "nats-ingress-fixture";

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "initialize" -> initialize();
            case "seed" -> seed(Integer.parseInt(args[1]));
            case "receipt" -> receipt();
            case "verify" -> await(() -> postgres(Integer.parseInt(args[1])), "PostgreSQL rows");
            case "relay" -> relay(Integer.parseInt(args[1]));
            case "captured" -> await(() -> captured(Long.parseLong(args[1])), "JetStream ACK floor");
            case "retention" -> retention();
            case "source-api" -> sourceApi(args[1]);
            default -> throw new IllegalArgumentException("Unknown fixture phase");
        }
    }

    private static Connection connection() throws Exception {
        return Nats.connect(new Options.Builder().server("nats://nats:4222").token(TOKEN.toCharArray())
                .connectionTimeout(Duration.ofSeconds(2)).maxReconnects(0).build());
    }

    private static void initialize() throws Exception {
        await(() -> {
            try (var connection = connection()) {
                connection.jetStreamManagement().addStream(StreamConfiguration.builder().name(STREAM)
                        .subjects(SUBJECT).storageType(StorageType.File).retentionPolicy(RetentionPolicy.Limits).build());
                return true;
            }
        }, "JetStream");
    }

    private static void seed(int ordinal) throws Exception {
        try (var connection = connection()) {
            var headers = new Headers().add("Example", "first", "second");
            connection.jetStream().publish(NatsMessage.builder().subject("orders." + ordinal)
                    .headers(headers).data(payload(ordinal)).build());
        }
    }

    private static byte[] payload(int ordinal) { return new byte[]{(byte) 0xff, (byte) ordinal, 0}; }

    private static PipelineConfig config() throws Exception { return PipelineConfig.load(Path.of("/fixture/task.yml")); }

    private static void receipt() throws Exception {
        var config = config();
        config.pipelineId = "nats-receipt";
        config.source.messageSource(config.source.type).consumer = "receipt";
        String generation = "receipt-generation";
        String consumer = "receipt_" + Codec.sha256(config.pipelineId + "\u0000" + generation);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicReference<SourceTransaction> first = new AtomicReference<>();
        SourcePosition capture;
        try (var source = MessageSourceTasks.open(config, generation); var connection = connection()) {
            var management = connection.jetStreamManagement();
            source.validateFailover(null, List.of());
            capture = source.position();
            try (var stream = source.stream(capture, transaction -> {
                first.set(transaction);
                entered.countDown();
                if (!release.await(15, TimeUnit.SECONDS)) throw new IllegalStateException("FIXTURE_TIMEOUT");
                throw new IllegalStateException("FIXTURE_JOURNAL_REJECTED");
            })) {
                if (!entered.await(20, TimeUnit.SECONDS)) {
                    stream.check();
                    throw new AssertionError("Did not deliver a JetStream message");
                }
                try {
                    var state = management.getConsumerInfo(STREAM, consumer);
                    require(state.getAckFloor().getStreamSequence() == 0 && state.getNumAckPending() == 1,
                            "JetStream confirmed the entry before journal persistence");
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
                require(management.getConsumerInfo(STREAM, consumer).getAckFloor().getStreamSequence() == 0,
                        "JetStream acknowledged the failed callback");
            }
        }
        try (var source = MessageSourceTasks.open(config, generation); var connection = connection()) {
            source.validateFailover(capture, List.of(capture));
            var replay = new AtomicReference<SourceTransaction>();
            var management = connection.jetStreamManagement();
            try (var stream = source.stream(capture, replay::set)) {
                await(() -> {
                    stream.check();
                    return management.getConsumerInfo(STREAM, consumer).getAckFloor().getStreamSequence() == 1;
                }, "original entry replay after AckWait");
                require(replay.get() != null && Codec.encode(first.get()).equals(Codec.encode(replay.get())),
                        "JetStream replay identity or content changed");
                source.validateFailover(replay.get().position, List.of(capture));
            }
        }
        System.out.println("NATS_SOURCE_NATIVE_ACK_AFTER_JOURNAL_AND_REPLAY_OK");
    }

    private static boolean captured(long sequence) throws Exception {
        try (var connection = connection()) {
            return connection.jetStreamManagement().getConsumers(STREAM).stream()
                    .filter(consumer -> consumer.getName().startsWith("rivomesh_"))
                    .anyMatch(consumer -> consumer.getAckFloor().getStreamSequence() == sequence);
        }
    }

    private static boolean postgres(int expected) throws Exception {
        try (var c = DriverManager.getConnection("jdbc:postgresql://postgres:5432/postgres", "postgres", "fixture");
                var statement = c.createStatement();
                var rows = statement.executeQuery("""
                        SELECT source_id, stream_name, stream_instance, stream_sequence, message_subject,
                               message_timestamp_ms, message_value, message_headers = '{"Example":["first","second"]}'::jsonb
                        FROM landing.messages ORDER BY stream_sequence
                        """)) {
            int count = 0;
            while (rows.next()) {
                int ordinal = ++count;
                require("nats-source".equals(rows.getString(1)) && STREAM.equals(rows.getString(2))
                        && !rows.getString(3).isEmpty() && rows.getLong(4) == ordinal, "JetStream row identity changed");
                require(("orders." + ordinal).equals(rows.getString(5)) && rows.getLong(6) > 0
                        && Arrays.equals(payload(ordinal), rows.getBytes(7)) && rows.getBoolean(8),
                        "JetStream raw contents changed");
            }
            return count == expected;
        }
    }

    private static void relay(int expected) throws Exception {
        record RowIdentity(String transactionId, String eventId) {}
        var partition = new TopicPartition("nats.relay", 0);
        var rows = new HashMap<Integer, RowIdentity>();
        var committed = new HashSet<String>();
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of("bootstrap.servers", "kafka:9092",
                "enable.auto.commit", false, "allow.auto.create.topics", false),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            await(() -> {
                for (var record : consumer.poll(Duration.ofSeconds(1))) {
                    var event = Codec.JSON.readValue(record.value(), MessageEvent.class);
                    event.requireSupportedFormat();
                    var idHeader = record.headers().lastHeader("rivomesh_event_id");
                    require(idHeader != null && event.id.equals(new String(idHeader.value(), StandardCharsets.UTF_8)),
                            "Kafka envelope ID diverged from its wire header");
                    if ("COMMIT".equals(event.kind)) committed.add(event.transactionId);
                    if (!"ROW".equals(event.kind)) continue;
                    require("landing".equals(event.namespace) && event.change.operation == Change.Operation.INSERT,
                            "Kafka event lost its mapped namespace or operation");
                    var cells = event.change.after;
                    int ordinal = Integer.parseInt(cells.get(3).value);
                    require(ordinal >= 1 && ordinal <= expected && STREAM.equals(cells.get(1).value)
                            && ("orders." + ordinal).equals(cells.get(4).value)
                            && Arrays.equals(payload(ordinal), Base64.getDecoder().decode(cells.get(6).value))
                            && Codec.JSON.readTree(cells.get(7).value).path("Example").size() == 2,
                            "Kafka envelope altered the JetStream sequence, headers, or bytes");
                    var row = new RowIdentity(event.transactionId, event.id);
                    var prior = rows.putIfAbsent(ordinal, row);
                    require(prior == null || prior.equals(row), "Replay changed an event identity");
                }
                return rows.size() == expected && rows.values().stream().allMatch(row -> committed.contains(row.transactionId()));
            }, "Kafka row and transaction envelopes");
        }
    }

    private static void retention() throws Exception {
        var config = config();
        config.source.messageSource(config.source.type).consumer = "retention";
        try (var source = MessageSourceTasks.open(config, "retention"); var connection = connection()) {
            var original = source.position();
            config.source.messageSource(config.source.type).start = "LATEST";
            try (var latest = MessageSourceTasks.open(config, "retention")) {
                require("2".equals(latest.position().getPayload().get("last")), "LATEST rewound");
            }
            connection.jetStreamManagement().deleteMessage(STREAM, 1, false);
            try {
                source.validateFailover(original, List.of());
                throw new AssertionError("Expired sequence accepted");
            } catch (IllegalStateException missing) {
                require("NATS_SOURCE_RETENTION_GAP".equals(missing.getMessage()), missing.getMessage());
            }
            connection.jetStreamManagement().deleteStream(STREAM);
            initialize();
            seed(1);
            seed(2);
            try {
                source.validateFailover(original, List.of());
                throw new AssertionError("Replacement stream accepted");
            } catch (IllegalStateException changed) {
                require("NATS_SOURCE_STREAM_CHANGED".equals(changed.getMessage()), changed.getMessage());
            }
            System.out.println("NATS_SOURCE_STREAM_CHANGED_REFUSED");
        }
        System.out.println("NATS_SOURCE_LATEST_AND_RETENTION_BOUNDARY_OK");
    }

    private static void sourceApi(String token) throws Exception {
        try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            await(() -> request(http, "GET", "/api/v1/connections", token, null).statusCode() == 200, "console API");
            var nats = Map.of("id", "nats-source", "name", "JetStream Source", "product", "NATS_JETSTREAM",
                    "endpoint", "nats://nats:4222", "credential", TOKEN, "roles", Map.of("SOURCE", Map.of()));
            var pg = Map.of("id", "pg-target", "name", "PostgreSQL Target", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://postgres:5432/postgres", "username", "postgres", "credential", "fixture", "roles", Map.of("SINK", Map.of()));
            var savedNats = request(http, "POST", "/api/connections", token, nats);
            var savedPg = request(http, "POST", "/api/connections", token, pg);
            require(savedNats.statusCode() == 201 && savedPg.statusCode() == 201 && !savedNats.body().contains(TOKEN),
                    "NATS source registration failed: " + savedNats.statusCode());
            String sourceRevision = Codec.JSON.readTree(savedNats.body()).path("revision").asText();
            String targetRevision = Codec.JSON.readTree(savedPg.body()).path("revision").asText();
            var probe = request(http, "POST", "/api/connections/nats-source/test", token,
                    Map.of("expectedRevision", sourceRevision, "role", "SOURCE"));
            require(probe.statusCode() == 200 && "REACHABLE".equals(Codec.JSON.readTree(probe.body())
                    .at("/lastTest/status").asText()), "JetStream source probe failed: " + probe.statusCode());
            var denied = request(http, "POST", "/api/connections", token,
                    Map.of("id", "nats-denied", "name", "Invalid JetStream credentials", "product", "NATS_JETSTREAM",
                            "endpoint", "nats://nats:4222", "credential", "invalid-fixture-token", "roles", Map.of("SOURCE", Map.of(),
                                   "SINK", Map.of())));
            require(denied.statusCode() == 201, "JetStream authentication fixture was not saved");
            String deniedRevision = Codec.JSON.readTree(denied.body()).path("revision").asText();
            for (String role : List.of("SOURCE", "SINK")) {
                var rejected = request(http, "POST", "/api/connections/nats-denied/test", token,
                        Map.of("expectedRevision", deniedRevision, "role", role));
                require(rejected.statusCode() == 200 && "CONNECTION_AUTHENTICATION_FAILED".equals(
                                Codec.JSON.readTree(rejected.body()).at("/lastTest/code").asText()),
                        "JetStream " + role + " probe did not classify authentication failure");
            }
            var picker = request(http, "GET", "/api/v1/connections/nats-source/catalog?role=SOURCE&revision=" + sourceRevision,
                    token, null);
            require(picker.statusCode() == 200 && Codec.JSON.readTree(picker.body()).path("items")
                    .findValuesAsText("name").contains(STREAM), "JetStream role-aware stream picker failed: " + picker.statusCode());

            var bindings = Map.of("source", Map.of("id", "nats-source", "revision", sourceRevision), "targets",
                    Map.of("postgres", Map.of("id", "pg-target", "revision", targetRevision)));
            var task = Map.of("formatVersion", 1, "pipelineId", "jetstream-source-from-registry", "databases", List.of("jetstream"),
                    "source", Map.of("type", "NATS_JETSTREAM", "clusterId", "jetstream-catalog", "natsJetStream",
                            Map.of("stream", STREAM, "durable", "fixture-selector", "start", "LATEST")),
                    "targets", List.of(Map.of("id", "postgres", "product", "POSTGRESQL", "syncMode", "INCREMENTAL_ONLY",
                            "mappings", Map.of("jetstream", "landing"))));
            var created = request(http, "POST", "/api/v1/tasks", token, Map.of("config", task, "bindings", bindings));
            require(created.statusCode() == 201, "JetStream reference task rejected: " + created.body());
            var exported = request(http, "GET", "/api/v1/tasks/jetstream-source-from-registry/configuration/export", token, null);
            require(exported.statusCode() == 200 && exported.body().contains("fixture-selector")
                    && !exported.body().contains("nats://nats:4222") && !exported.body().contains(TOKEN),
                    "JetStream task export exposed its saved source profile");
        }
        System.out.println("NATS_SOURCE_ROLE_PROBE_PICKER_AND_REFERENCE_EXPORT_OK");
    }

    private static HttpResponse<String> request(HttpClient http, String method, String path, String token, Object body)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://console:18080" + path)).timeout(Duration.ofSeconds(12))
                .header("Authorization", "Bearer " + token);
        if (body != null) builder.header("Content-Type", "application/json");
        if (method.equals("POST") && path.equals("/api/v1/tasks")) builder.header("X-Request-ID", "nats_ingress_fixture");
        return http.send(builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(Codec.encode(body))).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void require(boolean condition, String failure) {
        if (!condition) throw new AssertionError(failure);
    }

    private interface Check { boolean ready() throws Exception; }

    private static void await(Check check, String description) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(55);
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (check.ready()) return;
            } catch (Exception error) {
                last = error;
            }
            Thread.sleep(150);
        }
        throw new IllegalStateException("Timed out waiting for " + description, last);
    }
}

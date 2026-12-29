package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.file.Path;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class KafkaIngressAcceptance {
    private static final String INPUT = "ingress";
    private static final String OUTPUT = "relay";
    private static final String GROUP = "pipeline";
    private static final String FAILURE_GROUP = "ack-boundary";
    private static final byte[] KEY = {0, (byte) 255, 65};
    private static final long TIMESTAMP = 1_700_000_000_000L;
    private static final Map<String, Object> BOOTSTRAP = Map.of("bootstrap.servers", "kafka:9092",
            "default.api.timeout.ms", "5000", "request.timeout.ms", "5000");

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "initialize" -> initialize();
            case "seed" -> seed(Integer.parseInt(args[1]));
            case "source-receipt" -> sourceReceipt();
            case "source-safety" -> sourceSafety();
            case "source-catalog" -> sourceCatalog(args[1]);
            case "source" -> await(() -> acknowledged(GROUP, Integer.parseInt(args[1])), "source offsets");
            case "verify" -> verify(Integer.parseInt(args[1]));
            default -> throw new IllegalArgumentException("UNKNOWN_FIXTURE_PHASE");
        }
    }

    private static void initialize() throws Exception {
        try (var admin = Admin.create(BOOTSTRAP)) {
            await(() -> admin.describeCluster().clusterId().get(5, TimeUnit.SECONDS) != null, "Kafka broker");
            var topics = List.of(new NewTopic(INPUT, 2, (short) 1), new NewTopic(OUTPUT, 2, (short) 1),
                    new NewTopic("retention", 2, (short) 1));
            topics.forEach(topic -> topic.configs(Map.of("cleanup.policy", "delete", "retention.ms", "-1")));
            var acceptance = new NewTopic("vendor-acceptance", 1, (short) 1).configs(Map.of(
                    "cleanup.policy", "delete", "retention.ms", "-1", "retention.bytes", "-1",
                    "min.insync.replicas", "1", "unclean.leader.election.enable", "false",
                    "max.message.bytes", "1052672"));
            var allTopics = new ArrayList<>(topics);
            allTopics.add(acceptance);
            admin.createTopics(allTopics).all().get(15, TimeUnit.SECONDS);
        }
    }

    private static byte[] payload(int partition, int ordinal) {
        return ordinal == 1 && partition == 1 ? null : new byte[]{(byte) partition, (byte) ordinal, (byte) 0x80};
    }

    private static void seed(int ordinal) throws Exception {
        seed(INPUT, ordinal);
    }

    private static void seed(String topic, int ordinal) throws Exception {
        var props = new Properties();
        props.putAll(BOOTSTRAP);
        props.put("acks", "all");
        try (var producer = new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
            for (int partition = 0; partition < 2; partition++) {
                var record = new ProducerRecord<>(topic, partition, TIMESTAMP + ordinal, partition == 0 ? KEY : null,
                        payload(partition, ordinal));
                record.headers().add("repeat", new byte[]{(byte) 0xfe});
                record.headers().add("repeat", null);
                producer.send(record).get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static boolean acknowledged(String group, long next) throws Exception {
        try (var admin = Admin.create(BOOTSTRAP)) {
            var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
            return offsets.size() == 2 && offsets.values().stream().allMatch(o -> o.offset() == next);
        }
    }

    private static void sourceReceipt() throws Exception {
        var config = PipelineConfig.load(Path.of("/fixture/task.yml"));
        config.source.brokerSourceOptions("kafka").put("groupId", FAILURE_GROUP);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<SourceTransaction> first = new AtomicReference<>();
        SourcePosition captured;
        try (var source = new KafkaCdcSource(KafkaSourceProvider.profile(BrokerMessageBindings.savedSourceSettings("KAFKA", config.source)), config.pipelineId, "receipt-fixture")) {
            source.validateFailover(null, List.of());
            captured = source.position();
            try (var stream = source.stream(captured, transaction -> {
                first.set(transaction);
                entered.countDown();
                if (!release.await(15, TimeUnit.SECONDS)) throw new AssertionError("fixture did not release capture");
                throw new IllegalStateException("INJECTED_JOURNAL_WRITE_FAILURE");
            })) {
                if (!entered.await(15, TimeUnit.SECONDS)) {
                    stream.check();
                    throw new AssertionError("fixture did not reach durable callback");
                }
                try {
                    require(acknowledged(FAILURE_GROUP, 0), "group advanced before durable capture");
                } finally {
                    release.countDown();
                }
                await(() -> {
                    try {
                        stream.check();
                        return false;
                    } catch (IllegalStateException expected) {
                        require("INJECTED_JOURNAL_WRITE_FAILURE".equals(expected.getMessage()), expected.getMessage());
                        return true;
                    }
                }, "capture failure");
                require(acknowledged(FAILURE_GROUP, 0), "group advanced after journal failure");
            }
        }
        try (var source = new KafkaCdcSource(KafkaSourceProvider.profile(BrokerMessageBindings.savedSourceSettings("KAFKA", config.source)), config.pipelineId, "receipt-fixture")) {
            source.validateFailover(captured, List.of(captured));
            var replayed = new AtomicReference<SourceTransaction>();
            try (var stream = source.stream(captured, transaction -> {
                if (transaction.id.equals(first.get().id)) replayed.set(transaction);
            })) {
                await(() -> {
                    stream.check();
                    return acknowledged(FAILURE_GROUP, 1);
                }, "replayed offsets");
                require(replayed.get() != null, "missing record replay");
                require(Codec.encode(first.get().changes).equals(Codec.encode(replayed.get().changes)), "changed replay identity or payload");
            }
        }
        System.out.println("KAFKA_DURABLE_CAPTURE_BEFORE_GROUP_CONFIRMATION_OK");
    }

    private static void sourceSafety() throws Exception {
        var config = PipelineConfig.load(Path.of("/fixture/task.yml"));
        config.source.brokerSourceOptions("kafka").put("groupId", "safety-check");
        config.source.brokerSourceOptions("kafka").put("start", "LATEST");
        try (var source = new KafkaCdcSource(KafkaSourceProvider.profile(BrokerMessageBindings.savedSourceSettings("KAFKA", config.source)), config.pipelineId, "safety-fixture")) {
            var position = source.position();
            require("1".equals(position.getPayload().get("origin.0")) && "1".equals(position.getPayload().get("origin.1")),
                    "LATEST rewound an existing partition");
        }
        var relay = config.targets.get(1);
        relay.messaging.topic = INPUT;
        expect("KAFKA_RAW_TOPIC_FEEDBACK", () -> KafkaRawSink.check(KafkaSourceProvider.profile(BrokerMessageBindings.savedSourceSettings("KAFKA", config.source)), KafkaTargetProvider.profile(BrokerMessageBindings.targetSettings(relay))));

        config.source.brokerSourceOptions("kafka").put("topic", "retention");
        config.source.brokerSourceOptions("kafka").put("start", "EARLIEST");
        seed("retention", 1);
        try (var source = new KafkaCdcSource(KafkaSourceProvider.profile(BrokerMessageBindings.savedSourceSettings("KAFKA", config.source)), config.pipelineId, "safety-fixture"); var admin = Admin.create(BOOTSTRAP)) {
            var original = source.position();
            admin.deleteRecords(Map.of(new TopicPartition("retention", 0), RecordsToDelete.beforeOffset(1)))
                    .all().get(15, TimeUnit.SECONDS);
            expect("KAFKA_SOURCE_DURABLE_OFFSET_OUTSIDE_RETENTION", () -> source.validateFailover(original, List.of()));
            admin.deleteTopics(List.of("retention")).all().get(15, TimeUnit.SECONDS);
            admin.createTopics(List.of(new NewTopic("retention", 2, (short) 1))).all().get(15, TimeUnit.SECONDS);
            await(() -> !original.getPayload().get("topicId").equals(KafkaIngressTransport.inspect(admin, "retention").id()),
                    "replacement topic metadata");
            expect("KAFKA_SOURCE_TOPIC_OR_PARTITIONS_CHANGED", () -> source.validateFailover(original, List.of()));
        }
        System.out.println("KAFKA_OFFSET_START_RETENTION_AND_TOPIC_IDENTITY_OK");
    }

    private static void sourceCatalog(String token) throws Exception {
        try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            await(() -> request(http, "GET", "/api/v1/connections", token, null).statusCode() == 200, "console API");
            var pem = "/fixture/kafka.pem";
            var upload = request(http, "POST", "/api/managed-files", token,
                    Codec.encode(Map.of("kind", "CA", "name", "kafka.pem",
                            "base64", java.util.Base64.getEncoder().encodeToString(java.nio.file.Files.readAllBytes(Path.of(pem))))));
            require(upload.statusCode() == 201, "Broker CA upload failed: " + upload.statusCode() + " " + Codec.JSON.readTree(upload.body()).path("code"));
            var reference = "rivomesh://files/" + Codec.JSON.readTree(upload.body()).path("id").asText() + "@1";
            io.github.rivomesh.api.BrokerCa.install(Map.of(reference, pem));
            var profile = Map.of("securityProtocol", "SASL_SSL", "saslMechanism", "PLAIN",
                    "tlsTrustCertsFilePath", reference);
            for (String id : List.of("catalog-good", "catalog-rejected")) {
                String credential = id.endsWith("good") ? "catalog-fixture" : "incorrect-fixture";
                var definition = Map.of("id", id, "name", id, "product", "KAFKA", "endpoint", "kafka://kafka:9094",
                        "username", "catalog", "credential", credential, "roles", Map.of("SOURCE", Map.of("kafka", profile)));
                var saved = request(http, "POST", "/api/connections", token, Codec.encode(definition));
                require(saved.statusCode() == 201 && !saved.body().contains(credential), "source connection save failed: " + saved.statusCode() + " " + Codec.JSON.readTree(saved.body()).path("code"));
                String revision = Codec.JSON.readTree(saved.body()).path("revision").asText();
                var response = request(http, "GET", "/api/v1/connections/" + id + "/catalog?role=SOURCE&revision=" + revision,
                        token, null);
                if (id.endsWith("good")) {
                    var page = Codec.JSON.readTree(response.body());
                    require(response.statusCode() == 200 && "TOPIC".equals(page.path("kind").asText()), "SASL_SSL catalog unavailable: " + response.body());
                    require(page.path("items").findValuesAsText("name").containsAll(List.of(INPUT, OUTPUT)), "Kafka source topics hidden");
                } else {
                    require(response.statusCode() == 409 && "CONNECTION_EXPLORER_AUTHENTICATION_REJECTED".equals(
                            Codec.JSON.readTree(response.body()).path("code").asText()), "Invalid credentials accepted: " + response.body());
                }
            }
            for (String id : List.of("destination-good", "destination-rejected")) {
                boolean valid = id.endsWith("good");
                String credential = valid ? "catalog-fixture" : "incorrect-fixture";
                var definition = Map.of("id", id, "name", id, "product", "KAFKA", "endpoint", "kafka://kafka:9094",
                        "username", "catalog", "credential", credential, "roles", Map.of("SINK", Map.of("kafka", profile)));
                var saved = request(http, "POST", "/api/connections", token, Codec.encode(definition));
                require(saved.statusCode() == 201 && !saved.body().contains(credential),
                        "Kafka destination save failed: " + saved.statusCode() + " " + Codec.JSON.readTree(saved.body()).path("code"));
                String revision = Codec.JSON.readTree(saved.body()).path("revision").asText();
                var tested = request(http, "POST", "/api/connections/" + id + "/test", token,
                        Codec.encode(Map.of("expectedRevision", revision, "role", "SINK")));
                require(tested.statusCode() == 200 && !tested.body().contains(credential), "Kafka destination probe failed");
                var observation = Codec.JSON.readTree(tested.body()).path("lastTest");
                require("SINK".equals(observation.path("role").asText()) && (valid ? "CONNECTION_REACHABLE"
                        : "CONNECTION_AUTHENTICATION_FAILED").equals(observation.path("code").asText()),
                        "Kafka destination probe returned an unexpected status");
            }
            var destination = new PipelineConfig.Target();
            destination.id = "secure-publication";
            destination.setProductId("KAFKA");
            destination.url = "kafka://kafka:9094";
            destination.username = "catalog";
            destination.password = "catalog-fixture";
            destination.messaging = new PipelineConfig.Messaging();
            destination.messaging.topic = "secure-native-publication";
            destination.messaging.securityProtocol = "SASL_SSL";
            destination.messaging.tlsTrustCertsFilePath = reference;
            var message = new ConfirmedPublisher.Message();
            message.destination = "test";
            message.body = new byte[] {42};
            try (var publisher = MessagePublishers.open(destination, null)) {
                publisher.prepare(java.util.Set.of(message.destination));
                publisher.publish(List.of(message));
            }
            var partition = new TopicPartition(destination.messaging.topic, 0);
            try (var admin = Admin.create(BOOTSTRAP)) {
                require(admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get(10, TimeUnit.SECONDS)
                        .get(partition).offset() == 1L, "Kafka SASL_SSL publisher did not receive a native offset");
            }
        }
        System.out.println("KAFKA_SOURCE_ROLE_SASL_SSL_NATIVE_CATALOG_AND_DESTINATION_PROBE_OK");
    }

    private static HttpResponse<String> request(HttpClient http, String method, String path, String token, String body)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://console:18080" + path)).timeout(Duration.ofSeconds(12))
                .header("Authorization", "Bearer " + token);
        if (body != null) builder.header("Content-Type", "application/json");
        return http.send(builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void verify(int expected) throws Exception {
        await(() -> postgres(expected), "PostgreSQL raw rows");
        var configs = new Properties();
        configs.putAll(BOOTSTRAP);
        configs.setProperty("auto.offset.reset", "earliest");
        try (var consumer = new KafkaConsumer<>(configs, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(new TopicPartition(OUTPUT, 0), new TopicPartition(OUTPUT, 1)));
            var records = new ArrayList<org.apache.kafka.clients.consumer.ConsumerRecord<byte[], byte[]>>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
            while (records.size() < 2 * expected && System.nanoTime() < deadline)
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
            require(records.size() == 2 * expected, "incorrect Kafka record count: " + records.size());
            var seen = new long[2];
            for (var record : records) {
                int partition = record.partition();
                int ordinal = Math.toIntExact(++seen[partition]);
                require(Arrays.equals(partition == 0 ? KEY : null, record.key()), "binary Kafka key changed");
                require(Arrays.equals(payload(partition, ordinal), record.value()), "binary Kafka value changed");
                require(record.timestamp() == TIMESTAMP + ordinal, "Kafka timestamp changed");
                var headers = record.headers().toArray();
                require(headers.length == 2 && headers[0].key().equals("repeat") && headers[1].key().equals("repeat")
                        && Arrays.equals(headers[0].value(), new byte[]{(byte) 0xfe}) && headers[1].value() == null,
                        "duplicate Kafka header changed");
            }
        }
        require(acknowledged(GROUP, expected), "Kafka group offsets did not match journal resume frontier");
        System.out.println("KAFKA_RAW_RELAY_AND_POSTGRES_ROWS_OK:" + expected * 2);
    }

    private static boolean postgres(int expected) throws Exception {
        try (var connection = DriverManager.getConnection("jdbc:postgresql://postgres:5432/postgres", "postgres", "fixture");
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT source_cluster_id, source_topic_id, source_topic, source_partition, source_offset,
                               message_timestamp_ms, message_key, message_value, message_headers =
                               '[{"key":"repeat","value":"/g=="},{"key":"repeat","value":null}]'::jsonb
                        FROM landing.messages ORDER BY source_partition, source_offset
                        """)) {
            int count = 0;
            var seen = new int[2];
            while (rows.next()) {
                int partition = rows.getInt(4);
                int ordinal = ++seen[partition];
                require(rows.getString(1).length() > 0 && rows.getString(2).length() == 22, "missing native identity");
                require(INPUT.equals(rows.getString(3)) && rows.getLong(5) == ordinal - 1, "incorrect PostgreSQL offset");
                require(rows.getLong(6) == TIMESTAMP + ordinal && rows.getBoolean(9), "incorrect PostgreSQL headers or time");
                require(Arrays.equals(partition == 0 ? KEY : null, rows.getBytes(7)), "PostgreSQL key changed");
                require(Arrays.equals(payload(partition, ordinal), rows.getBytes(8)), "PostgreSQL payload changed");
                count++;
            }
            return count == 2 * expected;
        }
    }

    private static void require(boolean condition, String failure) {
        if (!condition) throw new AssertionError(failure);
    }

    private static void expect(String code, Operation operation) throws Exception {
        try {
            operation.run();
            throw new AssertionError("Expected rejection " + code);
        } catch (IllegalStateException rejected) {
            require(code.equals(rejected.getMessage()), "Unexpected rejection: " + rejected.getMessage());
        }
    }

    private interface Operation { void run() throws Exception; }

    private interface Check {
        boolean ready() throws Exception;
    }

    private static void await(Check check, String label) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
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

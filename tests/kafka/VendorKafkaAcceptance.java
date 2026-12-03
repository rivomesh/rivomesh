package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Checks a compatible Kafka service on an empty, pre-created topic and unused consumer group. */
public final class VendorKafkaAcceptance {
    private static final Duration TIMEOUT = Duration.ofSeconds(12);

    public static void main(String[] args) {
        try {
            if (args.length != 1 || !Set.of("publish", "consume").contains(args[0]))
                throw new IllegalArgumentException("CHOOSE_PUBLISH_OR_CONSUME");
            String topic = name("RIVOMESH_KAFKA_TEST_TOPIC");
            String group = name("RIVOMESH_KAFKA_TEST_GROUP");
            String event = name("RIVOMESH_KAFKA_TEST_EVENT");
            var source = source();
            var properties = KafkaCdcSource.connection(source);
            var partition = new TopicPartition(topic, 0);
            KafkaIngressTransport.Topic identity;
            try (var admin = Admin.create(properties)) {
                identity = KafkaIngressTransport.inspect(admin, topic);
            }
            if (!identity.partitions().equals(List.of(0)))
                throw new IllegalStateException("DEDICATED_TEST_TOPIC_MUST_HAVE_ONE_PARTITION");
            properties.setProperty("group.id", group);
            properties.setProperty("enable.auto.commit", "false");
            properties.setProperty("isolation.level", "read_committed");
            properties.setProperty("allow.auto.create.topics", "false");
            try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new ByteArrayDeserializer())) {
                consumer.assign(List.of(partition));
                long beginning = consumer.beginningOffsets(Set.of(partition), TIMEOUT).get(partition);
                long end = consumer.endOffsets(Set.of(partition), TIMEOUT).get(partition);
                if (args[0].equals("publish")) {
                    if (beginning != end || consumer.committed(Set.of(partition), TIMEOUT).get(partition) != null)
                        throw new IllegalStateException("EMPTY_TEST_TOPIC_AND_UNUSED_GROUP_REQUIRED");
                    publish(topic, event, source.kafka);
                } else {
                    consume(consumer, partition, event, beginning, end);
                }
            }
            System.out.println("VENDOR_KAFKA_TOPIC_IDENTITY " + Codec.sha256(identity.identity()));
        } catch (Exception failure) {
            String code = failure instanceof io.github.rivomesh.SyncFailure sync ? sync.code : failure.getMessage();
            if (code == null || !code.matches("[A-Z][A-Z0-9_]{1,120}")) code = failure.getClass().getSimpleName();
            System.err.println("VENDOR_KAFKA_ACCEPTANCE_FAILED " + code);
            System.exit(1);
        }
    }

    private static Config.Source source() {
        var source = new Config.Source();
        source.clusterId = "vendor-kafka-test";
        source.username = System.getenv("RIVOMESH_KAFKA_SOURCE_USER");
        source.password = System.getenv("RIVOMESH_KAFKA_SOURCE_PASSWORD");
        source.kafka = new Config.KafkaSource();
        source.kafka.bootstrapServers = Arrays.stream(required("RIVOMESH_KAFKA_BOOTSTRAP").split(",", -1))
                .map(String::trim).toList();
        source.kafka.securityProtocol = System.getenv().getOrDefault("RIVOMESH_KAFKA_SECURITY_PROTOCOL", "SASL_SSL");
        source.kafka.saslMechanism = System.getenv().getOrDefault("RIVOMESH_KAFKA_SASL_MECHANISM", "PLAIN");
        source.kafka.tlsTrustCertsFilePath = System.getenv("RIVOMESH_KAFKA_CA_PEM");
        KafkaCdcSource.validateConnection(source);
        return source;
    }

    private static void publish(String topic, String event, Config.KafkaSource connection) throws Exception {
        var target = new PipelineConfig.Target();
        target.id = "vendor-kafka-test";
        target.product = TargetProduct.KAFKA;
        target.url = "kafka://" + connection.bootstrapServers.getFirst();
        target.username = System.getenv("RIVOMESH_KAFKA_SINK_USER");
        target.password = System.getenv("RIVOMESH_KAFKA_SINK_PASSWORD");
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.endpoints = connection.bootstrapServers.stream().skip(1).map(host -> "kafka://" + host).toList();
        target.messaging.securityProtocol = connection.securityProtocol;
        target.messaging.saslMechanism = connection.saslMechanism;
        target.messaging.tlsTrustCertsFilePath = connection.tlsTrustCertsFilePath;
        target.messaging.autoCreate = false;
        target.messaging.topic = topic;
        String replicas = required("RIVOMESH_KAFKA_REPLICAS");
        target.messaging.replicas = Integer.parseInt(replicas);
        if (target.messaging.replicas < 1 || (connection.securityProtocol.startsWith("SASL_")
                && (target.username == null || target.password == null)))
            throw new IllegalArgumentException("TARGET_REPLICAS_OR_CREDENTIALS_INVALID");
        var message = new ConfirmedPublisher.Message();
        message.destination = topic;
        message.id = event;
        message.key = event;
        message.body = event.getBytes(StandardCharsets.UTF_8);
        try (var producer = new KafkaMessagePublisher(target)) {
            producer.require(Set.of(topic));
            producer.publish(List.of(message));
        }
        System.out.println("VENDOR_KAFKA_TARGET_POLICY_AND_PUBLISH_ACK_OK");
    }

    private static void consume(KafkaConsumer<String, byte[]> consumer, TopicPartition partition, String event,
                                long beginning, long end) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        if (end != beginning + 1) throw new IllegalStateException("EXPECTED_ONE_RETAINED_TEST_RECORD");
        consumer.seek(partition, beginning);
        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(500))) {
                if (!event.equals(record.key()) || !Arrays.equals(record.value(), event.getBytes(StandardCharsets.UTF_8)))
                    throw new IllegalStateException("TEST_RECORD_IDENTITY_OR_BYTES_CHANGED");
                long next = Math.addExact(record.offset(), 1);
                consumer.commitSync(Map.of(partition, new OffsetAndMetadata(next)), TIMEOUT);
                var stored = consumer.committed(Set.of(partition), TIMEOUT).get(partition);
                if (stored == null || stored.offset() != next)
                    throw new IllegalStateException("MANUAL_GROUP_OFFSET_NOT_CONFIRMED");
                System.out.println("VENDOR_KAFKA_SOURCE_RECORD_AND_DURABLE_GROUP_OFFSET_OK");
                return;
            }
        }
        throw new IllegalStateException("TEST_RECORD_UNAVAILABLE");
    }

    private static String name(String variable) {
        String value = required(variable);
        if (!value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new IllegalArgumentException(variable + "_INVALID");
        return value;
    }

    private static String required(String variable) {
        String value = System.getenv(variable);
        if (Objects.toString(value, "").isBlank()) throw new IllegalArgumentException(variable + "_REQUIRED");
        return value;
    }
}

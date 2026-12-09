package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.rivomesh.cdc.KafkaIngressTransport.TIMEOUT_MILLIS;

public final class KafkaCdcSource implements SourceAdapter {
    private static final String STAGE = "KAFKA_CAPTURE";
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);
    private static final Set<String> SECURITY_PROTOCOLS = Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    private static final Set<String> SASL_MECHANISMS = Set.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");

    public record Settings(String sourceId, String username, String password, List<String> bootstrapServers,
                           String topic, String groupId, String start, String securityProtocol, String saslMechanism,
                           String tlsTrustCertsFilePath) {}

    private final Settings settings;
    private final String generation, receiptTag;
    private final Properties client;
    private final Admin admin;
    private KafkaSourcePosition origin;
    private volatile Capture capture;

    public KafkaCdcSource(Settings settings, String pipelineId, String generation) {
        this.settings = settings;
        this.generation = generation;
        receiptTag = "rivomesh:" + Codec.sha256(pipelineId + "\u0000" + generation);
        client = connection(settings);
        admin = Admin.create(client);
    }

    public static void validateConnection(Settings settings) {
        if (settings == null || settings.bootstrapServers == null || settings.bootstrapServers.isEmpty()
                || settings.bootstrapServers.size() > 20)
            throw new IllegalArgumentException("KAFKA_SOURCE_BOOTSTRAP_INVALID");
        var addresses = new HashSet<String>();
        for (String address : settings.bootstrapServers) {
            if (address == null || !validBootstrapAddress(address, false).equalsIgnoreCase(address)
                    || !addresses.add(address.toLowerCase(java.util.Locale.ROOT)))
                throw new IllegalArgumentException("KAFKA_SOURCE_BOOTSTRAP_INVALID");
        }
        if (settings.securityProtocol == null || !SECURITY_PROTOCOLS.contains(settings.securityProtocol)
                || settings.saslMechanism == null || !SASL_MECHANISMS.contains(settings.saslMechanism)
                || settings.securityProtocol.startsWith("SASL_") && (settings.username == null
                    || settings.username.isBlank() || settings.password == null || settings.password.isEmpty())
                || settings.tlsTrustCertsFilePath != null && (!settings.securityProtocol.endsWith("SSL")
                    || !Path.of(settings.tlsTrustCertsFilePath).isAbsolute()))
            throw new IllegalArgumentException("KAFKA_SOURCE_SECURITY_INVALID");
    }

    public static String bootstrapAddress(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("kafka://"))
            throw new IllegalArgumentException("KAFKA_SOURCE_BOOTSTRAP_INVALID");
        return validBootstrapAddress(endpoint.substring("kafka://".length()), true);
    }

    private static String validBootstrapAddress(String address, boolean defaultPort) {
        try {
            URI uri = URI.create("kafka://" + address);
            int port = uri.getPort() == -1 && defaultPort ? 9092 : uri.getPort();
            if (uri.getHost() != null && port >= 1 && port <= 65535 && uri.getRawUserInfo() == null
                    && uri.getRawQuery() == null && uri.getRawFragment() == null && uri.getRawPath().isEmpty())
                return uri.getHost() + ":" + port;
        } catch (IllegalArgumentException ignored) {
            // The invalid address may include credentials, so keep the diagnostic free of the input.
        }
        throw new IllegalArgumentException("KAFKA_SOURCE_BOOTSTRAP_INVALID");
    }

    public static void probeConnection(Settings settings) throws Exception {
        validateConnection(settings);
        var admin = Admin.create(connection(settings));
        try {
            if (KafkaIngressTransport.await(admin.describeCluster().clusterId()) == null)
                throw new IllegalStateException("KAFKA_NATIVE_CLUSTER_IDENTITY_REQUIRED");
        } finally {
            admin.close(CLOSE_TIMEOUT);
        }
    }

    static Properties connection(Settings settings) {
        Properties properties = new Properties();
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", settings.bootstrapServers));
        properties.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, "rivomesh-source-" + settings.sourceId);
        properties.setProperty(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, String.valueOf(TIMEOUT_MILLIS));
        properties.setProperty(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, String.valueOf(TIMEOUT_MILLIS));
        properties.setProperty("security.protocol", settings.securityProtocol);
        KafkaIngressTransport.pemTrust(properties, settings.tlsTrustCertsFilePath);
        if (settings.securityProtocol.startsWith("SASL_"))
            KafkaMessagePublisher.configureSasl(properties, settings.saslMechanism, settings.username, settings.password);
        return properties;
    }

    private KafkaConsumer<byte[], byte[]> consumer() {
        Properties properties = new Properties();
        properties.putAll(client);
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, settings.groupId);
        properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        properties.setProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        properties.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "32");
        properties.setProperty(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        return new KafkaConsumer<>(properties, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    @Override public String type() { return "KAFKA"; }

    @Override public boolean hasRelationalSnapshot() { return false; }

    @Override public List<TableSchema> discover() throws Exception {
        try {
            KafkaIngressTransport.inspect(admin, settings.topic);
            requireAppendHistory();
            return List.of(KafkaIngressRecord.table());
        } catch (Exception error) {
            throw KafkaIngressTransport.failure(STAGE, error);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try {
            var topic = KafkaIngressTransport.inspect(admin, settings.topic);
            var offsets = new TreeMap<Integer, Long>();
            try (var reader = consumer()) {
                List<TopicPartition> partitions = partitions(topic);
                Map<TopicPartition, Long> initial = "EARLIEST".equals(settings.start)
                        ? reader.beginningOffsets(partitions) : reader.endOffsets(partitions);
                partitions.forEach(partition -> offsets.put(partition.partition(), initial.get(partition)));
            }
            return new KafkaSourcePosition(settings.sourceId, settings.groupId, topic, offsets, offsets).encode();
        } catch (Exception error) {
            throw KafkaIngressTransport.failure(STAGE, error);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try {
            var current = KafkaIngressTransport.inspect(admin, settings.topic);
            requireAppendHistory();
            validateIdentity(current, captured, dependencies);
            var offsets = KafkaIngressTransport.await(admin.listConsumerGroupOffsets(settings.groupId)
                    .partitionsToOffsetAndMetadata());
            if (captured == null) {
                if (!offsets.isEmpty()) throw new IllegalStateException("KAFKA_SOURCE_GROUP_ALREADY_IN_USE");
            } else {
                var position = decode(captured);
                requireGroupOffsets(position, offsets);
                try (var reader = consumer()) {
                    requireRetained(position, reader);
                }
            }
        } catch (Exception error) {
            throw KafkaIngressTransport.failure(STAGE, error);
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try {
            validateIdentity(KafkaIngressTransport.inspect(admin, settings.topic), captured, dependencies);
            requireAppendHistory();
        } catch (Exception error) {
            throw KafkaIngressTransport.failure(STAGE, error);
        }
    }

    private void requireAppendHistory() throws Exception {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, settings.topic);
        var config = KafkaIngressTransport.await(admin.describeConfigs(Set.of(resource)).all()).get(resource);
        var cleanup = config.get(TopicConfig.CLEANUP_POLICY_CONFIG);
        var unclean = config.get(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG);
        if (cleanup == null || !"delete".equals(cleanup.value()) || unclean == null || !"false".equals(unclean.value()))
            throw new IllegalStateException("KAFKA_SOURCE_APPEND_HISTORY_REQUIRED");
    }

    private void validateIdentity(KafkaIngressTransport.Topic current, SourcePosition captured,
                                  List<SourcePosition> dependencies) {
        KafkaSourcePosition durable = captured == null ? null : decode(captured);
        if (durable != null && !current.equals(durable.topic()))
            throw new IllegalStateException("KAFKA_SOURCE_TOPIC_OR_PARTITIONS_CHANGED");
        for (SourcePosition dependency : dependencies) {
            var required = decode(dependency);
            if (!current.equals(required.topic()) || durable == null || !durable.covers(required))
                throw new IllegalStateException("KAFKA_SOURCE_DEPENDENCY_MISMATCH");
        }
    }

    private void requireGroupOffsets(KafkaSourcePosition durable, Map<TopicPartition, OffsetAndMetadata> offsets) {
        for (var entry : offsets.entrySet()) {
            TopicPartition partition = entry.getKey();
            OffsetAndMetadata offset = entry.getValue();
            if (offset == null) continue;
            Long origin = durable.origin().get(partition.partition());
            Long next = durable.next().get(partition.partition());
            if (!settings.topic.equals(partition.topic()) || origin == null || !receiptTag.equals(offset.metadata())
                    || offset.offset() < origin || offset.offset() > next)
                throw new IllegalStateException("KAFKA_SOURCE_GROUP_OR_OFFSET_CHANGED");
        }
    }

    private static void requireRetained(KafkaSourcePosition durable, KafkaConsumer<byte[], byte[]> reader) {
        List<TopicPartition> partitions = partitions(durable.topic());
        var earliest = reader.beginningOffsets(partitions);
        var latest = reader.endOffsets(partitions);
        for (TopicPartition partition : partitions) {
            long offset = durable.next().get(partition.partition());
            if (offset < earliest.get(partition) || offset > latest.get(partition))
                throw new IllegalStateException("KAFKA_SOURCE_DURABLE_OFFSET_OUTSIDE_RETENTION");
        }
    }

    private static List<TopicPartition> partitions(KafkaIngressTransport.Topic topic) {
        return topic.partitions().stream().map(partition -> new TopicPartition(topic.name(), partition)).toList();
    }

    private KafkaSourcePosition decode(SourcePosition position) {
        return KafkaSourcePosition.decode(position, settings.sourceId, settings.topic, settings.groupId);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        return position != null && decode(position).includes(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema table) {
        if (origin == null || !KafkaIngressRecord.table().id.equals(table.id))
            throw new IllegalStateException("KAFKA_SOURCE_BASELINE_REQUIRED");
        SourcePosition baseline = origin.encode();
        return new Snapshot() {
            @Override public SourcePosition baseline() { return baseline; }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        var durable = decode(captured);
        origin = durable.initial();
        var result = new Capture(durable, receiver);
        capture = result;
        result.thread.start();
        return result;
    }

    @Override public void close() throws Exception {
        var current = capture;
        try {
            if (current != null) current.close();
        } finally {
            admin.close(CLOSE_TIMEOUT);
        }
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile Exception failure;
        private volatile KafkaConsumer<byte[], byte[]> reader;
        private KafkaSourcePosition durable;

        private Capture(KafkaSourcePosition durable, Receiver receiver) {
            this.durable = durable;
            this.receiver = receiver;
            thread = new Thread(this::run, "rivomesh-kafka-capture");
            thread.setDaemon(true);
        }

        private void run() {
            try {
                runConsumer();
            } catch (WakeupException wakeup) {
                if (!closed.get()) failure = wakeup;
            } catch (OffsetOutOfRangeException expired) {
                failure = new IllegalStateException("KAFKA_SOURCE_DURABLE_OFFSET_OUTSIDE_RETENTION", expired);
            } catch (Exception error) {
                if (!closed.get()) failure = KafkaIngressTransport.failure(STAGE, error);
            }
        }

        private void runConsumer() throws Exception {
            var client = consumer();
            reader = client;
            try {
                if (closed.get()) return;
                List<TopicPartition> partitions = partitions(durable.topic());
                var prior = client.committed(Set.copyOf(partitions));
                requireGroupOffsets(durable, prior);
                requireRetained(durable, client);
                requireIdentity();
                client.assign(partitions);
                for (TopicPartition partition : partitions)
                    client.seek(partition, durable.next().get(partition.partition()));
                Map<TopicPartition, OffsetAndMetadata> recovered = new HashMap<>();
                for (TopicPartition partition : partitions) {
                    long offset = durable.next().get(partition.partition());
                    var broker = prior.get(partition);
                    if (broker == null || broker.offset() < offset) recovered.put(partition, receipt(offset));
                }
                confirm(client, recovered);
                while (!closed.get()) {
                    var records = client.poll(Duration.ofMillis(500));
                    if (records.isEmpty()) continue;
                    requireIdentity();
                    Map<TopicPartition, OffsetAndMetadata> processed = new HashMap<>();
                    for (var record : records) {
                        if (closed.get()) return;
                        var advanced = durable.following(record.partition(), record.offset());
                        var message = KafkaIngressRecord.from(durable.topic(), record);
                        receiver.committed(message.transaction(generation, advanced));
                        durable = advanced;
                        processed.put(new TopicPartition(record.topic(), record.partition()),
                                receipt(durable.next().get(record.partition())));
                    }
                    confirm(client, processed);
                }
            } finally {
                reader = null;
                if (closed.get()) Thread.interrupted();
                client.close(CLOSE_TIMEOUT);
            }
        }

        private OffsetAndMetadata receipt(long offset) {
            return new OffsetAndMetadata(offset, receiptTag);
        }

        private void requireIdentity() throws Exception {
            if (!durable.topic().equals(KafkaIngressTransport.inspect(admin, settings.topic)))
                throw new IllegalStateException("KAFKA_SOURCE_TOPIC_OR_PARTITIONS_CHANGED");
        }

        private void confirm(KafkaConsumer<byte[], byte[]> client, Map<TopicPartition, OffsetAndMetadata> offsets)
                throws Exception {
            if (closed.get() || offsets.isEmpty()) return;
            requireIdentity();
            client.commitSync(offsets, Duration.ofMillis(TIMEOUT_MILLIS));
        }

        @Override public void check() throws Exception {
            Exception error = failure;
            if (error != null) throw error;
        }

        @Override public void close() throws InterruptedException {
            if (closed.compareAndSet(false, true)) {
                receiver.cancelled();
                var active = reader;
                if (active != null) active.wakeup();
                thread.interrupt();
            }
            thread.join(TIMEOUT_MILLIS + 2_000);
            if (thread.isAlive()) throw new IllegalStateException("KAFKA_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

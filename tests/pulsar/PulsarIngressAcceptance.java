package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.transport.pulsar.PulsarIngressTransport;
import io.github.rivomesh.transport.pulsar.PulsarIngressTransport.Id;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class PulsarIngressAcceptance {
    private static final String BROKER = "pulsar://pulsar:6650";
    private static final String ADMIN = "http://pulsar:8080";
    private static final String TOPIC = "persistent://public/default/ingress";
    private static final String INSTANCE = "51923702-9055-4f58-9727-351ac7550ce9";
    private static final byte[] KEY = {(byte) 0xff, 0, 1};

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "initialize" -> initialize();
            case "seed" -> seed(Integer.parseInt(args[1]));
            case "receipt" -> receipt();
            case "verify" -> await(() -> postgres(Integer.parseInt(args[1])), "PostgreSQL rows");
            case "captured" -> await(PulsarIngressAcceptance::confirmed, "Pulsar durable cursor");
            case "identity" -> verifyReplacedIdentity();
            default -> throw new AssertionError("Unknown phase");
        }
    }

    private static PulsarAdmin admin() throws Exception {
        return PulsarAdmin.builder().serviceHttpUrl(ADMIN).connectionTimeout(2, TimeUnit.SECONDS)
                .readTimeout(15, TimeUnit.SECONDS).requestTimeout(15, TimeUnit.SECONDS).build();
    }

    private static void initialize() throws Exception {
        try (var admin = admin()) {
            await(() -> admin.clusters().getClusters().contains("standalone"), "Pulsar broker");
            admin.namespaces().setNamespaceReplicationClusters("public/default", Set.of("standalone"));
            admin.topics().createNonPartitionedTopic(TOPIC, Map.of(PulsarIngressTransport.TOPIC_INSTANCE, INSTANCE));
            admin.topics().createNonPartitionedTopic("persistent://public/default/vendor-acceptance");
            var policies = admin.topicPolicies();
            policies.setRetention(TOPIC, new RetentionPolicies(-1, -1));
            policies.setMessageTTL(TOPIC, 0);
            policies.setInactiveTopicPolicies(TOPIC, new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions, 0, false));
            await(() -> policies.getRetention(TOPIC, true) != null && policies.getMessageTTL(TOPIC, true) != null
                    && policies.getInactiveTopicPolicies(TOPIC, true) != null, "topic policies");
        }
    }

    private static void seed(int ordinal) throws Exception {
        try (var client = PulsarClient.builder().serviceUrl(BROKER).ioThreads(1).listenerThreads(1).build();
                var producer = client.newProducer(Schema.BYTES).topic(TOPIC).enableBatching(false).create()) {
            var message = producer.newMessage().property("fixture", Integer.toString(ordinal)).eventTime(100L + ordinal);
            if (ordinal == 1) message.keyBytes(KEY);
            message.value(payload(ordinal)).send();
        }
    }

    private static byte[] payload(int ordinal) { return new byte[]{(byte) ordinal, 0, (byte) 0x80}; }

    private static PipelineConfig config() throws Exception { return PipelineConfig.load(Path.of("/fixture/task.yml")); }

    private static void receipt() throws Exception {
        var config = config();
        config.pipelineId = "pulse-receipt-fixture";
        config.source.brokerSourceOptions("pulsar").put("subscription", "receipt");
        String generation = "receipt-generation";
        String group = "receipt." + Codec.sha256(config.pipelineId + "\u0000" + generation);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicReference<SourceTransaction> first = new AtomicReference<>();
        SourcePosition capture;
        try (var source = BrokerMessageBindings.open(config, generation); var admin = admin()) {
            source.validateFailover(null, List.of());
            capture = source.position();
            try (var stream = source.stream(capture, transaction -> {
                first.set(transaction);
                entered.countDown();
                if (!release.await(20, TimeUnit.SECONDS)) throw new IllegalStateException("FIXTURE_TIMEOUT");
                throw new IllegalStateException("FIXTURE_JOURNAL_REJECTED");
            })) {
                if (!entered.await(20, TimeUnit.SECONDS)) {
                    stream.check();
                    throw new AssertionError("Did not deliver message");
                }
                try {
                    require(cursor(admin, group).entry() == -1, "Pulsar ACK preceded durable journal callback");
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
                }, "injected journal rejection");
                require(cursor(admin, group).entry() == -1, "Pulsar ACK followed a failed journal callback");
            }
        }
        try (var source = BrokerMessageBindings.open(config, generation); var admin = admin()) {
            source.validateFailover(capture, List.of(capture));
            var replayed = new AtomicReference<SourceTransaction>();
            try (var stream = source.stream(capture, replayed::set)) {
                await(() -> {
                    stream.check();
                    return cursor(admin, group).entry() >= 0;
                }, "redelivered and captured message");
                require(replayed.get() != null
                        && Codec.encode(first.get()).equals(Codec.encode(replayed.get())), "Pulsar replay changed payload");
                source.validateFailover(replayed.get().position, List.of(capture));
            }
            try {
                source.validateFailover(capture, List.of(capture));
                throw new AssertionError("Subscription ahead of restored journal was accepted");
            } catch (IllegalStateException rejected) {
                require("PULSAR_SOURCE_SUBSCRIPTION_POSITION_CHANGED".equals(rejected.getMessage()), rejected.getMessage());
            }
            System.out.println("PULSAR_SOURCE_CURSOR_AHEAD_REFUSED");
        }
        System.out.println("PULSAR_SOURCE_JOURNAL_BEFORE_ACK_AND_NATIVE_REPLAY_OK");
    }

    private static Id cursor(PulsarAdmin admin, String group) throws Exception {
        return Id.parse(admin.topics().getInternalStats(TOPIC).cursors.get(group).markDeletePosition);
    }

    private static boolean confirmed() throws Exception {
        try (var admin = admin()) {
            if (!(admin.topics().getLastMessageId(TOPIC) instanceof MessageIdAdv latest)) return false;
            var head = new Id(latest.getLedgerId(), latest.getEntryId());
            var groups = admin.topics().getSubscriptions(TOPIC);
            for (String group : groups) {
                if (group.startsWith("rivomesh-ingress.") && head.equals(cursor(admin, group))) return true;
            }
            return false;
        }
    }

    private static boolean postgres(int expected) throws Exception {
        try (var c = DriverManager.getConnection("jdbc:postgresql://postgres:5432/postgres", "postgres", "fixture");
                var statement = c.createStatement();
                var rows = statement.executeQuery("""
                        SELECT source_id, topic_name, topic_instance, ledger_id, entry_id, publish_time_ms, event_time_ms,
                               message_key, message_value, message_properties ->> 'fixture'
                        FROM landing.messages ORDER BY ledger_id, entry_id
                        """)) {
            int count = 0;
            while (rows.next()) {
                require("pulsar-fixture".equals(rows.getString(1)) && TOPIC.equals(rows.getString(2))
                        && INSTANCE.equals(rows.getString(3)), "Pulsar row identity changed");
                int ordinal = ++count;
                require(rows.getLong(4) >= 0 && rows.getLong(5) >= 0 && rows.getLong(6) > 0
                        && rows.getLong(7) == 100L + ordinal && Integer.toString(ordinal).equals(rows.getString(10)),
                        "Pulsar position or metadata changed");
                require(Arrays.equals(ordinal == 1 ? KEY : null, rows.getBytes(8))
                        && Arrays.equals(payload(ordinal), rows.getBytes(9)), "Pulsar content changed");
            }
            return count == expected;
        }
    }

    private static void verifyReplacedIdentity() throws Exception {
        try (var source = BrokerMessageBindings.open(config(), "identity-fixture"); var admin = admin()) {
            SourcePosition original = source.position();
            admin.topics().updateProperties(TOPIC,
                    Map.of(PulsarIngressTransport.TOPIC_INSTANCE, "cfe0b4f1-98dd-4c6a-a31b-3dd0f8d309d0"));
            try {
                source.validateFailover(original, List.of());
                throw new AssertionError("Updated topic marker accepted");
            } catch (IllegalStateException changed) {
                require("PULSAR_SOURCE_TOPIC_CHANGED".equals(changed.getMessage()), changed.getMessage());
            }
        }
        System.out.println("PULSAR_SOURCE_TOPIC_IDENTITY_CHANGE_REFUSED");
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
            } catch (Exception rejected) {
                last = rejected;
            }
            Thread.sleep(150);
        }
        throw new IllegalStateException("Timed out waiting for " + description, last);
    }
}

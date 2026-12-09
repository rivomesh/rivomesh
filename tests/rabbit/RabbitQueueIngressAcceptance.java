package io.github.rivomesh.cdc;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class RabbitQueueIngressAcceptance {
    private static final String QUEUE = "queue-ingress", RECEIPT_QUEUE = "queue-receipt";
    private static final String INSTANCE = "b57e0819-779a-4adf-b4b0-cc3d5d6e57f9";
    private static final String RECEIPT_INSTANCE = "033fe08f-4632-4869-a949-795be729c5e7";

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "initialize" -> initialize();
            case "seed" -> seed(QUEUE, Integer.parseInt(args[1]));
            case "receipt" -> receipt();
            case "verify" -> await(() -> postgres(Integer.parseInt(args[1])), "PostgreSQL rows");
            case "empty" -> await(RabbitQueueIngressAcceptance::empty, "empty broker queue");
            case "identity" -> identity();
            default -> throw new IllegalArgumentException("Unknown fixture phase");
        }
    }

    private static Connection connection() throws Exception {
        var factory = new ConnectionFactory();
        factory.setUri("amqp://rabbit:5672");
        factory.setUsername("ingress");
        factory.setPassword("rabbit-fixture");
        factory.setConnectionTimeout(2000);
        factory.setHandshakeTimeout(2000);
        factory.setChannelRpcTimeout(3000);
        factory.setAutomaticRecoveryEnabled(false);
        return factory.newConnection();
    }

    private static Map<String, Object> durable(String instance) {
        return Map.of("x-queue-type", "quorum", "x-delivery-limit", -1, RabbitIngressQueue.QUEUE_INSTANCE, instance);
    }

    private static void initialize() throws Exception {
        await(() -> {
            try (var connection = connection(); var channel = connection.createChannel()) {
                channel.queueDeclare(QUEUE, true, false, false, durable(INSTANCE));
                channel.queueDeclare(RECEIPT_QUEUE, true, false, false, durable(RECEIPT_INSTANCE));
                return true;
            }
        }, "durable queues");
        seed(RECEIPT_QUEUE, 1);
    }

    private static byte[] value(int ordinal) { return new byte[]{0, (byte) ordinal, (byte) 0x80}; }

    private static void seed(String queue, int ordinal) throws Exception {
        try (var connection = connection(); var channel = connection.createChannel()) {
            var props = new AMQP.BasicProperties.Builder().messageId("fixture-" + ordinal).deliveryMode(2)
                    .contentType("application/octet-stream").headers(Map.of("binary", new byte[]{(byte) 0xff, 0})).build();
            channel.confirmSelect();
            channel.basicPublish("", queue, true, props, value(ordinal));
            channel.waitForConfirmsOrDie(5_000);
        }
    }

    private static PipelineConfig config() throws Exception { return PipelineConfig.load(Path.of("/fixture/task.yml")); }

    private static void receipt() throws Exception {
        var config = config();
        config.source.brokerSourceOptions("rabbitQueue").put("queue", RECEIPT_QUEUE);
        String generation = "receipt-fixture";
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var first = new AtomicReference<SourceTransaction>();
        SourcePosition boundary;
        try (var source = BrokerMessageBindings.open(config, generation)) {
            source.validateFailover(null, List.of());
            boundary = source.position();
            try (var stream = source.stream(boundary, transaction -> {
                first.set(transaction);
                entered.countDown();
                if (!release.await(20, TimeUnit.SECONDS)) throw new IllegalStateException("FIXTURE_TIMEOUT");
                throw new IllegalStateException("FIXTURE_STORAGE_REJECTED");
            })) {
                if (!entered.await(20, TimeUnit.SECONDS)) {
                    stream.check();
                    throw new AssertionError("No native queued delivery");
                }
                release.countDown();
                await(() -> {
                    try {
                        stream.check();
                        return false;
                    } catch (IllegalStateException rejected) {
                        require("FIXTURE_STORAGE_REJECTED".equals(rejected.getMessage()), rejected.getMessage());
                        return true;
                    }
                }, "journal failure");
            }
        }
        try (var source = BrokerMessageBindings.open(config, generation)) {
            source.validateFailover(boundary, List.of(boundary));
            var restored = new AtomicReference<SourceTransaction>();
            try (var stream = source.stream(boundary, restored::set)) {
                await(() -> {
                    stream.check();
                    return restored.get() != null;
                }, "redelivered AMQP message");
                require(Codec.encode(first.get()).equals(Codec.encode(restored.get())),
                        "Broker redelivery changed the stable message record");
            }
        }
        System.out.println("RABBIT_QUEUE_ACK_AFTER_JOURNAL_AND_NATIVE_REDELIVERY_OK");
    }

    private static boolean empty() throws Exception {
        try (var connection = connection(); var channel = connection.createChannel()) {
            return channel.queueDeclarePassive(QUEUE).getMessageCount() == 0;
        }
    }

    private static boolean postgres(int expected) throws Exception {
        try (var c = DriverManager.getConnection("jdbc:postgresql://postgres:5432/postgres", "postgres", "fixture");
                var statement = c.createStatement();
                var rows = statement.executeQuery("""
                        SELECT source_id, queue_name, queue_instance, message_id, message_exchange, routing_key,
                               message_value, message_properties -> 'headers' -> 'binary' = '["bytes","/wA="]'::jsonb
                        FROM landing.messages ORDER BY message_id
                        """)) {
            int count = 0;
            while (rows.next()) {
                int ordinal = ++count;
                require("rabbit-source".equals(rows.getString(1)) && QUEUE.equals(rows.getString(2))
                        && INSTANCE.equals(rows.getString(3)) && ("fixture-" + ordinal).equals(rows.getString(4)),
                        "RabbitMQ message identity changed");
                require("".equals(rows.getString(5)) && QUEUE.equals(rows.getString(6))
                        && Arrays.equals(value(ordinal), rows.getBytes(7)) && rows.getBoolean(8),
                        "RabbitMQ payload or headers changed");
            }
            return count == expected;
        }
    }

    private static void identity() throws Exception {
        var config = config();
        config.source.brokerSourceOptions("rabbitQueue").put("queue", RECEIPT_QUEUE);
        try (var source = BrokerMessageBindings.open(config, "identity"); var connection = connection();
                var channel = connection.createChannel()) {
            var original = source.position();
            channel.queueDelete(RECEIPT_QUEUE);
            channel.queueDeclare(RECEIPT_QUEUE, true, false, false, durable("c4870a15-6a90-4bab-b71a-8d2c8d377200"));
            try {
                source.validateFailover(original, List.of());
                throw new AssertionError("Replacement queue accepted");
            } catch (IllegalStateException rejected) {
                require("RABBIT_QUEUE_SOURCE_INSTANCE_CHANGED".equals(rejected.getMessage()), rejected.getMessage());
            }
        }
        System.out.println("RABBIT_QUEUE_REPLACEMENT_REFUSED");
    }

    private static void require(boolean condition, String error) {
        if (!condition) throw new AssertionError(error);
    }

    private interface Check { boolean ready() throws Exception; }

    private static void await(Check check, String label) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (check.ready()) return;
            } catch (Exception error) {
                last = error;
            }
            Thread.sleep(150);
        }
        throw new IllegalStateException("Timed out waiting for " + label, last);
    }
}

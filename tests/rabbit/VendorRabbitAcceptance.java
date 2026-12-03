import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

/** Exercises the AMQP data plane of a dedicated, pre-created test queue. */
public final class VendorRabbitAcceptance {
    public static void main(String[] args) {
        try {
            require(args.length == 1, "USE_PUBLISH_REQUEUE_CONSUME_OR_CONFIRMED");
            run(args[0]);
        } catch (Exception failure) {
            String reason = failure instanceof ProbeFailure ? failure.getMessage() : failure.getClass().getSimpleName();
            System.err.println("VENDOR_RABBIT_ACCEPTANCE_FAILED " + reason);
            System.exit(1);
        }
    }

    private static void run(String phase) throws Exception {
        String queue = required("QUEUE"), id = required("EVENT");
        require(id.matches("[A-Za-z0-9._-]{1,128}"), "INVALID_TEST_EVENT_ID");
        byte[] body = ("rivomesh-probe-" + id).getBytes(StandardCharsets.UTF_8);
        if ("publish".equals(phase)) {
            try (var reader = factory("SOURCE").newConnection(); var channel = reader.createChannel()) {
                require(channel.basicGet(queue, false) == null, "DEDICATED_QUEUE_MUST_BE_EMPTY");
            }
            try (var writer = factory("SINK").newConnection(); var channel = writer.createChannel()) {
                channel.queueDeclarePassive(queue);
                channel.confirmSelect();
                var returned = new AtomicBoolean();
                channel.addReturnListener(message -> returned.set(true));
                var properties = new AMQP.BasicProperties.Builder().messageId(id).deliveryMode(2).build();
                channel.basicPublish("", queue, true, properties, body);
                channel.waitForConfirmsOrDie(10_000);
                require(!returned.get(), "PUBLISH_UNROUTABLE");
            }
            System.out.println("VENDOR_RABBIT_PERSISTENT_CONFIRM_OK");
            return;
        }
        try (var reader = factory("SOURCE").newConnection(); var channel = reader.createChannel()) {
            switch (phase) {
                case "requeue", "consume" -> {
                    GetResponse delivery = channel.basicGet(queue, false);
                    require(delivery != null && id.equals(delivery.getProps().getMessageId())
                            && Integer.valueOf(2).equals(delivery.getProps().getDeliveryMode())
                            && Arrays.equals(body, delivery.getBody()), "PERSISTENT_EVENT_MISMATCH");
                    settle(channel, delivery, phase);
                }
                case "confirmed" -> {
                    require(channel.basicGet(queue, false) == null, "ACK_NOT_RETAINED");
                    System.out.println("VENDOR_RABBIT_DURABLE_ACK_OK");
                }
                default -> throw new ProbeFailure("USE_PUBLISH_REQUEUE_CONSUME_OR_CONFIRMED");
            }
        }
    }

    private static void settle(Channel channel, GetResponse delivery, String phase) throws Exception {
        long tag = delivery.getEnvelope().getDeliveryTag();
        if ("requeue".equals(phase)) {
            channel.basicNack(tag, false, true);
            System.out.println("VENDOR_RABBIT_REQUEUE_OK");
        } else {
            require(delivery.getEnvelope().isRedeliver(), "REDELIVERY_FLAG_MISSING");
            channel.basicAck(tag, false);
            System.out.println("VENDOR_RABBIT_ORIGINAL_ID_ACK_OK");
        }
    }

    private static ConnectionFactory factory(String role) throws Exception {
        var endpoint = URI.create(required("ENDPOINT"));
        require(endpoint.getHost() != null && endpoint.getRawUserInfo() == null && endpoint.getRawQuery() == null
                && endpoint.getRawFragment() == null && ("amqp".equals(endpoint.getScheme())
                || "amqps".equals(endpoint.getScheme())), "INVALID_AMQP_ENDPOINT");
        var factory = new ConnectionFactory();
        factory.setUri(endpoint);
        factory.setUsername(required(role + "_USER"));
        factory.setPassword(required(role + "_PASSWORD"));
        factory.setAutomaticRecoveryEnabled(false);
        factory.setTopologyRecoveryEnabled(false);
        factory.setConnectionTimeout(5_000);
        factory.setHandshakeTimeout(5_000);
        factory.setChannelRpcTimeout(10_000);
        if ("amqps".equals(endpoint.getScheme())) factory.enableHostnameVerification();
        return factory;
    }

    private static String required(String key) {
        String name = "RIVOMESH_RABBIT_" + key;
        String value = System.getenv(name);
        require(value != null && !value.isBlank(), name + "_REQUIRED");
        return value;
    }

    private static void require(boolean success, String failure) {
        if (!success) throw new ProbeFailure(failure);
    }

    private static final class ProbeFailure extends IllegalArgumentException {
        ProbeFailure(String code) { super(code); }
    }
}

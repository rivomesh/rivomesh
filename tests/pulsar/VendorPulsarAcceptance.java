package io.github.rivomesh.transport.pulsar;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;

/** Data-plane probe for a pre-created non-partitioned test topic and a dedicated, initially unused subscription. */
public final class VendorPulsarAcceptance {
    public static void main(String[] args) {
        try {
            if (args.length == 0 || !Set.of("publish", "rollback", "consume", "confirmed").contains(args[0]))
                throw new IllegalArgumentException("PULSAR_VENDOR_PHASE_INVALID");
            String topic = required("RIVOMESH_PULSAR_TEST_TOPIC");
            String subscription = required("RIVOMESH_PULSAR_TEST_SUBSCRIPTION");
            String event = required("RIVOMESH_PULSAR_TEST_EVENT");
            if (!PulsarTransport.Settings.configuredTopic(topic) || !subscription.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                    || !event.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
                throw new IllegalArgumentException("PULSAR_VENDOR_TEST_RESOURCE_INVALID");
            byte[] body = event.getBytes(StandardCharsets.UTF_8);
            try (var source = client("SOURCE");
                 var consumer = source.newConsumer(Schema.BYTES).topic(topic).subscriptionName(subscription)
                         .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                         .subscriptionMode(SubscriptionMode.Durable).subscriptionType(SubscriptionType.Exclusive)
                         .receiverQueueSize(1).acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).isAckReceiptEnabled(true).subscribe()) {
                switch (args[0]) {
                    case "publish" -> {
                        if (consumer.receive(750, TimeUnit.MILLISECONDS) != null)
                            throw new IllegalStateException("PULSAR_VENDOR_TEST_SUBSCRIPTION_MUST_BE_EMPTY");
                        try (var sink = client("SINK");
                             var publisher = sink.newProducer(Schema.BYTES).topic(topic).enableBatching(false).create()) {
                            var id = publisher.newMessage().key(event).value(body).send();
                            System.out.println("VENDOR_PULSAR_PUBLISHED_ID " + encoded(id.toByteArray()));
                        }
                    }
                    case "rollback", "consume" -> {
                        if (args.length != 2) throw new IllegalArgumentException("PULSAR_VENDOR_MESSAGE_ID_REQUIRED");
                        var received = consumer.receive(12, TimeUnit.SECONDS);
                        if (received == null || !event.equals(received.getKey()) || !Arrays.equals(body, received.getData())
                                || !args[1].equals(encoded(received.getMessageId().toByteArray())))
                            throw new IllegalStateException("PULSAR_VENDOR_MESSAGE_ID_OR_PAYLOAD_CHANGED");
                        if (args[0].equals("consume")) consumer.acknowledge(received);
                        System.out.println("VENDOR_PULSAR_" + (args[0].equals("consume") ? "ACK_RECEIPT_OK" : "REDELIVERY_PENDING_OK"));
                    }
                    case "confirmed" -> {
                        if (consumer.receive(1500, TimeUnit.MILLISECONDS) != null)
                            throw new IllegalStateException("PULSAR_VENDOR_MESSAGE_REDELIVERED_AFTER_ACK");
                        System.out.println("VENDOR_PULSAR_DURABLE_ACK_OK");
                    }
                    default -> throw new IllegalArgumentException("PULSAR_VENDOR_PHASE_INVALID");
                }
            }
        } catch (Exception failure) {
            String code = failure.getMessage();
            if (code == null || !code.matches("[A-Z][A-Z0-9_]{1,120}")) code = failure.getClass().getSimpleName();
            System.err.println("VENDOR_PULSAR_ACCEPTANCE_FAILED " + code);
            System.exit(1);
        }
    }

    private static PulsarClient client(String role) throws Exception {
        var settings = new PulsarTransport.Settings();
        settings.serviceUrl = required("RIVOMESH_PULSAR_ENDPOINT");
        var address = java.net.URI.create(settings.serviceUrl);
        if (!Set.of("pulsar", "pulsar+ssl").contains(address.getScheme()) || address.getHost() == null
                || address.getUserInfo() != null || address.getQuery() != null || address.getFragment() != null
                || !(address.getRawPath().isEmpty() || address.getRawPath().equals("/")))
            throw new IllegalArgumentException("PULSAR_VENDOR_ENDPOINT_INVALID");
        settings.token = System.getenv("RIVOMESH_PULSAR_" + role + "_TOKEN");
        settings.tlsTrustCertsFilePath = System.getenv("RIVOMESH_PULSAR_CA_PEM");
        settings.listenerName = System.getenv("RIVOMESH_PULSAR_LISTENER");
        if (settings.listenerName != null && !PulsarTransport.validListenerName(settings.listenerName))
            throw new IllegalArgumentException("PULSAR_LISTENER_NAME_INVALID");
        return PulsarTransport.client(settings);
    }

    private static String encoded(byte[] bytes) { return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes); }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException(key + "_REQUIRED");
        return value;
    }
}

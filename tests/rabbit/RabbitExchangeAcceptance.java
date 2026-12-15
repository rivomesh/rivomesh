import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorProvider.Settings;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.RabbitQueueTargetProvider;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Uses separate business connections and the real AMQP publisher and management-backed receipt stream. */
class RabbitExchangeAcceptance {
    private static final String BINDING = "rivomesh:" + "1".repeat(64);
    private static final String EXCHANGE = "fixture.events";
    private static final String ROUTE = "sales.orders";
    private static final String GROUP_A = "business_a";
    private static final String GROUP_B = "business_b";

    public static void main(String[] args) throws Exception {
        String password = System.getenv("RABBITMQ_DEFAULT_PASS");
        var provider = new RabbitQueueTargetProvider();
        var settings = new Settings(args[0], "fixture", password, null, List.of(), Set.of("sales"),
                Map.of("exchange", EXCHANGE, "retainReceipts", "true", "adminUrl", args[1]),
                5000, 10000, true);
        var factory = new ConnectionFactory();
        factory.setUri(args[0]);
        factory.setUsername("fixture");
        factory.setPassword(password);
        try (var broker = factory.newConnection(); var topology = broker.createChannel();
             var workerA = broker.createChannel(); var workerB = broker.createChannel();
             var independent = broker.createChannel()) {
            var direct = new Settings(args[0], "fixture", password, null, List.of(), Set.of("sales"),
                    Map.of(), 5000, 10000, true);
            try (var publisher = provider.open(direct, BINDING)) {
                publisher.prepare(Set.of(ROUTE));
                publisher.publish(List.of(message("legacy-direct", "COMMIT")));
                acknowledge(independent, ROUTE, "legacy-direct");
            }
            declareExchange(topology);
            for (String name : List.of(GROUP_A, GROUP_B)) {
                topology.queueDeclare(name, true, false, false, Map.of("x-queue-type", "quorum"));
                topology.queueBind(name, EXCHANGE, "sales.#");
            }
            var first = message("event-1", "ROW");
            var second = message("event-2", "COMMIT");
            var arrivalsA = new LinkedBlockingQueue<Delivery>();
            var arrivalsB = new LinkedBlockingQueue<Delivery>();
            String consumerA = consume(workerA, arrivalsA);
            String consumerB = consume(workerB, arrivalsB);

            String progress;
            String identity;
            try (var publisher = provider.open(settings, BINDING)) {
                publisher.prepare(Set.of(ROUTE));
                publisher.publish(List.of(first, second));
                identity = publisher.identity();
                progress = publisher.confirmedProgress();
                require(progress != null, "Publisher must retain a COMMIT receipt");

                var a = take(arrivalsA);
                var b = take(arrivalsB);
                require(Set.of(id(a), id(b)).equals(Set.of(first.id, second.id)), "Workers must split one copy");
                workerA.basicAck(a.getEnvelope().getDeliveryTag(), false);
                workerB.basicAck(b.getEnvelope().getDeliveryTag(), false);
                workerA.basicCancel(consumerA);
                workerB.basicCancel(consumerB);
                acknowledge(independent, GROUP_B, first.id, second.id);
                require(topology.messageCount(GROUP_A) == 0 && topology.messageCount(GROUP_B) == 0,
                        "Business ACKs must remove both copies");

                publisher.verifyRetained(progress, Codec.sha256(identity), second.id, "COMMIT");
            }

            var retry = message("event-3", "COMMIT");
            try (var publisher = reopen(provider, settings, progress, identity)) {
                publisher.publish(List.of(retry));
                // Preserve the previous journal progress to simulate interruption after the broker confirms.
            }
            try (var publisher = reopen(provider, settings, progress, identity)) {
                publisher.publish(List.of(retry));
                acknowledge(independent, GROUP_A, retry.id, retry.id);
                acknowledge(independent, GROUP_B, retry.id, retry.id);
                String current = publisher.confirmedProgress();
                require(!current.equals(progress), "Replay must produce a new durable receipt");
                for (String name : List.of(GROUP_A, GROUP_B))
                    topology.queueUnbind(name, EXCHANGE, "sales.#");
                try {
                    publisher.publish(List.of(message("event-4", "COMMIT")));
                    throw new AssertionError("An unroutable publication must fail");
                } catch (SyncFailure failure) {
                    require("RABBIT_UNROUTABLE".equals(failure.code), "Wrong unroutable failure code");
                    require(current.equals(publisher.confirmedProgress()), "Unroutable publication advanced progress");
                }
            }
            topology.exchangeDelete(EXCHANGE);
            declareExchange(topology);
            try (var replacement = provider.open(settings, BINDING)) {
                replacement.resumeProgress(progress);
                replacement.require(Set.of(ROUTE));
                require(!identity.equals(replacement.identity()), "Replacement must change the identity pinned by the journal");
                try {
                    replacement.verifyRetained(progress, Codec.sha256(identity), second.id, "COMMIT");
                    throw new AssertionError("The old receipt must not prove a replacement exchange");
                } catch (IllegalStateException uncertain) {
                    require("RABBIT_RECOVERY_PUBLICATION_UNCERTAIN".equals(uncertain.getMessage()),
                            "Unexpected replacement verification failure");
                }
            }
        }
        System.out.println("PASS MC-02 exchange fan-out, competing workers, ACK independent recovery, stable-ID replay, mandatory return, ownership change");
    }

    private static ConfirmedPublisher reopen(RabbitQueueTargetProvider provider, Settings settings, String progress,
                                             String identity) throws Exception {
        var publisher = provider.open(settings, BINDING);
        try {
            publisher.resumeProgress(progress);
            publisher.require(Set.of(ROUTE));
            require(identity.equals(publisher.identity()), "Original exchange identity changed");
            return publisher;
        } catch (Exception | AssertionError failure) {
            publisher.close();
            throw failure;
        }
    }

    private static void declareExchange(Channel topology) throws Exception {
        topology.exchangeDeclare(EXCHANGE, "topic", true, false,
                Map.of("x-rivomesh-publication-id", UUID.randomUUID().toString()));
    }

    private static String consume(Channel worker, LinkedBlockingQueue<Delivery> deliveries) throws Exception {
        worker.basicQos(1);
        return worker.basicConsume(GROUP_A, false, (tag, delivery) -> deliveries.add(delivery), tag -> {});
    }

    private static Delivery take(LinkedBlockingQueue<Delivery> arrivals) throws Exception {
        Delivery delivery = arrivals.poll(10, TimeUnit.SECONDS);
        require(delivery != null, "Worker did not receive a publication");
        return delivery;
    }

    private static String id(Delivery delivery) {
        return delivery.getProperties().getMessageId();
    }

    private static void acknowledge(Channel reader, String queue, String... expected) throws Exception {
        for (String id : expected) {
            var delivery = reader.basicGet(queue, false);
            require(delivery != null && id.equals(delivery.getProps().getMessageId()), "Unexpected delivery in " + queue);
            require(id.equals(new String(delivery.getBody(), StandardCharsets.UTF_8)), "Publication changed on replay");
            reader.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        }
        require(reader.basicGet(queue, false) == null, "Unexpected additional copy in " + queue);
    }

    private static ConfirmedPublisher.Message message(String id, String kind) {
        var message = new ConfirmedPublisher.Message();
        message.destination = ROUTE;
        message.id = id;
        message.body = id.getBytes(StandardCharsets.UTF_8);
        message.headers.put("rivomesh_kind", kind);
        return message;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}

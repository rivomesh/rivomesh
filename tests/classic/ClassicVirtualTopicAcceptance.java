import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.ClassicAdminClient;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.classic.internal.jms.BytesMessage;
import io.github.rivomesh.classic.internal.jms.Session;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.activemq.ActiveMQConnectionFactory;

/** Uses the task-facing publisher and independent JMS consumers on the real Classic broker. */
class ClassicVirtualTopicAcceptance {
    private static final String TOPIC = "VirtualTopic.sales";
    private static final String BUSINESS_A = "Consumer.A." + TOPIC;
    private static final String BUSINESS_B = "Consumer.B." + TOPIC;
    private static final Set<String> ROUTES = Set.of("sales.orders");
    private static final String BINDING = "rivomesh:" + "2".repeat(64);

    public static void main(String[] args) throws Exception {
        var target = new PipelineConfig.Target();
        target.setProductId("ACTIVEMQ_CLASSIC");
        target.url = "activemq://" + args[0];
        target.username = "admin";
        target.password = System.getenv("RIVO_CLASSIC_TEST_PUBLISHER");
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.stream = "rivomesh";
        target.messaging.broker = "rivomesh-core";
        target.messaging.adminUrl = args[1] + "/api/jolokia/";
        target.messaging.setLegacyBrokerOption("classicVirtualTopic", Codec.JSON.getNodeFactory().textNode(TOPIC));
        var management = new ClassicAdminClient(target.messaging.adminUrl, target.username, target.password,
                target.messaging.broker, 5000, 10000);

        String committed;
        String identity;
        var consumerFactory = new ActiveMQConnectionFactory("tcp://" + args[0]);
        consumerFactory.setWatchTopicAdvisories(false);

        consumerFactory.getPrefetchPolicy().setQueuePrefetch(1);
        var connection = consumerFactory.createConnection("consumer", System.getenv("RIVO_CLASSIC_TEST_READER"));
        try {
            var workerOne = connection.createSession(true, Session.SESSION_TRANSACTED);
            var workerTwo = connection.createSession(true, Session.SESSION_TRANSACTED);
            var independent = connection.createSession(true, Session.SESSION_TRANSACTED);
            var a = workerOne.createConsumer(workerOne.createQueue(BUSINESS_A));
            var b = workerTwo.createConsumer(workerTwo.createQueue(BUSINESS_A));
            var c = independent.createConsumer(independent.createQueue(BUSINESS_B));
            connection.start();
            try (var publisher = MessagePublishers.open(target, BINDING)) {
                publisher.prepare(ROUTES);
                publisher.publish(List.of(event("event-one"), event("event-two")));
                var shared = new HashSet<>(List.of(eventId(a.receive(5000)), eventId(b.receive(5000))));
                require(shared.equals(Set.of("event-one", "event-two")), "Business A did not split one copy");
                workerOne.commit();
                workerTwo.commit();
                require(Set.of(eventId(c.receive(5000)), eventId(c.receive(5000))).equals(shared),
                        "Business B did not receive its own copy");
                independent.commit();
                require(a.receive(300) == null && b.receive(300) == null && c.receive(300) == null,
                        "Unexpected additional publication or owner marker");

                identity = publisher.identity();
                committed = publisher.confirmedProgress();
                require(committed != null, "Native receipt was not saved");
                require(management.count(BUSINESS_A) == 0 && management.count(BUSINESS_B) == 0,
                        "Business queues were not drained");
            }
        } finally {
            connection.close();
        }

        try (var restarted = MessagePublishers.open(target, BINDING)) {
            restarted.verifyRetained(committed, Codec.sha256(identity), "event-two", "COMMIT");
        }
        try (var restarted = MessagePublishers.open(target, BINDING)) {
            restarted.resumeProgress(committed);
            restarted.require(ROUTES);
            require(identity.equals(restarted.identity()), "Owner changed after ACK and restart");
            restarted.publish(List.of(event("event-three")));
        }

        // This account can publish to the topic and read the private queue but cannot write the receipt.
        target.username = "no_receipt";
        target.password = System.getenv("RIVO_CLASSIC_TEST_DENIED");
        long beforeA = management.count(BUSINESS_A);
        long beforeB = management.count(BUSINESS_B);
        try (var rejected = MessagePublishers.open(target, BINDING)) {
            rejected.resumeProgress(committed);
            rejected.require(ROUTES);
            try {
                rejected.publish(List.of(event("should-rollback")));
                throw new AssertionError("Receipt permission failure should abort the native transaction");
            } catch (SyncFailure failure) {
                require("CLASSIC_AUTHORIZATION_REJECTED".equals(failure.code), "Unexpected publish failure");
                require(committed.equals(rejected.confirmedProgress()), "Failed transaction advanced the receipt");
            }
        }
        require(beforeA == 1 && beforeB == 1 && management.count(BUSINESS_A) == beforeA
                && management.count(BUSINESS_B) == beforeB, "Receipt failure left committed business copies");
        System.out.println("PASS MC-03 native Virtual Topic fan-out, competing consumers, private receipt recovery, transaction rollback");
    }

    private static ConfirmedPublisher.Message event(String id) {
        var message = new ConfirmedPublisher.Message();
        message.id = id;
        message.destination = "sales.orders";
        message.body = id.getBytes(StandardCharsets.UTF_8);
        return message;
    }

    private static String eventId(io.github.rivomesh.classic.internal.jms.Message message) throws Exception {
        require(message instanceof BytesMessage, "No event bytes arrived");
        return message.getStringProperty("rivomesh_event_id");
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}

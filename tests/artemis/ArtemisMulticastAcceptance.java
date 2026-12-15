import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.MessagePublishers;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.TransportConfiguration;
import org.apache.activemq.artemis.api.core.client.ActiveMQClient;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.core.remoting.impl.netty.NettyConnectorFactory;

class ArtemisMulticastAcceptance {
    private static final String ADDRESS = "rivomesh.sales";
    private static final String BUSINESS_A = "business.a";
    private static final String BUSINESS_B = "business.b";
    private static final String BINDING = "rivomesh:" + "3".repeat(64);
    private static final Set<String> ROUTES = Set.of("sales.orders");

    public static void main(String[] args) throws Exception {
        var target = new PipelineConfig.Target();
        target.setProductId("ACTIVEMQ_ARTEMIS");
        target.url = "artemis://127.0.0.1:" + args[0];
        target.username = "rivomesh";
        target.password = System.getenv("ARTEMIS_PASSWORD");
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.stream = "rivomesh";
        target.messaging.setLegacyBrokerOption("artemisMulticastAddress", Codec.JSON.getNodeFactory().textNode(ADDRESS));

        var endpoint = new TransportConfiguration(NettyConnectorFactory.class.getName(), Map.of(
                "host", "127.0.0.1", "port", Integer.parseInt(args[0]), "useEpoll", false,
                "useKQueue", false, "nioRemotingThreads", 1));
        try (var locator = ActiveMQClient.createServerLocatorWithoutHA(endpoint)) {
            locator.setUseGlobalPools(false).setThreadPoolMaxSize(2).setScheduledThreadPoolMaxSize(1)
                    .setInitialConnectAttempts(1).setReconnectAttempts(0).setCallTimeout(5000).setConsumerWindowSize(0);
            try (var factory = locator.createSessionFactory();
                 var operator = worker(factory, target); var a = worker(factory, target);
                 var b = worker(factory, target); var independent = worker(factory, target)) {
                if (args.length == 2) return;
                operator.createAddress(new SimpleString(ADDRESS), RoutingType.MULTICAST, false);
                for (String queue : List.of(BUSINESS_A, BUSINESS_B))
                    operator.createQueue(new QueueConfiguration(queue).setAddress(ADDRESS)
                            .setRoutingType(RoutingType.MULTICAST).setDurable(true).setNonDestructive(false).setAutoDelete(false));

                String progress;
                String identity;
                try (var memberA = a.createConsumer(BUSINESS_A); var memberB = b.createConsumer(BUSINESS_A);
                     var other = independent.createConsumer(BUSINESS_B);
                     var publisher = MessagePublishers.open(target, BINDING)) {
                    publisher.prepare(ROUTES);
                    publisher.publish(List.of(event("first"), event("second")));
                    var one = memberA.receive(5000);
                    var two = memberB.receive(5000);
                    require(Set.of(id(one), id(two)).equals(Set.of("first", "second")), "Business A workers must split deliveries");
                    one.acknowledge();
                    two.acknowledge();
                    a.commit();
                    b.commit();

                    var copyOne = other.receive(5000);
                    var copyTwo = other.receive(5000);
                    require(Set.of(id(copyOne), id(copyTwo)).equals(Set.of("first", "second")), "Business B must receive its own copy");
                    copyOne.acknowledge();
                    copyTwo.acknowledge();
                    independent.commit();
                    require(a.queueQuery(new SimpleString(BUSINESS_A)).getMessageCount() == 0
                            && a.queueQuery(new SimpleString(BUSINESS_B)).getMessageCount() == 0,
                            "Business ACK did not drain both queues");
                    progress = publisher.confirmedProgress();
                    identity = publisher.identity();
                }
                try (var restarted = MessagePublishers.open(target, BINDING)) {
                    restarted.verifyRetained(progress, Codec.sha256(identity), "second", "COMMIT");
                }
                try (var restarted = MessagePublishers.open(target, BINDING)) {
                    restarted.resumeProgress(progress);
                    restarted.require(ROUTES);
                    require(identity.equals(restarted.identity()), "Owner changed after ACK and restart");
                    operator.deleteQueue(BUSINESS_A);
                    operator.deleteQueue(BUSINESS_B);
                    try {
                        restarted.publish(List.of(event("unrouted")));
                        throw new AssertionError("Missing business queues allowed a publication");
                    } catch (SyncFailure blocked) {
                        require("ARTEMIS_MULTICAST_NO_BUSINESS_QUEUE".equals(blocked.code), "Unexpected no-queue error");
                        require(progress.equals(restarted.confirmedProgress()), "Unrouted publication changed the receipt");
                    }
                }
            }
        }
        System.out.println("PASS MC-04 Artemis multicast, competing instances, independent ACK and recovery, no route rejection");
    }

    private static ClientSession worker(org.apache.activemq.artemis.api.core.client.ClientSessionFactory factory,
                                        PipelineConfig.Target target) throws Exception {
        ClientSession session = factory.createSession(target.username, target.password, false, false, false, false, 0);
        session.start();
        return session;
    }

    private static String id(ClientMessage message) {
        require(message != null, "Expected a business delivery");
        return message.getStringProperty("rivomesh_event_id");
    }

    private static ConfirmedPublisher.Message event(String value) {
        var message = new ConfirmedPublisher.Message();
        message.id = value;
        message.destination = "sales.orders";
        message.body = value.getBytes(StandardCharsets.UTF_8);
        return message;
    }

    private static void require(boolean expected, String failure) {
        if (!expected) throw new AssertionError(failure);
    }
}

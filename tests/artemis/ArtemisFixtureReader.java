import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageEvent;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.transport.artemis.ArtemisTransport;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.TransportConfiguration;
import org.apache.activemq.artemis.api.core.client.ActiveMQClient;
import org.apache.activemq.artemis.core.remoting.impl.netty.NettyConnectorFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/** Browses a settled, durable Core queue and observes the original native message IDs. */
public final class ArtemisFixtureReader {
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 2 && arguments.length != 5)
            throw new IllegalArgumentException("Expected host, port, and optional pipeline, subscription and generation");
        var route = new TransportConfiguration(NettyConnectorFactory.class.getName(), Map.of(
                "host", arguments[0], "port", Integer.parseInt(arguments[1]),
                "useEpoll", false, "useKQueue", false, "nioRemotingThreads", 1));
        try (var locator = ActiveMQClient.createServerLocatorWithoutHA(route)) {
            locator.setUseGlobalPools(false).setThreadPoolMaxSize(2).setScheduledThreadPoolMaxSize(1)
                    .setInitialConnectAttempts(1).setReconnectAttempts(0).setCallTimeout(3000).setConsumerWindowSize(0);
            try (var factory = locator.createSessionFactory();
                 var session = factory.createSession("rivomesh", System.getenv("RM_ARTEMIS_PASSWORD"),
                         false, true, true, false, 0)) {
                session.start();
                if (arguments.length == 2) return;

                String binding = MessagePublishers.binding(arguments[2], arguments[3], arguments[4]);
                String queue = ArtemisTransport.physicalQueue("rivomesh", binding);
                var initial = session.queueQuery(new SimpleString(queue));
                long count = initial.getMessageCount();
                if (!initial.isExists() || count < 2) return;
                if (count > 129) throw new IllegalStateException("Expected a bounded fixture queue");
                var events = new ArrayList<List<Object>>();
                try (var browser = session.createConsumer(queue, "rivomesh_event_id IS NOT NULL", true)) {
                    for (long index = 1; index < count; index++) {
                        var message = browser.receive(3000);
                        if (message == null || !message.isDurable() || message.getExpiration() != 0
                                || message.getMessageID() <= 0)
                            throw new IllegalStateException("Expected a persistent native event");
                        byte[] bytes = new byte[message.getBodyBuffer().readableBytes()];
                        message.getBodyBuffer().readBytes(bytes);
                        String json = new String(bytes, StandardCharsets.UTF_8);
                        var event = Codec.decode(json, MessageEvent.class);
                        String channel = message.getStringProperty("rivomesh_channel");
                        if (event.version != 1 || event.id == null
                                || !event.id.equals(message.getStringProperty("rivomesh_event_id"))
                                || !arguments[2].equals(event.pipelineId) || !arguments[3].equals(event.subscriptionId)
                                || !arguments[4].equals(event.generation) || event.namespace == null
                                || channel == null || !channel.startsWith(event.namespace + "."))
                            throw new IllegalStateException("Core message and envelope differ");
                        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
                        events.add(List.of(List.of(message.getMessageID(), hash), Codec.JSON.readTree(json)));
                    }
                    if (browser.receiveImmediate() != null
                            || count != session.queueQuery(new SimpleString(queue)).getMessageCount())
                        throw new IllegalStateException("Fixture queue changed during readback");
                }
                for (var event : events) System.out.println(Codec.encode(event));
            }
        }
    }
}

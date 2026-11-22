import io.github.rivomesh.cdc.ClassicAdminClient;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MessageEvent;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.classic.internal.jms.BytesMessage;
import io.github.rivomesh.classic.internal.jms.DeliveryMode;
import io.github.rivomesh.classic.internal.jms.Session;
import io.github.rivomesh.transport.classic.ClassicTransport;
import org.apache.activemq.ActiveMQConnectionFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Read-only OpenWire fixture with exact broker IDs and wire-byte hashes. */
public final class ClassicFixtureReader {
    public static void main(String[] args) throws Exception {
        if (args.length != 3 && args.length != 6) throw new IllegalArgumentException("Invalid Classic fixture arguments");
        String host = args[0];
        String adminSecret = Objects.requireNonNull(System.getenv("RM_CLASSIC_ADMIN"));
        var management = new ClassicAdminClient("http://" + host + ":" + Integer.parseInt(args[2]) + "/api/jolokia/",
                "admin", adminSecret,
                "rivomesh-core", 1500, 3000);
        var broker = management.broker();
        if (!broker.persistent || broker.slave) throw new IllegalStateException("Expected active KahaDB broker");
        if (args.length == 3) {
            System.out.println(broker.version);
            return;
        }
        String binding = MessagePublishers.binding(args[3], args[4], args[5]);
        String queueName = ClassicTransport.physicalQueue("rivomesh", binding);
        var factory = new ActiveMQConnectionFactory("tcp://" + host + ":" + Integer.parseInt(args[1])
                + "?connectionTimeout=1500&soTimeout=3000");
        factory.setWatchTopicAdvisories(false);
        factory.setConnectResponseTimeout(1500);
        factory.setCloseTimeout(3000);
        String secret = Objects.requireNonNull(System.getenv("RM_CLASSIC_READER"));
        long count = management.count(queueName) - 1; // The queue also holds its persistent ownership record.
        if (count < 0 || count >= 128) throw new IllegalStateException("Expected a bounded fixture queue");
        var events = new ArrayList<List<Object>>();
        var connection = factory.createConnection("consumer", secret);
        try {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            var browser = session.createBrowser(session.createQueue(queueName), ClassicTransport.EVENT_SELECTOR);
            connection.start();
            var records = browser.getEnumeration();
            while (records.hasMoreElements()) {
                if (events.size() >= 128 || !(records.nextElement() instanceof BytesMessage message)
                        || message.getBodyLength() < 1 || message.getBodyLength() > 1_048_576
                        || message.getJMSDeliveryMode() != DeliveryMode.PERSISTENT || message.getJMSExpiration() != 0)
                    throw new IllegalStateException("Unexpected native event record");
                byte[] body = new byte[(int) message.getBodyLength()];
                if (message.readBytes(body) != body.length) throw new IllegalStateException("Incomplete OpenWire body");
                String json = new String(body, StandardCharsets.UTF_8);
                var event = Codec.decode(json, MessageEvent.class);
                String channel = message.getStringProperty("rivomesh_channel");
                if (event.version != 1 || !args[3].equals(event.pipelineId) || !args[4].equals(event.subscriptionId)
                        || !args[5].equals(event.generation) || event.id == null
                        || !event.id.equals(message.getStringProperty("rivomesh_event_id"))
                        || event.namespace == null || channel == null || !channel.startsWith(event.namespace + "."))
                    throw new IllegalStateException("OpenWire envelope and transport properties differ");
                String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
                events.add(List.of(List.of(message.getJMSMessageID(), hash), Codec.JSON.readTree(json)));
            }
        } finally {
            connection.close();
        }
        if (events.size() != count || management.count(queueName) != count + 1)
            throw new IllegalStateException("The browse did not cover the entire settled queue");
        for (var event : events) System.out.println(Codec.encode(event));
    }
}

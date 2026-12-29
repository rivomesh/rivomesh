import io.github.rivomesh.transport.ibmmq.IbmMqTransport;
import com.ibm.mq.*;
import static com.ibm.mq.constants.MQConstants.*;
import java.util.Base64;
import java.util.List;

/** Uses the native client to seed and inspect the disposable end-to-end test queues. */
public final class NativeQueue {
    private static MQQueueManager client() throws Exception {
        var address = io.github.rivomesh.transport.ibmmq.IbmMqAddress.parse(System.getenv("RM_IBM_ENDPOINT"));
        var options = new java.util.Hashtable<String,Object>();
        options.put(HOST_NAME_PROPERTY, address.host());
        options.put(PORT_PROPERTY, address.port());
        options.put(CHANNEL_PROPERTY, address.channel());
        options.put(USER_ID_PROPERTY, System.getenv("RM_IBM_USER"));
        options.put(PASSWORD_PROPERTY, System.getenv("RM_IBM_PASSWORD"));
        options.put(USE_MQCSP_AUTHENTICATION_PROPERTY, true);
        options.put(TRANSPORT_PROPERTY, TRANSPORT_MQSERIES_CLIENT);
        if (address.cipherSuite() != null) {
            options.put(SSL_CIPHER_SUITE_PROPERTY, address.cipherSuite());
            options.put(SSL_PEER_NAME_PROPERTY, address.tlsPeerDn());
        }
        return new MQQueueManager(address.manager(), options);
    }

    private static void consume(MQQueue queue, String expected) throws Exception {
        var message = new MQMessage();
        var options = new MQGetMessageOptions();
        options.options = MQGMO_SYNCPOINT | MQGMO_NO_WAIT;
        queue.get(message, options);
        if (!expected.equals(message.readStringOfByteLength(message.getDataLength())))
            throw new AssertionError("Unexpected shared delivery");
    }

    private static void share(String name) throws Exception {
        var survivor = client();
        try {
            var first = survivor.accessQueue(name, MQOO_INPUT_SHARED);
            var departing = client();
            try {
                var second = departing.accessQueue(name, MQOO_INPUT_SHARED);
                consume(first, "second");
                survivor.commit();
                consume(second, "third");
                departing.backout();
            } finally { departing.disconnect(); }
            consume(first, "third");
            survivor.commit();
        } finally { survivor.disconnect(); }
    }

    public static void main(String[] args) throws Exception {
        if ("share".equals(args[0])) {
            share(args[1]);
            return;
        }
        if ("topic".equals(args[0])) {
            try (var publisher = new io.github.rivomesh.cdc.IbmMqMessagePublisher(System.getenv("RM_IBM_ENDPOINT"),
                    System.getenv("RM_IBM_USER"), System.getenv("RM_IBM_PASSWORD"), "RM.PROOF", 1048576, "orders/events", "test-owner", null)) {
                if (!args[1].equals("-")) publisher.resumeProgress(args[1]);
                publisher.prepareInitialProgress();
                if (args.length > 2) {
                    var event = new io.github.rivomesh.cdc.ConfirmedPublisher.Message();
                    event.id = args[2];
                    event.body = args[2].getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    publisher.publish(List.of(event));
                }
                System.out.println(publisher.confirmedProgress());
            }
            return;
        }
        boolean read = "read".equals(args[0]);
        try (var queue = new IbmMqTransport(System.getenv("RM_IBM_ENDPOINT"), System.getenv("RM_IBM_USER"),
                System.getenv("RM_IBM_PASSWORD"),
                args[1], read, 1024 * 1024)) {
            if (!read) {
                queue.publish(List.of(Base64.getDecoder().decode(args[2])));
                return;
            }
            for (var delivery = queue.receive(); delivery != null; delivery = queue.receive()) {
                System.out.println(Base64.getEncoder().encodeToString(delivery.value()));
                queue.acknowledge();
            }
        }
    }
}

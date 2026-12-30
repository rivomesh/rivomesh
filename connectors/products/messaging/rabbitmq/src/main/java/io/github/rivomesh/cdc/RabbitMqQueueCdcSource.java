package io.github.rivomesh.cdc;

import com.rabbitmq.client.GetResponse;
import io.github.rivomesh.api.SourcePosition;

import java.net.URI;
import java.util.Base64;
import java.util.List;

import static io.github.rivomesh.cdc.TableSchema.Column.messageField;

public final class RabbitMqQueueCdcSource extends MessageCaptureSource<RabbitQueuePosition> {
    private static final String DATABASE = "rabbitmq";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");
    public record Settings(String sourceId, String username, String password,
                           String url, String adminUrl, String queue, String ca) {}

    private final Settings settings;
    private final String generation;

    public RabbitMqQueueCdcSource(Settings settings, String generation) {
        super(() -> TABLE_ID, "RABBIT_QUEUE_SOURCE_");
        this.settings = settings;
        this.generation = generation;
    }

    public static void validateConnection(Settings settings) {
        if (settings == null || settings.username == null || settings.username.isBlank() || settings.username.contains(":")
                || settings.password == null || settings.password.isEmpty())
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_CREDENTIAL_REQUIRED");
        boolean ssl = endpoint(settings.url, "amqp", "amqps", false);
        if (ssl != endpoint(settings.adminUrl, "http", "https", true))
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_ENDPOINT_SECURITY_MISMATCH");
    }

    public static void probeConnection(Settings settings) throws Exception {
        validateConnection(settings);
        try (var broker = new RabbitIngressQueue(settings)) {
            broker.checkBroker();
        } catch (Exception error) {
            throw RabbitIngressQueue.failure(error);
        }
    }

    private static boolean endpoint(String value, String plain, String secure, boolean http) {
        try {
            if (value != null) {
                URI address = URI.create(value);
                boolean tls = secure.equals(address.getScheme());
                String path = address.getRawPath();
                int port = address.getPort();
                if ((tls || plain.equals(address.getScheme())) && address.getHost() != null && port != 0 && port <= 65535
                        && address.getRawUserInfo() == null && address.getRawQuery() == null && address.getRawFragment() == null
                        && (path.isEmpty() || http && "/".equals(path) || !http && path.matches("/[^/]+")))
                    return tls;
            }
        } catch (IllegalArgumentException invalid) {
            // Return a validation code without exposing a rejected endpoint's contents.
        }
        throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_ENDPOINT_INVALID");
    }

    @Override public String type() { return "RABBITMQ_QUEUE"; }

    private static TableSchema table() {
        return TableSchema.messageTable(TABLE_ID, DATABASE, "RABBITMQ_QUEUE",
                List.of("source_id", "queue_instance", "message_id"), List.of(
                    messageField("source_id", TableSchema.Type.STRING, false),
                    messageField("queue_name", TableSchema.Type.STRING, false),
                    messageField("queue_instance", TableSchema.Type.STRING, false),
                    messageField("message_id", TableSchema.Type.STRING, false),
                    messageField("message_exchange", TableSchema.Type.STRING, false),
                    messageField("routing_key", TableSchema.Type.STRING, false),
                    messageField("message_value", TableSchema.Type.BYTES, false),
                    messageField("message_properties", TableSchema.Type.JSON, false)));
    }

    @Override public List<TableSchema> discover() throws Exception {
        try (var broker = new RabbitIngressQueue(settings)) {
            broker.identity();
            return List.of(table());
        } catch (Exception error) {
            throw RabbitIngressQueue.failure(error);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (var broker = new RabbitIngressQueue(settings)) {
            return new RabbitQueuePosition(settings.sourceId, settings.queue, broker.identity(), "").encode();
        } catch (Exception error) {
            throw RabbitIngressQueue.failure(error);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var broker = new RabbitIngressQueue(settings)) {
            String instance = broker.identity();
            if (captured != null) {
                var durable = decode(captured);
                requireIdentity(durable, instance);
                for (SourcePosition dependency : dependencies) {
                    if (!durable.covers(decode(dependency))) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_DEPENDENCY_CHANGED");
                }
            }
        } catch (Exception error) {
            throw RabbitIngressQueue.failure(error);
        }
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }

    private static void requireIdentity(RabbitQueuePosition position, String instance) {
        if (!position.instance().equals(instance)) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_INSTANCE_CHANGED");
    }

    @Override protected RabbitQueuePosition decode(SourcePosition position) {
        return RabbitQueuePosition.decode(position, settings.sourceId, settings.queue);
    }

    @Override protected Reader reader(RabbitQueuePosition durable, Receiver receiver) {
        return new Capture(origin(), receiver);
    }

    private SourceTransaction transaction(RabbitQueuePosition original, GetResponse delivery) {
        var properties = delivery.getProps();
        if (properties == null || !Integer.valueOf(2).equals(properties.getDeliveryMode()) || properties.getExpiration() != null)
            throw new IllegalStateException("RABBIT_QUEUE_SOURCE_PERSISTENT_MESSAGE_REQUIRED");
        var position = original.message(properties.getMessageId());
        return singleInsert(position.transactionId(), generation, position.encode(),
                List.of(Cell.value(position.sourceId()), Cell.value(position.queue()), Cell.value(position.instance()),
                Cell.value(position.messageId()), Cell.value(delivery.getEnvelope().getExchange()),
                Cell.value(delivery.getEnvelope().getRoutingKey()),
                Cell.value(Base64.getEncoder().encodeToString(delivery.getBody())),
                Cell.value(RabbitIngressQueue.metadata(properties))));
    }

    private final class Capture extends ThreadReader {
        private final RabbitQueuePosition position;

        private Capture(RabbitQueuePosition position, Receiver receiver) {
            super(receiver, "rivomesh-rabbit-queue-capture");
            this.position = position;
        }

        @Override protected void run() {
            try (var broker = new RabbitIngressQueue(settings)) {
                requireIdentity(position, broker.identity());
                while (!closed.get()) {
                    var delivery = broker.read();
                    if (delivery == null) {
                        Thread.sleep(200);
                        continue;
                    }
                    requireIdentity(position, broker.identity());
                    if (closed.get()) return;
                    receiver.committed(transaction(position, delivery));
                    if (!closed.get()) broker.acknowledge(delivery);
                }
            } catch (Exception error) {
                if (!closed.get()) failure = RabbitIngressQueue.failure(error);
            }
        }

        @Override public void close() throws InterruptedException {
            Stream.stopReader(closed, receiver, thread, 12_000, "RABBIT_QUEUE_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

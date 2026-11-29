package io.github.rivomesh.cdc;

import com.rabbitmq.client.GetResponse;
import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.net.URI;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public final class RabbitMqQueueCdcSource implements SourceAdapter {
    private static final String DATABASE = "rabbitmq";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");
    private final Config.Source source;
    private final Config.RabbitQueueSource settings;
    private final String generation;
    private RabbitQueuePosition origin;
    private volatile Capture capture;

    public RabbitMqQueueCdcSource(PipelineConfig config, String generation) {
        source = config.source;
        settings = source.rabbitQueue;
        this.generation = generation;
    }

    public static void validate(PipelineConfig config) {
        var source = config.source;
        var settings = source.rabbitQueue;
        if (settings == null || settings.queue == null || !settings.queue.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,254}")
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || source.healthCheckMillis < 100 || config.maxTransactionRows < 1 || !config.databases.equals(List.of(DATABASE)))
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_CONFIG_INVALID");
        validateConnection(source);
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || target.product != TargetProduct.POSTGRESQL
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.postgresExistingForeignKeys || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.explicitTablesOnly)
                throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    public static void validateConnection(Config.Source source) {
        var settings = source.rabbitQueue;
        if (settings == null || source.username == null || source.username.isBlank() || source.username.contains(":")
                || source.password == null || source.password.isEmpty())
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_CREDENTIAL_REQUIRED");
        boolean ssl = endpoint(settings.url, "amqp", "amqps", false);
        if (ssl != endpoint(settings.adminUrl, "http", "https", true))
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_ENDPOINT_SECURITY_MISMATCH");
    }

    public static void probeConnection(Config.Source source) throws Exception {
        validateConnection(source);
        try (var broker = new RabbitIngressQueue(source)) {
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

    @Override public boolean hasRelationalSnapshot() { return false; }

    private static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = "RABBITMQ_QUEUE";
        table.columns = List.of(column("source_id", TableSchema.Type.STRING), column("queue_name", TableSchema.Type.STRING),
                column("queue_instance", TableSchema.Type.STRING), column("message_id", TableSchema.Type.STRING),
                column("message_exchange", TableSchema.Type.STRING), column("routing_key", TableSchema.Type.STRING),
                column("message_value", TableSchema.Type.BYTES), column("message_properties", TableSchema.Type.JSON));
        table.primaryKey = List.of("source_id", "queue_instance", "message_id");
        table.identityKey = table.primaryKey;
        table.validate();
        return table;
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = type.name();
        column.nullable = false;
        return column;
    }

    @Override public List<TableSchema> discover() throws Exception {
        try (var broker = new RabbitIngressQueue(source)) {
            broker.identity();
            return List.of(table());
        } catch (Exception error) {
            throw RabbitIngressQueue.failure(error);
        }
    }

    @Override public SourcePosition position() throws Exception {
        try (var broker = new RabbitIngressQueue(source)) {
            return new RabbitQueuePosition(source.clusterId, settings.queue, broker.identity(), "").encode();
        } catch (Exception error) {
            throw RabbitIngressQueue.failure(error);
        }
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        try (var broker = new RabbitIngressQueue(source)) {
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

    private RabbitQueuePosition decode(SourcePosition position) {
        return RabbitQueuePosition.decode(position, source.clusterId, settings.queue);
    }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        return position != null && decode(position).includes(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        return captured != null && required != null && decode(captured).covers(decode(required));
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema schema) {
        if (origin == null || !TABLE_ID.equals(schema.id)) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_BASELINE_REQUIRED");
        SourcePosition baseline = origin.encode();
        return new Snapshot() {
            @Override public SourcePosition baseline() { return baseline; }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) {
        origin = decode(captured).initial();
        var result = new Capture(origin, receiver);
        capture = result;
        result.thread.start();
        return result;
    }

    @Override public void close() throws Exception {
        var current = capture;
        if (current != null) current.close();
    }

    private SourceTransaction transaction(RabbitQueuePosition original, GetResponse delivery) {
        var properties = delivery.getProps();
        if (properties == null || !Integer.valueOf(2).equals(properties.getDeliveryMode()) || properties.getExpiration() != null)
            throw new IllegalStateException("RABBIT_QUEUE_SOURCE_PERSISTENT_MESSAGE_REQUIRED");
        var position = original.message(properties.getMessageId());
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId();
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var change = new Change();
        change.eventId = transaction.id + "/0";
        change.tableId = TABLE_ID;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(position.sourceId()), Cell.value(position.queue()), Cell.value(position.instance()),
                Cell.value(position.messageId()), Cell.value(delivery.getEnvelope().getExchange()),
                Cell.value(delivery.getEnvelope().getRoutingKey()),
                Cell.value(Base64.getEncoder().encodeToString(delivery.getBody())),
                Cell.value(RabbitIngressQueue.metadata(properties)));
        transaction.changes.add(change);
        return transaction;
    }

    private final class Capture implements Stream {
        private final RabbitQueuePosition position;
        private final Receiver receiver;
        private final Thread thread;
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile Exception failure;

        private Capture(RabbitQueuePosition position, Receiver receiver) {
            this.position = position;
            this.receiver = receiver;
            thread = new Thread(this::run, "rivomesh-rabbit-queue-capture");
            thread.setDaemon(true);
        }

        private void run() {
            try (var broker = new RabbitIngressQueue(source)) {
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

        @Override public void check() throws Exception {
            Exception error = failure;
            if (error != null) throw error;
        }

        @Override public void close() throws InterruptedException {
            if (closed.compareAndSet(false, true)) {
                receiver.cancelled();
                thread.interrupt();
            }
            thread.join(12_000);
            if (thread.isAlive()) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

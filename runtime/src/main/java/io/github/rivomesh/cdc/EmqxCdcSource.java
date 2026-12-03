package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.SourcePosition;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;

import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Captures an exact MQTT 5 topic using one durable QoS 1 subscription per task generation. */
public final class EmqxCdcSource implements SourceAdapter {
    private static final String TYPE = "EMQX";
    private static final String DATABASE = "emqx";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", "messages");
    private static final String EVENT_ID = "rivomesh-event-id";
    private static final int TIMEOUT_MILLIS = 5000;

    private final Config.Source source;
    private final Config.EmqxSource settings;
    private final String generation;
    private final String clientId;
    private final int subscriptionId;
    private final ArrayBlockingQueue<Delivery> pending = new ArrayBlockingQueue<>(1);
    private final AtomicReference<Exception> failure = new AtomicReference<>();

    private MqttAsyncClient client;
    private Capture capture;
    private boolean discardSession;

    public EmqxCdcSource(PipelineConfig config, String generation) {
        source = config.source;
        settings = source.emqx;
        this.generation = generation;
        String identity = Codec.sha256("emqx-source\n" + config.pipelineId + "\n" + generation);
        clientId = "rm-" + identity.substring(0, 20);
        subscriptionId = 1 + Integer.parseInt(identity.substring(20, 26), 16);
    }

    public static void validate(PipelineConfig config) {
        var source = config.source;
        var settings = source.emqx;
        if (settings == null || !List.of(DATABASE).equals(config.databases)
                || source.clusterId == null || !source.clusterId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || settings.sessionExpirySeconds < 60 || settings.sessionExpirySeconds > 604800
                || settings.maxMessageBytes < 1 || settings.maxMessageBytes > 1024 * 1024)
            throw new IllegalArgumentException("EMQX_SOURCE_CONFIG_INVALID");
        EmqxMessagePublisher.validateConnection(settings.url, source.username, source.password);
        EmqxMessagePublisher.validateTopic(settings.topic);
        for (PipelineConfig.Target target : config.targets) {
            if (target == null || target.product != TargetProduct.POSTGRESQL
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.postgresExistingForeignKeys || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.explicitTablesOnly)
                throw new IllegalArgumentException("EMQX_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    @Override public String type() { return TYPE; }
    @Override public boolean hasRelationalSnapshot() { return false; }

    @Override public List<TableSchema> discover() throws Exception {
        if (client == null) {
            var probe = new PipelineConfig.Target();
            probe.messaging = new PipelineConfig.Messaging();
            probe.url = settings.url;
            probe.username = source.username;
            probe.password = source.password;
            EmqxMessagePublisher.check(probe);
        }
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = "messages";
        table.sourceEngine = TYPE;
        table.columns = List.of(column("source_id", TableSchema.Type.STRING), column("client_id", TableSchema.Type.STRING),
                column("topic_name", TableSchema.Type.STRING), column("event_id", TableSchema.Type.STRING),
                column("message_value", TableSchema.Type.BYTES));
        table.primaryKey = List.of("source_id", "client_id", "event_id");
        table.identityKey = table.primaryKey;
        table.validate();
        return List.of(table);
    }

    private static TableSchema.Column column(String name, TableSchema.Type type) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = type.name();
        column.nullable = false;
        return column;
    }

    @Override public SourcePosition position() throws Exception {
        if (client == null) connect(false);
        checkConnection();
        return position("");
    }

    @Override public void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        if (captured == null) return;
        requireDependencies(captured, dependencies);
        if (client == null) connect(true);
        checkConnection();
    }

    @Override public void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        requireDependencies(captured, dependencies);
        checkConnection();
    }

    private void requireDependencies(SourcePosition captured, List<SourcePosition> dependencies) throws SyncFailure {
        event(captured);
        for (SourcePosition dependency : dependencies) {
            if (!covers(captured, dependency)) throw stopped("EMQX_SOURCE_DEPENDENCY_CHANGED");
        }
    }

    private void connect(boolean resume) throws Exception {
        client = new MqttAsyncClient(EmqxMessagePublisher.address(settings.url), clientId, new MemoryPersistence());
        client.setManualAcks(true);
        client.setCallback(new Callbacks());
        var options = EmqxMessagePublisher.options(source.username, source.password, TIMEOUT_MILLIS);
        options.setCleanStart(false);
        options.setSessionExpiryInterval((long) settings.sessionExpirySeconds);
        options.setReceiveMaximum(1);
        options.setUseSubscriptionIdentifiers(false);
        try {
            var connected = client.connect(options);
            connected.waitForCompletion(TIMEOUT_MILLIS);
            if (resume && !connected.getSessionPresent()) {
                discardSession = true;
                throw stopped("EMQX_SOURCE_SESSION_LOST");
            }
            Long grantedExpiry = connected.getResponseProperties().getSessionExpiryInterval();
            if (grantedExpiry != null && grantedExpiry != settings.sessionExpirySeconds)
                throw stopped("EMQX_SOURCE_SESSION_EXPIRY_REJECTED");
            if (!resume) subscribe();
        } catch (MqttException error) {
            throw EmqxMessagePublisher.translated(error, true);
        }
    }

    private void subscribe() throws MqttException, SyncFailure {
        var subscription = new MqttSubscription(settings.topic, 1);
        subscription.setRetainAsPublished(true);
        subscription.setRetainHandling(2);
        var properties = new MqttProperties();
        properties.setSubscriptionIdentifier(subscriptionId);
        var subscribed = client.subscribe(new MqttSubscription[]{subscription}, null, null, properties);
        subscribed.waitForCompletion(TIMEOUT_MILLIS);
        int[] reasons = subscribed.getReasonCodes();
        if (reasons.length != 1 || reasons[0] != 1) throw stopped("EMQX_SOURCE_SUBSCRIPTION_REJECTED");
    }

    private void checkConnection() throws Exception {
        Exception problem = failure.get();
        if (problem != null) throw problem;
        if (client == null || !client.isConnected()) throw disconnected();
    }

    private SourcePosition position(String eventId) {
        return new SourcePosition(1, TYPE, source.clusterId,
                Map.of("clientId", clientId, "topic", settings.topic, "eventId", eventId));
    }

    private String event(SourcePosition position) {
        if (position == null || !TYPE.equals(position.getSourceType()) || !source.clusterId.equals(position.getSourceId()))
            throw new IllegalStateException("EMQX_SOURCE_POSITION_INVALID");
        position.requireSupportedFormat();
        var payload = position.getPayload();
        String eventId = payload.get("eventId");
        if (payload.size() != 3 || !clientId.equals(payload.get("clientId")) || !settings.topic.equals(payload.get("topic"))
                || eventId == null || !eventId.isEmpty() && !validEvent(eventId))
            throw new IllegalStateException("EMQX_SOURCE_POSITION_INVALID");
        return eventId;
    }

    private static boolean validEvent(String eventId) {
        return eventId != null && eventId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,254}");
    }

    private String transactionId(String eventId) { return "emqx:" + clientId + ":" + Codec.sha256(eventId); }

    @Override public boolean includes(SourcePosition position, String transactionId) {
        if (position == null) return false;
        String eventId = event(position);
        return !eventId.isEmpty() && transactionId(eventId).equals(transactionId);
    }

    @Override public boolean covers(SourcePosition captured, SourcePosition required) {
        if (captured == null || required == null) return false;
        String last = event(captured), earlier = event(required);
        return earlier.isEmpty() || last.equals(earlier);
    }

    @Override public void requireSeparateDatabase(String driver, String url, String username, String password) {}

    @Override public Snapshot snapshot(TableSchema table) {
        if (!TABLE_ID.equals(table.id)) throw new IllegalStateException("EMQX_SOURCE_POSITION_INVALID");
        return new Snapshot() {
            @Override public SourcePosition baseline() { return position(""); }
            @Override public List<List<Cell>> next(int maximumRows) { return List.of(); }
            @Override public void close() {}
        };
    }

    @Override public Stream stream(SourcePosition captured, Receiver receiver) throws Exception {
        event(captured);
        checkConnection();
        capture = new Capture(receiver);
        capture.thread.start();
        return capture;
    }

    @Override public void close() throws Exception {
        try {
            if (capture != null) capture.close();
        } finally {
            if (client != null) {
                if (discardSession) discardEmptySession();
                else EmqxMessagePublisher.disconnect(client);
            }
        }
    }

    private void discardEmptySession() throws MqttException {
        try {
            if (client.isConnected()) {
                var properties = new MqttProperties();
                properties.setSessionExpiryInterval(0L);
                client.disconnect(250, null, null, 0, properties).waitForCompletion(1000);
            }
        } finally {
            client.close(true);
        }
    }

    private SourceTransaction transaction(Delivery delivery) throws SyncFailure {
        MqttMessage message = delivery.message();
        var properties = message.getProperties();
        if (message.getQos() != 1 || message.isRetained() || properties.getMessageExpiryInterval() != null)
            throw stopped("EMQX_SOURCE_DURABLE_QOS1_REQUIRED");
        if (!settings.topic.equals(delivery.topic()) || !List.of(subscriptionId).equals(properties.getSubscriptionIdentifiers()))
            throw stopped("EMQX_SOURCE_SUBSCRIPTION_CHANGED");
        var body = message.getPayload();
        if (body.length > settings.maxMessageBytes) throw stopped("EMQX_SOURCE_MESSAGE_TOO_LARGE");
        var userProperties = properties.getUserProperties();
        if (userProperties == null) throw stopped("EMQX_SOURCE_EVENT_ID_REQUIRED");
        var ids = userProperties.stream().filter(property -> EVENT_ID.equals(property.getKey())).toList();
        if (ids.size() != 1 || !validEvent(ids.getFirst().getValue())) throw stopped("EMQX_SOURCE_EVENT_ID_REQUIRED");
        String eventId = ids.getFirst().getValue();
        var transaction = new SourceTransaction();
        transaction.id = transactionId(eventId);
        transaction.streamGeneration = generation;
        transaction.position = position(eventId);
        var change = new Change();
        change.eventId = transaction.id + "/0";
        change.tableId = TABLE_ID;
        change.operation = Change.Operation.INSERT;
        change.after = List.of(Cell.value(source.clusterId), Cell.value(clientId), Cell.value(settings.topic),
                Cell.value(eventId), Cell.value(Base64.getEncoder().encodeToString(body)));
        transaction.changes.add(change);
        return transaction;
    }

    private static SyncFailure stopped(String code) {
        return new SyncFailure(code, "CAPTURE", false, "EMQX durable capture stopped", null, null, 0, null);
    }

    private static SyncFailure disconnected() {
        return new SyncFailure("EMQX_SOURCE_CONNECTION_LOST", "CAPTURE", true,
                "EMQX connection interrupted", null, null, 0, null);
    }

    private record Delivery(String topic, MqttMessage message) {}

    private final class Callbacks implements MqttCallback {
        @Override public void disconnected(MqttDisconnectResponse notice) {
            failure.compareAndSet(null, notice.getReturnCode() == 142 ? stopped("EMQX_SOURCE_SESSION_TAKEN_OVER") : EmqxCdcSource.disconnected());
        }
        @Override public void mqttErrorOccurred(MqttException error) { failure.compareAndSet(null, EmqxCdcSource.disconnected()); }
        @Override public void messageArrived(String topic, MqttMessage message) {
            if (!pending.offer(new Delivery(topic, message))) failure.compareAndSet(null, stopped("EMQX_SOURCE_RECEIVE_LIMIT_EXCEEDED"));
        }
        @Override public void deliveryComplete(IMqttToken token) {}
        @Override public void connectComplete(boolean reconnect, String serverUri) {}
        @Override public void authPacketArrived(int reason, MqttProperties properties) {}
    }

    private final class Capture implements Stream {
        private final Receiver receiver;
        private final Thread thread;
        private volatile boolean closed;

        private Capture(Receiver receiver) {
            this.receiver = receiver;
            thread = new Thread(this::run, "rivomesh-emqx-capture");
            thread.setDaemon(true);
        }

        private void run() {
            try {
                while (!closed) {
                    checkConnection();
                    var delivery = pending.poll(200, TimeUnit.MILLISECONDS);
                    if (delivery == null || closed) continue;
                    receiver.committed(transaction(delivery));
                    if (!closed && failure.get() == null) client.messageArrivedComplete(delivery.message().getId(), 1);
                }
            } catch (Exception problem) {
                if (!closed) failure.compareAndSet(null, problem instanceof MqttException ? disconnected() : problem);
            }
        }

        @Override public void check() throws Exception { checkConnection(); }

        @Override public void close() throws InterruptedException, SyncFailure {
            if (!closed) {
                closed = true;
                receiver.cancelled();
            }
            thread.join(6000);
            if (thread.isAlive()) throw stopped("EMQX_SOURCE_CLOSE_TIMEOUT");
        }
    }
}

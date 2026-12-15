package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.ShutdownSignalException;
import io.github.rivomesh.SyncFailure;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A private retained Rabbit stream for publisher confirmations. Business deliveries are never read here. */
final class RabbitReceiptStream {
    static final int LIMIT = 16 * 1024 * 1024, SEGMENT = 1024 * 1024;
    static final String NONCE_ARGUMENT = "x-rivomesh-offline-nonce";
    static final String EXCHANGE_OWNER_ARGUMENT = "x-rivomesh-publication-id";
    private final String binding, vhost, stream, exchange, authorization;
    private final URI management;
    private final Duration timeout;
    private final HttpClient http;
    private String identity;

    RabbitReceiptStream(RabbitQueueMessagePublisher.Settings settings, String binding, String vhost) {
        this.binding = binding;
        this.vhost = vhost;
        exchange = settings.exchange();
        stream = binding==null ? null : streamName(binding);
        management = URI.create(settings.adminUrl());
        authorization = "Basic " + Base64.getEncoder().encodeToString(
                (settings.username() + ":" + settings.password()).getBytes(StandardCharsets.UTF_8));
        timeout = Duration.ofMillis(Math.min(5000, settings.requestTimeoutMillis()));
        var builder = HttpClient.newBuilder();
        if (settings.ca() != null) builder.sslContext(io.github.rivomesh.api.BrokerCa.context(settings.ca()));
        http = builder.connectTimeout(Duration.ofMillis(
                Math.min(3000, settings.connectTimeoutMillis()))).build();
    }

    String identity() { return identity; }
    static String streamName(String binding) { return "rivomesh.receipts." + Codec.sha256(binding); }

    void checkBroker(Connection connection) throws Exception {
        identityFor(connection);
    }

    private String identityFor(Connection connection) throws Exception {
        String wire = Objects.toString(connection.getServerProperties().get("cluster_name"), "");
        JsonNode managementInfo = get("/api/overview", false);
        if (wire.isBlank() || !wire.equals(managementInfo.path("cluster_name").asText()))
            throw refused("RABBIT_RECEIPT_MANAGEMENT_BROKER_MISMATCH");
        String receiptIdentity = "RABBIT_STREAM_V1:" + wire + ":" + vhost + ":" + stream;
        if (exchange == null) return receiptIdentity;
        JsonNode metadata = get("/api/exchanges/" + pathSegment(vhost) + "/" + pathSegment(exchange), true);
        if (metadata == null) throw refused("RABBIT_EXCHANGE_MISSING_REQUIRES_PLAN");
        String type = metadata.path("type").asText();
        String owner = metadata.path("arguments").path(EXCHANGE_OWNER_ARGUMENT).asText();
        if (!exchange.equals(metadata.path("name").asText()) || !vhost.equals(metadata.path("vhost").asText())
                || !Set.of("topic", "direct", "fanout").contains(type) || !metadata.path("durable").asBoolean()
                || metadata.path("internal").asBoolean() || metadata.path("auto_delete").asBoolean()
                || !owner.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
            throw refused("RABBIT_EXCHANGE_TOPOLOGY_CHANGED");
        return receiptIdentity + ":exchange:" + exchange + ":" + type + ":" + owner;
    }

    private static String pathSegment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    void prepare(Connection connection, Channel sender, boolean allowCreate, int replicas) throws Exception {
        if (identity != null) return;
        String found = identityFor(connection);
        JsonNode metadata = streamMetadata();
        if (metadata == null && allowCreate) {
            sender.queueDeclare(stream, true, false, false, Map.of(
                    "x-queue-type", "stream", "x-max-length-bytes", LIMIT,
                    "x-stream-max-segment-size-bytes", SEGMENT, "x-initial-cluster-size", replicas));
            metadata = streamMetadata();
        }
        checkStream(metadata);
        identity = found;
    }

    private JsonNode streamMetadata() throws Exception {
        String path = "/api/queues/" + pathSegment(vhost)
                + "/" + stream + "?disable_stats=true";
        return get(path, true);
    }

    void requireOfflineResources(String destination,String nonce)throws Exception{
        var receipt=streamMetadata();
        checkStream(receipt);
        if(!nonce.equals(receipt.path("arguments").path(NONCE_ARGUMENT).asText()))
            throw refused("RABBIT_OFFLINE_ORIGIN_METADATA_CHANGED");
        String path="/api/queues/"+URLEncoder.encode(vhost,StandardCharsets.UTF_8).replace("+","%20")
                +"/"+URLEncoder.encode(destination,StandardCharsets.UTF_8).replace("+","%20")+"?disable_stats=true";
        requireBusinessMetadata(get(path,true),destination,nonce);
    }

    private void checkStream(JsonNode metadata) throws SyncFailure {
        if (metadata == null) throw refused("RABBIT_RECEIPT_STREAM_MISSING_REQUIRES_PLAN");
        JsonNode arguments = metadata.path("arguments");
        if (!stream.equals(metadata.path("name").asText()) || !vhost.equals(metadata.path("vhost").asText())
                || !"stream".equals(metadata.path("type").asText()) || !metadata.path("durable").asBoolean()
                || metadata.path("auto_delete").asBoolean() || metadata.path("exclusive").asBoolean()
                || arguments.path("x-max-length-bytes").asLong() != LIMIT
                || arguments.path("x-stream-max-segment-size-bytes").asLong() != SEGMENT)
            throw refused("RABBIT_RECEIPT_STREAM_POLICY_CHANGED");
        JsonNode members = metadata.path("members");
        JsonNode online = metadata.path("online");
        if (members.isArray() && !members.isEmpty() && online.isArray()
                && (online.size() <= members.size() / 2 || metadata.path("leader").asText().isBlank()))
            throw streamUnavailable(null);
    }

    private JsonNode get(String path, boolean missingAllowed) throws Exception {
        var request = HttpRequest.newBuilder(management.resolve(path)).timeout(timeout)
                .header("Authorization", authorization).header("Accept", "application/json").GET().build();
        var pending = http.sendAsync(request, ignored -> managementBody());
        try {
            var response = pending.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (response.statusCode() == 404 && missingAllowed) return null;
            if (response.statusCode() == 401 || response.statusCode() == 403)
                throw refused("RABBIT_RECEIPT_MANAGEMENT_AUTHORIZATION_REQUIRED");
            if (response.statusCode() != 200) throw managementUnavailable(null);
            return Codec.JSON.readTree(response.body());
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw interrupted;
        } catch (TimeoutException expired) {
            pending.cancel(true);
            throw managementUnavailable(expired);
        } catch (ExecutionException failed) {
            throw managementUnavailable(failed);
        }
    }

    void close() {
        http.shutdownNow();
    }

    private static SyncFailure managementUnavailable(Exception cause) {
        return new SyncFailure("RABBIT_RECEIPT_MANAGEMENT_UNAVAILABLE", "MESSAGE_PUBLICATION", true,
                "RabbitMQ management evidence is temporarily unavailable", cause, null, 0, null);
    }

    private static SyncFailure streamUnavailable(Exception cause) {
        return new SyncFailure("RABBIT_RECEIPT_STREAM_UNAVAILABLE", "MESSAGE_PUBLICATION", true,
                "RabbitMQ receipt stream replicas are temporarily unavailable", cause, null, 0, null);
    }

    static void requireBusinessMetadata(JsonNode row,String queue,String expectedNonce){
        if(row==null||!queue.equals(row.path("name").asText())||!"classic".equals(row.path("type").asText())
                ||!row.path("durable").asBoolean()||row.path("exclusive").asBoolean(true)||row.path("auto_delete").asBoolean(true)
                ||!expectedNonce.equals(row.path("arguments").path(NONCE_ARGUMENT).asText())
                ||!"reject-publish".equals(row.path("arguments").path("x-overflow").asText())
                ||row.path("arguments").size()!=3)
            throw new IllegalStateException("RABBIT_OFFLINE_BUSINESS_QUEUE_CHANGED");
    }

    static BoundedHttpBody managementBody() {
        return new BoundedHttpBody(128 * 1024, "RABBIT_RECEIPT_MANAGEMENT_RESPONSE_LIMIT");
    }

    static boolean terminal(ConfirmedPublisher.Message message, Set<String> additionalTerminalKinds) {
        String kind = message.headers.get("rivomesh_kind");
        return "COMMIT".equals(kind) || "SNAPSHOT_END".equals(kind) || kind != null && additionalTerminalKinds.contains(kind);
    }

    String retain(Connection connection, Channel sender, ConfirmedPublisher.Message message, int confirmTimeout) throws Exception {
        requireExchangeIdentity(connection);
        if (identity == null) throw refused("RABBIT_RECEIPT_STREAM_NOT_PREPARED");
        String receipt = prefix(message.id, message.headers.get("rivomesh_kind")) + Codec.sha256(message.body) + "\n" + UUID.randomUUID();
        String digest = Codec.sha256(receipt);
        sender.basicPublish("", stream, true, new AMQP.BasicProperties.Builder().messageId(message.id)
                .contentType("text/plain").deliveryMode(2).build(), receipt.getBytes(StandardCharsets.UTF_8));
        sender.waitForConfirmsOrDie(confirmTimeout);
        Delivery retained = read(connection, "last", message.id, digest);
        return "RABBIT_V1:" + offset(retained) + ":" + digest;
    }

    private String prefix(String event, String kind) {
        return "RIVOMESH_RABBIT_RECEIPT_V1\n" + binding + "\n" + event + "\n" + kind + "\n";
    }

    static String[] parseProgress(String progress) {
        if (progress == null || !progress.matches("RABBIT_V1:[0-9]{1,19}:[a-f0-9]{64}"))
            throw uncertain();
        return progress.split(":", 3);
    }

    void verify(Connection connection, String progress, String identityHash, String expectedEvent,String expectedKind) throws Exception {
        String[] token = parseProgress(progress);
        String before = identityFor(connection);
        if (!Codec.sha256(before).equals(identityHash)) throw uncertain();
        checkStream(streamMetadata());
        long expectedOffset = Long.parseLong(token[1]);
        Delivery record = read(connection, expectedOffset, expectedEvent, token[2]);
        if (offset(record) != expectedOffset || !new String(record.getBody(), StandardCharsets.UTF_8)
                .startsWith(prefix(expectedEvent, expectedKind))) throw uncertain();
        checkStream(streamMetadata());
        if (!before.equals(identityFor(connection))) throw uncertain();
    }

    void requireRecorded(Connection connection,String progress)throws Exception {
        requireExchangeIdentity(connection);
        String[] token=parseProgress(progress);
        try{
            checkStream(streamMetadata());
            long position=Long.parseLong(token[1]);
            Delivery record=read(connection,position,null,token[2]);
            if(offset(record)!=position)throw uncertain();
        }catch(IllegalStateException missing){
            throw new SyncFailure("RABBIT_PRECEDING_RECEIPT_LOST","MESSAGE_PUBLICATION",false,
                    "RabbitMQ cannot verify the preceding retained receipt",missing,null,0,null);
        }
    }

    private void requireExchangeIdentity(Connection connection) throws Exception {
        if (exchange != null && !Objects.equals(identity, identityFor(connection)))
            throw refused("RABBIT_EXCHANGE_TOPOLOGY_CHANGED");
    }

    static long offset(Delivery message) {
        var headers = message.getProperties().getHeaders();
        Object value = headers == null ? null : headers.get("x-stream-offset");
        if (!(value instanceof Number position) || position.longValue() < 0) throw uncertain();
        return position.longValue();
    }

    private Delivery read(Connection connection, Object start, String event, String digest) throws Exception {
        CompletableFuture<Delivery> match = new CompletableFuture<>();
        Channel reader = connection.createChannel();
        try {
            reader.basicQos(256);
            reader.basicConsume(stream, false, Map.of("x-stream-offset", start), (tag, record) -> {
                try {
                    if (start instanceof Long expected && offset(record) != expected) throw uncertain();
                    if ((event==null||event.equals(record.getProperties().getMessageId())) && record.getBody().length <= 512
                            && Codec.sha256(record.getBody()).equals(digest)) match.complete(record);
                    else if (start instanceof Long) throw uncertain();
                } catch (IllegalStateException changed) { match.completeExceptionally(changed); }
            }, tag -> match.completeExceptionally(streamUnavailable(null)));
            return match.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof SyncFailure unavailable) throw unavailable;
            throw uncertain();
        } catch (TimeoutException expired) {
            if (!(start instanceof Long)) throw streamUnavailable(expired);
            checkStream(streamMetadata());
            throw uncertain();
        } catch (IOException | ShutdownSignalException failed) {
            // AMQP stream consumers must connect to a node with a running local replica.
            // During an election the management view can update before that replica starts.
            for (Throwable cause = failed; cause != null; cause = cause.getCause()) {
                if (cause instanceof ShutdownSignalException closed
                        && closed.getReason() instanceof AMQP.Channel.Close channel
                        && channel.getReplyCode() == 406
                        && channel.getReplyText().endsWith("does not have a running replica on the local node"))
                    throw streamUnavailable(failed);
            }
            throw failed;
        } finally {
            try{reader.abort();}catch(IOException ignored){/* The probe cannot retain a delivery or mutate its offset. */}
        }
    }

    private static IllegalStateException uncertain() {
        return refused("RABBIT_RECOVERY_PUBLICATION_UNCERTAIN");
    }

    private static IllegalStateException refused(String code) {
        return new IllegalStateException(code);
    }
}

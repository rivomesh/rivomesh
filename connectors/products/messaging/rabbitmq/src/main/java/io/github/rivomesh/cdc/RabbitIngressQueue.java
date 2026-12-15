package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.LongString;
import com.rabbitmq.client.ShutdownSignalException;
import io.github.rivomesh.SyncFailure;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.TimeoutException;

final class RabbitIngressQueue implements AutoCloseable {
    static final String QUEUE_INSTANCE = "x-rivomesh-ingress-instance";
    private static final Duration ADMIN_TIMEOUT = Duration.ofSeconds(4);
    private static final List<String> RETENTION_ARGUMENTS = List.of("x-message-ttl", "x-expires", "x-max-length",
            "x-max-length-bytes", "x-dead-letter-exchange", "x-dead-letter-routing-key");
    private static final List<String> RETENTION_POLICY_KEYS = List.of("message-ttl", "expires", "max-length",
            "max-length-bytes", "dead-letter-exchange", "dead-letter-routing-key", "delivery-limit");
    private final String vhost, queue, authorization;
    private final URI management;
    private final HttpClient http;
    private final Connection broker;
    private final Channel channel;

    RabbitIngressQueue(RabbitMqQueueCdcSource.Settings settings) throws Exception {
        queue = settings.queue();
        management = URI.create(settings.adminUrl());
        authorization = "Basic " + Base64.getEncoder().encodeToString((settings.username() + ":" + settings.password())
                .getBytes(StandardCharsets.UTF_8));
        var factory = new ConnectionFactory();
        factory.setUri(settings.url());
        var httpBuilder = HttpClient.newBuilder();
        if (settings.ca() != null) {
            var context = io.github.rivomesh.api.BrokerCa.context(settings.ca());
            factory.useSslProtocol(context);
            httpBuilder.sslContext(context);
        }
        factory.setUsername(settings.username());
        factory.setPassword(settings.password());
        factory.setAutomaticRecoveryEnabled(false);
        factory.setTopologyRecoveryEnabled(false);
        factory.setRequestedHeartbeat(15);
        factory.setConnectionTimeout(3_000);
        factory.setHandshakeTimeout(3_000);
        factory.setChannelRpcTimeout(4_000);
        if (settings.url().startsWith("amqps:")) factory.enableHostnameVerification();
        vhost = factory.getVirtualHost();
        http = httpBuilder.connectTimeout(Duration.ofSeconds(3)).build();
        try {
            broker = factory.newConnection("rivomesh-rabbit-queue-source");
        } catch (Exception failure) {
            http.shutdownNow();
            throw failure;
        }
        try {
            channel = broker.createChannel();
        } catch (Exception error) {
            broker.abort(1_000);
            http.shutdownNow();
            throw error;
        }
    }

    String identity() throws Exception {
        checkBroker();
        var state = get("/api/queues/" + path(vhost) + "/" + path(queue) + "?disable_stats=true");
        return requireQueue(state);
    }

    void checkBroker() throws Exception {
        String wire = Objects.toString(broker.getServerProperties().get("cluster_name"), "");
        var overview = get("/api/overview");
        if (wire.isBlank() || !wire.equals(overview.path("cluster_name").asText()))
            throw new IllegalStateException("RABBIT_QUEUE_SOURCE_MANAGEMENT_BROKER_MISMATCH");
    }

    private String requireQueue(JsonNode state) throws Exception {
        var args = state.path("arguments");
        String instance = args.path(QUEUE_INSTANCE).asText();
        if (!queue.equals(state.path("name").asText()) || !vhost.equals(state.path("vhost").asText())
                || !"quorum".equals(state.path("type").asText()) || !state.path("durable").asBoolean()
                || state.path("auto_delete").asBoolean() || state.path("exclusive").asBoolean()
                || !RabbitQueuePosition.validInstance(instance))
            throw new IllegalStateException("RABBIT_QUEUE_SOURCE_DURABLE_IDENTITY_REQUIRED");
        if (args.path("x-delivery-limit").asInt() != -1 || RETENTION_ARGUMENTS.stream().anyMatch(args::has)
                || RETENTION_POLICY_KEYS.stream().anyMatch(state.path("effective_policy_definition")::has))
            throw new IllegalStateException("RABBIT_QUEUE_SOURCE_RETENTION_PROFILE_REQUIRED");
        var members = state.path("members");
        var online = state.path("online");
        if (members.isArray() && !members.isEmpty() && online.isArray() && online.size() <= members.size() / 2)
            throw retry("RABBIT_QUEUE_SOURCE_QUORUM_UNAVAILABLE", null);
        return instance;
    }

    GetResponse read() throws Exception { return channel.basicGet(queue, false); }

    void acknowledge(GetResponse delivery) throws Exception {
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        channel.basicQos(1);
    }

    private JsonNode get(String path) throws Exception {
        var request = HttpRequest.newBuilder(management.resolve(path)).timeout(ADMIN_TIMEOUT).header("Authorization", authorization)
                .header("Accept", "application/json").GET().build();
        var response = http.send(request, ignored -> RabbitReceiptStream.managementBody());
        if (response.statusCode() == 404) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_MISSING");
        if (response.statusCode() == 401 || response.statusCode() == 403)
            throw new IllegalStateException("RABBIT_QUEUE_SOURCE_MANAGEMENT_ACCESS_REQUIRED");
        if (response.statusCode() != 200) throw retry("RABBIT_QUEUE_SOURCE_MANAGEMENT_UNAVAILABLE", null);
        return Codec.JSON.readTree(response.body());
    }

    private static String path(String raw) { return URLEncoder.encode(raw, StandardCharsets.UTF_8).replace("+", "%20"); }

    static Exception failure(Exception error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof ShutdownSignalException signal) {
                if (signal.getReason() instanceof AMQP.Channel.Close close) {
                    if (close.getReplyCode() == 403)
                        return new IllegalStateException("RABBIT_QUEUE_SOURCE_CONSUME_ACCESS_REQUIRED");
                    if (close.getReplyCode() == 404) return new IllegalStateException("RABBIT_QUEUE_SOURCE_MISSING");
                }
                return retry("RABBIT_QUEUE_SOURCE_TRANSPORT_UNCONFIRMED", error);
            }
            if (cause instanceof com.rabbitmq.client.AuthenticationFailureException)
                return new IllegalStateException("RABBIT_QUEUE_SOURCE_AUTHENTICATION_FAILED");
        }
        if (error instanceof IOException || error instanceof TimeoutException)
            return retry("RABBIT_QUEUE_SOURCE_TRANSPORT_UNCONFIRMED", error);
        return error;
    }

    private static SyncFailure retry(String code, Exception error) {
        return new SyncFailure(code, "RABBIT_QUEUE_CAPTURE", true,
                "RabbitMQ did not confirm source connectivity", error, null, 0, null);
    }

    static String metadata(AMQP.BasicProperties properties) {
        var document = new TreeMap<String, Object>();
        field(document, "contentType", properties.getContentType());
        field(document, "contentEncoding", properties.getContentEncoding());
        field(document, "correlationId", properties.getCorrelationId());
        field(document, "replyTo", properties.getReplyTo());
        field(document, "type", properties.getType());
        field(document, "userId", properties.getUserId());
        field(document, "appId", properties.getAppId());
        field(document, "priority", properties.getPriority());
        if (properties.getTimestamp() != null) document.put("timestampMs", properties.getTimestamp().getTime());
        if (properties.getHeaders() != null) {
            var headers = new TreeMap<String, Object>();
            properties.getHeaders().forEach((key, value) -> {
                if (!"x-delivery-count".equals(key) && !"x-acquired-count".equals(key))
                    headers.put(key, amqpValue(value, 0));
            });
            document.put("headers", headers);
        }
        return Codec.encode(document);
    }

    private static void field(Map<String, Object> document, String name, Object value) {
        if (value != null) document.put(name, value);
    }

    private static Object amqpValue(Object raw, int depth) {
        if (depth > 16) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_HEADER_DEPTH_INVALID");
        return switch (raw) {
            case null -> null;
            case LongString text -> List.of("longstr", Base64.getEncoder().encodeToString(text.getBytes()));
            case byte[] bytes -> List.of("bytes", Base64.getEncoder().encodeToString(bytes));
            case String text -> List.of("string", text);
            case Date instant -> List.of("timestamp", instant.getTime());
            case Number number -> List.of(number.getClass().getSimpleName(), number.toString());
            case Boolean flag -> List.of("boolean", flag);
            case List<?> nested -> nested.stream().map(child -> amqpValue(child, depth + 1)).toList();
            case Map<?, ?> nested -> {
                var table = new TreeMap<String, Object>();
                nested.forEach((key, child) -> {
                    if (!(key instanceof String name)) throw new IllegalStateException("RABBIT_QUEUE_SOURCE_HEADER_TYPE_INVALID");
                    table.put(name, amqpValue(child, depth + 1));
                });
                yield table;
            }
            default -> throw new IllegalStateException("RABBIT_QUEUE_SOURCE_HEADER_TYPE_INVALID");
        };
    }

    @Override public void close() {
        try {
            broker.abort(1_000);
        } finally {
            http.shutdownNow();
        }
    }
}

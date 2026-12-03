package io.github.rivomesh.platform;

import com.rabbitmq.client.AuthenticationFailureException;
import com.rabbitmq.client.ShutdownSignalException;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.cdc.MessageConnectors;
import io.github.rivomesh.cdc.IbmMqMessagePublisher;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.transport.classic.ClassicTransport;
import io.github.rivomesh.transport.pulsar.PulsarTransport;
import io.github.rivomesh.transport.rocketmq.RocketIngressTransport;
import io.github.rivomesh.transport.rocketmq.RocketTransport;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.net.URI;
import java.util.concurrent.TimeoutException;

/** Tests the saved destination without claiming or creating business resources. */
final class MessageDestinationConnection {
    private static final int CONNECT_TIMEOUT_MILLIS = 2_500;
    private static final int REQUEST_TIMEOUT_MILLIS = 4_000;

    private MessageDestinationConnection() {}

    static boolean supports(String product) {
        if (MessageConnectors.externalProduct(product)) return MessageConnectors.find(product).problem() == null;
        try {
            return destinationProduct(product).messaging();
        } catch (IllegalArgumentException unknown) {
            return false;
        }
    }

    static String observe(ConnectionRegistry.Definition login) {
        try {
            if (MessageConnectors.externalProduct(login.product())) {
                var entry = MessageConnectors.require(login.product());
                var settings = new io.github.rivomesh.api.ConnectorProvider.Settings(login.endpoint(),login.username(),
                        login.credential(),null,java.util.List.of(),java.util.Set.of(),java.util.Map.of(),
                        CONNECT_TIMEOUT_MILLIS,REQUEST_TIMEOUT_MILLIS,false);
                MessageConnectors.probe(entry,settings);
                return "CONNECTION_REACHABLE";
            }
            if ("RABBITMQ_STREAM".equals(login.product())) return ConnectionRegistry.rabbitStreamObservation(login);
            if ("IBM_MQ".equals(login.product())) {
                IbmMqMessagePublisher.probe(login.endpoint(), login.username(), login.credential());
                return "CONNECTION_REACHABLE";
            }
            var target = target(login);
            switch (target.product) {
                case KAFKA -> ConnectionRegistry.checkKafkaConnection(login, ConnectionRegistry.Role.SINK);
                case PULSAR -> checkPulsar(target);
                case ROCKETMQ -> checkRocket(target);
                case ACTIVEMQ_CLASSIC -> checkClassic(target);
                default -> MessagePublishers.check(target);
            }
            return "CONNECTION_REACHABLE";
        } catch (Exception failure) {
            return classify(failure);
        }
    }

    private static TargetProduct destinationProduct(String product) {
        return ConnectionRegistry.rabbitAmqp(product) ? TargetProduct.RABBITMQ : TargetProduct.valueOf(product);
    }

    private static PipelineConfig.Target target(ConnectionRegistry.Definition login) {
        URI address = URI.create(login.endpoint());
        if (address.getHost() == null || address.getRawUserInfo() != null || address.getRawQuery() != null
                || address.getRawFragment() != null || address.getPort() == 0 || address.getPort() > 65535)
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        var target = new PipelineConfig.Target();
        target.id = "connection-probe";
        target.product = destinationProduct(login.product());
        target.url = login.endpoint();
        target.username = login.username();
        target.password = login.credential();
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.stream = "rivomesh";
        target.messaging.connectTimeoutMillis = CONNECT_TIMEOUT_MILLIS;
        target.messaging.requestTimeoutMillis = REQUEST_TIMEOUT_MILLIS;
        target.messaging.autoCreate = false;
        if (target.product == TargetProduct.PULSAR
                || target.product == TargetProduct.NATS_JETSTREAM && target.username.isEmpty()) {
            target.messaging.token = target.password;
            target.password = null;
        }
        return target;
    }

    private static void checkPulsar(PipelineConfig.Target target) throws Exception {
        var settings = new PulsarTransport.Settings();
        settings.serviceUrl = target.url;
        settings.token = target.messaging.token;
        settings.connectTimeoutMillis = CONNECT_TIMEOUT_MILLIS;
        settings.requestTimeoutMillis = REQUEST_TIMEOUT_MILLIS;
        PulsarTransport.checkConnection(settings);
    }

    private static void checkRocket(PipelineConfig.Target target) throws Exception {
        if (!target.username.isEmpty() || target.password != null) throw new IllegalArgumentException("ROCKETMQ_PROFILE_REQUIRES_PLAN");
        URI address = URI.create(target.url);
        String host = address.getHost();
        if (host.contains(":") && !host.startsWith("[")) host = "[" + host + "]";
        RocketIngressTransport.checkNameserver(host + ":" + (address.getPort() < 0 ? 9876 : address.getPort()));
    }

    private static void checkClassic(PipelineConfig.Target target) throws Exception {
        var settings = new ClassicTransport.Settings();
        settings.url = target.url;
        settings.username = target.username;
        settings.password = target.password;
        settings.connectTimeoutMillis = CONNECT_TIMEOUT_MILLIS;
        settings.requestTimeoutMillis = REQUEST_TIMEOUT_MILLIS;
        ClassicTransport.checkConnection(settings);
    }

    private static String classify(Exception failure) {
        if (failure instanceof SyncFailure sync && "MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE".equals(sync.code))
            return sync.code;
        boolean network = false, profile = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SSLException || cause instanceof org.apache.kafka.common.errors.SslAuthenticationException)
                return "CONNECTION_TLS_REJECTED";
            if (cause instanceof AuthenticationFailureException
                    || cause instanceof org.apache.kafka.common.errors.AuthenticationException
                    || cause instanceof io.nats.client.AuthenticationException
                    || cause instanceof redis.clients.jedis.exceptions.JedisAccessControlException) return "CONNECTION_AUTHENTICATION_FAILED";
            if (cause instanceof org.apache.kafka.common.errors.AuthorizationException
                    || cause instanceof redis.clients.jedis.exceptions.JedisDataException) return "CONNECTION_AUTHORIZATION_FAILED";
            if (cause instanceof io.nats.client.JetStreamApiException rejected
                    && (rejected.getErrorCode() == 401 || rejected.getErrorCode() == 403)) return "CONNECTION_AUTHORIZATION_FAILED";
            if (cause instanceof ShutdownSignalException rejected
                    && rejected.getReason() instanceof com.rabbitmq.client.AMQP.Connection.Close close
                    && close.getReplyCode() == 403) return "CONNECTION_AUTHORIZATION_FAILED";
            if (cause instanceof TimeoutException || cause instanceof org.apache.kafka.common.errors.TimeoutException)
                return "CONNECTION_TIMEOUT";
            var code = switch (cause) {
                case SyncFailure rejected -> rejected.code;
                case ClassicTransport.Failure rejected -> rejected.code;
                case PulsarTransport.Failure rejected -> rejected.code;
                case RocketTransport.Failure rejected -> rejected.code;
                default -> "";
            };
            switch (code) {
                case "CONNECTION_KAFKA_DESTINATION_PROFILE_REQUIRED", "IBM_MQ_SDK_UNAVAILABLE" -> { return code; }
                case "BROKER_AUTHENTICATION_REJECTED", "ARTEMIS_SECURITY_EXCEPTION", "CLASSIC_AUTHORIZATION_REJECTED" -> {
                    return "CONNECTION_AUTHENTICATION_FAILED";
                }
                case "BROKER_TLS_REJECTED" -> { return "CONNECTION_TLS_REJECTED"; }
                case "ARTEMIS_MANAGEMENT_REJECTED", "BROKER_CHANNEL_REJECTED" -> {
                    return "CONNECTION_AUTHORIZATION_FAILED";
                }
                default -> { /* Other errors use the fixed probe statuses below. */ }
            }
            network |= cause instanceof IOException
                    || cause instanceof SyncFailure rejected && rejected.retryable
                    || cause instanceof ClassicTransport.Failure rejected && rejected.retryable
                    || cause instanceof PulsarTransport.Failure rejected && rejected.retryable
                    || cause instanceof RocketTransport.Failure rejected && rejected.retryable;
            profile |= cause instanceof IllegalArgumentException || cause instanceof IllegalStateException || !code.isEmpty();
        }
        return network ? "CONNECTION_NETWORK_UNAVAILABLE" : profile ? "CONNECTION_PROFILE_MISMATCH" : "CONNECTION_PROBE_FAILED";
    }
}

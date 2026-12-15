package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import org.eclipse.paho.mqttv5.common.packet.MqttPubAck;
import org.eclipse.paho.mqttv5.common.packet.UserProperty;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;
import java.io.EOFException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.security.cert.CertificateException;
import java.security.cert.CertPathValidatorException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/** MQTT 5 broker-accepted publishing. The RivoMesh journal controls replay. */
public final class EmqxMessagePublisher implements ConfirmedPublisher {
    private final MqttAsyncClient client;
    private final String topic;
    private final int timeout;

    public EmqxMessagePublisher(String endpoint, String username, String password, String topic,
                                int connectTimeoutMillis, int requestTimeoutMillis, String binding, String ca) throws Exception {
        this.topic = topic;
        timeout = requestTimeoutMillis;
        client = connect(endpoint, username, password, connectTimeoutMillis, "rm-" + Codec.sha256(binding).substring(0, 20), ca);
    }

    public static String address(String endpoint) {
        try {
            URI uri = URI.create(endpoint);
            boolean encrypted = "mqtts".equals(uri.getScheme());
            int port = uri.getPort();
            String host = uri.getHost();
            if ((!encrypted && !"mqtt".equals(uri.getScheme())) || host == null
                    || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                    || !uri.getRawPath().isEmpty() || port == 0 || port > 65535)
                throw new IllegalArgumentException();
            return (encrypted ? "ssl://" : "tcp://") + host.toLowerCase(Locale.ROOT)
                    + ":" + (port < 0 ? encrypted ? 8883 : 1883 : port);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("EMQX_ENDPOINT_INVALID");
        }
    }

    public static void validateConnection(String endpoint, String username, String password) {
        address(endpoint);
        if (username == null || username.isBlank() || password == null || password.isEmpty())
            throw new IllegalArgumentException("EMQX_CREDENTIALS_REQUIRED");
    }

    public static void validateTopic(String topic) {
        if (topic == null || !topic.matches("[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*") || topic.length() > 256)
            throw new IllegalArgumentException("EMQX_TOPIC_INVALID");
    }

    private static MqttAsyncClient connect(String endpoint, String username, String password,
                                           int connectTimeoutMillis, String clientId, String ca) throws Exception {
        validateConnection(endpoint, username, password);
        var options = options(username, password, connectTimeoutMillis, ca);
        var client = new MqttAsyncClient(address(endpoint), clientId, new MemoryPersistence());
        try {
            options.setCleanStart(true);
            options.setSessionExpiryInterval(0L);
            client.connect(options).waitForCompletion(connectTimeoutMillis);
            return client;
        } catch (MqttException failure) {
            try { client.close(true); } catch (MqttException closing) { failure.addSuppressed(closing); }
            throw translated(failure, true);
        }
    }

    static MqttConnectionOptions options(String username, String password, int timeoutMillis, String ca) {
        var options = new MqttConnectionOptions();
        if (ca != null) options.setSocketFactory(io.github.rivomesh.api.BrokerCa.context(ca).getSocketFactory());
        options.setAutomaticReconnect(false);
        options.setHttpsHostnameVerificationEnabled(true);
        options.setConnectionTimeout(Math.ceilDiv(timeoutMillis, 1000));
        options.setKeepAliveInterval(15);
        options.setUserName(username);
        options.setPassword(password.getBytes(StandardCharsets.UTF_8));
        return options;
    }

    public static void probe(String endpoint, String username, String password, int connectTimeoutMillis, String ca)
            throws Exception {
        var client = connect(endpoint, username, password, connectTimeoutMillis,
                "rm-" + UUID.randomUUID().toString().replace("-", "").substring(0, 20), ca);
        disconnect(client);
    }

    @Override public void prepare(Set<String> destinations) {}
    @Override public void require(Set<String> destinations) {}

    @Override
    public void publish(List<Message> messages) throws Exception {
        for (Message message : messages) {
            var properties = new MqttProperties();
            properties.setContentType("application/json");
            properties.setPayloadFormat(true);
            properties.setUserProperties(List.of(new UserProperty("rivomesh-event-id", message.id)));
            var packet = new MqttMessage(message.body);
            packet.setProperties(properties);
            packet.setQos(1);
            try {
                var delivery = client.publish(topic, packet);
                delivery.waitForCompletion(timeout);
                if (!(delivery.getResponse() instanceof MqttPubAck acknowledgement))
                    throw error("EMQX_PUBACK_MISSING", true, null);
                int reason = acknowledgement.getReasonCodes()[0];
                if (reason != 0) throw refusal(reason, false, null);
            } catch (MqttException failure) {
                throw translated(failure, false);
            }
        }
    }

    static SyncFailure translated(MqttException failure, boolean connecting) {
        boolean tls = false, transportInterrupted = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof CertificateException || cause instanceof CertPathValidatorException
                    || cause instanceof SSLPeerUnverifiedException) return error("BROKER_TLS_REJECTED", false, failure);
            tls |= cause instanceof SSLException;
            transportInterrupted |= cause instanceof EOFException || cause instanceof SocketException
                    || cause instanceof SocketTimeoutException || cause instanceof ClosedChannelException;
        }
        // A broker can accept the socket and drop it during startup, before completing TLS.
        if (tls && !transportInterrupted) return error("BROKER_TLS_REJECTED", false, failure);
        return refusal(failure.getReasonCode(), connecting, failure);
    }

    private static SyncFailure refusal(int reason, boolean connecting, Throwable cause) {
        return switch (reason) {
            case 16 -> error("EMQX_SUBSCRIBER_UNAVAILABLE", true, cause);
            case 134, 135 -> error(connecting ? "BROKER_AUTHENTICATION_REJECTED" : "EMQX_PUBLISH_FORBIDDEN", false, cause);
            case 144, 149, 153 -> error("EMQX_PUBLICATION_REJECTED", false, cause);
            default -> error("EMQX_CONNECTION_OR_CONFIRM_UNAVAILABLE", true, cause);
        };
    }

    private static SyncFailure error(String code, boolean retryable, Throwable cause) {
        return new SyncFailure(code, "MESSAGE_PUBLICATION", retryable, "MQTT 5 operation was not confirmed",
                cause, null, 0, null);
    }

    static void disconnect(MqttAsyncClient client) throws MqttException {
        try {
            if (client.isConnected()) client.disconnect(250).waitForCompletion(500);
        } finally {
            client.close(true);
        }
    }

    @Override public void close() throws MqttException { disconnect(client); }
}

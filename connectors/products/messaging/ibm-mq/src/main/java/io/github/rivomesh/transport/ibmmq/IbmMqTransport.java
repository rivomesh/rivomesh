package io.github.rivomesh.transport.ibmmq;

import com.ibm.mq.MQException;
import com.ibm.mq.MQGetMessageOptions;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQPutMessageOptions;
import com.ibm.mq.MQQueue;
import com.ibm.mq.MQQueueManager;

import java.io.EOFException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.security.cert.CertificateException;
import java.security.cert.CertPathValidatorException;
import java.util.Arrays;
import java.util.Hashtable;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;

import static com.ibm.mq.constants.MQConstants.*;

/** Native MQI operations. Each session owns one local queue and one unit of work. */
public final class IbmMqTransport implements AutoCloseable {
    public record Identity(String manager, String queue, String marker, String created) {}
    public record Delivery(String id, String format, int ccsid, byte[] value) {}

    public static final class Failure extends Exception {
        public final String code;
        public final boolean retryable;

        public Failure(String code, boolean retryable, Throwable cause) {
            super(code, cause);
            this.code = code;
            this.retryable = retryable;
        }
    }

    private final MQQueueManager manager;
    private final MQQueue queue;
    private com.ibm.mq.MQTopic topic;

    public void openTopic(String path) throws Failure {
        try {
            topic = manager.accessTopic(path, null, MQTOPIC_OPEN_AS_PUBLICATION, MQOO_OUTPUT | MQOO_FAIL_IF_QUIESCING);
        } catch (MQException failure) {
            throw translated(failure, false);
        }
    }

    public boolean verifyOwner(String owner) throws Exception {
        var message = new MQMessage();
        var options = new MQGetMessageOptions();
        options.options = MQGMO_BROWSE_FIRST | MQGMO_NO_WAIT | MQGMO_FAIL_IF_QUIESCING;
        options.matchOptions = MQMO_NONE;
        try {
            queue.get(message, options, 64);
        } catch (MQException failure) {
            if (failure.reasonCode == MQRC_NO_MSG_AVAILABLE) return false;
            throw translated(failure, false);
        }
        if (message.persistence != MQPER_PERSISTENT || message.getDataLength() != 64
                || !owner.equals(message.readStringOfByteLength(64)))
            throw new Failure("IBM_MQ_RECEIPT_OWNER_CHANGED", false, null);
        return true;
    }

    public void verifyReceipt(String progress) throws Exception {
        if (!progress.matches("IBM_MQ_V1:[0-9a-f]{48}:[0-9a-f]{64}"))
            throw new Failure("IBM_MQ_RECEIPT_INVALID", false, null);
        var saved = progress.split(":");
        var message = new MQMessage();
        message.messageId = HexFormat.of().parseHex(saved[1]);
        var options = new MQGetMessageOptions();
        options.options = MQGMO_BROWSE_FIRST | MQGMO_NO_WAIT | MQGMO_FAIL_IF_QUIESCING;
        options.matchOptions = MQMO_MATCH_MSG_ID;
        try {
            queue.get(message, options, 64);
        } catch (MQException failure) {
            if (failure.reasonCode != MQRC_NO_MSG_AVAILABLE) throw translated(failure, false);
            throw new Failure("IBM_MQ_RECEIPT_MISSING", false, failure);
        }
        if (message.persistence != MQPER_PERSISTENT || message.getDataLength() != 64
                || !saved[2].equals(message.readStringOfByteLength(64)))
            throw new Failure("IBM_MQ_RECEIPT_CHANGED", false, null);
    }

    private final String queueName;
    private final int maxBytes;

    /** Detect a missing optional SDK before initiating a connection. */
    public static void requireSdk() throws Failure {
        try {
            Class.forName("com.ibm.mq.MQQueueManager", false, IbmMqTransport.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError unavailable) {
            throw new Failure("IBM_MQ_SDK_UNAVAILABLE", false, unavailable);
        }
    }

    /** Open for inquiry alone, without input, output, browsing or a unit of work. */
    public static java.util.Map<String,String> statistics(String endpoint, String username, String password,
                                                          String ca, String name) throws Failure {
        IbmMqAddress.validateQueue(name);
        try {
            var connection = connect(endpoint, username, password, ca);
            try {
                var handle = connection.accessQueue(name, MQOO_INQUIRE | MQOO_FAIL_IF_QUIESCING);
                try {
                    int[] selectors = {MQIA_CURRENT_Q_DEPTH, MQIA_MAX_Q_DEPTH, MQIA_OPEN_INPUT_COUNT, MQIA_OPEN_OUTPUT_COUNT};
                    int[] values = new int[selectors.length];
                    handle.inquire(selectors, values, new char[0]);
                    return java.util.Map.of("messages",Integer.toString(values[0]),"maxDepth",Integer.toString(values[1]),
                            "inputHandles",Integer.toString(values[2]),"outputHandles",Integer.toString(values[3]));
                } finally { handle.close(); }
            } finally { connection.disconnect(); }
        } catch (MQException failure) {
            throw translated(failure, false);
        }
    }

    public static void probe(String endpoint, String username, String password, String ca) throws Failure {
        try {
            connect(endpoint, username, password, ca).disconnect();
        } catch (MQException failure) {
            throw translated(failure, true);
        } catch (LinkageError unavailable) {
            throw new Failure("IBM_MQ_SDK_UNAVAILABLE", false, unavailable);
        }
    }

    private static MQQueueManager connect(String endpoint, String username, String password, String ca) throws MQException, Failure {
        requireSdk();
        var address = IbmMqAddress.parse(endpoint);
        var properties = new Hashtable<String, Object>();
        properties.put(HOST_NAME_PROPERTY, address.host());
        properties.put(PORT_PROPERTY, address.port());
        properties.put(CHANNEL_PROPERTY, address.channel());
        properties.put(USER_ID_PROPERTY, username);
        properties.put(PASSWORD_PROPERTY, password);
        properties.put(USE_MQCSP_AUTHENTICATION_PROPERTY, true);
        properties.put(TRANSPORT_PROPERTY, TRANSPORT_MQSERIES_CLIENT);
        properties.put(CONNECT_OPTIONS_PROPERTY, MQCNO_RECONNECT_DISABLED | MQCNO_HANDLE_SHARE_BLOCK);
        if (address.cipherSuite() != null) {
            if (ca != null) properties.put(SSL_SOCKET_FACTORY_PROPERTY, io.github.rivomesh.api.BrokerCa.context(ca).getSocketFactory());
            properties.put(SSL_CIPHER_SUITE_PROPERTY, address.cipherSuite());
            properties.put(SSL_PEER_NAME_PROPERTY, address.tlsPeerDn());
        }
        return new MQQueueManager(address.manager(), properties);
    }

    public IbmMqTransport(String endpoint, String username, String password, String queueName, boolean source, int maxBytes)
            throws Exception {
        this(endpoint, username, password, queueName, source, maxBytes, false, null);
    }

    public IbmMqTransport(String endpoint, String username, String password, String queueName, boolean source,
                          int maxBytes, boolean browse, String ca) throws Exception {
        this.queueName = queueName;
        this.maxBytes = maxBytes;
        try {
            manager = connect(endpoint, username, password, ca);
        } catch (MQException failure) {
            throw translated(failure, true);
        } catch (LinkageError unavailable) {
            throw new Failure("IBM_MQ_SDK_UNAVAILABLE", false, unavailable);
        }
        try {
            queue = manager.accessQueue(queueName, MQOO_INQUIRE | MQOO_FAIL_IF_QUIESCING
                    | (source ? MQOO_INPUT_EXCLUSIVE | MQOO_NO_READ_AHEAD : MQOO_OUTPUT | (browse ? MQOO_BROWSE : 0)));
        } catch (MQException failure) {
            try { manager.disconnect(); } catch (MQException closing) { failure.addSuppressed(closing); }
            throw translated(failure, false);
        }
    }

    public Identity identity() throws Failure {
        try {
            if (queue.getQueueType() != MQQT_LOCAL || queue.getDefinitionType() != MQQDT_PREDEFINED
                    || queue.getMaximumMessageLength() < maxBytes)
                throw new Failure("IBM_MQ_LOCAL_QUEUE_REQUIRED", false, null);
            char[] qmid = new char[MQ_Q_MGR_IDENTIFIER_LENGTH];
            manager.inquire(new int[]{MQCA_Q_MGR_IDENTIFIER}, new int[0], qmid);
            char[] attributes = new char[MQ_Q_DESC_LENGTH + MQ_CREATION_DATE_LENGTH + MQ_CREATION_TIME_LENGTH];
            queue.inquire(new int[]{MQCA_Q_DESC, MQCA_CREATION_DATE, MQCA_CREATION_TIME}, new int[0], attributes);
            String managerId = new String(qmid).trim();
            String description = new String(attributes, 0, MQ_Q_DESC_LENGTH).trim();
            if (managerId.isBlank() || !description.matches("rivomesh:[0-9a-f-]{36}"))
                throw new Failure("IBM_MQ_QUEUE_IDENTITY_REQUIRED", false, null);
            String marker = description.substring("rivomesh:".length());
            if (!UUID.fromString(marker).toString().equals(marker))
                throw new Failure("IBM_MQ_QUEUE_IDENTITY_REQUIRED", false, null);
            return new Identity(managerId, queueName, marker,
                    new String(attributes, MQ_Q_DESC_LENGTH, attributes.length - MQ_Q_DESC_LENGTH).stripTrailing());
        } catch (IllegalArgumentException invalid) {
            throw new Failure("IBM_MQ_QUEUE_IDENTITY_REQUIRED", false, invalid);
        } catch (MQException failure) {
            throw translated(failure, false);
        }
    }

    public Delivery receive() throws Exception {
        var message = new MQMessage();
        var options = new MQGetMessageOptions();
        options.options = MQGMO_WAIT | MQGMO_SYNCPOINT | MQGMO_FAIL_IF_QUIESCING | MQGMO_PROPERTIES_COMPATIBILITY;
        options.matchOptions = MQMO_NONE;
        options.waitInterval = 250;
        try {
            queue.get(message, options, maxBytes);
        } catch (MQException failure) {
            if (failure.reasonCode == MQRC_NO_MSG_AVAILABLE) return null;
            throw translated(failure, false);
        }
        if (message.persistence != MQPER_PERSISTENT || message.expiry != MQEI_UNLIMITED
                || message.messageFlags != MQMF_NONE || message.messageId.length != MQ_MSG_ID_LENGTH
                || Arrays.equals(message.messageId, MQMI_NONE))
            throw new Failure("IBM_MQ_PERSISTENT_MESSAGE_REQUIRED", false, null);
        if (message.getDataLength() > maxBytes) throw new Failure("IBM_MQ_MESSAGE_TOO_LARGE", false, null);
        byte[] body = new byte[message.getDataLength()];
        message.readFully(body);
        return new Delivery(HexFormat.of().formatHex(message.messageId), message.format.stripTrailing(), message.characterSet, body);
    }

    public void publish(List<byte[]> bodies) throws Exception {
        publish(bodies, null);
    }

    public String publish(List<byte[]> bodies, String digest) throws Exception {
        if ((topic != null) != (digest != null)) throw new IllegalStateException("IBM_MQ_RECEIPT_REQUIRED");
        try {
            for (byte[] body : bodies) {
                if (body.length > maxBytes) throw new Failure("IBM_MQ_MESSAGE_TOO_LARGE", false, null);
                var message = new MQMessage();
                message.persistence = MQPER_PERSISTENT;
                message.expiry = MQEI_UNLIMITED;
                message.format = MQFMT_STRING;
                message.characterSet = 1208;
                message.write(body);
                var options = new MQPutMessageOptions();
                options.options = MQPMO_SYNCPOINT | MQPMO_NEW_MSG_ID | MQPMO_FAIL_IF_QUIESCING;
                if (topic == null) queue.put(message, options);
                else {
                    options.options |= MQPMO_WARN_IF_NO_SUBS_MATCHED;
                    topic.put(message, options);
                }
            }
            String receipt = null;
            if (digest != null) {
                var proof = new MQMessage();
                proof.persistence = MQPER_PERSISTENT;
                proof.expiry = MQEI_UNLIMITED;
                proof.characterSet = 1208;
                proof.writeString(digest);
                var put = new MQPutMessageOptions();
                put.options = MQPMO_SYNCPOINT | MQPMO_NEW_MSG_ID | MQPMO_FAIL_IF_QUIESCING;
                queue.put(proof, put);
                receipt = "IBM_MQ_V1:" + HexFormat.of().formatHex(proof.messageId) + ":" + digest;
            }
            manager.commit();
            return receipt;
        } catch (Exception failure) {
            try { manager.backout(); } catch (MQException rollback) { failure.addSuppressed(rollback); }
            if (failure instanceof MQException mq) throw translated(mq, false);
            throw failure;
        }
    }

    public void acknowledge() throws Failure {
        try { manager.commit(); }
        catch (MQException failure) { throw translated(failure, false); }
    }

    @Override public void close() throws Failure {
        MQException failure = null;
        try { manager.backout(); }
        catch (MQException problem) { failure = problem; }
        if (topic != null) {
            try { topic.close(); }
            catch (MQException problem) { if (failure == null) failure = problem; else failure.addSuppressed(problem); }
        }
        try { queue.close(); }
        catch (MQException problem) { if (failure == null) failure = problem; else failure.addSuppressed(problem); }
        try { manager.disconnect(); }
        catch (MQException problem) { if (failure == null) failure = problem; else failure.addSuppressed(problem); }
        if (failure != null) throw translated(failure, false);
    }

    private static Failure translated(MQException failure, boolean connecting) {
        boolean tls = false, interrupted = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof CertificateException || cause instanceof CertPathValidatorException
                    || cause instanceof SSLPeerUnverifiedException)
                return new Failure("BROKER_TLS_REJECTED", false, failure);
            tls |= cause instanceof SSLException;
            interrupted |= cause instanceof EOFException || cause instanceof SocketException
                    || cause instanceof SocketTimeoutException || cause instanceof ClosedChannelException;
        }
        if (interrupted) return new Failure("IBM_MQ_TRANSPORT_UNAVAILABLE", true, failure);
        if (tls) return new Failure("BROKER_TLS_REJECTED", false, failure);
        return switch (failure.reasonCode) {
            case MQRC_NOT_AUTHORIZED, MQRC_SECURITY_ERROR ->
                    new Failure(connecting ? "BROKER_AUTHENTICATION_REJECTED" : "IBM_MQ_QUEUE_PERMISSION_REQUIRED", false, failure);
            case MQRC_SSL_PEER_NAME_MISMATCH, MQRC_SSL_INITIALIZATION_ERROR, MQRC_JSSE_ERROR,
                    MQRC_SSL_PEER_NAME_ERROR, MQRC_SSL_CERTIFICATE_REVOKED ->
                    new Failure("BROKER_TLS_REJECTED", false, failure);
            case MQRC_CONNECTION_BROKEN, MQRC_Q_MGR_NOT_AVAILABLE, MQRC_Q_MGR_QUIESCING, MQRC_Q_FULL,
                    MQRC_CONNECTION_QUIESCING, MQRC_HOST_NOT_AVAILABLE ->
                    new Failure("IBM_MQ_TRANSPORT_UNAVAILABLE", true, failure);
            case MQRC_TRUNCATED_MSG_FAILED, MQRC_MSG_TOO_BIG_FOR_Q, MQRC_MSG_TOO_BIG_FOR_Q_MGR ->
                    new Failure("IBM_MQ_MESSAGE_TOO_LARGE", false, failure);
            case MQRC_UNKNOWN_OBJECT_NAME -> new Failure("IBM_MQ_QUEUE_UNAVAILABLE", false, failure);
            case MQRC_NO_SUBS_MATCHED -> new Failure("IBM_MQ_NO_SUBSCRIBERS", true, failure);
            case MQRC_OBJECT_IN_USE -> new Failure("IBM_MQ_QUEUE_IN_USE", true, failure);
            default -> new Failure("IBM_MQ_OPERATION_REJECTED", false, failure);
        };
    }
}

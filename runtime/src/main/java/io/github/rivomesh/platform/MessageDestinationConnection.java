package io.github.rivomesh.platform;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.cdc.MessagePublishers;
import io.github.rivomesh.cdc.MessageConnectors;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.cdc.MessageSources;
import io.github.rivomesh.api.MessageSourceProvider;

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
        return BrokerMessageBindings.target(BrokerMessageBindings.connectionTargetProduct(product))
                || io.github.rivomesh.cdc.MessageConnectorV1.destination(product) != null;
    }

    static String observe(ConnectionRegistry.Definition login) {
        try {
            if (MessageConnectors.externalProduct(login.product()) || BrokerMessageBindings.simpleTargetConnection(login.product())) {
                var entry = MessageConnectors.require(login.product());
                var settings = new io.github.rivomesh.api.ConnectorProvider.Settings(login.endpoint(),login.username(),
                        login.credential(),null,java.util.List.of(),java.util.Set.of(),
                        login.brokerTrust(ConnectionRegistry.Role.SINK) == null ? java.util.Map.of()
                                : java.util.Map.of("tlsTrustCertsFilePath", login.brokerTrust(ConnectionRegistry.Role.SINK)),
                        CONNECT_TIMEOUT_MILLIS,REQUEST_TIMEOUT_MILLIS,false);
                MessageConnectors.probe(entry,settings);
                return "CONNECTION_REACHABLE";
            }
            var admission = BrokerMessageBindings.savedAdmission(login.product());
            if (admission != null && admission.probeSinkAsSource()) return ConnectionRegistry.structuredMessageSinkObservation(login);
            var target = target(login);
            if (target.physicalMessageTarget()) ConnectionRegistry.checkSecuredMessageConnection(login, ConnectionRegistry.Role.SINK);
            else MessagePublishers.check(target);
            return "CONNECTION_REACHABLE";
        } catch (Exception failure) {
            return classify(login.product(), failure);
        }
    }

    static String observeSource(ConnectionRegistry.Definition login) {
        try {
            MessageSources.require(login.product()).probe(ConnectionRegistry.messageLogin(login));
            return "CONNECTION_REACHABLE";
        } catch (Exception failure) {
            return classify(login.product(), failure);
        }
    }

    private static PipelineConfig.Target target(ConnectionRegistry.Definition login) {
        URI address = URI.create(login.endpoint());
        if (address.getHost() == null || address.getRawUserInfo() != null || address.getRawQuery() != null
                || address.getRawFragment() != null || address.getPort() == 0 || address.getPort() > 65535)
            throw new IllegalArgumentException("CONNECTION_ENDPOINT_INVALID");
        var target = new PipelineConfig.Target();
        target.id = "connection-probe";
        target.setProductId(BrokerMessageBindings.connectionTargetProduct(login.product()));
        target.url = login.endpoint();
        target.username = login.username();
        target.password = login.credential();
        target.messaging = new PipelineConfig.Messaging();
        target.messaging.stream = "rivomesh";
        var ca = login.brokerTrust(ConnectionRegistry.Role.SINK);
        if (ca != null && !ca.isEmpty()) target.messaging.tlsTrustCertsFilePath = ca;
        target.messaging.connectTimeoutMillis = CONNECT_TIMEOUT_MILLIS;
        target.messaging.requestTimeoutMillis = REQUEST_TIMEOUT_MILLIS;
        target.messaging.autoCreate = false;
        if (BrokerMessageBindings.targetTokenCredential(target.productId(), target.username)) {
            target.messaging.token = target.password;
            target.password = null;
        }
        return target;
    }

    private static String classify(String product, Exception failure) {
        if (failure instanceof SyncFailure sync && "MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE".equals(sync.code))
            return sync.code;
        var connector = MessageConnectors.find(product);
        boolean network = false, profile = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SSLException)
                return "CONNECTION_TLS_REJECTED";
            if (connector != null) {
                String code = connector.provider().probeFailureCode(cause);
                if (code != null) return code;
            }
            if (cause instanceof TimeoutException)
                return "CONNECTION_TIMEOUT";
            var code = switch (cause) {
                case SyncFailure rejected -> rejected.code;
                default -> "";
            };
            String legacyCode = BrokerMessageBindings.connectionProbeCode(product, code);
            if (legacyCode != null) return legacyCode;
            switch (code) {
                case "CONNECTION_AUTHENTICATION_FAILED", "CONNECTION_AUTHORIZATION_FAILED",
                     "CONNECTION_TLS_REJECTED" -> { return code; }
                case "BROKER_AUTHENTICATION_REJECTED" -> { return "CONNECTION_AUTHENTICATION_FAILED"; }
                case "BROKER_TLS_REJECTED" -> { return "CONNECTION_TLS_REJECTED"; }
                case "BROKER_CHANNEL_REJECTED" -> { return "CONNECTION_AUTHORIZATION_FAILED"; }
                default -> { /* Other errors use the fixed probe statuses below. */ }
            }
            network |= cause instanceof IOException
                    || cause instanceof SyncFailure rejected && rejected.retryable;
            profile |= cause instanceof IllegalArgumentException || cause instanceof IllegalStateException || !code.isEmpty();
        }
        return network ? "CONNECTION_NETWORK_UNAVAILABLE" : profile ? "CONNECTION_PROFILE_MISMATCH" : "CONNECTION_PROBE_FAILED";
    }
}

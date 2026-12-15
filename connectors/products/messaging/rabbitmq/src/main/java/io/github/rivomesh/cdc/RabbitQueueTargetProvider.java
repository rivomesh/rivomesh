package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.PreparedMessageTarget;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AuthenticationFailureException;
import com.rabbitmq.client.ShutdownSignalException;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public final class RabbitQueueTargetProvider implements ConnectorProvider, PreparedMessageTarget {
    @Override public Profile profile() {
        return new Profile("RABBITMQ", "RabbitMQ", "RABBITMQ_AMQP_V1", null, List.of());
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        URI uri = URI.create(endpoint);
        if ((!"amqp".equals(uri.getScheme()) && !"amqps".equals(uri.getScheme())) || uri.getHost() == null)
            throw new IllegalArgumentException("RABBIT_ENDPOINT_INVALID");
    }

    @Override public void validate(Settings settings) {
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        for (String endpoint : settings.fallbackEndpoints()) {
            var primary = URI.create(settings.endpoint());
            var peer = URI.create(endpoint);
            if (!primary.getScheme().equals(peer.getScheme()) || !Objects.equals(primary.getRawPath(), peer.getRawPath()))
                throw new IllegalArgumentException("RABBIT_ENDPOINT_VHOST_OR_TLS_MISMATCH");
        }
    }

    @Override public String destinationKey(Settings settings) {
        String exchange = settings.options().get("exchange");
        return exchange == null ? settings.endpoint() + "\0" + settings.namespaces().stream().sorted().toList()
                : settings.endpoint() + "\0exchange\0" + exchange;
    }

    @Override public String probeFailureCode(Throwable failure) {
        if (failure instanceof AuthenticationFailureException) return "CONNECTION_AUTHENTICATION_FAILED";
        if (failure instanceof ShutdownSignalException rejected
                && rejected.getReason() instanceof AMQP.Connection.Close close && close.getReplyCode() == 403)
            return "CONNECTION_AUTHORIZATION_FAILED";
        return null;
    }

    @Override public void probe(Settings settings) throws Exception {
        RabbitQueueMessagePublisher.check(profile(settings));
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        try {
            return new RabbitQueueMessagePublisher(profile(settings), binding);
        } catch (Exception failure) {
            throw RabbitQueueMessagePublisher.classify(failure);
        }
    }

    @Override public Origin expectedOrigin(String pipeline, String target, String generation, String nonce) {
        return RabbitOfflineOriginReview.expected(pipeline, target, generation, nonce);
    }

    @Override public Review reviewOrigin(Settings target, boolean incremental, String pipeline, String targetId,
                                         String generation, String nonce, String auditor, String password) {
        return RabbitOfflineOriginReview.review(RabbitOfflineOriginReview.Profile.from(target, incremental),
                pipeline, targetId, generation, nonce, auditor, password);
    }

    @Override public Admission preparedAdmission() { return RabbitPreparedAdmission.INSTANCE; }

    @Override public void validatePreparedProgress(String progress) {
        RabbitReceiptStream.parseProgress(progress);
    }

    @Override public WriteExclusion acquireExclusion(Settings settings, String pipeline, String generation,
                                                      Set<String> channels, Path tools, long deadlineNanos) throws Exception {
        return RabbitOfflineAppend.open(tools, RabbitOfflineOriginReview.Profile.from(settings, true), pipeline,
                settings.options().get("targetId"), generation, channels, deadlineNanos);
    }

    private static RabbitQueueMessagePublisher.Settings profile(Settings settings) {
        var options = settings.options();
        RabbitPreparedAdmission.validateExchange(settings);
        return new RabbitQueueMessagePublisher.Settings(settings.endpoint(), settings.username(), settings.credential(),
                options.getOrDefault("targetId", "connection-probe"), settings.fallbackEndpoints(), options.get("adminUrl"),
                settings.connectTimeoutMillis(), settings.requestTimeoutMillis(), Boolean.parseBoolean(options.get("retainReceipts")),
                settings.autoCreate(), options.getOrDefault("queueType", "quorum"),
                Integer.parseInt(options.getOrDefault("replicas", "1")), options.get("offlineOrigin"), options.get("exchange"),
                Set.of(MessageEvent.DESTINATION_GAP_OBSERVED, MessageEvent.DESTINATION_TRANSACTION_SKIPPED), options.get("tlsTrustCertsFilePath"));
    }
}

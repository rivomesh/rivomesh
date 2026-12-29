package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.SyncFailure;

import java.util.List;
import java.util.Map;

public final class RabbitQueueSourceProvider implements MessageSourceProvider, io.github.rivomesh.api.MessageDirectory {
    @Override public String product() { return "RABBITMQ_QUEUE"; }

    @Override public Page explore(Settings settings, Request request) throws Exception {
        var saved = profile(settings.login(), settings.sourceId(), settings.options());
        RabbitMqQueueCdcSource.validateConnection(saved);
        return RabbitQueueDirectory.read(saved, request);
    }

    @Override public void validateLogin(Login login) {
        RabbitMqQueueCdcSource.validateConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validate(Settings settings) {
        var profile = profile(settings.login(), settings.sourceId(), settings.options());
        if (profile.queue() == null || !profile.queue().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,254}")
                || profile.sourceId() == null || !profile.sourceId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("RABBIT_QUEUE_SOURCE_CONFIG_INVALID");
        RabbitMqQueueCdcSource.validateConnection(profile);
    }

    @Override public void probe(Login login) throws Exception {
        RabbitMqQueueCdcSource.probeConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validateConnection(Settings settings) {
        RabbitMqQueueCdcSource.validateConnection(profile(settings.login(), settings.sourceId(), settings.options()));
    }

    @Override public String probeStatus(Settings settings) {
        try {
            RabbitMqQueueCdcSource.probeConnection(profile(settings.login(), settings.sourceId(), settings.options()));
            return "CONNECTION_REACHABLE";
        } catch (SyncFailure rejected) {
            if (io.github.rivomesh.api.BrokerCa.tlsRejected(rejected)) return "CONNECTION_TLS_REJECTED";
            return rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
        } catch (IllegalStateException rejected) {
            return switch (rejected.getMessage()) {
                case "RABBIT_QUEUE_SOURCE_AUTHENTICATION_FAILED" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "RABBIT_QUEUE_SOURCE_MANAGEMENT_ACCESS_REQUIRED" -> "CONNECTION_AUTHORIZATION_FAILED";
                default -> "CONNECTION_PROFILE_MISMATCH";
            };
        } catch (IllegalArgumentException rejected) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public List<String> resources(Login login) { return List.of(); }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception {
        return new RabbitMqQueueCdcSource(profile(settings.login(), settings.sourceId(), settings.options()), generation);
    }

    private static RabbitMqQueueCdcSource.Settings profile(Login login, String sourceId, Map<String, String> options) {
        return new RabbitMqQueueCdcSource.Settings(sourceId, login.username(), login.credential(),
                login.endpoint(), options.get("adminUrl"), options.get("queue"), login.brokerCa());
    }
}

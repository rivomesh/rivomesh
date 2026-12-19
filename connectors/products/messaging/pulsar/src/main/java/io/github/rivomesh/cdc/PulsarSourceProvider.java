package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.transport.pulsar.PulsarTransport;

import java.util.List;
import java.util.Map;

public final class PulsarSourceProvider implements MessageSourceProvider {
    @Override public String product() { return "PULSAR"; }

    @Override public void validateLogin(Login login) {
        PulsarCdcSource.validateConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validate(Settings settings) {
        var profile = profile(settings.login(), settings.sourceId(), settings.options());
        if (!PulsarTransport.Settings.configuredTopic(profile.topic()) || profile.subscription() == null
                || !profile.subscription().matches("[A-Za-z][A-Za-z0-9_.-]{0,62}")
                || profile.sourceId() == null || !profile.sourceId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("PULSAR_SOURCE_CONFIG_INVALID");
        PulsarCdcSource.validateConnection(profile);
    }

    @Override public void probe(Login login) throws Exception {
        PulsarCdcSource.probeConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validateConnection(Settings settings) {
        PulsarCdcSource.validateConnection(profile(settings.login(), settings.sourceId(), settings.options()));
    }

    @Override public String probeStatus(Settings settings) {
        try {
            PulsarCdcSource.probeConnection(profile(settings.login(), settings.sourceId(), settings.options()));
            return "CONNECTION_REACHABLE";
        } catch (PulsarTransport.Failure rejected) {
            return switch (rejected.code) {
                case "BROKER_AUTHENTICATION_REJECTED" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "BROKER_TLS_REJECTED" -> "CONNECTION_TLS_REJECTED";
                default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
            };
        } catch (IllegalArgumentException | IllegalStateException rejected) {
            return "PULSAR_SOURCE_CLUSTER_MISMATCH".equals(rejected.getMessage())
                    ? "PULSAR_SOURCE_CLUSTER_MISMATCH" : "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public List<String> resources(Login login) { return List.of(); }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception {
        return new PulsarCdcSource(profile(settings.login(), settings.sourceId(), settings.options()), pipelineId, generation);
    }

    private static PulsarCdcSource.Settings profile(Login login, String sourceId, Map<String, String> options) {
        return new PulsarCdcSource.Settings(sourceId, login.username(), login.credential(),
                login.endpoint(), options.get("adminUrl"), options.get("cluster"), options.get("topic"),
                options.get("subscription"), options.get("listenerName"), options.get("tlsTrustCertsFilePath"));
    }
}

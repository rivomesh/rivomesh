package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.transport.artemis.ArtemisTransport;

import java.util.List;
import java.util.Map;

public final class ArtemisSourceProvider implements MessageSourceProvider {
    @Override public String product() { return "ACTIVEMQ_ARTEMIS"; }

    @Override public void validateLogin(Login login) {
        ArtemisCdcSource.validateConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validate(Settings settings) {
        var profile = profile(settings.login(), settings.sourceId(), settings.options());
        ArtemisCdcSource.validateConnection(profile);
        if (profile.queue() == null || !profile.queue().matches("[A-Za-z][A-Za-z0-9_.-]{0,127}")
                || profile.maxMessageBytes() < 1024 || profile.maxMessageBytes() > 1024 * 1024
                || profile.sourceId() == null || !profile.sourceId().matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}"))
            throw new IllegalArgumentException("ARTEMIS_SOURCE_CONFIG_INVALID");
    }

    @Override public void probe(Login login) throws Exception {
        ArtemisCdcSource.probeConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validateConnection(Settings settings) {
        ArtemisCdcSource.validateConnection(profile(settings.login(), settings.sourceId(), settings.options()));
    }

    @Override public String probeStatus(Settings settings) {
        try {
            ArtemisCdcSource.probeConnection(profile(settings.login(), settings.sourceId(), settings.options()));
            return "CONNECTION_REACHABLE";
        } catch (ArtemisTransport.Failure rejected) {
            return switch (rejected.code) {
                case "ARTEMIS_SECURITY_EXCEPTION" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "ARTEMIS_MANAGEMENT_REJECTED" -> "CONNECTION_AUTHORIZATION_FAILED";
                default -> rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROFILE_MISMATCH";
            };
        } catch (IllegalArgumentException | IllegalStateException rejected) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            return "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public List<String> resources(Login login) { return List.of(); }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception {
        return new ArtemisCdcSource(profile(settings.login(), settings.sourceId(), settings.options()), generation);
    }

    private static ArtemisCdcSource.Settings profile(Login login, String sourceId, Map<String, String> options) {
        return new ArtemisCdcSource.Settings(sourceId, login.username(), login.credential(),
                login.endpoint(), options.get("queue"), options.get("brokerName"), maximumBytes(options), login.brokerCa());
    }

    private static int maximumBytes(Map<String, String> options) {
        return Integer.parseInt(options.getOrDefault("maxMessageBytes", "262144"));
    }
}

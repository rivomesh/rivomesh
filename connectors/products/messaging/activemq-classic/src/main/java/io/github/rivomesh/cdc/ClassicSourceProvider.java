package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.transport.classic.ClassicTransport;

import java.util.List;
import java.util.Map;

public final class ClassicSourceProvider implements MessageSourceProvider, io.github.rivomesh.api.MessageDirectory {
    @Override public Page explore(Settings settings, Request request) throws Exception {
        var saved = profile(settings.login(), settings.sourceId(), settings.options());
        ClassicCdcSource.validateConnection(saved);
        var admin = new ClassicAdminClient(saved.adminUrl(), saved.username(), saved.password(),
                saved.brokerName(), 3000, 4000, saved.ca());
        try {
            return admin.directory(request);
        } catch (io.github.rivomesh.transport.classic.ClassicTransport.Failure denied) {
            if ("CLASSIC_ADMIN_AUTHORIZATION_REJECTED".equals(denied.code)) throw new Failure(Problem.AUTHORIZATION);
            throw denied;
        }
    }

    @Override public String product() { return "ACTIVEMQ_CLASSIC"; }

    @Override public void validateLogin(Login login) {
        ClassicCdcSource.validateConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validate(Settings settings) {
        var profile = profile(settings.login(), settings.sourceId(), settings.options());
        ClassicCdcSource.validateConnection(profile);
        if (profile.queue() == null || !profile.queue().matches("[A-Za-z][A-Za-z0-9_.-]{0,127}")
                || profile.maxMessageBytes() < 1024 || profile.maxMessageBytes() > 1024 * 1024
                || profile.sourceId() == null || !profile.sourceId().matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}"))
            throw new IllegalArgumentException("CLASSIC_SOURCE_CONFIG_INVALID");
    }

    @Override public void probe(Login login) throws Exception {
        ClassicCdcSource.probeConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validateConnection(Settings settings) {
        ClassicCdcSource.validateConnection(profile(settings.login(), settings.sourceId(), settings.options()));
    }

    @Override public String probeStatus(Settings settings) {
        try {
            ClassicCdcSource.probeConnection(profile(settings.login(), settings.sourceId(), settings.options()));
            return "CONNECTION_REACHABLE";
        } catch (ClassicTransport.Failure rejected) {
            return switch (rejected.code) {
                case "CLASSIC_TLS_REJECTED" -> "CONNECTION_TLS_REJECTED";
                case "CLASSIC_AUTHORIZATION_REJECTED" -> "CONNECTION_AUTHENTICATION_FAILED";
                case "CLASSIC_ADMIN_AUTHORIZATION_REJECTED" -> "CONNECTION_AUTHORIZATION_FAILED";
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
        return new ClassicCdcSource(profile(settings.login(), settings.sourceId(), settings.options()), generation);
    }

    private static ClassicCdcSource.Settings profile(Login login, String sourceId, Map<String, String> options) {
        return new ClassicCdcSource.Settings(sourceId, login.username(), login.credential(),
                login.endpoint(), options.get("adminUrl"), options.get("queue"), options.get("brokerName"),
                maximumBytes(options), login.brokerCa());
    }

    private static int maximumBytes(Map<String, String> options) {
        return Integer.parseInt(options.getOrDefault("maxMessageBytes", "262144"));
    }
}

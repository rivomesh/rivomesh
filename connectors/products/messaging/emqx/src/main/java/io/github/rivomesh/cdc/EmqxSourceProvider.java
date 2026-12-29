package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;

import java.util.List;

public final class EmqxSourceProvider implements MessageSourceProvider, io.github.rivomesh.api.MessageDirectory {
    @Override public boolean directoryEndpoint(String endpoint) { return EmqxDirectory.management(endpoint); }

    @Override public Page explore(Settings settings, Request request) throws Exception {
        if (!EmqxDirectory.management(settings.login().endpoint())) throw new Failure(Problem.ADMIN_ENDPOINT);
        return new EmqxDirectory(settings.login()).read(request);
    }

    @Override public String product() { return "EMQX"; }

    @Override public void validateLogin(Login login) {
        if (EmqxDirectory.management(login.endpoint())) {
            new EmqxDirectory(login);
            return;
        }
        EmqxMessagePublisher.validateConnection(login.endpoint(), login.username(), login.credential());
    }

    @Override public String sourceAddressKey(String endpoint) { return EmqxDirectory.management(endpoint) ? endpoint : EmqxMessagePublisher.address(endpoint); }

    @Override public void validate(Settings settings) {
        if (EmqxDirectory.management(settings.login().endpoint()))
            throw new IllegalArgumentException("EMQX_SOURCE_CONFIG_INVALID");
        String sourceId = settings.sourceId();
        int expiry = expiry(settings);
        int limit = limit(settings);
        if (sourceId == null || !sourceId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || expiry < 60 || expiry > 604800 || limit < 1 || limit > 1024 * 1024)
            throw new IllegalArgumentException("EMQX_SOURCE_CONFIG_INVALID");
        validateLogin(settings.login());
        EmqxMessagePublisher.validateTopic(settings.options().get("topic"));
    }

    @Override public void probe(Login login) throws Exception {
        if (EmqxDirectory.management(login.endpoint())) {
            new EmqxDirectory(login).read(new Request(Kind.NODES,"nodes",0));
            return;
        }
        EmqxMessagePublisher.probe(login.endpoint(), login.username(), login.credential(), 2500, login.brokerCa());
    }

    @Override public List<String> resources(Login login) { return List.of(); }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) {
        var login = settings.login();
        return new EmqxCdcSource(new EmqxCdcSource.Settings(login.endpoint(), login.username(), login.credential(),
                settings.sourceId(), settings.options().get("topic"), expiry(settings), limit(settings), login.brokerCa()),
                pipelineId, generation);
    }

    private static int expiry(Settings settings) {
        return Integer.parseInt(settings.options().getOrDefault("sessionExpirySeconds", "86400"));
    }

    private static int limit(Settings settings) {
        return Integer.parseInt(settings.options().getOrDefault("maxMessageBytes", "262144"));
    }
}

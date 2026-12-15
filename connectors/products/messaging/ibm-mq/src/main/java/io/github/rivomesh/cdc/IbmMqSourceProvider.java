package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.transport.ibmmq.IbmMqAddress;

import java.util.List;

public final class IbmMqSourceProvider implements MessageSourceProvider {
    @Override public String product() { return IbmMqCdcSource.TYPE; }

    @Override public void validateLogin(Login login) {
        IbmMqAddress.validateLogin(login.endpoint(), login.username(), login.credential());
    }

    @Override public void validate(Settings settings) {
        String sourceId = settings.sourceId();
        int limit = limit(settings);
        if (sourceId == null || !sourceId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || limit < 1024 || limit > 1024 * 1024)
            throw new IllegalArgumentException("IBM_MQ_SOURCE_CONFIG_INVALID");
        validateLogin(settings.login());
        IbmMqAddress.validateQueue(settings.options().get("queue"));
    }

    @Override public void probe(Login login) throws Exception {
        IbmMqMessagePublisher.probe(login.endpoint(), login.username(), login.credential(), login.brokerCa());
    }

    @Override public List<String> resources(Login login) { return List.of(); }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) {
        var login = settings.login();
        return new IbmMqCdcSource(new IbmMqCdcSource.Settings(login.endpoint(), login.username(), login.credential(),
                settings.sourceId(), settings.options().get("queue"), limit(settings), login.brokerCa()), generation);
    }

    private static int limit(Settings settings) {
        return Integer.parseInt(settings.options().getOrDefault("maxMessageBytes", "262144"));
    }
}

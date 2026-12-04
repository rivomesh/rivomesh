package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;

import java.util.List;

public final class JetStreamSourceProvider implements MessageSourceProvider {
    public static final String PRODUCT = "NATS_JETSTREAM";

    @Override public String product() { return PRODUCT; }
    @Override public void validateLogin(Login login) { NatsJetStreamCdcSource.validateLogin(login); }

    @Override public void validate(Settings settings) {
        NatsJetStreamCdcSource.validate(settings);
    }

    @Override public void probe(Login login) throws Exception {
        validateLogin(login);
        try (var transport = new NatsIngressStream(login, null, null, null)) {
            transport.checkAccount();
        }
    }

    @Override public List<String> resources(Login login) throws Exception {
        validateLogin(login);
        try (var transport = new NatsIngressStream(login, null, null, null)) {
            return transport.streamNames();
        }
    }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) {
        validate(settings);
        return new NatsJetStreamCdcSource(settings, pipelineId, generation);
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.transport.ibmmq.IbmMqAddress;

import java.util.List;

public final class IbmMqSourceProvider implements MessageSourceProvider, io.github.rivomesh.api.MessageDirectory {
    @Override public Page explore(Settings settings, Request request) throws Exception {
        if (request.kind() != Kind.ROOT && (request.kind() != Kind.QUEUE || request.offset()!=0))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        if (request.kind()==Kind.QUEUE) {
            try { IbmMqAddress.validateQueue(request.name()); }
            catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID"); }
        }
        var login = settings.login();
        validateLogin(login);
        try {
            io.github.rivomesh.transport.ibmmq.IbmMqTransport.requireSdk();
            if (request.kind()==Kind.ROOT)
                return Page.of(request,List.of(new Item(Kind.QUEUE_LOOKUP,"queue",false,java.util.Map.of())));
            var fields = io.github.rivomesh.transport.ibmmq.IbmMqTransport.statistics(login.endpoint(),
                    login.username(),login.credential(),login.brokerCa(),request.name());
            return Page.of(request,List.of(new Item(Kind.QUEUE,request.name(),false,fields)));
        } catch (io.github.rivomesh.transport.ibmmq.IbmMqTransport.Failure failure) {
            throw new Failure(switch (failure.code) {
                case "IBM_MQ_SDK_UNAVAILABLE" -> Problem.SDK_UNAVAILABLE;
                case "IBM_MQ_QUEUE_PERMISSION_REQUIRED" -> Problem.AUTHORIZATION;
                case "BROKER_AUTHENTICATION_REJECTED" -> Problem.AUTHENTICATION;
                case "BROKER_TLS_REJECTED" -> Problem.TLS;
                default -> failure.retryable ? Problem.UNREACHABLE : Problem.UNAVAILABLE;
            });
        } catch (LinkageError missing) { throw new Failure(Problem.SDK_UNAVAILABLE); }
    }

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

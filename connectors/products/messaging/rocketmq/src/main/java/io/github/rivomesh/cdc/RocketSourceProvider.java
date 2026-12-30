package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.SyncFailure;

import java.util.List;
import java.util.Map;

public final class RocketSourceProvider implements MessageSourceProvider.ExplicitResources, io.github.rivomesh.api.MessageDirectory {
    @Override public Page explore(Settings settings, Request request) throws Exception {
        var saved = profile(settings.login(), settings.sourceId(), settings.options());
        RocketMqCdcSource.validateConnection(saved);
        if (request.kind()!=Kind.ROOT && (request.kind()!=Kind.TOPIC || request.offset()!=0
                || !request.name().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,126}")))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var rows = io.github.rivomesh.transport.rocketmq.RocketIngressTransport.directory(
                String.join(";",RocketMqCdcSource.addresses(saved)),saved.cluster(),saved.broker(),
                saved.username(),saved.password(),request.name());
        return Page.of(request,rows.entrySet().stream().map(e->new Item(Kind.TOPIC,e.getKey(),
                request.kind()==Kind.ROOT,e.getValue())).toList());
    }

    @Override public String product() { return "ROCKETMQ"; }

    @Override public void validateLogin(Login login) {
        RocketMqCdcSource.validateConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validate(Settings settings) {
        var profile = profile(settings.login(), settings.sourceId(), settings.options());
        if (!RocketMqCdcSource.name(profile.topic(), 127) || !RocketMqCdcSource.name(profile.groupId(), 62)
                || profile.start() == null || !List.of("EARLIEST", "LATEST").contains(profile.start())
                || profile.sourceId() == null || !profile.sourceId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("ROCKETMQ_SOURCE_CONFIG_INVALID");
        RocketMqCdcSource.validateConnection(profile);
    }

    @Override public void probe(Login login) throws Exception {
        RocketMqCdcSource.probeConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validateConnection(Settings settings) {
        RocketMqCdcSource.validateConnection(profile(settings.login(), settings.sourceId(), settings.options()));
    }

    @Override public String probeStatus(Settings settings) {
        return Probe.status(
                () -> RocketMqCdcSource.probeConnection(profile(settings.login(), settings.sourceId(), settings.options())),
                this::probeFailure);
    }

    private String probeFailure(Exception failure) {
        if (failure instanceof SyncFailure rejected) {
            if ("ROCKETMQ_SOURCE_ACCESS_REJECTED".equals(rejected.code)) return rejected.code;
            return rejected.retryable ? "CONNECTION_NETWORK_UNAVAILABLE" : "CONNECTION_PROBE_FAILED";
        }
        return Probe.failure(failure);
    }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception {
        return new RocketMqCdcSource(profile(settings.login(), settings.sourceId(), settings.options()), pipelineId, generation);
    }

    private static RocketMqCdcSource.Settings profile(Login login, String sourceId, Map<String, String> options) {
        return new RocketMqCdcSource.Settings(sourceId, login.username(), login.credential(),
                login.endpoint(), login.fallbackEndpoints(), options.get("cluster"), options.get("broker"),
                options.get("topic"), options.get("groupId"), options.get("start"));
    }
}

package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.MessageSourceProvider;

import java.util.HashMap;
import java.util.List;
import java.util.Set;

/** Maps the existing V1 NATS block and preserves the host's source-to-target admission policy. */
public final class NatsSourceBinding {
    private static final String PRODUCT = "NATS_JETSTREAM";

    private NatsSourceBinding() {}

    public static void validate(PipelineConfig config) {
        if (config.source.healthCheckMillis < 100 || config.maxTransactionRows < 1
                || !config.databases.equals(List.of("jetstream")))
            throw new IllegalArgumentException("NATS_SOURCE_CONFIG_INVALID");
        MessageSources.require(PRODUCT).validate(settings(config.source));
        for (var target : config.targets) {
            if (target == null || !Set.of("POSTGRESQL", "KAFKA").contains(target.productId())
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || target.postgresExistingForeignKeys || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.explicitTablesOnly)
                throw new IllegalArgumentException("NATS_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    public static SourceAdapter open(PipelineConfig config, String generation) throws Exception {
        return MessageSources.require(PRODUCT).open(settings(config.source), config.pipelineId, generation);
    }

    public static void validateConnection(Config.Source source) {
        MessageSources.require(PRODUCT).validateLogin(login(source));
    }

    public static void probeConnection(Config.Source source) throws Exception {
        MessageSources.require(PRODUCT).probe(login(source));
    }

    public static List<String> listStreams(Config.Source source) throws Exception {
        return MessageSources.require(PRODUCT).resources(login(source));
    }

    private static MessageSourceProvider.Login login(Config.Source source) {
        var settings = source.natsJetStream;
        if (settings == null || settings.endpoints == null || settings.endpoints.contains(null))
            throw new IllegalArgumentException("NATS_SOURCE_CONFIG_INVALID");
        return new MessageSourceProvider.Login(settings.url, source.username, source.password, settings.endpoints);
    }

    private static MessageSourceProvider.Settings settings(Config.Source source) {
        var login = login(source);
        var nats = source.natsJetStream;
        var options = new HashMap<String, String>();
        if (nats.stream != null) options.put("stream", nats.stream);
        if (nats.durable != null) options.put("durable", nats.durable);
        if (nats.start != null) options.put("start", nats.start);
        return new MessageSourceProvider.Settings(login, source.clusterId, options);
    }
}

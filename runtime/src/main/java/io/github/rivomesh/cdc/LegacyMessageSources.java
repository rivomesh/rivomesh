package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TaskScopes;
import io.github.rivomesh.api.MessageSourceProvider;

import java.util.HashMap;
import java.util.List;

/** Adapts persisted source options to the message source provider contract. */
public final class LegacyMessageSources {
    private LegacyMessageSources() {}

    public static void validate(PipelineConfig config) {
        var provider = MessageSources.require(config.effectiveSourceType());
        provider.validateTask(settings(config.source), TaskScopes.source(config));
    }

    public static SourceAdapter open(PipelineConfig config, String generation) throws Exception {
        return MessageSources.require(config.effectiveSourceType()).open(settings(config.source), config.pipelineId, generation);
    }

    public static void validateConnection(Config.Source source) {
        MessageSources.require(source.type).validateLogin(login(source));
    }

    public static String probeStatus(Config.Source source) {
        return MessageSources.require(source.type).probeStatus(login(source));
    }

    public static List<String> listStreams(Config.Source source) throws Exception {
        return MessageSources.require(source.type).resources(login(source));
    }

    private static MessageSourceProvider.Login login(Config.Source source) {
        var profile = MessageConnectorV1.source(source.type);
        var settings = source.messageSource(source.type);
        if (settings == null || settings.endpoints == null || settings.endpoints.contains(null))
            throw new IllegalArgumentException(profile.invalidCode());
        return new MessageSourceProvider.Login(settings.url, source.username, source.password, settings.endpoints);
    }

    public static void fingerprint(PipelineConfig config, java.util.Map<String, Object> identity) {
        String product = config.effectiveSourceType();
        var fields = MessageConnectorV1.source(product).fingerprint();
        var configured = config.source.messageSource(product);
        identity.put("sourceType", product);
        identity.put(fields.get("url"), configured.url);
        if (fields.containsKey("endpoints")) identity.put(fields.get("endpoints"), new java.util.TreeSet<>(configured.endpoints));
        identity.put(fields.get("stream"), configured.stream);
        identity.put(fields.get("consumer"), configured.consumer);
        identity.put(fields.get("start"), configured.start);
    }

    private static MessageSourceProvider.Settings settings(Config.Source source) {
        var login = login(source);
        var configured = source.messageSource(source.type);
        var options = new HashMap<String, String>();
        if (configured.stream != null) options.put("stream", configured.stream);
        if (configured.consumer != null) options.put(MessageConnectorV1.source(source.type).consumerOption(), configured.consumer);
        if (configured.start != null) options.put("start", configured.start);
        return new MessageSourceProvider.Settings(login, source.clusterId, options);
    }
}

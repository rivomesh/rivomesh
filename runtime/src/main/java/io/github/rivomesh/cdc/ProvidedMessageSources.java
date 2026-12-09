package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TaskScopes;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.TaskScope;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Task settings for external message capture roles. V1 broker option groups use LegacyMessageSources. */
public final class ProvidedMessageSources {
    private ProvidedMessageSources() {}

    public static boolean selected(Config.Source source, String product) {
        return MessageSourceProvider.KIND.equals(source.connectorKind) || source.message != null
                || source.connectorKind == null && MessageSources.external(product);
    }

    public static void validate(PipelineConfig config) {
        var source = config.source;
        String product = config.effectiveSourceType();
        if (source.connectorKind != null && !MessageSourceProvider.KIND.equals(source.connectorKind))
            throw new IllegalArgumentException("MESSAGE_SOURCE_CONFIG_INVALID");
        var profile = MessageSources.requireProfile(product);
        if (source.message == null || source.jdbc != null || source.nodes == null || !source.nodes.isEmpty()
                || !java.util.Arrays.asList("AUTO", "SINGLE").contains(source.topology)
                || !config.sourceTables.isEmpty()
                || !config.databases.equals(List.of(profile.namespace())))
            throw new IllegalArgumentException("MESSAGE_SOURCE_CONFIG_INVALID");
        var scope = TaskScopes.source(config);
        if (scope.targets().stream().anyMatch(target -> target == null || target.mode() != TaskScope.Mode.INCREMENTAL_ONLY))
            throw new IllegalArgumentException("MESSAGE_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        var provider = MessageSources.require(product);
        var settings = settings(source, profile);
        provider.validateLogin(settings.login());
        provider.validateTask(settings, scope);
        source.connectorKind = MessageSourceProvider.KIND;
    }

    public static SourceAdapter open(PipelineConfig config, String generation) throws Exception {
        String product = config.effectiveSourceType();
        var adapter = MessageSources.require(product).open(settings(config.source, MessageSources.requireProfile(product)),
                config.pipelineId, generation);
        if (adapter == null || adapter.hasRelationalSnapshot()) {
            try (adapter) { throw new IllegalStateException("MESSAGE_SOURCE_ADAPTER_INVALID"); }
        }
        return adapter;
    }

    public static void fingerprint(PipelineConfig config, Map<String, Object> identity) {
        String product = config.effectiveSourceType();
        var profile = MessageSources.requireProfile(product);
        var settings = settings(config.source, profile);
        var options = new TreeMap<>(settings.options());
        profile.options().stream().filter(option -> !option.physicalIdentity())
                .forEach(option -> options.remove(option.key()));
        identity.put("sourceType", product);
        identity.put("sourceUrl", settings.login().endpoint());
        identity.put("sourceConnectorProfile", profile.id());
        identity.put("sourceConnectorOptions", options);
    }

    private static MessageSourceProvider.Settings settings(Config.Source source, MessageSourceProvider.Profile profile) {
        var config = source.message;
        if (config == null || config.url == null || config.url.isBlank() || config.url.length() > 4096
                || config.url.chars().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("MESSAGE_SOURCE_CONFIG_INVALID");
        var options = new TreeMap<String, String>();
        if (config.options != null) {
            if (!config.options.isObject() || config.options.size() > 32)
                throw new IllegalArgumentException("MESSAGE_SOURCE_OPTION_INVALID");
            var supplied = config.options.fields();
            while (supplied.hasNext()) {
                var field = supplied.next();
                if (!field.getValue().isTextual()) throw new IllegalArgumentException("MESSAGE_SOURCE_OPTION_INVALID");
                options.put(field.getKey(), field.getValue().textValue());
            }
        }
        var login = new MessageSourceProvider.Login(config.url, source.username, source.password, List.of());
        return new MessageSourceProvider.Settings(login, source.clusterId,
                MessageConnectors.options(profile.options(), options, "MESSAGE_SOURCE"));
    }
}

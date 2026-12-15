package io.github.rivomesh.cdc;

import io.github.rivomesh.Config;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.TaskScopes;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.TaskScope;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Resolves persisted message source settings and executes the message provider contract. */
public final class MessageSourceTasks {
    private MessageSourceTasks() {}

    public static boolean usesProviderSettings(Config.Source source, String product) {
        return MessageSourceProvider.KIND.equals(source.connectorKind) || source.message != null
                || source.connectorKind == null && MessageSources.external(product);
    }

    public static void validate(PipelineConfig config) {
        var source = config.source;
        String product = config.effectiveSourceType();
        if (!usesProviderSettings(source, product)) {
            MessageSources.require(product).validateTask(v1Settings(source), TaskScopes.source(config));
            return;
        }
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
        var settings = providerSettings(source, profile);
        provider.validateLogin(settings.login());
        provider.validateTask(settings, scope);
        source.connectorKind = MessageSourceProvider.KIND;
    }

    public static SourceAdapter open(PipelineConfig config, String generation) throws Exception {
        String product = config.effectiveSourceType();
        boolean typed = usesProviderSettings(config.source, product);
        var provider = MessageSources.require(product);
        var settings = typed ? providerSettings(config.source, MessageSources.requireProfile(product)) : v1Settings(config.source);
        var adapter = provider.open(settings, config.pipelineId, generation);
        if (typed && (adapter == null || adapter.hasRelationalSnapshot())) {
            try (adapter) { throw new IllegalStateException("MESSAGE_SOURCE_ADAPTER_INVALID"); }
        }
        return adapter;
    }

    public static void fingerprintProviderSettings(PipelineConfig config, Map<String, Object> identity) {
        String product = config.effectiveSourceType();
        var profile = MessageSources.requireProfile(product);
        var settings = providerSettings(config.source, profile);
        var options = new TreeMap<>(settings.options());
        profile.options().stream().filter(option -> !option.physicalIdentity())
                .forEach(option -> options.remove(option.key()));
        identity.put("sourceType", product);
        identity.put("sourceUrl", settings.login().endpoint());
        identity.put("sourceConnectorProfile", profile.id());
        identity.put("sourceConnectorOptions", options);
    }

    private static MessageSourceProvider.Settings providerSettings(Config.Source source, MessageSourceProvider.Profile profile) {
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
        var login = new MessageSourceProvider.Login(config.url, source.username, source.password, List.of(), source.brokerCa);
        return new MessageSourceProvider.Settings(login, source.clusterId,
                MessageConnectors.options(profile.options(), options, "MESSAGE_SOURCE"));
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
        return new MessageSourceProvider.Login(settings.url, source.username, source.password, settings.endpoints, source.brokerCa);
    }

    public static void fingerprintV1(PipelineConfig config, Map<String, Object> identity) {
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

    private static MessageSourceProvider.Settings v1Settings(Config.Source source) {
        var login = login(source);
        var configured = source.messageSource(source.type);
        var options = new HashMap<String, String>();
        if (configured.stream != null) options.put("stream", configured.stream);
        if (configured.consumer != null) options.put(MessageConnectorV1.source(source.type).consumerOption(), configured.consumer);
        if (configured.start != null) options.put("start", configured.start);
        return new MessageSourceProvider.Settings(login, source.clusterId, options);
    }
}

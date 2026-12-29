package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.MessageBrowse;
import io.github.rivomesh.api.MessageDirectory;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.RetriableException;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.ArrayList;

import java.util.List;
import java.util.Map;

public final class KafkaSourceProvider implements MessageSourceProvider, MessageBrowse.Factory, MessageDirectory.GroupProgress {
    @Override public Page progress(Settings settings, Request request, String group) throws Exception {
        var source = profile(settings);
        KafkaCdcSource.validateConnection(source);
        return KafkaTopicCatalog.explore(KafkaCdcSource.connection(source),request,group);
    }

    @Override public Page explore(Settings settings, Request request) throws Exception {
        var source = profile(settings);
        KafkaCdcSource.validateConnection(source);
        return KafkaTopicCatalog.explore(KafkaCdcSource.connection(source),request);
    }

    @Override public MessageBrowse.Cursor example() { return new MessageBrowse.Cursor("topic",0,"0",10); }

    @Override public MessageBrowse browser(Settings settings, MessageBrowse.Cursor cursor) {
        if (!cursor.topic().matches("[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,248}"))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        var profile = profile(settings);
        KafkaCdcSource.validateConnection(profile);
        return new KafkaWorkspaceReader(cursor.topic(), KafkaCdcSource.connection(profile));
    }

    @Override public String product() { return "KAFKA"; }

    @Override public void validateLogin(Login login) {
        KafkaCdcSource.validateConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public void validate(Settings settings) {
        var profile = profile(settings.login(), settings.sourceId(), settings.options());
        KafkaCdcSource.validateConnection(profile);
        if (profile.sourceId() == null || !profile.sourceId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || profile.topic() == null || !profile.topic().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,248}")
                || profile.groupId() == null || !profile.groupId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,248}")
                || profile.start() == null || !List.of("EARLIEST", "LATEST").contains(profile.start()))
            throw new IllegalArgumentException("KAFKA_SOURCE_CONFIG_INVALID");
    }

    @Override public void probe(Login login) throws Exception {
        KafkaCdcSource.probeConnection(profile(login, "connection-probe", Map.of()));
    }

    @Override public String sourceAddressKey(String endpoint) {
        return KafkaCdcSource.bootstrapAddress(endpoint);
    }

    @Override public void validateConnection(Settings settings) {
        KafkaCdcSource.validateConnection(profile(settings.login(), settings.sourceId(), settings.options()));
    }

    @Override public void probeConnection(Settings settings) throws Exception {
        KafkaCdcSource.probeConnection(profile(settings.login(), settings.sourceId(), settings.options()));
    }

    @Override public String probeStatus(Settings settings) {
        try {
            probeConnection(settings);
            return "CONNECTION_REACHABLE";
        } catch (Exception rejected) {
            Throwable cause = rejected instanceof ExecutionException ? rejected.getCause() : rejected;
            if (cause instanceof AuthenticationException) return "CONNECTION_AUTHENTICATION_FAILED";
            if (cause instanceof AuthorizationException) return "CONNECTION_AUTHORIZATION_FAILED";
            if (cause instanceof RetriableException || cause instanceof TimeoutException) return "CONNECTION_TIMEOUT";
            return "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public List<CatalogResource> catalogResources(Settings settings) throws Exception {
        var nativeSettings = profile(settings.login(), settings.sourceId(), settings.options());
        KafkaCdcSource.validateConnection(nativeSettings);
        return KafkaTopicCatalog.list(KafkaCdcSource.connection(nativeSettings));
    }

    @Override public String catalogFailureCode(Throwable failure) {
        if (failure instanceof org.apache.kafka.common.errors.TimeoutException) return "TIMEOUT";
        if (failure instanceof AuthenticationException) return "AUTHENTICATION_REJECTED";
        if (failure instanceof AuthorizationException) return "FORBIDDEN";
        if (failure instanceof ConfigException) return "PROFILE_MISMATCH";
        return null;
    }

    @Override public List<String> resources(Login login) { return List.of(); }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) throws Exception {
        return new KafkaCdcSource(profile(settings.login(), settings.sourceId(), settings.options()), pipelineId, generation);
    }

    static KafkaCdcSource.Settings profile(Settings settings) {
        return profile(settings.login(), settings.sourceId(), settings.options());
    }

    static KafkaCdcSource.Settings profile(Login login, String sourceId, Map<String, String> options) {
        var addresses = new ArrayList<String>();
        if (login.endpoint() != null) addresses.add(KafkaCdcSource.bootstrapAddress(login.endpoint()));
        addresses.addAll(login.fallbackEndpoints());
        return new KafkaCdcSource.Settings(sourceId, login.username(), login.credential(), addresses,
                options.get("topic"), options.get("groupId"), options.get("start"),
                options.getOrDefault("securityProtocol", "PLAINTEXT"), options.getOrDefault("saslMechanism", "PLAIN"),
                options.get("tlsTrustCertsFilePath"));
    }
}

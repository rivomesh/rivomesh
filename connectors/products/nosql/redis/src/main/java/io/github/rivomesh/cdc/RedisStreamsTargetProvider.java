package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.platform.RedisStreamCatalog;
import redis.clients.jedis.exceptions.JedisAccessControlException;
import redis.clients.jedis.exceptions.JedisDataException;

import javax.net.ssl.SSLException;
import java.net.URI;
import java.util.List;
import java.util.Locale;

public final class RedisStreamsTargetProvider implements ConnectorProvider {
    private static final Profile PROFILE = new Profile("REDIS_STREAMS", "Redis Streams", "REDIS_STREAM_V1", "META-INF/rivomesh/redis/logo.png", List.of());

    @Override public Profile profile() { return PROFILE; }

    @Override public CatalogEvidence catalogEvidence() {
        var modes = List.of(ConnectorCapability.Mode.INCREMENTAL);
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "7.4.2: original AOF replica, external promotion, WAITAOF and pending consumer entry recovery.",
                "7.4.2 已验证使用原 AOF 副本、外部提升、WAITAOF 及恢复待确认的消费记录。",
                List.of(new ConnectorCapability.Profile("7.4.2", "AOF_REPLICA_PROMOTION", modes),
                        new ConnectorCapability.Profile("8.0.2", "STANDALONE_AOF", modes)));
    }

    @Override public String destinationAddressKey(String endpoint) {
        return RedisConnections.addressKey(endpoint);
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        RedisConnections.endpoint(endpoint, "CONNECTION_ENDPOINT_INVALID");
    }

    @Override public void validateLegacyEndpoint(String endpoint) {
        String path = URI.create(endpoint).getPath();
        if (path != null && !path.isEmpty() && !path.matches("/[0-9]{1,5}"))
            throw new IllegalArgumentException("REDIS_DATABASE_INVALID");
    }

    @Override public void validateLegacyDestination(String endpoint, String stream, List<String> fallbackEndpoints) {
        if (!RedisStreamCatalog.validName(stream)) throw new IllegalArgumentException("REDIS_STREAM_NAME_REQUIRED");
        if (!fallbackEndpoints.isEmpty()) throw new IllegalArgumentException("REDIS_SINGLE_ENDPOINT_REQUIRED");
    }

    @Override public void validate(Settings settings) {
        validateLegacyDestination(settings.endpoint(), settings.options().get("stream"), settings.fallbackEndpoints());
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint().toLowerCase(Locale.ROOT) + ":" + settings.options().get("stream");
    }

    @Override public void probe(Settings settings) throws Exception {
        try (var ignored = new RedisMessagePublisher(settings, null)) {
            // Construction checks broker capabilities without writing.
        } catch (Exception failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                String code = switch (cause) {
                    case SSLException ignored -> "CONNECTION_TLS_REJECTED";
                    case JedisAccessControlException ignored -> "CONNECTION_AUTHENTICATION_FAILED";
                    case JedisDataException ignored -> "CONNECTION_AUTHORIZATION_FAILED";
                    default -> null;
                };
                if (code != null) throw new SyncFailure(code, "MESSAGE_PUBLICATION", false, code, failure, null, 0, null);
            }
            throw failure;
        }
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new RedisMessagePublisher(settings, binding);
    }
}

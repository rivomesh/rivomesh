package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.MessageBrowse;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.platform.RedisStreamCatalog;
import redis.clients.jedis.exceptions.JedisAccessControlException;
import redis.clients.jedis.exceptions.JedisDataException;

import java.net.URI;
import java.util.List;

public final class RedisStreamsSourceProvider implements MessageSourceProvider, io.github.rivomesh.api.MessageDirectory.StreamProgress, MessageBrowse.Factory {
    @Override public MessageBrowse.Cursor example() {
        return new MessageBrowse.Cursor("orders", 0, "0-0", 10);
    }

    @Override public MessageBrowse browser(Settings settings, MessageBrowse.Cursor selected) {
        validateLogin(settings.login());
        return (cursor, guard) -> {
            if (!selected.equals(cursor) || cursor.partition()!=0 || !validResourceName(cursor.topic()))
                throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
            var start = RedisStreamPosition.Id.parse(cursor.position());
            guard.require(cursor);
            try (var client = RedisIngressStream.connect(settings.login())) {
                return RedisIngressStream.positions(client,cursor,start,guard);
            }
        };
    }

    @Override public Page explore(Settings settings, Request request) throws Exception {
        return RedisStreamCatalog.progress(settings.login(), request);
    }

    static final String PRODUCT = "REDIS_STREAMS";

    @Override public String product() { return PRODUCT; }

    @Override public CatalogEvidence catalogEvidence() {
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "Redis 7.4.2 direct persistent stream to PostgreSQL 17.12: native pending replay, acknowledgement after journaling, AOF restart and worker takeover.",
                "Redis 7.4.2 直连持久流到 PostgreSQL 17.12 已验证待确认重放、日志持久化后确认、AOF 重启和 Worker 接管。",
                List.of(new ConnectorCapability.Profile("7.4.2", "STANDALONE_AOF", List.of(ConnectorCapability.Mode.INCREMENTAL))));
    }

    @Override public void validateLogin(Login login) {
        String endpoint = login.endpoint();
        try {
            URI address = URI.create(endpoint);
            String host = address.getHost(), path = address.getRawPath();
            int port = address.getPort();
            if (("redis".equals(address.getScheme()) || "rediss".equals(address.getScheme())) && host != null
                    && port != 0 && port <= 65535 && address.getRawUserInfo() == null && address.getRawFragment() == null
                    && address.getRawQuery() == null
                    && address.getRawAuthority().equals(host + (port < 0 ? "" : ":" + port))
                    && (path.isEmpty() || path.matches("/(0|[1-9][0-9]{0,4})")))
                return;
        } catch (NullPointerException | IllegalArgumentException invalid) {
            // Reject address errors without retaining the endpoint or credentials.
        }
        throw new IllegalArgumentException("REDIS_SOURCE_ENDPOINT_INVALID");
    }

    @Override public void validate(Settings settings) {
        String stream = settings.options().get("stream"), group = settings.options().get("groupId");
        String start = settings.options().get("start");
        if (!validResourceName(stream) || group == null || !group.matches("[A-Za-z][A-Za-z0-9_.-]{0,62}")
                || !("EARLIEST".equals(start) || "LATEST".equals(start))
                || settings.sourceId() == null || !settings.sourceId().matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}"))
            throw new IllegalArgumentException("REDIS_SOURCE_CONFIG_INVALID");
        var login = settings.login();
        validateLogin(login);
        if (login.username() != null && !login.username().isBlank()
                && (login.credential() == null || login.credential().isEmpty()))
            throw new IllegalArgumentException("REDIS_SOURCE_CREDENTIAL_REQUIRED");
    }

    @Override public void validateTask(Settings settings, TaskScope.Source scope) {
        if (scope.healthCheckMillis() < 100 || scope.maximumRows() < 1
                || !scope.databases().equals(List.of(RedisIngressStream.DATABASE)))
            throw new IllegalArgumentException("REDIS_SOURCE_CONFIG_INVALID");
        validate(settings);
        for (var target : scope.targets()) {
            if (target == null || !"POSTGRESQL".equals(target.product())
                    || target.mode() != TaskScope.Mode.INCREMENTAL_ONLY || target.postgresExistingForeignKeys()
                    || target.routeCount() == null || target.hasCustomRoutes())
                throw new IllegalArgumentException("REDIS_SOURCE_TARGET_PROFILE_UNAVAILABLE");
        }
    }

    @Override public void probe(Login login) throws Exception {
        validateLogin(login);
        try (var client = RedisIngressStream.connect(login)) {
            RedisIngressStream.checkProfile(client);
        }
    }

    @Override public String probeStatus(Login login) {
        try {
            probe(login);
            return "CONNECTION_REACHABLE";
        } catch (JedisAccessControlException rejected) {
            return "CONNECTION_AUTHENTICATION_FAILED";
        } catch (JedisDataException rejected) {
            return "CONNECTION_AUTHORIZATION_FAILED";
        } catch (IllegalArgumentException | IllegalStateException unsupported) {
            return "CONNECTION_PROFILE_MISMATCH";
        } catch (Exception unavailable) {
            if (io.github.rivomesh.api.BrokerCa.tlsRejected(unavailable)) return "CONNECTION_TLS_REJECTED";
            return "CONNECTION_PROBE_FAILED";
        }
    }

    @Override public boolean validResourceName(String name) { return RedisStreamCatalog.validName(name); }

    @Override public List<String> resources(Login login) {
        return browse(login, new ResourcePage(null, 50));
    }

    @Override public List<String> browse(Login login, ResourcePage page) {
        return RedisStreamCatalog.browse(login, page);
    }

    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) {
        validate(settings);
        return new RedisStreamsCdcSource(settings, pipelineId, generation);
    }
}

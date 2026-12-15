package io.github.rivomesh.cdc;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.DefaultJedisSocketFactory;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisSocketFactory;
import redis.clients.jedis.exceptions.JedisConnectionException;

import javax.net.ssl.SSLParameters;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/** Shared authenticated Redis socket construction and read-only server metadata parsing. */
public final class RedisConnections {
    private RedisConnections() {}

    static URI endpoint(String endpoint, String invalidCode) {
        URI uri = URI.create(endpoint);
        String path = uri.getRawPath();
        if (!Set.of("redis", "rediss").contains(Objects.toString(uri.getScheme(), ""))
                || uri.getHost() == null || uri.getPort() == 0 || uri.getPort() > 65535
                || uri.getUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || !uri.getRawAuthority().equals(uri.getHost() + (uri.getPort() < 0 ? "" : ":" + uri.getPort()))
                || path == null || !path.isEmpty() && !path.matches("/[0-9]{1,5}"))
            throw new IllegalArgumentException(invalidCode);
        return uri;
    }

    static String addressKey(String endpoint) {
        var uri = endpoint(endpoint, "CONNECTION_ENDPOINT_INVALID");
        var path = uri.getPath();
        int database = path.isEmpty() ? 0 : Integer.parseInt(path.substring(1));
        int port = uri.getPort() < 0 ? 6379 : uri.getPort();
        return uri.getScheme() + "://" + uri.getHost().toLowerCase(java.util.Locale.ROOT) + ":" + port + "/" + database;
    }

    public static Jedis direct(URI uri, String username, String password, int connectMillis, int socketMillis) {
        return direct(uri, username, password, connectMillis, socketMillis, null);
    }

    public static Jedis direct(URI uri, String username, String password, int connectMillis, int socketMillis, String ca) {
        String path = uri.getPath();
        int database = path == null || path.isEmpty() ? 0 : Integer.parseInt(path.substring(1));
        var config = DefaultJedisClientConfig.builder().database(database).autoNegotiateProtocol(false)
                .connectionTimeoutMillis(connectMillis).socketTimeoutMillis(socketMillis)
                .blockingSocketTimeoutMillis(socketMillis).ssl("rediss".equals(uri.getScheme()));
        if (username != null && !username.isEmpty()) config.user(username);
        if (password != null) config.password(password);
        var ssl = new SSLParameters();
        ssl.setEndpointIdentificationAlgorithm("HTTPS");
        config.sslParameters(ssl);
        if (ca != null && !ca.isEmpty()) {
            if (!"rediss".equals(uri.getScheme())) throw new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
            config.sslSocketFactory(io.github.rivomesh.api.BrokerCa.context(ca).getSocketFactory());
        }
        var options = config.build();
        var address = new HostAndPort(uri.getHost(), uri.getPort() < 0 ? 6379 : uri.getPort());
        var sockets = new DefaultJedisSocketFactory(address, options);
        var opened = new AtomicBoolean();
        // A replacement Jedis socket must repeat AUTH and SELECT before running commands.
        JedisSocketFactory oneConnection = () -> {
            if (opened.getAndSet(true))
                throw new JedisConnectionException("REDIS_CONNECTION_REOPEN_REQUIRES_NEW_CLIENT");
            return sockets.createSocket();
        };
        return new Jedis(oneConnection, options);
    }

    public static Map<String, String> info(String text) {
        var result = new HashMap<String, String>();
        for (String line : text.split("\\r?\\n")) {
            int colon = line.indexOf(':');
            if (colon > 0 && !line.startsWith("#"))
                result.put(line.substring(0, colon), line.substring(colon + 1));
        }
        return result;
    }
}

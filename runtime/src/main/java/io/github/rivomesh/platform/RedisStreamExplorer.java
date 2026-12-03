package io.github.rivomesh.platform;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.DefaultJedisSocketFactory;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.exceptions.JedisRedirectionException;
import redis.clients.jedis.params.ScanParams;

import javax.net.ssl.SSLParameters;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/** Read-only discovery within one direct Redis logical database. */
final class RedisStreamExplorer {
    private static final Pattern STREAM_NAME = Pattern.compile("[A-Za-z][A-Za-z0-9_.:-]{0,127}");
    private static final int MAX_SCANS = 32;
    private static final int SCAN_HINT = 32;
    private static final int MAX_CANDIDATES = 512;
    private static final int SOCKET_MILLIS = 1500;
    private static final String PREFIX = "CONNECTION_EXPLORER_";

    @FunctionalInterface
    interface Connector {
        Jedis open(ConnectionRegistry.Definition definition);
    }

    private RedisStreamExplorer() {}

    static boolean validName(String name) {
        return name != null && STREAM_NAME.matcher(name).matches();
    }

    static URI address(String endpoint) {
        URI uri;
        try {
            uri = URI.create(endpoint);
        } catch (IllegalArgumentException invalid) {
            throw rejected("PROFILE_MISMATCH");
        }
        String scheme = uri.getScheme();
        String host = uri.getHost();
        int port = uri.getPort();
        String path = uri.getRawPath();
        if ((!"redis".equals(scheme) && !"rediss".equals(scheme)) || host == null || port == 0 || port > 65535
                || uri.getUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || !uri.getRawAuthority().equals(host + (port < 0 ? "" : ":" + port))
                || path == null || !path.isEmpty() && !path.matches("/[0-9]{1,5}")) {
            throw rejected("PROFILE_MISMATCH");
        }
        return uri;
    }

    static Jedis connect(ConnectionRegistry.Definition definition) {
        URI uri = address(definition.endpoint());
        String host = uri.getHost();
        int port = uri.getPort();
        String path = uri.getRawPath();
        String scheme = uri.getScheme();
        String username = definition.username();
        String password = definition.credential();
        if (!username.isEmpty() && password == null) throw rejected("AUTHENTICATION_REJECTED");
        SSLParameters tls = new SSLParameters();
        tls.setEndpointIdentificationAlgorithm("HTTPS");
        var options = DefaultJedisClientConfig.builder().database(path.isEmpty() ? 0 : Integer.parseInt(path.substring(1)))
                .autoNegotiateProtocol(false).connectionTimeoutMillis(SOCKET_MILLIS).socketTimeoutMillis(SOCKET_MILLIS)
                .ssl("rediss".equals(scheme)).sslParameters(tls);
        if (!username.isEmpty()) options.user(username);
        if (password != null) options.password(password);
        var configuration = options.build();
        var socket = new DefaultJedisSocketFactory(new HostAndPort(host, port < 0 ? 6379 : port), configuration);
        var opened = new AtomicBoolean();
        return new Jedis(() -> {
            // Avoid silently reopening a socket without the verified AUTH and SELECT state.
            if (!opened.compareAndSet(false, true)) throw new JedisConnectionException("Redis socket already used");
            return socket.createSocket();
        }, configuration);
    }

    static List<ConnectionExplorer.Item> browse(ConnectionRegistry.Definition definition, Connector connector,
                                                String after, int limit) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var client = connector.open(definition)) {
            var cluster = client.info("cluster").lines().filter(line -> line.startsWith("cluster_enabled:")).toList();
            if (!cluster.equals(List.of("cluster_enabled:0"))) throw rejected("PROFILE_MISMATCH");
            var candidates = candidates(client, deadline);
            var names = after == null ? candidates : candidates.tailSet(after, false);
            var items = new ArrayList<ConnectionExplorer.Item>();
            for (String name : names) {
                if (visible(client, name, deadline)) items.add(new ConnectionExplorer.Item(name, null, null));
                if (items.size() == limit) break;
            }
            return items;
        } catch (JedisRedirectionException redirected) {
            throw rejected("PROFILE_MISMATCH");
        } catch (JedisConnectionException transport) {
            throw rejected(transport.getCause() instanceof SocketTimeoutException ? "TIMEOUT" : "NETWORK_UNAVAILABLE");
        } catch (JedisDataException refused) {
            String message = refused.getMessage();
            if (hasCode(message, "NOAUTH") || hasCode(message, "WRONGPASS")) throw rejected("AUTHENTICATION_REJECTED");
            throw rejected(hasCode(message, "NOPERM") ? "FORBIDDEN" : "QUERY_FAILED");
        }
    }

    private static TreeSet<String> candidates(Jedis client, long deadline) {
        var names = new TreeSet<String>();
        var scan = new ScanParams().count(SCAN_HINT);
        String cursor = "0";
        int inspected = 0;
        for (int step = 0; step < MAX_SCANS; step++) {
            requireTime(deadline);
            var result = client.scan(cursor, scan, "stream");
            if (result.getResult().size() > MAX_CANDIDATES - inspected) throw rejected("NAMESPACE_TOO_LARGE");
            inspected += result.getResult().size();
            for (String name : result.getResult()) if (validName(name)) names.add(name);
            cursor = result.getCursor();
            if ("0".equals(cursor)) return names;
            if (cursor == null || !cursor.matches("[1-9][0-9]{0,19}")) throw rejected("PROFILE_MISMATCH");
        }
        throw rejected("NAMESPACE_TOO_LARGE");
    }

    private static boolean visible(Jedis client, String name, long deadline) {
        try {
            requireTime(deadline);
            // SCAN can include keys outside the ACL. A reversed ID interval checks read access without fetching entries.
            if (!client.xrange(name, "+", "-", 1).isEmpty()) throw rejected("PROFILE_MISMATCH");
            requireTime(deadline);
            return "stream".equals(client.type(name));
        } catch (JedisDataException refused) {
            String message = refused.getMessage();
            if ("NOPERM No permissions to access a key".equalsIgnoreCase(message)
                    || "NOPERM this user has no permissions to access one of the keys used as arguments".equalsIgnoreCase(message)
                    || hasCode(message, "WRONGTYPE")) return false;
            throw refused;
        }
    }

    private static boolean hasCode(String message, String code) {
        return message != null && (message.equals(code) || message.startsWith(code + " "));
    }

    private static void requireTime(long deadline) {
        if (Thread.currentThread().isInterrupted() || System.nanoTime() - deadline >= 0) throw rejected("TIMEOUT");
    }

    private static TaskService.Conflict rejected(String code) {
        return new TaskService.Conflict(PREFIX + code);
    }
}

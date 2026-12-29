package io.github.rivomesh.platform;

import io.github.rivomesh.api.MessageDirectory;
import io.github.rivomesh.api.MessageSourceProvider.CatalogFailure;
import io.github.rivomesh.api.MessageSourceProvider.Login;
import io.github.rivomesh.api.MessageSourceProvider.ResourcePage;
import io.github.rivomesh.cdc.RedisConnections;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.exceptions.JedisRedirectionException;
import redis.clients.jedis.params.ScanParams;

import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Read-only discovery within one direct Redis logical database. */
public final class RedisStreamCatalog {
    private static final Pattern STREAM_NAME = Pattern.compile("[A-Za-z][A-Za-z0-9_.:-]{0,127}");
    private static final int MAX_SCANS = 32;
    private static final int SCAN_HINT = 32;
    private static final int MAX_CANDIDATES = 512;
    private static final int SOCKET_MILLIS = 1500;
    private static final String PREFIX = "CONNECTION_EXPLORER_";

    @FunctionalInterface
    interface Connector {
        Jedis open(Login login);
    }

    private RedisStreamCatalog() {}

    public static boolean validName(String name) {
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

    static Jedis connect(Login login) {
        URI uri = address(login.endpoint());
        if (login.username() != null && !login.username().isEmpty() && login.credential() == null)
            throw rejected("AUTHENTICATION_REJECTED");
        return RedisConnections.direct(uri, login.username(), login.credential(), SOCKET_MILLIS, SOCKET_MILLIS, login.brokerCa());
    }

    /** XINFO GROUPS reports progress without fetching entries or attaching consumers. */
    public static MessageDirectory.Page progress(Login login, MessageDirectory.Request request)
            throws MessageDirectory.Failure {
        if (request.kind()!=MessageDirectory.Kind.STREAM || !validName(request.name()))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        try (var client=connect(login)) {
            if (!"0".equals(RedisConnections.info(client.info("cluster")).get("cluster_enabled")))
                throw new MessageDirectory.Failure(MessageDirectory.Problem.UNAVAILABLE);
            var groups=client.xinfoGroups(request.name());
            if (groups.size()>2000) throw new MessageDirectory.Failure(MessageDirectory.Problem.UNAVAILABLE);
            var items=new ArrayList<MessageDirectory.Item>();
            for (var group:groups) {
                Object lag=group.getGroupInfo().get("lag");
                Object read=group.getGroupInfo().get("entries-read");
                var fields=java.util.Map.of("consumers", Long.toString(group.getConsumers()),
                        "pendingEntries", Long.toString(group.getPending()),
                        "lastDeliveredId", group.getLastDeliveredId().toString(),
                        "entriesRead", read instanceof Number count && count.longValue()>=0
                                ? Long.toString(count.longValue()) : "MISSING",
                        "streamLag", lag instanceof Number number && number.longValue()>=0
                                ? Long.toString(number.longValue()) : "MISSING");
                items.add(new MessageDirectory.Item(MessageDirectory.Kind.CONSUMER_GROUP,group.getName(),false,fields));
            }
            items.sort(java.util.Comparator.comparing(MessageDirectory.Item::name));
            return MessageDirectory.Page.of(request, items);
        } catch (JedisDataException denied) {
            String message=denied.getMessage();
            throw new MessageDirectory.Failure(hasCode(message,"NOPERM") ? MessageDirectory.Problem.AUTHORIZATION
                    : hasCode(message,"NOAUTH") || hasCode(message,"WRONGPASS") ? MessageDirectory.Problem.AUTHENTICATION
                    : MessageDirectory.Problem.UNAVAILABLE);
        } catch (JedisConnectionException unavailable) {
            throw new MessageDirectory.Failure(unavailable.getCause() instanceof SocketTimeoutException
                    ? MessageDirectory.Problem.TIMEOUT : MessageDirectory.Problem.UNREACHABLE);
        }
    }

    public static List<String> browse(Login login, ResourcePage page) {
        return browse(login, page, RedisStreamCatalog::connect);
    }

    static List<String> browse(Login login, ResourcePage page, Connector connector) {
        if (page.limit() < 1 || page.limit() > 51 || page.after() != null && !validName(page.after()))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var client = connector.open(login)) {
            var cluster = client.info("cluster").lines().filter(line -> line.startsWith("cluster_enabled:")).toList();
            if (!cluster.equals(List.of("cluster_enabled:0"))) throw rejected("PROFILE_MISMATCH");
            var candidates = candidates(client, deadline);
            var names = page.after() == null ? candidates : candidates.tailSet(page.after(), false);
            var items = new ArrayList<String>();
            for (String name : names) {
                if (visible(client, name, deadline)) items.add(name);
                if (items.size() == page.limit()) break;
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

    private static CatalogFailure rejected(String code) {
        return new CatalogFailure(PREFIX + code);
    }
}

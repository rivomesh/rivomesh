package io.github.rivomesh.hbase;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

/** Bounded HBase Stargate requests shared by the console and the snapshot source. */
final class HBaseRest {
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
            .version(HttpClient.Version.HTTP_1_1).followRedirects(HttpClient.Redirect.NEVER).build();
    private final URI endpoint;
    private final String authorization;

    public HBaseRest(String address, String username, String password) {
        endpoint = endpoint(address);
        authorization = username == null || username.isEmpty() || password == null ? null : "Basic " +
                Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    public static URI endpoint(String address) {
        URI uri = URI.create(address);
        if (uri.getHost() == null || !Set.of("http", "https").contains(uri.getScheme())
                || uri.getPort() == 0 || uri.getPort() > 65535 || uri.getUserInfo() != null
                || uri.getFragment() != null || uri.getQuery() != null || !Set.of("", "/").contains(uri.getRawPath()))
            throw new IllegalArgumentException("HBASE_REST_ENDPOINT_INVALID");
        return URI.create(uri.getScheme() + "://" + uri.getRawAuthority());
    }

    public static boolean namespace(String name) { return name != null && name.matches("[A-Za-z0-9_]{1,63}"); }
    public static boolean table(String name) { return name != null && name.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}"); }

    public static String tablePath(String namespace, String table) {
        if (!namespace(namespace) || "hbase".equals(namespace) || !table(table))
            throw new IllegalArgumentException("HBASE_REST_TABLE_INVALID");
        return "default".equals(namespace) ? table : namespace + ":" + table;
    }

    public JsonNode get(String path, int limit) throws Exception {
        var response = request("GET", path, null, limit);
        require(response, 200);
        return Codec.JSON.readTree(response.body());
    }

    public String scanner(String table) throws Exception {
        String path = "/" + table + "/scanner";
        var response = request("POST", path, "<Scanner batch=\"32\" caching=\"64\" maxVersions=\"1\"/>", 262_144);
        require(response, 201);
        var location = URI.create(response.headers().firstValue("Location").orElseThrow(() -> new ResponseError(0)));
        // Some Stargate deployments advertise their internal host. Use only the validated cursor path.
        String cursor = location.getRawPath();
        if (location.getRawQuery() != null || location.getRawFragment() != null || cursor == null
                || !cursor.startsWith(path + "/") || !cursor.substring(path.length() + 1).matches("[A-Za-z0-9_-]{1,128}"))
            throw new ResponseError(0);
        return cursor;
    }

    public JsonNode next(String scanner, int limit) throws Exception {
        var response = request("GET", scanner, null, limit);
        if (response.statusCode() == 204) return null;
        require(response, 200);
        return Codec.JSON.readTree(response.body());
    }

    public void closeScanner(String scanner) throws Exception {
        var response = request("DELETE", scanner, null, 262_144);
        if (response.statusCode() != 404) require(response, 200);
    }

    private HttpResponse<byte[]> request(String method, String path, String body, int limit) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(endpoint + path)).timeout(Duration.ofSeconds(5))
                .header("Accept", "application/json").method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body));
        if (body != null) request.header("Content-Type", "text/xml");
        if (authorization != null) request.header("Authorization", authorization);
        var pending = HTTP.sendAsync(request.build(), ignored -> limitedBody(limit));
        try { return pending.get(5, TimeUnit.SECONDS); }
        catch (java.util.concurrent.ExecutionException error) {
            if (error.getCause() instanceof Exception cause) throw cause;
            throw error;
        }
        finally { if (!pending.isDone()) pending.cancel(true); }
    }

    private static void require(HttpResponse<byte[]> response, int status) throws ResponseError {
        if (response.statusCode() != status) throw new ResponseError(response.statusCode());
    }

    public static final class ResponseError extends IOException {
        public final int status;
        private ResponseError(int status) { super("HBASE_REST_RESPONSE_" + status); this.status = status; }
    }

    private static HttpResponse.BodySubscriber<byte[]> limitedBody(int limit) {
        var delegate = HttpResponse.BodySubscribers.ofByteArray();
        return new HttpResponse.BodySubscriber<>() {
            private Flow.Subscription subscription;
            private long received;
            public java.util.concurrent.CompletionStage<byte[]> getBody() { return delegate.getBody(); }
            public void onSubscribe(Flow.Subscription value) { subscription = value; delegate.onSubscribe(value); }
            public void onNext(List<ByteBuffer> buffers) {
                for (var buffer : buffers) received += buffer.remaining();
                if (received <= limit) delegate.onNext(buffers);
                else {
                    subscription.cancel();
                    delegate.onError(new ResponseError(413));
                }
            }
            public void onError(Throwable failure) { delegate.onError(failure); }
            public void onComplete() { delegate.onComplete(); }
        };
    }
}

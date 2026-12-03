package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

/** Shared bounded JSON transport used by HTTP document and vector connectors. */
final class ConnectorHttp {
    private static final int LIMIT = 8 * 1024 * 1024;
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
            .followRedirects(HttpClient.Redirect.NEVER).version(HttpClient.Version.HTTP_1_1).build();
    private final URI origin;
    private final String credentialHeader;
    private final String credential;
    private final String product;

    record Result(int status, com.fasterxml.jackson.databind.JsonNode body) {}

    ConnectorHttp(URI origin, String credentialHeader, String credential, String product) {
        this.origin = origin;
        this.credentialHeader = credentialHeader;
        this.credential = credential;
        this.product = product;
    }

    static URI origin(String endpoint, String invalidCode) {
        try {
            var uri = URI.create(endpoint);
            if (Set.of("https", "http").contains(uri.getScheme()) && uri.getHost() != null && uri.getPort() != 0
                    && uri.getPort() <= 65535 && uri.getUserInfo() == null && uri.getQuery() == null && uri.getFragment() == null
                    && Set.of("", "/").contains(uri.getRawPath())) return URI.create(uri.getScheme() + "://" + uri.getRawAuthority());
        } catch (RuntimeException invalid) { /* Report only the safe code. */ }
        throw new IllegalArgumentException(invalidCode);
    }

    Result send(String method, String path, String text, String contentType, int... accepted) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(origin + path)).timeout(Duration.ofSeconds(12))
                .header("Accept", "application/json");
        if (text != null) request.header("Content-Type", contentType);
        if (credential != null) request.header(credentialHeader, credential);
        var pending = HTTP.sendAsync(request.method(method, text == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(text)).build(), ignored -> new BoundedBody());
        HttpResponse<byte[]> response;
        try {
            response = pending.get(12, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            throw interrupted;
        } catch (Exception error) {
            if (error.getCause() instanceof SyncFailure limit) throw limit;
            throw failure("CONNECTION_RETRY", true);
        } finally {
            if (!pending.isDone()) pending.cancel(true);
        }
        int status = response.statusCode();
        for (int allowed : accepted) if (status == allowed) {
            try {
                return new Result(status, response.body().length == 0 ? Codec.JSON.createObjectNode() : Codec.JSON.readTree(response.body()));
            } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
                throw failure("RESPONSE_INVALID", false);
            }
        }
        if (status == 401 || status == 403) throw failure("PERMISSION_DENIED", false);
        if (status == 429 || status >= 500) throw failure("SERVICE_RETRY", true);
        throw failure(status == 404 ? "OBJECT_UNAVAILABLE" : "REQUEST_REJECTED", false);
    }

    private SyncFailure failure(String code, boolean retryable) {
        return new SyncFailure(product + "_" + code, product + "_HTTP", retryable,
                product + "_" + code, null, null, 0, null);
    }

    private final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final java.util.concurrent.CompletableFuture<byte[]> done = new java.util.concurrent.CompletableFuture<>();
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private Flow.Subscription subscription;
        @Override public java.util.concurrent.CompletionStage<byte[]> getBody() { return done; }
        @Override public void onSubscribe(Flow.Subscription value) { subscription = value; value.request(Long.MAX_VALUE); }
        @Override public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                if (buffer.remaining() > LIMIT - bytes.size()) {
                    subscription.cancel();
                    done.completeExceptionally(failure("RESPONSE_LIMIT", false));
                    return;
                }
                byte[] part = new byte[buffer.remaining()];
                buffer.get(part);
                bytes.writeBytes(part);
            }
        }
        @Override public void onError(Throwable failure) { done.completeExceptionally(failure); }
        @Override public void onComplete() { done.complete(bytes.toByteArray()); }
    }
}

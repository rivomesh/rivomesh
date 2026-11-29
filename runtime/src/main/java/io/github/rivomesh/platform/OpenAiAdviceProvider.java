package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rivomesh.Model;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Optional JSON chat-completion adapter that sends the workspace's typed evidence only. */
final class OpenAiAdviceProvider implements WorkspaceAdvice.ModelProvider {
    private static final int RESPONSE_BYTES = 32 * 1024;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(8);
    private static final ObjectMapper RESPONSE_JSON = Model.JSON.copy()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String INSTRUCTIONS = """
            Return a JSON object with syncMode, businessStructurePolicy, and tips.
            Choose syncMode from allowedModes and businessStructurePolicy from allowedPolicies.
            The tips field is an array of distinct values from this list only:
            %s
            Treat failed diagnostics as prerequisites to review. Omit any narrative,
            SQL, requests for information, identifiers, or executable instructions.
            """.formatted(String.join(", ", Arrays.stream(WorkspaceAdvice.Tip.values()).map(Enum::name).toList()));

    private final URI endpoint;
    private final String model;
    private final String credential;
    private final HttpClient client;

    OpenAiAdviceProvider(WorkspaceAdviceConfig config) {
        this(config.endpointUri(), config.model, config.credential());
    }

    OpenAiAdviceProvider(URI endpoint, String model, String credential) {
        this.endpoint = endpoint;
        this.model = model;
        this.credential = credential;
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER).build();
    }

    @Override public JsonNode generate(WorkspaceAdvice.Evidence evidence) throws IOException, InterruptedException {
        byte[] body = Model.JSON.writeValueAsBytes(Map.of(
                "model", model, "store", false, "max_completion_tokens", 512,
                "response_format", Map.of("type", "json_object"),
                "messages", List.of(Map.of("role", "system", "content", INSTRUCTIONS),
                        Map.of("role", "user", "content", Model.JSON.writeValueAsString(evidence)))));
        var request = HttpRequest.newBuilder(endpoint)
                .timeout(REQUEST_TIMEOUT).header("Authorization", "Bearer " + credential)
                .header("Content-Type", "application/json").header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        var pending = client.sendAsync(request, ignored -> new ResponseBytes());
        HttpResponse<byte[]> response;
        try {
            response = pending.get(REQUEST_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (TimeoutException | ExecutionException failure) {
            pending.cancel(true);
            throw unavailable();
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            throw interrupted;
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) throw unavailable();
        JsonNode document = RESPONSE_JSON.readTree(response.body());
        if (document == null) throw unavailable();
        JsonNode choices = document.path("choices");
        if (!choices.isArray() || choices.size() != 1 || !"stop".equals(choices.get(0).path("finish_reason").textValue())) {
            throw unavailable();
        }
        JsonNode message = choices.get(0).path("message");
        String content = message.path("content").textValue();
        if (message.hasNonNull("refusal") || content == null || content.length() > 4096) throw unavailable();
        return RESPONSE_JSON.readTree(content);
    }

    private static IOException unavailable() { return new IOException("WORKSPACE_ADVICE_MODEL_UNAVAILABLE"); }

    private static final class ResponseBytes implements HttpResponse.BodySubscriber<byte[]> {
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private Flow.Subscription subscription;

        @Override public CompletionStage<byte[]> getBody() { return body; }

        @Override public void onSubscribe(Flow.Subscription streaming) {
            subscription = streaming;
            streaming.request(1);
        }

        @Override public void onNext(List<ByteBuffer> chunks) {
            for (ByteBuffer buffer : chunks) {
                if (buffer.remaining() > RESPONSE_BYTES - bytes.size()) {
                    subscription.cancel();
                    body.completeExceptionally(unavailable());
                    return;
                }
                byte[] chunk = new byte[buffer.remaining()];
                buffer.get(chunk);
                bytes.writeBytes(chunk);
            }
            subscription.request(1);
        }

        @Override public void onError(Throwable failure) {
            body.completeExceptionally(unavailable());
        }

        @Override public void onComplete() {
            body.complete(bytes.toByteArray());
        }
    }
}

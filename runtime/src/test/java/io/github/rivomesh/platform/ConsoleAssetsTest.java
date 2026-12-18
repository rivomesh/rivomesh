package io.github.rivomesh.platform;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

class ConsoleAssetsTest {
    @Test void versionedScriptsOnlyAreImmutable(@TempDir Path directory) throws Exception {
        var config = PlatformTest.config(directory);
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, service);
             var client = HttpClient.newHttpClient()) {
            server.start();
            var base = URI.create("http://127.0.0.1:" + server.port());
            var page = get(client, base.resolve("/t/default/tasks"), "gzip");
            assertEquals("no-store", page.headers().firstValue("Cache-Control").orElseThrow());
            var html = unpack(page);
            var rewritten = new String(ConsoleAddress.rewriteHtml(html, "/mesh", true), StandardCharsets.UTF_8);
            assertTrue(rewritten.contains("href=\"/mesh/accounts.js?v="));
            assertTrue(rewritten.contains("href=\"/mesh/app.css?v="));
            var script = Pattern.compile("src=\"/mesh(/app.js\\?v=[a-f0-9]{64})\"").matcher(rewritten);
            assertTrue(script.find());
            var js = base.resolve(script.group(1));
            var zipped = get(client, js, "deflate, gzip;q=0.8");
            assertTrue(zipped.headers().firstValue("Cache-Control").orElseThrow().contains("immutable"));
            assertEquals("Accept-Encoding", zipped.headers().firstValue("Vary").orElseThrow());
            var plain = get(client, js, "gzip;q=0, *;q=1");
            assertFalse(plain.headers().firstValue("Content-Encoding").isPresent());
            assertArrayEquals(plain.body(), unpack(zipped));
            assertTrue(zipped.body().length < plain.body().length / 2);
            for (var path : new String[]{"/app.js?v=wrong", "/app.js", "/api/session", "/"}) {
                var reply = get(client, base.resolve(path), "identity");
                assertEquals("no-store", reply.headers().firstValue("Cache-Control").orElseThrow());
            }
        }
    }

    private static HttpResponse<byte[]> get(HttpClient client, URI uri, String encoding) throws Exception {
        return client.send(HttpRequest.newBuilder(uri).header("Accept-Encoding", encoding).build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    private static byte[] unpack(HttpResponse<byte[]> reply) throws Exception {
        assertEquals("gzip", reply.headers().firstValue("Content-Encoding").orElseThrow());
        try (var in = new GZIPInputStream(new ByteArrayInputStream(reply.body()))) {
            return in.readAllBytes();
        }
    }
}

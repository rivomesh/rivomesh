package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RatisManagedAccessTest {
    private static final String SETUP = "S".repeat(43);
    private static final String PUBLIC_ORIGIN = "http://console.example.test";
    private static final String SECRET = "first-admin-test-password";
    private static final String NEXT = "rotated-admin-test-password";
    private static final String RECOVERY_CODE = "R".repeat(43);
    private static final String RECOVERED = "offline-recovery-test-password";
    private static final String VIEWER = "viewer-portal-token-used-only-in-tests";
    private final HttpClient client = HttpClient.newHttpClient();
    @TempDir Path home;

    @Test
    void claimsOnceAndReusesTheSharedDirectoryAfterRestart() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        var a = config("a", peers);
        var b = config("b", peers);
        var c = config("c", peers);
        String administrator;
        try (var one = new Entry(a); var two = new Entry(b); var three = new Entry(c)) {
            one.server.start();
            assertEquals(503, send(one, "/api/setup", null, null, null).statusCode());
            assertEquals(503, send(one, "/api/setup", enrollment("admin-a", SETUP), null, null).statusCode());
            two.server.start();
            three.server.start();
            ready(one, two, three);

            assertEquals(403, send(one, "/api/setup", enrollment("admin-a", "T".repeat(43)), null, null).statusCode());
            assertEquals(400, send(one, "/api/setup", Map.of("id","admin-a","code",SETUP,"password","short"), null, null).statusCode());
            assertTrue(json(send(two, "/api/setup", null, null, null)).path("required").asBoolean());

            var first = client.sendAsync(request(one, "/api/setup", enrollment("admin-a", SETUP), null, null),
                    HttpResponse.BodyHandlers.ofString());
            var second = client.sendAsync(request(two, "/api/setup", enrollment("admin-b", SETUP), null, null),
                    HttpResponse.BodyHandlers.ofString());
            int firstStatus = first.get().statusCode();
            int secondStatus = second.get().statusCode();
            assertTrue(firstStatus == 201 && secondStatus == 409 || firstStatus == 409 && secondStatus == 201,
                    first.get().body() + " / " + second.get().body());
            administrator = firstStatus == 201 ? "admin-a" : "admin-b";
            assertFalse(json(send(three, "/api/setup", null, null, null)).path("required").asBoolean());

            Session initial = login(two, administrator, SECRET);
            JsonNode directory = json(send(three, "/api/accounts", null, initial, null));
            assertEquals("SHARED", directory.path("authority").asText());
            assertEquals(1, directory.path("users").size());
            assertEquals(administrator, directory.path("users").get(0).path("id").asText());
            assertFalse(directory.toString().contains("passwordVerifier"));

            JsonNode policy = directory.path("browserSessionPolicy");
            var settings = Map.of("expectedRevision", policy.path("revision").asText(),
                    "idleSeconds", 900, "absoluteSeconds", 14400, "rememberBrowser", true);
            var settingsResponse = client.send(HttpRequest.newBuilder(URI.create(one.origin()+"/api/session/settings"))
                    .header("Cookie", initial.cookie()).header("Origin", PUBLIC_ORIGIN).header("X-CSRF-Token", initial.csrf())
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(Model.JSON.writeValueAsString(settings))).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, settingsResponse.statusCode(), settingsResponse.body());
            JsonNode sharedPolicy = json(send(two, "/api/session/settings", null, initial, null));
            assertTrue(sharedPolicy.path("rememberBrowser").asBoolean());
            assertEquals(14400, sharedPolicy.path("absoluteSeconds").asInt());

            var connection = send(one, "/api/connections", Map.of("id", "replica-db", "name", "Replica database",
                    "product", "MYSQL", "endpoint", "jdbc:mysql://mysql.example:3306",
                    "credential", "shared-connection-fixture-password"), initial, "ratis_test_connection_create");
            assertEquals(201, connection.statusCode(), connection.body());
            var remote = send(three, "/api/connections/replica-db", null, initial, null);
            assertEquals(200, remote.statusCode(), remote.body());
            assertTrue(json(remote).path("credentialConfigured").asBoolean());
            assertFalse(remote.body().contains("shared-connection-fixture-password"));

            var createViewer = Map.of("id", "viewer", "role", "VIEWER", "enabled", true, "token", VIEWER,
                    "taskIds", java.util.List.of("orders"), "nodeIds", java.util.List.of("c"),
                    "expectedRevision", directory.path("revision").asText());
            var created = send(three, "/api/accounts", createViewer, initial, "ratis_test_create_viewer");
            assertEquals(201, created.statusCode(), created.body());
            assertEquals(401, send(one, "/api/session", null, initial, null).statusCode());
            var viewer = client.send(HttpRequest.newBuilder(URI.create(two.origin()+"/api/session"))
                    .header("Authorization","Bearer "+VIEWER).GET().build(),HttpResponse.BodyHandlers.ofString());
            assertEquals("orders",json(viewer).path("taskScope").get(0).asText());
            assertEquals("c",json(viewer).path("nodeScope").get(0).asText());
            var forbidden = client.send(HttpRequest.newBuilder(URI.create(three.origin()+"/api/accounts"))
                    .header("Authorization","Bearer "+VIEWER).GET().build(),HttpResponse.BodyHandlers.ofString());
            assertEquals(403,forbidden.statusCode());

            Session admin = login(one, administrator, SECRET);
            JsonNode current = json(send(one, "/api/accounts", null, admin, null));
            var update = Map.of("password", NEXT, "expectedRevision", current.path("revision").asText());
            String passwordRoute = "/api/accounts/" + administrator + "/password";
            var rotated = send(three, passwordRoute, update, admin, "ratis_test_password_change");
            assertEquals(200, rotated.statusCode(), rotated.body());
            assertEquals(401, send(two, "/api/session", null, admin, null).statusCode());
            assertEquals(401, send(one, "/api/session/password", credential(administrator, SECRET), null, null).statusCode());
            Session replacement = login(three, administrator, NEXT);
            assertTrue(json(send(two, passwordRoute, update, replacement, "ratis_test_password_change")).path("replayed").asBoolean());

            JsonNode chain = json(send(one, "/api/cluster/audit", null, replacement, null));
            long claims = 0;
            for (JsonNode row : chain.path("events")) {
                if ("ACCOUNT_CLAIM".equals(row.path("action").asText())) claims++;
            }
            assertEquals(1, claims);
            assertFalse(chain.toString().contains(SECRET));
            assertFalse(chain.toString().contains(NEXT));
            assertFalse(chain.toString().contains(SETUP));
            assertFalse(chain.toString().contains(VIEWER));
            var active = json(send(two, "/api/accounts", null, replacement, null));
            var revoked = send(two, "/api/accounts/revoke-sessions",
                    Map.of("expectedRevision", active.path("revision").asText()), replacement, "ratis_test_revoke_sessions");
            assertEquals(200, revoked.statusCode(), revoked.body());
            assertEquals(401, send(one, "/api/session", null, replacement, null).statusCode());
            assertEquals(401, send(three, "/api/session", null, replacement, null).statusCode());
        }

        try (var one = new Entry(a); var two = new Entry(b); var three = new Entry(c)) {
            one.server.start(); two.server.start(); three.server.start();
            ready(one, two, three);
            assertFalse(json(send(two, "/api/setup", null, null, null)).path("required").asBoolean());
            assertEquals(409, send(three, "/api/setup", enrollment("admin-new", SETUP), null, null).statusCode());
            login(two, administrator, NEXT);
            for (int attempt = 0; attempt < 5; attempt++) {
                var entry = attempt % 2 == 0 ? one : two;
                assertEquals(401, send(entry, "/api/session/password", credential(administrator, SECRET), null, null).statusCode());
            }
            assertEquals(429, send(three, "/api/session/password", credential(administrator, NEXT), null, null).statusCode());
            assertEquals("CONTROLLER_ALREADY_RUNNING", assertThrows(TaskService.Conflict.class,
                    () -> TaskService.recoverRatisAccess(a, administrator, RECOVERY_CODE, RECOVERED)).getMessage());
        }

        try (var two = new Entry(b); var three = new Entry(c)) {
            two.server.start(); three.server.start();
            PlatformTest.await(() -> send(two, "/readyz", null, null, null).statusCode() == 200
                    && send(three, "/readyz", null, null, null).statusCode() == 200);
            TaskService.recoverRatisAccess(a, administrator, RECOVERY_CODE, RECOVERED);
            Session rescued = login(two, administrator, RECOVERED);
            assertFalse(json(send(three, "/api/setup", null, null, null)).path("required").asBoolean());
            assertEquals("RATIS_RECOVERY_CODE_CONSUMED", assertThrows(TaskService.Conflict.class,
                    () -> TaskService.recoverRatisAccess(a, administrator, RECOVERY_CODE, SECRET)).getMessage());
            assertEquals(200, send(three, "/api/accounts", null, rescued, null).statusCode());
        }

        var downgrade = config("a", peers);
        downgrade.cluster.ratis.managedAccess = false;
        downgrade.cluster.ratis.bootstrapCodeSha256 = null;
        downgrade.cluster.ratis.recoveryCodeSha256 = null;
        downgrade.accessMode = PlatformConfig.AccessMode.CONFIG;
        downgrade.authToken = PlatformTest.TOKEN;
        var refusal = assertThrows(java.io.IOException.class, () -> new Entry(downgrade));
        assertEquals("RATIS_MANAGED_ACCESS_REQUIRED", refusal.getMessage());
    }

    private void ready(Entry first, Entry second, Entry third) throws Exception {
        PlatformTest.await(() -> send(first, "/readyz", null, null, null).statusCode() == 200
                && send(second, "/readyz", null, null, null).statusCode() == 200
                && send(third, "/readyz", null, null, null).statusCode() == 200);
    }

    private Session login(Entry entry, String id, String password) throws Exception {
        var reply = send(entry, "/api/session/password", credential(id, password), null, null);
        assertEquals(200, reply.statusCode(), reply.body());
        return new Session(reply.headers().firstValue("Set-Cookie").orElseThrow().split(";", 2)[0],
                json(reply).path("csrfToken").asText());
    }

    private static Map<String, String> enrollment(String id, String code) {
        return Map.of("id", id, "code", code, "password", SECRET);
    }

    private static Map<String, String> credential(String id, String password) {
        return Map.of("id", id, "password", password);
    }

    private HttpResponse<String> send(Entry entry, String path, Object data, Session session, String id) throws Exception {
        return client.send(request(entry, path, data, session, id), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest request(Entry entry, String path, Object data, Session session, String id) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(entry.origin()+path)).timeout(Duration.ofSeconds(15));
        if (session != null) builder.header("Cookie", session.cookie());
        if (data != null) {
            builder.header("Origin", PUBLIC_ORIGIN).header("Content-Type", "application/json");
            if (session != null) builder.header("X-CSRF-Token", session.csrf());
            if (id != null) builder.header("X-Request-ID", id);
            builder.POST(HttpRequest.BodyPublishers.ofString(Model.JSON.writeValueAsString(data)));
        } else builder.GET();
        return builder.build();
    }

    private static JsonNode json(HttpResponse<String> reply) throws Exception {
        return Model.JSON.readTree(reply.body());
    }

    private PlatformConfig config(String node, Map<String, Integer> peers) {
        var config = new PlatformConfig();
        config.port = 0;
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.tasksDirectory = home.resolve(node).resolve("tasks").toString();
        config.dataDirectory = home.resolve(node).resolve("control").toString();
        config.sessions.secureCookie = false;
        config.sessions.publicOrigin = PUBLIC_ORIGIN;
        config.cluster = new ClusterConfig();
        config.cluster.id = "managed-access-fixture";
        config.cluster.nodeId = node;
        config.cluster.heartbeatMillis = 250;
        config.cluster.leaseMillis = 3500;
        config.cluster.ratis = new ClusterConfig.Ratis();
        config.cluster.ratis.peers = peers;
        config.cluster.ratis.commandKey = Base64.getEncoder().encodeToString(new byte[32]);
        config.cluster.ratis.managedAccess = true;
        config.cluster.ratis.bootstrapCodeSha256 = AccountDirectory.hash(SETUP);
        config.cluster.ratis.recoveryCodeSha256 = AccountDirectory.hash(RECOVERY_CODE);
        return config;
    }

    private static ServerSocket socket() throws Exception {
        return new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
    }

    private record Session(String cookie, String csrf) {}

    private static final class Entry implements AutoCloseable {
        final TaskService tasks;
        final ConsoleServer server;

        Entry(PlatformConfig config) throws Exception {
            tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
            try {
                server = new ConsoleServer(config, tasks);
            } catch (Exception failure) {
                tasks.close();
                throw failure;
            }
        }

        String origin() { return "http://127.0.0.1:" + server.port(); }

        @Override public void close() throws Exception {
            try { server.close(); } finally { tasks.close(); }
        }
    }
}

package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class LocalNodeSettingsTest {
    @TempDir Path directory;
    private static final String TOKEN = PlatformTest.TOKEN;
    private static final String VIEWER = "standalone-settings-test-viewer-token";

    @Test void externalAddressSeparatesBrowserOriginFromListenerAndApplicationPath() {
        var entry = new NodeRuntimeSettings.BrowserEntry("http://Mesh.Example:80/tools/rivo/",false);
        assertThrows(IllegalArgumentException.class, () -> entry.validate(true,false));
        entry.validate(true,true);
        assertEquals("http://mesh.example/tools/rivo/auth/oidc/callback",entry.callbackUrl(8080));
        assertEquals("https://mesh.example",ConsoleAddress.parse("https://Mesh.Example:443/demo",true).origin());
        assertEquals("https://mesh.example:9443",ConsoleAddress.parse("https://Mesh.Example:9443/demo",true).origin());
        assertThrows(IllegalArgumentException.class,() -> ConsoleAddress.parse("https://mesh.example:/demo",true));
    }

    @Test void directEntryIsOptInAndOnlyMatchesLiteralAddresses() {
        var sessions = config().sessions;
        sessions.publicOrigin = "http://test.com/rivomesh/";
        assertNull(ConsoleAddress.directOrigin(sessions, "10.242.53.181:30196"));
        sessions.allowDirectAccess = true;
        for (var host : java.util.List.of("10.242.53.181:30196", "localhost:8080", "[::1]:8080"))
            assertEquals("http://" + host, ConsoleAddress.directOrigin(sessions, host));
        for (var host : java.util.List.of("test.com", "evil.test", "127.0.0.1.example", "localhost:8080/path",
                "localhost@127.0.0.1", "127.0.0.1:65536", "127.1", "999.1.1.1", "127.0.0.1/"))
            assertNull(ConsoleAddress.directOrigin(sessions, host));
        sessions.publicOrigin = "https://127.0.0.1:8443/rivomesh/";
        sessions.secureCookie = true;
        assertNull(ConsoleAddress.directOrigin(sessions, "127.0.0.1:8443"));
        assertEquals("https://localhost:8443", ConsoleAddress.directOrigin(sessions, "localhost:8443"));
    }

    private PlatformConfig config() {
        var config = new PlatformConfig();
        config.port = 0;
        config.authToken = TOKEN;
        config.sessions.secureCookie = false;
        config.dataDirectory = directory.resolve("data").toString();
        config.tasksDirectory = directory.resolve("tasks").toString();
        config.maxRunningTasks = 2;
        config.pollMillis = 100;
        config.users.add(PlatformTest.user("viewer", PlatformConfig.Role.VIEWER, VIEWER));
        return config;
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://mesh.example.com", "http://rivo-dev.cscec.com:8080",
            "http://rivo-dev.cscec.com:8080/tools/rivo/"})
    void browserEntryIsValidatedStagedAndUsedOnlyAfterRestart(String origin) throws Exception {
        boolean secure = origin.startsWith("https:");
        String callback = (origin.endsWith("/") ? origin.substring(0, origin.length() - 1) : origin) + OidcBrowserLogin.CALLBACK;
        String route;
        var first = config();
        try (var service = new TaskService(first, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(first, service)) {
            server.start();
            String node = request(server, "GET", "/api/session", null, TOKEN, null, 200)
                    .path("standaloneSettingsNode").asText();
            route = "/api/nodes/" + node + "/settings";
            var original = request(server, "GET", route, null, TOKEN, null, 200);
            assertFalse(original.path("browserEntry").path("secureCookie").asBoolean());
            var desired = (ObjectNode) original.path("effective").deepCopy();
            var browser = desired.putObject("browserEntry");
            browser.put("publicOrigin", "http://mesh.example.com/path?query=1").put("secureCookie", false);
            var change = Map.of("expectedRevision", "", "settings", desired);
            assertEquals("NODE_SETTINGS_BROWSER_ENTRY_INVALID",
                    request(server, "POST", route + "/validate", change, TOKEN, null, 400).path("code").asText());
            browser.put("publicOrigin", "https://mesh.example.com/path/../other").put("secureCookie", true);
            request(server, "POST", route + "/validate", change, TOKEN, null, 400);
            browser.put("publicOrigin", "http://127.0.0.1:8080").put("secureCookie", false);
            assertEquals("http://127.0.0.1:8080/auth/oidc/callback",
                    request(server, "POST", route + "/validate", change, TOKEN, null, 200).path("callbackUrl").asText());
            browser.put("publicOrigin", origin).put("secureCookie", secure).put("allowDirectAccess", true);
            browser.put("allowInsecureHttp", "true");
            request(server, "POST", route + "/validate", change, TOKEN, null, 400);
            browser.put("allowInsecureHttp", !secure);
            assertEquals(callback,
                    request(server, "POST", route + "/validate", change, TOKEN, null, 200).path("callbackUrl").asText());
            if (!secure) assertThrows(IllegalArgumentException.class,
                    () -> new NodeRuntimeSettings.BrowserEntry(origin, false).validate(true));
            var published = request(server, "PUT", route, change, TOKEN, "browser_entry_release", 202);
            assertEquals("RESTART_REQUIRED", published.path("phase").asText());
            assertFalse(published.path("browserEntry").path("secureCookie").asBoolean());
            assertEquals(secure, published.path("published").path("browserEntry").path("secureCookie").asBoolean());
            var legacyRequest = (ObjectNode) original.path("effective").deepCopy();
            legacyRequest.put("workerHeapMiB", 384);
            request(server, "PUT", route, Map.of("expectedRevision", published.path("revision").asText(), "settings", legacyRequest),
                    TOKEN, "browser_entry_runtime_limits", 202);
        }

        var next = config();
        try (var service = new TaskService(next, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(next, service)) {
            server.start();
            var active = request(server, "GET", route, null, TOKEN, null, 200);
            assertEquals("APPLIED", active.path("phase").asText());
            assertEquals(origin, active.path("browserEntry").path("publicOrigin").asText());
            assertEquals(secure, next.sessions.secureCookie);
            assertEquals(!secure, next.sessions.explicitHttp());
            assertEquals(!secure, active.at("/browserEntry/allowInsecureHttp").asBoolean());
            assertTrue(next.sessions.allowDirectAccess);
            var home = BrowserSessionsTest.request(server, "GET", "/");
            assertFalse(home.text.contains("rivomesh-base-path"));
            var login = BrowserSessionsTest.login(server, TOKEN);
            assertEquals(secure ? 403 : 200, login.status);
            if (!secure) {
                var cookie = login.headers.get("set-cookie");
                assertTrue(cookie.contains("; Path=/;") && cookie.startsWith("rivomesh-dev-direct-"));
                var value = cookie.split(";")[0];
                assertEquals(200, BrowserSessionsTest.request(server, "GET", "/api/session", "Cookie", value).status);
                assertEquals(403, BrowserSessionsTest.request(server, "POST", "/api/session/logout",
                        "Origin", "http://evil.example", "Cookie", value).status);
                var direct = "http://127.0.0.1:" + server.port();
                assertEquals(403, BrowserSessionsTest.request(server, "POST", "/api/session/logout",
                        "Origin", direct, "Cookie", value).status);
                assertEquals(200, BrowserSessionsTest.request(server, "POST", "/api/session/logout",
                        "Origin", direct, "Cookie", value, "X-CSRF-Token", Model.JSON.readTree(login.text).get("csrfToken").asText()).status);
            }
            assertEquals(callback,
                    request(server, "GET", "/api/oidc/settings", null, TOKEN, null, 200).path("callbackUrl").asText());
        }
    }

    @Test void authorisedSettingsSaveAndApplyAtRestartWithTheActualWorkerLimits() throws Exception {
        String route;
        String revision;
        var config = config();
        var backend = new PlatformTest.Backend();
        var workers = new PlatformTest.Workers();
        try (var service = new TaskService(config, backend, workers);
             var server = new ConsoleServer(config, service)) {
            server.start();
            String node = request(server, "GET", "/api/session", null, TOKEN, null, 200)
                    .path("standaloneSettingsNode").asText();
            assertTrue(node.startsWith("local-"));
            assertFalse(request(server, "GET", "/api/session", null, VIEWER, null, 200).has("standaloneSettingsNode"));
            route = "/api/nodes/" + node + "/settings";
            request(server, "GET", route, null, VIEWER, null, 403);
            request(server, "GET", "/api/nodes/unrelated/settings", null, TOKEN, null, 404);

            JsonNode page = request(server, "GET", route, null, TOKEN, null, 200);
            assertEquals(2, page.path("runtime").path("availableWorkerSlots").asInt());
            ObjectNode desired = ((ObjectNode)page.path("effective")).deepCopy();
            desired.put("workerHeapMiB", 384).put("maxRunningTasks", 1).put("controlThreads", 3);
            var change = Map.of("expectedRevision", "", "settings", desired);
            request(server, "POST", route + "/validate", change, VIEWER, null, 403);
            assertTrue(request(server, "POST", route + "/validate", change, TOKEN, null, 200).path("requiresRestart").asBoolean());
            assertFalse(request(server, "GET", route, null, TOKEN, null, 200).has("published"));

            var published = request(server, "PUT", route, change, TOKEN, "settings_first_release", 202);
            revision = published.path("revision").asText();
            assertEquals("RESTART_REQUIRED", published.path("phase").asText());
            assertEquals(2, published.path("effective").path("maxRunningTasks").asInt());
            assertEquals(1, published.path("published").path("maxRunningTasks").asInt());
            assertEquals(config.workerHeapMiB, published.path("effective").path("workerHeapMiB").asInt());
            assertEquals(revision, request(server, "PUT", route, change, TOKEN, "settings_first_release", 202).path("revision").asText());
            assertEquals("NODE_SETTINGS_CHANGED",
                    request(server, "PUT", route, change, TOKEN, "settings_stale_release", 409).path("code").asText());
            ObjectNode invalid = desired.deepCopy().put("workerHeapMiB", 8);
            request(server, "POST", route + "/validate", Map.of("expectedRevision", revision, "settings", invalid), TOKEN, null, 400);

            for (int index = 1; index <= 2; index++) {
                var task = PlatformTest.task("settings_job_" + index);
                task.source.serverId += index;
                backend.initialize(task.pipelineId);
                service.create(Model.JSON.writeValueAsString(task), "create_settings_job_" + index);
            }
            var undersized = desired.deepCopy().put("maxTasks", 1);
            assertEquals("NODE_SETTINGS_TASK_LIMIT", request(server, "POST", route + "/validate",
                    Map.of("expectedRevision", revision, "settings", undersized), TOKEN, null, 409).path("code").asText());
        }

        var launchedHeap = new AtomicInteger();
        var restarted = config();
        try (var service = new TaskService(restarted, backend, (path, log, heap) -> {
            launchedHeap.set(heap);
            return workers.start(path, log, heap);
        }); var server = new ConsoleServer(restarted, service)) {
            server.start();
            var active = request(server, "GET", route, null, TOKEN, null, 200);
            assertEquals("APPLIED", active.path("phase").asText());
            assertEquals(revision, active.path("appliedRevision").asText());
            assertEquals(384, active.path("effective").path("workerHeapMiB").asInt());
            assertEquals(3, active.path("effective").path("controlThreads").asInt());
            assertEquals(1, active.path("runtime").path("availableWorkerSlots").asInt());

            for (int index = 1; index <= 2; index++) {
                String id = "settings_job_" + index;
                service.command(id, "START", PlatformTest.revision(service, id), "start_settings_job_" + index, -1, null);
            }
            PlatformTest.await(() -> workers.active.get() == 1 && launchedHeap.get() == 384
                    && ("QUEUED".equals(service.view("settings_job_1").get("workerState"))
                    || "QUEUED".equals(service.view("settings_job_2").get("workerState"))));
            var status = request(server, "GET", route, null, TOKEN, null, 200);
            assertEquals(0, status.path("runtime").path("availableWorkerSlots").asInt());
            assertEquals(1, workers.active.get());

            var audit = request(server, "GET", "/api/audit?order=desc&action=NODE_RUNTIME_SETTINGS", null, TOKEN, null, 200);
            assertEquals(1, audit.path("events").size());
            assertEquals("legacy-admin", audit.path("events").get(0).path("actorId").asText());
        }
    }

    private JsonNode request(ConsoleServer server, String method, String route, Object body, String token, String request,
                             int expected) throws Exception {
        var response = BrowserSessionsTest.requestJson(server, method, route, body, "Authorization", "Bearer " + token,
                "X-Request-ID", request);
        assertEquals(expected, response.status, response.text);
        return Model.JSON.readTree(response.text);
    }
}

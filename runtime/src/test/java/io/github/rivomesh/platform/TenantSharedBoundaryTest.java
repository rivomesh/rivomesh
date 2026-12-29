package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.BrowserSessionsTest.request;
import static io.github.rivomesh.platform.BrowserSessionsTest.requestJson;
import static io.github.rivomesh.platform.SharedAccessTest.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantSharedBoundaryTest {
    @TempDir Path directory;

    @Test void importedDirectoryDoesNotAuthorizeUnverifiedLocalResources() throws Exception {
        var fixture = new SharedAccessTest();
        fixture.directory = directory;
        var config = fixture.config("first");
        var cluster = config.cluster;
        config.cluster = null;
        config.users.clear();
        config.users.add(PlatformTest.user("reader", PlatformConfig.Role.MEMBER, VIEWER));
        try (var local = fixture.service(config); var server = new ConsoleServer(config, local)) {
            server.start();
            change(local, "ACTIVATE", null, "");
            local.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "create_test_orders");
            var other = PlatformTest.task("other");
            other.source.serverId++;
            local.create(Model.JSON.writeValueAsString(other), "create_test_other");
            var connection = Map.of("id","owned", "name","owned", "product","POSTGRESQL",
                    "endpoint","jdbc:postgresql://127.0.0.1:1/example", "username","reader",
                    "credential","example", "roles",Map.of("SINK", Map.of("businessSchema","public")));
            var saved = requestJson(server, "POST", "/api/connections", connection,
                    "Authorization", "Bearer " + TOKEN, "X-Request-ID", "create_owned_test");
            assertEquals(201, saved.status, saved.text);
            grantReader(local);
            var before = request(server,"GET","/api/query-connections","Authorization","Bearer "+VIEWER);
            assertEquals(200, before.status);
            assertEquals("owned", Model.JSON.readTree(before.text).at("/connections/0/id").asText());
        }

        var data = Path.of(config.dataDirectory);
        Files.createDirectories(data.resolve("managed-files"));
        var stage = directory.resolve("stage");
        TenantMigration.rehearse(data, stage, "legacy-admin", TenantDirectory.Login.TOKEN);
        Files.write(data.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        try (var migrated = fixture.service(config); var server = new ConsoleServer(config, migrated)) {
            server.start();
            change(migrated,TenantDirectory.SAVE,"default", """
                    ,"name":"Default","status":"ACTIVE","loginMethods":["TOKEN"],
                    "members":{"legacy-admin":["TENANT_ADMIN"],"reader":["TENANT_MEMBER","TENANT_AUDITOR"]}
                    """);
            verifyLocalTelemetry(data, server);
            revokeWhileReading(migrated,server);
            grantReader(migrated);
            verifyCleanup(migrated,server,data);
        }
        config.cluster = cluster;
        var peerConfig = fixture.config("second");
        cluster.tenantNodes = Map.of(cluster.nodeId, List.of("default"));
        peerConfig.cluster.tenantNodes = cluster.tenantNodes;
        try (var first = fixture.service(config); var second = fixture.service(peerConfig)) {
            assertTrue(Model.JSON.writeValueAsString(first.auditPage(0,0,100)).contains("ACCOUNT_IMPORT_LOCAL"));
            try (var server = new ConsoleServer(config,first);
                 var peer = new ConsoleServer(peerConfig, second)) {
                server.start();
                peer.start();
                assertEquals(List.of(cluster.nodeId), first.authenticate("Bearer " + VIEWER).nodeIds.stream().toList());
                for (var service : List.of(first,second)) {
                    var event = new AuditStore.Event();
                    event.kind = "CONNECTION_QUERY_REQUESTED";
                    event.action = "EXECUTE_CONNECTION_QUERY";
                    event.nodeId = service.nodeId();
                    event.subjectId = "owned";
                    event.code = service == first ? "FIRST_ONLY" : "SECOND_ONLY";
                    service.appendAudit(event);
                }
                for (var node : List.of(server, peer)) {
                    var identity = request(node,"GET","/api/session","Authorization","Bearer "+VIEWER);
                    assertEquals(200, identity.status);
                    var choice = Model.JSON.readTree(identity.text).required("tenantChoices").required(0);
                    assertEquals("default", choice.required("id").asText());
                    for (String flag : List.of("localOperations","queryAvailable","workspaceWritesAvailable","connectionCreateAvailable"))
                        assertFalse(choice.required(flag).asBoolean(),flag);
                    assertTrue(choice.required("fileRoles").isEmpty());
                    String revision = choice.required("revision").asText();
                    assertEquals(node == server, choice.required("auditAvailable").asBoolean());
                    assertFalse(choice.required("localOperations").asBoolean());
                    assertFalse(choice.required("queryAvailable").asBoolean());
                    assertFalse(choice.required("workspaceWritesAvailable").asBoolean());
                    var audit = read(node, "/api/tenants/default/audit", revision);
                    assertEquals(node == server ? 200 : 403, audit.status);
                    if (node == server) {
                        assertTrue(audit.text.contains("FIRST_ONLY"));
                        assertFalse(audit.text.contains("SECOND_ONLY"));
                    }
                    for (var route : List.of("GET tasks/orders/metrics?metric=worker_lifecycle&days=1",
                            "GET tasks/orders/diagnostics", "GET tasks/orders/diagnostic-bundle",
                            "POST tasks/orders/diagnostics", "GET connections", "POST connections/owned/test",
                            "PUT connections/owned/credentials", "POST connections/owned/archive",
                            "GET managed-files", "GET managed-files/11111111-1111-4111-8111-111111111111/versions/1",
                            "GET query-connections", "GET connections/owned/query-catalog",
                            "GET connections/owned/query/history", "POST connections/owned/query/cancel",
                            "POST connections/owned/query/preview", "POST connections/owned/query/submit",
                            "GET workspace-write-connections", "GET v1/connections/owned/write-intents",
                            "POST v1/connections/owned/sql/preview", "POST v1/connections/owned/sql/submit",
                            "POST v1/connections/owned/write-intents", "POST v1/connections/owned/write-direct")) {
                        assertClosed(node, route, revision);
                    }
                }
                String stale = revision(server);
                change(second,TenantDirectory.SAVE,"default", """
                        ,"name":"Default","status":"ACTIVE","loginMethods":["TOKEN"],
                        "members":{"legacy-admin":["TENANT_ADMIN"],"reader":["TENANT_MEMBER"]}
                        """);
                var request = read(server, "/api/tenants/default/audit", stale);
                assertEquals(409,request.status);
                assertEquals("AUTHORIZATION_CHANGED",Model.JSON.readTree(request.text).required("code").asText());
                var current = revision(server);
                assertNotEquals(stale,current);
                assertEquals(403,read(server, "/api/tenants/default/audit", current).status);
            }
        }
    }

    private static void grantReader(TaskService service) throws Exception {
        change(service, "DIRECT_GRANTS_SAVE", "reader", """
                    ,"grants":[{"permission":"TASK_READ","scope":"SELECTED","resourceIds":["orders"]},
                               {"permission":"TASK_CONTROL","scope":"SELECTED","resourceIds":["orders"]},
                               {"permission":"CONNECTION_READ","scope":"SELECTED","resourceIds":["owned"]},
                               {"permission":"WORKSPACE_WRITE_SUBMIT","scope":"SELECTED","resourceIds":["owned"]}]
                    """);
    }

    private static void verifyCleanup(TaskService service, ConsoleServer server, Path data) throws Exception {
        var old = data.resolve("logs/orders.log.events.1");
        var other = data.resolve("logs/other.log.events.1");
        for (var segment : List.of(old,other)) {
            Files.writeString(segment,"expired");
            Files.setLastModifiedTime(segment,java.nio.file.attribute.FileTime.from(java.time.Instant.now().minusSeconds(259200)));
        }
        change(service,TenantDirectory.SAVE,"default", """
                ,"name":"Default","status":"ACTIVE","loginMethods":["TOKEN"],
                "members":{"legacy-admin":["TENANT_ADMIN"],"reader":["TENANT_ADMIN","TENANT_MEMBER","TENANT_AUDITOR"]}
                """);
        var revision = revision(server);
        for (String task : List.of("other","orders")) {
            var response = requestJson(server,"POST", TASK.replace("orders",task)+"diagnostics",Map.of("days",1),
                    "Authorization","Bearer "+VIEWER,"X-Authorization-Revision",revision,
                    "X-Request-ID", UUID.randomUUID().toString());
            assertEquals(task.equals("orders") ? 200 : 403, response.status, response.text);
        }
        assertFalse(Files.exists(old));
        assertTrue(Files.exists(other));
    }

    private static final String TASK = "/api/tenants/default/tasks/orders/";
    private static final String METRIC = "metrics?metric=worker_lifecycle&days=1";

    private static String revision(ConsoleServer server) throws Exception {
        var response = request(server,"GET","/api/session","Authorization","Bearer "+VIEWER);
        assertEquals(200,response.status);
        return Model.JSON.readTree(response.text).at("/tenantChoices/0/revision").asText();
    }

    private static BrowserSessionsTest.Reply read(ConsoleServer server,String path,String revision) throws Exception {
        return request(server,"GET",path,"Authorization","Bearer "+VIEWER,"X-Authorization-Revision", revision);
    }

    private static void verifyLocalTelemetry(Path data, ConsoleServer server) throws Exception {
        WorkerDiagnostics.append(data.resolve("logs/orders.log"), WorkerDiagnostics.Event.SNAPSHOT_STARTED,null);
        WorkerDiagnostics.append(data.resolve("logs/other.log"), WorkerDiagnostics.Event.CAPTURE_READY,null);
        var revision = revision(server);
        for (String route : List.of("diagnostics","diagnostic-bundle",METRIC)) {
            var response = read(server,TASK+route,revision);
            assertEquals(200,response.status,response.text);
            if (route.equals(METRIC)) assertEquals("LIFECYCLE",Model.JSON.readTree(response.text).path("kind").asText());
            else {
                assertTrue(response.text.contains("SNAPSHOT_STARTED"));
                assertFalse(response.text.contains("CAPTURE_READY"));
                if (route.equals("diagnostic-bundle"))
                    assertTrue(response.headers.get("content-disposition").startsWith("attachment"));
            }
            assertEquals(403,read(server,TASK.replace("orders","other")+route,revision).status);
        }
        assertClosed(server, "POST tasks/orders/diagnostics", revision);
    }

    // Hold the metrics store after admission and revoke the task grant before any bytes can be returned.
    private static void revokeWhileReading(TaskService service, ConsoleServer server) throws Exception {
        var previous = revision(server);
        var result = new CompletableFuture<BrowserSessionsTest.Reply>();
        synchronized (service.workspaceMetrics()) {
            Thread.startVirtualThread(() -> {
                try { result.complete(read(server,TASK+METRIC,previous)); }
                catch (Exception error) { result.completeExceptionally(error); }
            });
            PlatformTest.await(() -> Thread.getAllStackTraces().values().stream().anyMatch(stack ->
                    java.util.Arrays.stream(stack).anyMatch(frame -> frame.getClassName().equals(WorkspaceMetrics.class.getName())
                            && frame.getMethodName().equals("lifecycleHistory"))));
            change(service, "DIRECT_GRANTS_SAVE", "reader", ",\"grants\":[]");
        }
        var rejected = result.get(5,TimeUnit.SECONDS);
        assertEquals(409, rejected.status);
        assertEquals("AUTHORIZATION_CHANGED",Model.JSON.readTree(rejected.text).required("code").asText());
        var current = revision(server);
        assertNotEquals(previous,current);
        for (String route : List.of("diagnostics","diagnostic-bundle",METRIC))
            assertEquals(403, read(server,TASK+route,current).status);
    }

    private static void assertClosed(ConsoleServer node, String route, String revision) throws Exception {
        String[] parts = route.split(" ");
        var body = parts[0].equals("GET") ? null : route.endsWith("/diagnostics") ? Map.of("days",1) : Map.of();
        for (String prefix : List.of("/api/", "/api/tenants/default/")) {
            var response = requestJson(node, parts[0], prefix + parts[1], body,
                    "Authorization", "Bearer " + VIEWER, "X-Authorization-Revision", revision,
                    "X-Request-ID", UUID.randomUUID().toString());
            var error = Model.JSON.readTree(response.text);
            String reason = route + " " + response.status + " " + error.path("code").asText();
            if (prefix.equals("/api/") || response.status == 403) {
                assertEquals(403, response.status, reason);
                assertEquals("FORBIDDEN", error.path("code").asText(), reason);
            } else {
                assertEquals(409, response.status, reason);
                assertEquals("TENANT_LOCAL_REQUIRED", error.path("code").asText(), reason);
            }
            assertFalse(response.text.contains("owned"), reason);
        }
    }
}

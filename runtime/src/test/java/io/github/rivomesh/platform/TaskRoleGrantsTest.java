package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.PipelineFailure.Phase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

final class TaskRoleGrantsTest {
    private static final String ADMIN = PlatformTest.TOKEN;
    private static final String OPERATOR = "test-task-role-operator-token-32-characters";
    private static final String READER = "test-task-role-reader-token-32-characters";
    @TempDir Path directory;

    @Test void namedRolesGrantReadAndControlPerTaskAndRefreshBrowserAccess() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.secureCookie = false;
        var workers = new PlatformTest.Workers();
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), workers);
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            int serverId = 910001;
            for (String id : List.of("reports", "orders", "private_task")) {
                var task = PlatformTest.task(id);
                task.source.serverId = serverId++;
                call(server, "POST", "/api/tasks", ADMIN, Map.of("config", task), 201);
            }

            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            assertEquals(2, accounts.path("formatVersion").asInt());
            call(server, "GET", "/api/accounts/authorization-migration", ADMIN, null, 404);
            call(server, "POST", "/api/accounts/authorization-migration", ADMIN, Map.of(), 404);
            accounts = createMember(server, accounts, "operator", OPERATOR);
            accounts = createMember(server, accounts, "reader", READER);
            call(server, "GET", "/api/tasks", OPERATOR, null, 403);

            accounts = grant(server, accounts, "report_readers", "READ", "reports", List.of("reader", "operator"));
            accounts = grant(server, accounts, "order_operators", "CONTROL", "orders", List.of("operator"));
            assertEquals(List.of("orders", "reports"), taskIds(server, OPERATOR));
            assertEquals(List.of("reports"), taskIds(server, READER));

            var session = call(server, "GET", "/api/session", OPERATOR, null, 200);
            assertEquals(Model.JSON.valueToTree(List.of("orders", "reports")), session.path("taskScope"));
            assertEquals(Model.JSON.valueToTree(List.of("orders")), session.path("taskControlIds"));
            assertEquals(Model.JSON.valueToTree(List.of("TASK_READ", "TASK_CONTROL")), session.path("permissions"));
            assertEquals(Model.JSON.valueToTree(List.of("TASK_READ")),
                    call(server, "GET", "/api/session", READER, null, 200).path("permissions"));
            for (String path : List.of("/api/accounts", "/api/connections", "/api/connection-status", "/api/audit",
                    "/api/nodes", "/api/query-connections", "/api/tasks/orders/configuration")) {
                call(server, "GET", path, OPERATOR, null, 403);
            }
            call(server, "GET", "/api/tasks/reports", OPERATOR, null, 200);
            call(server, "GET", "/api/tasks/private_task", OPERATOR, null, 404);
            call(server, "POST", "/api/tasks/reports/actions", OPERATOR, start(tasks, "reports"), 403);
            call(server, "POST", "/api/tasks/reports/actions", READER, start(tasks, "reports"), 403);
            call(server, "POST", "/api/tasks/private_task/actions", OPERATOR, start(tasks, "private_task"), 404);
            call(server, "POST", "/api/tasks/orders/actions", OPERATOR, Map.of("action", "RESET"), 403);
            String tuning = "/api/tasks/orders/tuning";
            var patch = Map.of("expectedRevision", tasks.view("orders").get("revision"),
                    "tuning", Map.of("chunkSize", 320, "pollIntervalMillis", 500, "journalMaxBytes", 2147483648L));
            call(server, "PUT", "/api/tasks/reports/tuning", OPERATOR, patch, 403);
            call(server, "PUT", tuning, READER, patch, 404);
            call(server, "PUT", tuning, OPERATOR, Map.of("expectedRevision", patch.get("expectedRevision"),
                    "tuning", Map.of("source", Map.of("username", "forbidden"))), 400);
            // The scheduler briefly owns even a stopped task. Retry only that conflict with the same request.
            String tuningRequest = "orders_tuning_fixture";
            var firstRevision = new java.util.concurrent.atomic.AtomicReference<JsonNode>();
            PlatformTest.await(() -> {
                var response = BrowserSessionsTest.requestJson(server, "PUT", tuning, patch,
                        "Authorization", "Bearer " + OPERATOR, "X-Request-ID", tuningRequest);
                var result = Model.JSON.readTree(response.text);
                if (response.status == 409 && "TASK_BUSY".equals(result.path("code").asText())) return false;
                assertEquals(200, response.status, response.text);
                assertEquals(320, result.path("tuning").path("chunkSize").asInt());
                assertEquals(2147483648L, result.path("tuning").path("journalMaxBytes").asLong());
                firstRevision.set(result.required("revision"));
                return true;
            });
            assertEquals(firstRevision.get(),
                    call(server, "PUT", tuning, OPERATOR, patch, 200, tuningRequest).required("revision"));
            call(server, "PUT", tuning, OPERATOR, patch, 409);
            assertEquals(0, workers.starts.get());
            call(server, "POST", "/api/tasks/orders/actions", OPERATOR, start(tasks, "orders"), 202);
            PlatformTest.await(() -> workers.starts.get() == 1);

            var browser = BrowserSessionsTest.login(server, OPERATOR);
            assertEquals(200, browser.status, browser.text);
            call(server, "DELETE", "/api/accounts/roles/order_operators", ADMIN,
                    Map.of("expectedRevision", accounts.path("revision").asText()), 200);
            assertEquals(409, BrowserSessionsTest.request(server, "GET", "/api/tasks", "Cookie", browser.cookie()).status);
            var renewed = refreshBrowserAccess(server, browser);
            var visible = BrowserSessionsTest.request(server, "GET", "/api/tasks", "Cookie", renewed.cookie());
            assertEquals(200, visible.status, visible.text);
            assertEquals("reports", Model.JSON.readTree(visible.text).path("tasks").get(0).path("id").asText());
            assertEquals(1, Model.JSON.readTree(visible.text).path("tasks").size());
            assertEquals(List.of("reports"), taskIds(server, OPERATOR));
            assertEquals(List.of("reports"), taskIds(server, READER));
            call(server, "POST", "/api/tasks/orders/actions", OPERATOR, start(tasks, "orders"), 403);
        }
    }

    @Test void featureRolesCombineWithDirectGrantsAndRefreshBrowserAccess() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.secureCookie = false;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            for (String id : List.of("orders", "private_task")) {
                var task = PlatformTest.task(id);
                task.source.serverId = id.equals("orders") ? 910021 : 910022;
                call(server, "POST", "/api/tasks", ADMIN, Map.of("config", task), 201);
            }
            call(server, "POST", "/api/connections", ADMIN, Map.of("id", "orders-db", "name", "Orders",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://localhost/orders",
                    "username", "fixture", "credential", "fixture-password"), 201);
            call(server, "POST", "/api/connections", ADMIN, Map.of("id", "private-db", "name", "Private",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://localhost/private",
                    "username", "fixture", "credential", "fixture-password"), 201);
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN,
                    Map.of("id", "member", "role", "MEMBER", "enabled", true, "token", READER,
                            "displayName", "同步值班", "expectedRevision", accounts.path("revision").asText()), 201);
            var empty = call(server, "GET", "/api/session", READER, null, 200);
            assertEquals("同步值班", empty.path("displayName").asText());
            assertTrue(empty.path("permissions").isEmpty());
            call(server, "GET", "/api/tasks", READER, null, 403);
            call(server, "GET", "/api/audit", READER, null, 403);
            call(server, "GET", "/api/connection-status", READER, null, 403);

            accounts = call(server, "PUT", "/api/accounts/roles/oncall", ADMIN,
                    Map.of("name", "值班组", "members", List.of(), "expectedRevision", accounts.path("revision").asText(),
                            "grants", List.of(grant("TASK_READ", "orders"), grant("NODE_READ"),
                                    grant("CONNECTION_READ", "orders-db"), grant("GUIDE_READ"))), 200);
            accounts = call(server, "PUT", "/api/accounts/roles/catalog", ADMIN,
                    Map.of("name", "目录", "members", List.of(),
                            "expectedRevision", accounts.path("revision").asText(),
                            "grants", List.of(grant("CONNECTORS_READ"))), 200);
            String revision = accounts.path("revision").asText();
            call(server, "PUT", "/api/accounts/member/memberships", ADMIN,
                    Map.of("expectedRevision", revision, "roleIds", List.of("catalog", "missing")), 404);
            call(server, "PUT", "/api/accounts/member/memberships", READER,
                    Map.of("expectedRevision", revision, "roleIds", List.of("catalog", "oncall")), 403);
            accounts = call(server, "PUT", "/api/accounts/member/memberships", ADMIN,
                    Map.of("expectedRevision", revision, "roleIds", List.of("catalog", "oncall")), 200);
            assertEquals("member", accounts.at("/roles/catalog/members/0").asText());
            assertEquals("member", accounts.at("/roles/oncall/members/0").asText());
            call(server, "PUT", "/api/accounts/member/memberships", ADMIN,
                    Map.of("expectedRevision", revision, "roleIds", List.of()), 409);
            accounts = call(server, "PUT", "/api/accounts/member/grants", ADMIN,
                    Map.of("expectedRevision", accounts.path("revision").asText(), "grants", List.of(grant("AUDIT_READ"))), 200);
            var identity = call(server, "GET", "/api/session", READER, null, 200);
            assertTrue(identity.path("managedNavigation").asBoolean());
            assertTrue(identity.path("connectionStatusAvailable").asBoolean());
            assertEquals(List.of("orders"), taskIds(server, READER));
            WorkerDiagnostics.captureFailure(Path.of(config.dataDirectory, "logs", "orders.log"),
                    Phase.SOURCE_CONNECT, "SOURCE_CONNECTION_TIMEOUT");
            var timeline = call(server, "GET", "/api/tasks/orders/diagnostics", READER, null, 200);
            assertEquals("SOURCE_CONNECTION_TIMEOUT", timeline.path("events").get(0).path("code").asText());
            for (String field : List.of("sourceEndpoints", "sourceConnectionFailures", "failureContexts"))
                assertFalse(timeline.has(field));
            call(server, "GET", "/api/tasks/private_task/diagnostics", READER, null, 404);
            call(server, "GET", "/api/tasks/orders/diagnostic-bundle", READER, null, 403);
            call(server, "POST", "/api/tasks/orders/diagnostics", READER, Map.of("days", 7), 403);
            call(server, "POST", "/api/tasks/orders/actions", READER, start(tasks,"orders"), 403);
            call(server, "GET", "/api/tasks/private_task", READER, null, 404);
            assertEquals(1, call(server, "GET", "/api/nodes", READER, null, 200).path("nodes").size());
            var nodes = call(server, "GET", "/api/nodes", READER, null, 200);
            assertFalse(nodes.has("localNodeId"));
            assertFalse(nodes.path("nodes").get(0).has("tasks"));
            var visible = call(server, "GET", "/api/connection-status?limit=1", READER, null, 200);
            assertEquals(1, visible.path("connections").size());
            assertEquals("orders-db", visible.path("connections").get(0).path("id").asText());
            assertFalse(visible.path("connections").get(0).has("endpoint"));
            assertTrue(visible.path("next").isNull());
            call(server, "GET", "/api/connections/orders-db", READER, null, 403);
            call(server, "GET", "/api/query-connections", READER, null, 403);
            call(server, "GET", "/api/audit", READER, null, 200);
            var guide = BrowserSessionsTest.request(server, "GET", "/api/operations/en/account-management",
                    "Authorization", "Bearer " + READER);
            assertEquals(200, guide.status);
            assertTrue(guide.text.contains("<!doctype html>"));
            call(server, "GET", "/api/audit/sql-details/" + UUID.randomUUID(), READER, null, 403);

            var browser = BrowserSessionsTest.login(server, READER);
            assertEquals(200, browser.status, browser.text);
            call(server, "DELETE", "/api/accounts/roles/oncall", ADMIN,
                    Map.of("expectedRevision", accounts.path("revision").asText()), 200);
            assertEquals(409, BrowserSessionsTest.request(server, "GET", "/api/tasks", "Cookie", browser.cookie()).status);
            var renewed = refreshBrowserAccess(server, browser);
            assertEquals(403, BrowserSessionsTest.request(server, "GET", "/api/tasks", "Cookie", renewed.cookie()).status);
            assertEquals(200, BrowserSessionsTest.request(server, "GET", "/api/audit", "Cookie", renewed.cookie()).status);
            call(server, "GET", "/api/tasks", READER, null, 403);
            call(server, "GET", "/api/operations/en/account-management", READER, null, 403);
            call(server, "GET", "/api/tasks/orders/diagnostics", READER, null, 403);
            call(server, "GET", "/api/audit", READER, null, 200);
            call(server, "GET", "/api/capabilities", READER, null, 200);
        }
    }

    private static BrowserSessionsTest.Reply refreshBrowserAccess(ConsoleServer server, BrowserSessionsTest.Reply previous)
            throws Exception {
        var renewed = BrowserSessionsTest.request(server, "GET", "/api/session", "Cookie", previous.cookie(),
                "X-Rivomesh-Session-Refresh", "1");
        assertEquals(200, renewed.status, renewed.text);
        assertNotNull(renewed.cookie());
        assertEquals(401, BrowserSessionsTest.request(server, "GET", "/api/session", "Cookie", previous.cookie()).status);
        return renewed;
    }

    @Test void retainedConnectionStatusAndRoleBasedStatusBothUseScopedViews() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var connections = new java.util.HashMap<String, JsonNode>();
            for (String id : List.of("reporting-db", "private-db")) {
                connections.put(id, call(server, "POST", "/api/connections", ADMIN, Map.of(
                        "id", id, "name", id, "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://127.0.0.1:1/app",
                        "username", "fixture", "credential", "fixture-password", "roles", Map.of("SINK", Map.of())), 201));
            }
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN,
                    Map.of("id", "reader", "role", "MEMBER", "enabled", true, "token", READER,
                            "expectedRevision", accounts.path("revision").asText()), 201);
            call(server, "GET", "/api/connection-status", READER, null, 403);
            String connectionId = "reporting-db";
            String accessPath = "/api/connection-access/reader";
            var legacy = call(server, "PUT", accessPath, ADMIN, Model.JSON.createObjectNode()
                    .putNull("expectedRevision").set("connections", Model.JSON.valueToTree(List.of(connectionId))), 200);
            assertTrue(call(server, "GET", "/api/session", READER, null, 200).path("connectionStatusAvailable").asBoolean());
            var summary = call(server, "GET", "/api/connection-status", READER, null, 200).path("connections");
            assertEquals(1, summary.size());
            assertEquals(connectionId, summary.get(0).path("id").asText());
            assertFalse(summary.get(0).has("endpoint"));
            call(server, "GET", "/api/query-connections", READER, null, 403);
            call(server, "GET", "/api/connections/" + connectionId, READER, null, 403);

            var connection = connections.get(connectionId);
            var request = Map.of("expectedRevision", connection.path("revision").asText(), "role", "SINK");
            call(server, "POST", "/api/connections/" + connectionId + "/test", READER, request, 403);
            var probe = call(server, "POST", "/api/connections/" + connectionId + "/test", ADMIN, request, 200);
            assertEquals("FAILED", probe.path("lastTest").path("status").asText());
            accounts = call(server, "PUT", "/api/accounts/roles/status-reader", ADMIN, Map.of(
                    "name", "Reporting status", "members", List.of("reader"),
                    "expectedRevision", accounts.path("revision").asText(),
                    "grants", List.of(grant("CONNECTION_READ", connectionId))), 200);
            call(server, "PUT", accessPath, ADMIN, Map.of("expectedRevision", legacy.path("revision").asText(),
                    "connections", List.of()), 200);
            var entry = call(server, "GET", "/api/connection-status", READER, null, 200).path("connections").get(0);
            assertEquals(connectionId, entry.path("id").asText());
            assertEquals("FAILED", entry.path("lastTest").path("status").asText());
            assertTrue(entry.path("lastTest").path("serverVersion").isNull());
            assertFalse(entry.has("endpoint"));
            call(server, "DELETE", "/api/accounts/roles/status-reader", ADMIN,
                    Map.of("expectedRevision", accounts.path("revision").asText()), 200);
            assertFalse(call(server, "GET", "/api/session", READER, null, 200).path("connectionStatusAvailable").asBoolean());
            call(server, "GET", "/api/connection-status", READER, null, 403);
        }
    }

    @Test void aSingleFeatureGrantOpensOnlyItsCorrespondingApi() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        var routes = Map.of("TASK_READ", "/api/tasks", "NODE_READ", "/api/nodes",
                "CONNECTION_READ", "/api/connection-status", "WORKSPACE_READ", "/api/query-connections",
                "CONNECTORS_READ", "/api/capabilities", "ACCOUNT_MEMBERSHIP_MANAGE", "/api/accounts",
                "AUDIT_READ", "/api/audit", "SESSION_POLICY_MANAGE", "/api/session/settings",
                "GUIDE_READ", "/api/operations/en/account-management");
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of("id", "matrix-reader", "role", "MEMBER",
                    "enabled", true, "token", READER, "expectedRevision", accounts.path("revision").asText()), 201);
            accounts = call(server, "PUT", "/api/accounts/roles/matrix-role", ADMIN,
                    Map.of("expectedRevision", accounts.path("revision").asText(), "name", "Matrix reader",
                            "grants", List.of(grant("TASK_READ", "reports")), "members", List.of()), 200);
            for (String permission : routes.keySet()) {
                var scope = permission.equals("ACCOUNT_MEMBERSHIP_MANAGE") ? grant(permission, "matrix-role") : grant(permission);
                accounts = call(server, "PUT", "/api/accounts/matrix-reader/grants", ADMIN,
                        Map.of("expectedRevision", accounts.path("revision").asText(), "grants", List.of(scope)), 200);
                for (var route : routes.entrySet()) {
                    var response = BrowserSessionsTest.request(server, "GET", route.getValue(), "Authorization", "Bearer " + READER);
                    assertEquals(route.getKey().equals(permission) ? 200 : 403, response.status,
                            () -> permission + " " + route.getValue() + " " + response.text);
                }
            }
        }
    }

    @Test void delegatedConnectionCreatorAccessIsAtomicScopedAndRevocable() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        var connection = new java.util.LinkedHashMap<String,Object>(Map.of("id", "business-db", "name", "Business",
                "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://127.0.0.1:1/app", "username", "app-user",
                "credential", "fixture-password", "roles", Map.of("SINK", Map.of())));
        String request = "create_delegated_connection";
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of("id", "creator", "role", "MEMBER",
                    "enabled", true, "token", OPERATOR, "expectedRevision", accounts.path("revision").asText()), 201);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of("id", "reader", "role", "MEMBER",
                    "enabled", true, "token", READER, "expectedRevision", accounts.path("revision").asText()), 201);
            accounts = call(server, "PUT", "/api/accounts/creator/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "grants", List.of(grant("CONNECTION_CREATE"))), 200);
            accounts = call(server, "PUT", "/api/accounts/reader/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "grants", List.of(grant("CONNECTION_READ", "business-db"))), 200);
            assertTrue(call(server, "GET", "/api/session", OPERATOR, null, 200).path("connectionCreateAvailable").asBoolean());
            assertTrue(call(server, "GET", "/api/connection-products", OPERATOR, null, 200).isArray());
            call(server, "POST", "/api/connections", READER, connection, 403);
            var invalid = new java.util.LinkedHashMap<>(connection);
            invalid.put("endpoint", connection.get("endpoint") + "?socketFactory=invalid");
            call(server, "POST", "/api/connections", OPERATOR, invalid, 400);
            var saved = call(server, "POST", "/api/connections", OPERATOR, connection, 201, request);
            assertTrue(saved.path("canRename").asBoolean());
            for (String field : List.of("credential", "creatorAccess", "username", "endpoint")) assertFalse(saved.has(field));
            assertEquals(saved, call(server, "POST", "/api/connections", OPERATOR, connection, 201, request));
            invalid = new java.util.LinkedHashMap<>(connection);
            invalid.put("name", "Different request");
            assertEquals("REQUEST_ID_REUSED", call(server, "POST", "/api/connections", OPERATOR, invalid, 409, request).path("code").asText());
            var readerView = call(server, "GET", "/api/connection-status?limit=1", READER, null, 200)
                    .path("connections").get(0);
            assertFalse(readerView.has("canRename"));
            assertFalse(readerView.has("probeRoles"));
            assertFalse(readerView.has("configurationRoles"));
            call(server, "PUT", "/api/connections/business-db/metadata", READER,
                    Map.of("name", "Denied", "expectedRevision", saved.path("metadataRevision").asText()), 403);
            call(server, "POST", "/api/v1/connections/business-db/sql", OPERATOR, Map.of("sql", "SELECT 1"), 403);
            var probe = Map.of("expectedRevision", saved.path("probeRevision").asText(), "role", "SINK");
            var observed = call(server, "POST", "/api/connections/business-db/test", OPERATOR, probe, 200);
            assertEquals("FAILED", observed.path("lastTest").path("status").asText());
            assertFalse(observed.has("endpoint"));
            call(server, "POST", "/api/connections/business-db/test", READER, probe, 403);
            call(server, "POST", "/api/connections/unowned-db/test", OPERATOR, probe, 404);
            call(server, "PUT", "/api/connections/business-db/credentials", OPERATOR, Map.of(), 403);
            call(server, "POST", "/api/connections/business-db/archive", OPERATOR, Map.of(), 403);
            var binding = call(server, "GET", "/api/connections/business-db", ADMIN, null, 200).path("revision");
            var renamed = call(server, "PUT", "/api/connections/business-db/metadata", OPERATOR,
                    Map.of("name", "Business data", "expectedRevision", saved.path("metadataRevision").asText()), 200);
            assertEquals("Business data", renamed.path("name").asText());
            call(server, "PUT", "/api/connections/business-db/metadata", OPERATOR,
                    Map.of("name", "Stale write", "expectedRevision", saved.path("metadataRevision").asText()), 409);
            assertEquals(binding, call(server, "GET", "/api/connections/business-db", ADMIN, null, 200).path("revision"));
            var patch = Map.of("expectedRevision", binding.asText(), "role", "SINK", "settings", Map.of("businessSchema", "reports"));
            call(server, "PUT", "/api/connections/business-db/role-settings", READER, patch, 403);
            call(server, "PUT", "/api/connections/unowned-db/role-settings", OPERATOR, patch, 404);
            var configured = call(server, "PUT", "/api/connections/business-db/role-settings", OPERATOR, patch, 200);
            assertEquals("reports", configured.at("/configurationRoles/SINK/businessSchema").asText());
            assertNotEquals(binding.asText(), configured.path("configurationRevision").asText());
            call(server, "POST", "/api/connections/business-db/test", OPERATOR, probe, 409);
            call(server, "PUT", "/api/accounts/creator/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "grants", List.of()), 200);
            call(server, "POST", "/api/connections", OPERATOR, connection, 403, request);
        }
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var session = call(server, "GET", "/api/session", OPERATOR, null, 200);
            assertTrue(session.path("connectionStatusAvailable").asBoolean());
            assertFalse(session.has("connectionCreateAvailable"));
            var listed = call(server, "GET", "/api/connection-status", OPERATOR, null, 200).path("connections");
            assertEquals(1, listed.size());
            assertEquals("Business data", listed.get(0).path("name").asText());
            assertEquals("reports", listed.get(0).at("/configurationRoles/SINK/businessSchema").asText());
            var probe = Map.of("expectedRevision", listed.get(0).path("probeRevision").asText(), "role", "SINK");
            call(server, "POST", "/api/connections/business-db/test", OPERATOR, probe, 200);
            var saved = call(server, "GET", "/api/connections/business-db", ADMIN, null, 200);
            call(server, "DELETE", "/api/connections/business-db/creator-access", ADMIN,
                    Map.of("expectedRevision", saved.path("revision").asText()), 200);
            assertFalse(call(server, "GET", "/api/session", OPERATOR, null, 200).has("connectionStatusAvailable"));
            call(server, "GET", "/api/connection-status", OPERATOR, null, 403);
            call(server, "POST", "/api/connections/business-db/test", OPERATOR, probe, 403);
            call(server, "PUT", "/api/connections/business-db/role-settings", OPERATOR, Map.of(), 403);
            assertEquals(1, call(server, "GET", "/api/connection-status", READER, null, 200).path("connections").size());
        }
    }

    @Test void credentialRotationRevisesTheAuthorizedConnection() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var original = call(server, "POST", "/api/connections", ADMIN, Map.of("id", "roles-db", "name", "Roles",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://localhost/app", "username", "app",
                    "credential", "original-shared-secret", "roles", Map.of("SOURCE", Map.of(), "SINK", Map.of())), 201);
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of("id", "maintainer", "role", "MEMBER",
                    "enabled", true, "token", OPERATOR, "expectedRevision", accounts.path("revision").asText()), 201);
            var path = "/api/connections/roles-db/credentials";
            var revision = original.path("revision").asText();
            String replacement = "connection-rotated-secret";
            var patch = Map.of("expectedRevision", revision, "credential", replacement);
            call(server, "PUT", path, OPERATOR, patch, 403);
            accounts = call(server, "PUT", "/api/accounts/maintainer/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(),
                    "grants", List.of(grant("CONNECTION_CREDENTIAL_ROTATE", "roles-db"))), 200);
            var visible = call(server, "GET", "/api/connection-status", OPERATOR, null, 200).path("connections").get(0);
            assertEquals(revision, visible.path("credentialRevision").asText());
            assertFalse(visible.has("endpoint"));
            assertFalse(visible.has("canRename"));
            call(server, "GET", "/api/connections/roles-db", OPERATOR, null, 403);
            call(server, "PUT", "/api/connections/other-db/credentials", OPERATOR, patch, 404);
            // A damaged encrypted record must fail closed and remain untouched on both routes.
            try (var files = Files.walk(directory)) {
                var record = files.filter(file -> file.endsWith("roles-db.connection")).findFirst().orElseThrow();
                var originalBytes = Files.readAllBytes(record);
                Files.writeString(record, "damaged");
                try {
                    for (String operation : List.of("credentials", "role-settings")) {
                        var failure = call(server, "PUT", "/api/connections/roles-db/" + operation, ADMIN, patch, 409);
                        assertEquals("CONTROL_PAYLOAD_INVALID", failure.path("code").asText());
                        assertFalse(failure.toString().contains(replacement));
                        assertEquals("damaged", Files.readString(record));
                        Files.delete(record);
                        Files.createDirectory(record);
                        try {
                            var unavailable = call(server, "PUT", "/api/connections/roles-db/" + operation, ADMIN, patch, 503);
                            assertEquals("CONTROL_STORE_UNAVAILABLE", unavailable.path("code").asText());
                        } finally {
                            Files.delete(record);
                            Files.writeString(record, "damaged");
                        }
                    }
                } finally {
                    Files.write(record, originalBytes);
                }
            }
            var updated = call(server, "PUT", path, OPERATOR, patch, 200);
            assertNotEquals(revision, updated.path("credentialRevision").asText());
            assertFalse(updated.toString().contains(replacement));
            call(server, "PUT", path, OPERATOR, patch, 409);
            var saved = call(server, "GET", "/api/connections/roles-db", ADMIN, null, 200);
            assertEquals(original.path("endpoint"), saved.path("endpoint"));
            assertTrue(saved.path("credentialConfigured").asBoolean());
            assertFalse(saved.path("roles").path("SOURCE").has("credentialOverride"));
            assertFalse(saved.path("roles").path("SINK").has("credentialOverride"));
            call(server, "PUT", "/api/accounts/maintainer/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "grants", List.of()), 200);
            call(server, "PUT", path, OPERATOR, patch, 403);
        }
    }

    @Test void scopedConnectionTestsAndRoleSettingsHaveIndependentPermissions() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            String path = "/api/connections/scoped-db";
            var original = call(server, "POST", "/api/connections", ADMIN, Map.of(
                    "id", "scoped-db", "name", "Reporting", "product", "POSTGRESQL",
                    "endpoint", "jdbc:postgresql://127.0.0.1:1/postgres", "username", "saved-user",
                    "credential", "fixture-connection-secret", "roles", Map.of("SOURCE", Map.of(), "SINK", Map.of())), 201);
            var directory = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            directory = call(server, "POST", "/api/accounts", ADMIN, Map.of("id", "maintainer", "role", "MEMBER",
                    "enabled", true, "token", OPERATOR, "expectedRevision", directory.path("revision").asText()), 201);
            String grants = "/api/accounts/maintainer/grants";
            directory = call(server, "PUT", grants, ADMIN, Map.of("expectedRevision", directory.path("revision").asText(),
                    "grants", List.of(grant("CONNECTION_CONFIGURE", "scoped-db"))), 200);
            String originalRevision = original.path("revision").asText();
            var patch = Map.of("expectedRevision", originalRevision, "role", "SINK",
                    "settings", Map.of("businessSchema", "reporting"));
            call(server, "POST", path + "/test", OPERATOR, Map.of("expectedRevision", originalRevision, "role", "SINK"), 403);
            call(server, "PUT", "/api/connections/another/role-settings", OPERATOR, patch, 404);
            call(server, "PUT", path + "/role-settings", OPERATOR, Map.of("expectedRevision", originalRevision,
                    "role", "SINK", "settings", Map.of("username", "replacement")), 400);
            var changed = call(server, "PUT", path + "/role-settings", OPERATOR, patch, 200);
            String revision = changed.path("configurationRevision").asText();
            assertNotEquals(originalRevision, revision);
            assertEquals("reporting", changed.path("configurationRoles").path("SINK").path("businessSchema").asText());
            assertFalse(changed.has("endpoint"));
            call(server, "PUT", path + "/role-settings", OPERATOR, patch, 409);

            directory = call(server, "PUT", grants, ADMIN, Map.of("expectedRevision", directory.path("revision").asText(),
                    "grants", List.of(grant("CONNECTION_TEST", "scoped-db"))), 200);
            var entries = call(server, "GET", "/api/connection-status", OPERATOR, null, 200).path("connections");
            assertEquals(1, entries.size());
            assertEquals(revision, entries.get(0).path("probeRevision").asText());
            assertFalse(entries.get(0).has("configurationRoles"));
            assertFalse(entries.get(0).has("credentialRevision"));
            call(server, "PUT", path + "/role-settings", OPERATOR, patch, 403);
            call(server, "GET", path, OPERATOR, null, 403);
            call(server, "POST", "/api/connections/another/test", OPERATOR, Map.of("expectedRevision", revision, "role", "SINK"), 404);
            call(server, "POST", path + "/test", OPERATOR, Map.of("expectedRevision", originalRevision, "role", "SINK"), 409);
            call(server, "POST", path + "/test", OPERATOR, Map.of("expectedRevision", revision), 409);
            var observed = call(server, "POST", path + "/test", OPERATOR, Map.of("expectedRevision", revision, "role", "SINK"), 200);
            assertEquals(revision, observed.path("lastTest").path("revision").asText());
            assertEquals("SINK", observed.path("lastTest").path("role").asText());
            assertFalse(observed.has("username") || observed.has("endpoint"));
            assertFalse(observed.path("lastTest").hasNonNull("serverVersion"));
            var saved = call(server, "GET", path, ADMIN, null, 200);
            assertEquals(original.path("endpoint"), saved.path("endpoint"));
            assertEquals(original.path("username"), saved.path("username"));
            assertTrue(saved.path("credentialConfigured").asBoolean());
            call(server, "PUT", grants, ADMIN, Map.of("expectedRevision", directory.path("revision").asText(), "grants", List.of()), 200);
            call(server, "POST", path + "/test", OPERATOR, Map.of("expectedRevision", revision, "role", "SINK"), 403);
        }
    }

    @Test void delegatedTaskCreationRequiresBothPinnedBindingsAndPersistsOwnerControl() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        String requestId = "create_delegated_snapshot";
        var request = new java.util.LinkedHashMap<String,Object>(Map.of("id", "delegated_snapshot",
                "sourceScope", "orders", "table", "invoice", "targetScope", "reporting"));
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of("id", "creator", "role", "MEMBER",
                    "enabled", true, "token", OPERATOR, "expectedRevision", accounts.path("revision").asText()), 201);
            var from = call(server, "POST", "/api/connections", ADMIN, Map.of("id", "orders-source", "name", "Orders",
                    "product", "MYSQL", "endpoint", "jdbc:mysql://mysql.example:3306/orders", "username", "reader",
                    "roles", Map.of("SOURCE", Map.of("database", "orders"))), 201);
            var to = call(server, "POST", "/api/connections", ADMIN, Map.of("id", "warehouse", "name", "Warehouse",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://pg.example:5432/warehouse", "username", "writer",
                    "roles", Map.of("SINK", Map.of("businessSchema", "reporting"))), 201);
            var streamTarget = call(server, "POST", "/api/connections", ADMIN, Map.of("id", "warehouse-stream", "name", "Stream",
                    "product", "POSTGRESQL", "endpoint", "jdbc:postgresql://pg.example:5432/warehouse", "username", "writer",
                    "roles", Map.of("SINK", Map.of("businessSchema", "streaming"))), 201);
            request.put("source", Map.of("id", "orders-source", "revision", from.path("revision").asText()));
            request.put("target", Map.of("id", "warehouse", "revision", to.path("revision").asText()));
            accounts = call(server, "PUT", "/api/accounts/creator/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(),
                    "grants", List.of(grant("TASK_CREATE"), grant("CONNECTION_USE", "orders-source"))), 200);
            assertTrue(call(server, "GET", "/api/session", OPERATOR, null, 200).path("delegatedTaskCreateAvailable").asBoolean());
            call(server, "POST", "/api/tasks/delegated", OPERATOR, request, 403, requestId);
            call(server, "POST", "/api/tasks", OPERATOR, Map.of("config", PlatformTest.task("unsafe")), 403);
            assertTrue(taskIds(server, OPERATOR).isEmpty());
            var choices = call(server, "GET", "/api/task-connection-options?limit=1", OPERATOR, null, 200);
            assertEquals("orders-source", choices.path("connections").path(0).path("id").asText());
            assertFalse(choices.path("connections").get(0).has("endpoint"));
            accounts = call(server, "PUT", "/api/accounts/creator/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(),
                    "grants", List.of(grant("TASK_CREATE"), grant("CONNECTION_USE", "orders-source", "warehouse", "warehouse-stream"))), 200);
            choices = call(server, "GET", "/api/task-connection-options?limit=1", OPERATOR, null, 200);
            assertEquals("orders-source", choices.path("next").asText());
            assertEquals(Model.JSON.valueToTree(List.of("SNAPSHOT_AND_INCREMENTAL", "INCREMENTAL_ONLY")),
                    choices.at("/connections/0/streamingTargets/POSTGRESQL"));
            var wrongScope = new java.util.LinkedHashMap<>(request);
            wrongScope.put("targetScope", "another_schema");
            call(server, "POST", "/api/tasks/delegated", OPERATOR, wrongScope, 400, requestId);
            wrongScope.put("targetScope", "reporting");
            wrongScope.put("target", Map.of("id", "warehouse", "revision", UUID.randomUUID().toString()));
            call(server, "POST", "/api/tasks/delegated", OPERATOR, wrongScope, 409, requestId);
            var saved = call(server, "POST", "/api/tasks/delegated", OPERATOR, request, 201, requestId);
            assertEquals("delegated_snapshot", saved.path("id").asText());
            assertTrue(saved.path("creatorAccessActive").asBoolean());
            assertEquals("delegated_snapshot", call(server, "POST", "/api/tasks/delegated", OPERATOR, request, 201, requestId).path("id").asText());
            assertEquals(List.of("delegated_snapshot"), taskIds(server, OPERATOR));
            var singleWithMode = new java.util.LinkedHashMap<>(request);
            singleWithMode.put("syncMode", "SNAPSHOT_ONLY");
            call(server, "POST", "/api/tasks/delegated", OPERATOR, singleWithMode, 201, requestId);
            var multiple = new java.util.LinkedHashMap<>(request);
            multiple.put("id", "delegated_stream");
            multiple.put("syncMode", "SNAPSHOT_AND_INCREMENTAL");
            multiple.put("tables", List.of("shipment", "return_item"));
            call(server, "POST", "/api/tasks/delegated", OPERATOR, multiple, 400);
            multiple.remove("table");
            var invalid = new java.util.LinkedHashMap<>(multiple);
            invalid.put("tables", List.of("shipment", "shipment"));
            call(server, "POST", "/api/tasks/delegated", OPERATOR, invalid, 400);
            invalid.put("tables", List.of("shipment", "*"));
            call(server, "POST", "/api/tasks/delegated", OPERATOR, invalid, 400);
            invalid.put("tables", java.util.stream.IntStream.range(0, 101).mapToObj(i -> "table_" + i).toList());
            call(server, "POST", "/api/tasks/delegated", OPERATOR, invalid, 400);
            invalid.put("tables", List.of("shipment"));
            invalid.put("syncMode", "UNKNOWN");
            call(server, "POST", "/api/tasks/delegated", OPERATOR, invalid, 400);
            assertEquals("DESTINATION_OVERLAP", call(server, "POST", "/api/tasks/delegated", OPERATOR, multiple, 409).path("code").asText());
            multiple.put("targetScope", "streaming");
            multiple.put("target", Map.of("id", "warehouse-stream", "revision", streamTarget.path("revision").asText()));
            call(server, "POST", "/api/tasks/delegated", OPERATOR, multiple, 201, "create_delegated_stream");
            call(server, "POST", "/api/tasks/delegated", OPERATOR, multiple, 201, "create_delegated_stream");
            var persisted = call(server, "GET", "/api/tasks/delegated_stream/configuration", ADMIN, null, 200).path("config");
            assertEquals(Model.JSON.valueToTree(List.of("shipment", "return_item")), persisted.at("/sourceTables/orders"));
            assertEquals("SNAPSHOT_AND_INCREMENTAL", persisted.at("/targets/0/syncMode").asText());
            multiple.put("syncMode", "INCREMENTAL_ONLY");
            assertEquals("REQUEST_ID_REUSED", call(server, "POST", "/api/tasks/delegated", OPERATOR, multiple,
                    409, "create_delegated_stream").path("code").asText());
            call(server, "GET", "/api/tasks/delegated_snapshot/configuration", OPERATOR, null, 403);
            call(server, "POST", "/api/tasks/delegated_snapshot/actions", OPERATOR, Map.of("action", "RESET"), 403);
            call(server, "GET", "/api/connection-status", OPERATOR, null, 403);
            call(server, "PUT", "/api/accounts/creator/grants", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "grants", List.of()), 200);
        }

        var workers = new PlatformTest.Workers();
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), workers);
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            assertEquals(List.of("delegated_snapshot", "delegated_stream"), taskIds(server, OPERATOR));
            call(server, "POST", "/api/tasks/delegated", OPERATOR, request, 403, requestId);
            call(server, "POST", "/api/tasks/delegated_snapshot/actions", OPERATOR, start(tasks, "delegated_snapshot"), 202);
            PlatformTest.await(() -> workers.starts.get() == 1);
            call(server, "DELETE", "/api/tasks/delegated_snapshot/creator-access", ADMIN,
                    Map.of("expectedRevision", PlatformTest.revision(tasks, "delegated_snapshot")), 200);
            call(server, "GET", "/api/tasks/delegated_snapshot", OPERATOR, null, 404);
            assertEquals(List.of("delegated_stream"), taskIds(server, OPERATOR));
            assertEquals(1, workers.active.get());
        }
    }

    private static Map<String,Object> grant(String permission, String... ids) {
        return Map.of("permission", permission, "scope", ids.length == 0 ? "ALL" : "SELECTED",
                "resourceIds", List.of(ids));
    }

    private static Map<String, String> start(TaskService tasks, String id) {
        return Map.of("action", "START", "expectedRevision", PlatformTest.revision(tasks, id));
    }

    private static List<String> taskIds(ConsoleServer server, String token) throws Exception {
        var ids = new ArrayList<String>();
        call(server, "GET", "/api/tasks", token, null, 200).path("tasks")
                .forEach(row -> ids.add(row.path("id").asText()));
        return ids.stream().sorted().toList();
    }

    private static JsonNode createMember(ConsoleServer server, JsonNode accounts, String id, String token) throws Exception {
        return call(server, "POST", "/api/accounts", ADMIN, Map.of("id", id, "role", "MEMBER",
                "enabled", true, "token", token, "expectedRevision", accounts.path("revision").asText()), 201);
    }

    private static JsonNode grant(ConsoleServer server, JsonNode accounts, String id, String permission, String task,
                                  List<String> members) throws Exception {
        return call(server, "PUT", "/api/accounts/roles/" + id, ADMIN, Map.of("name", id,
                "grants", List.of(grant("TASK_" + permission, task)), "members", members,
                "expectedRevision", accounts.path("revision").asText()), 200);
    }

    private static JsonNode call(ConsoleServer server, String method, String path, String token, Object body,
                                 int status) throws Exception {
        return call(server, method, path, token, body, status, "role_" + UUID.randomUUID().toString().replace("-", ""));
    }

    private static JsonNode call(ConsoleServer server, String method, String path, String token, Object body,
                                 int status, String requestId) throws Exception {
        var response = BrowserSessionsTest.requestJson(server, method, path, body, "Authorization", "Bearer " + token,
                "X-Request-ID", requestId);
        assertEquals(status, response.status, response.text);
        return Model.JSON.readTree(response.text);
    }
}

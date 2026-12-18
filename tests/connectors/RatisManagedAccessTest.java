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
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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
    void tenantMembershipUsesTheSamePasswordSessionAcrossThreeNodes() throws Exception {
        Map<String,Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        try (var one = new Entry(config("a",peers)); var two = new Entry(config("b",peers));
             var three = new Entry(config("c",peers))) {
            one.server.start(); two.server.start(); three.server.start();
            ready(one,two,three);
            assertEquals(201,send(one,"/api/setup",enrollment("admin",SETUP),null,null).statusCode());
            var session = login(one,"admin",SECRET);
            var revision = json(send(two,"/api/platform/tenants",null,session,null)).path("revision").asText();
            var body = Map.of("expectedRevision",revision,"name","North","status","ACTIVE",
                    "loginMethods",java.util.List.of("PASSWORD"),"members",Map.of("admin",java.util.List.of("TENANT_ADMIN")));
            var saved = taskRoleMutation(two,session,"PUT","/api/platform/tenants/north","tenant_north_save",body);
            assertEquals(200,saved.statusCode(),saved.body());
            var view = json(send(three,"/api/session/tenants",null,session,null));
            assertEquals("north",view.at("/tenants/0/id").asText(),view.toString());
            assertEquals(409,taskRoleMutation(one,session,"PUT","/api/platform/tenants/south",
                    "tenant_south_stale",body).statusCode());
            assertEquals("north",json(send(one,"/api/session",null,session,null)).at("/managedTenants/0/id").asText());
            String settings = "/api/tenants/north/settings";
            String selection = "/api/session/tenants/north";
            String before = json(send(one,selection,null,session,null)).required("revision").asText();
            assertEquals(before,json(send(two,selection,null,session,null)).required("revision").asText());
            var edit = new java.util.LinkedHashMap<String,Object>(body);
            edit.put("expectedRevision",view.path("revision").asText());
            edit.put("name","North team");
            var update = taskRoleMutation(three,session,"PUT",settings,"tenant_edit_ratis",edit);
            assertEquals(200,update.statusCode(),update.body());
            assertEquals(2,json(update).size());
            assertEquals("North team",json(send(two,settings,null,session,null)).at("/tenant/name").asText());
            assertNotEquals(before,json(send(one,selection,null,session,null)).required("revision").asText());
            assertTrue(json(taskRoleMutation(one,session,"PUT",settings,"tenant_edit_ratis",edit)).path("replayed").asBoolean());
        }
    }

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
            var retained = send(one, "/api/session", null, initial, null);
            assertEquals(200, retained.statusCode(), retained.body());
            assertEquals(initial.csrf(), json(retained).path("csrfToken").asText());
            var viewer = client.send(HttpRequest.newBuilder(URI.create(two.origin()+"/api/session"))
                    .header("Authorization","Bearer "+VIEWER).GET().build(),HttpResponse.BodyHandlers.ofString());
            assertEquals("orders",json(viewer).path("taskScope").get(0).asText());
            assertEquals("c",json(viewer).path("nodeScope").get(0).asText());
            var forbidden = client.send(HttpRequest.newBuilder(URI.create(three.origin()+"/api/accounts"))
                    .header("Authorization","Bearer "+VIEWER).GET().build(),HttpResponse.BodyHandlers.ofString());
            assertEquals(403,forbidden.statusCode());

            // The account form omits nodeIds. Updating a limited user must retain its original boundary.
            var savedViewer = taskRoleMutation(two, initial, "PUT", "/api/accounts/viewer", "edit_limited_viewer",
                    Map.of("expectedRevision", json(send(one, "/api/accounts", null, initial, null)).required("revision").asText(),
                            "enabled", true, "role", "VIEWER", "displayName", "Limited viewer", "taskIds", List.of("orders")));
            assertEquals(200, savedViewer.statusCode(), savedViewer.body());
            var limited = client.send(HttpRequest.newBuilder(URI.create(one.origin()+"/api/session"))
                    .header("Authorization","Bearer "+VIEWER).GET().build(), HttpResponse.BodyHandlers.ofString());
            var preserved = json(limited).required("nodeScope");
            assertEquals(1, preserved.size());
            assertEquals("c", preserved.required(0).asText());

            String memberToken = "new-shared-member-" + java.util.UUID.randomUUID();
            var member = send(one, "/api/accounts", Map.of("id", "shared-member", "role", "MEMBER", "enabled", true,
                    "token", memberToken, "expectedRevision", json(send(two, "/api/accounts", null, initial, null))
                            .required("revision").asText()), initial, "create_shared_member");
            assertEquals(201, member.statusCode(), member.body());
            for (var entry : List.of(one, two, three)) {
                var identity = client.send(HttpRequest.newBuilder(URI.create(entry.origin()+"/api/session"))
                        .header("Authorization","Bearer "+memberToken).GET().build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, identity.statusCode(), identity.body());
                assertTrue(json(identity).required("nodeScope").isNull());
                assertFalse(identity.body().contains("NODE_RUNTIME_MANAGE"));
            }

            Session admin = initial;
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

    @Test
    void namedTaskRoleGrantsAndRevocationFollowTheReplicatedDirectory() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        String administrator = "admin-task-roles";
        try (var one = new Entry(config("a", peers)); var two = new Entry(config("b", peers));
             var three = new Entry(config("c", peers))) {
            one.server.start(); two.server.start(); three.server.start();
            ready(one, two, three);
            var enrolled = send(one, "/api/setup", enrollment(administrator, SETUP), null, null);
            assertEquals(201, enrolled.statusCode(), enrolled.body());
            var admin = login(one, administrator, SECRET);
            int serverId = 910001;
            for (String id : List.of("orders", "reports", "outside_node")) {
                var task = PlatformTest.task(id);
                task.source.serverId = serverId++;
                task.targets.getFirst().url = "jdbc:postgresql://example.test/" + id;
                String requestId = "task_role_fixture_" + id;
                String owner = id.equals("outside_node") ? "b" : "c";
                var creation = send(one, "/api/tasks", Map.of("config", task, "ownerNodeId", owner), admin, requestId);
                assertEquals(202, creation.statusCode(), creation.body());
                awaitTaskCommand(two, id, requestId, admin);
            }
            var directory = json(send(one, "/api/accounts", null, admin, null));
            var created = send(two, "/api/accounts", Map.of("id", "task-member", "role", "MEMBER",
                    "enabled", true, "token", VIEWER, "nodeIds", List.of("c"),
                    "expectedRevision", directory.path("revision").asText()), admin, "task_role_create_member");
            assertEquals(201, created.statusCode(), created.body());
            var password = send(three, "/api/accounts/task-member/password", Map.of("password", NEXT,
                    "expectedRevision", json(created).path("revision").asText()), login(one, administrator, SECRET),
                    "task_role_set_member_password");
            assertEquals(200, password.statusCode(), password.body());
            String role = "/api/accounts/roles/orders";
            var updated = taskRoleMutation(two, login(one, administrator, SECRET), "PUT", role, "task_role_create_orders",
                    Map.of("expectedRevision", json(password).path("revision").asText(), "name", "Orders operators", "grants", List.of(Map.of("permission", "TASK_CONTROL", "scope", "SELECTED",
                                    "resourceIds", List.of("orders", "outside_node"))), "members", List.of("task-member")));
            assertEquals(200, updated.statusCode(), updated.body());
            var readable = taskRoleMutation(one, login(two, administrator, SECRET), "PUT", "/api/accounts/roles/reports",
                    "task_role_create_reports", Map.of("expectedRevision", json(updated).path("revision").asText(),
                            "name", "Reports readers", "grants", List.of(Map.of("permission", "TASK_READ", "scope", "SELECTED",
                                    "resourceIds", List.of("reports"))), "members", List.of("task-member")));
            assertEquals(200, readable.statusCode(), readable.body());

            var member = login(three, "task-member", NEXT);
            var session = json(send(one, "/api/session", null, member, null));
            assertEquals(Model.JSON.valueToTree(List.of("orders", "outside_node", "reports")), session.path("taskScope"));
            assertEquals(Model.JSON.valueToTree(List.of("orders", "outside_node")), session.path("taskControlIds"));
            assertEquals(Model.JSON.valueToTree(List.of("c")), session.path("nodeScope"));
            assertEquals(403, send(two, "/api/nodes", null, member, null).statusCode());
            var catalog = send(two, "/api/cluster/tasks", null, member, null);
            assertEquals(200, catalog.statusCode(), catalog.body());
            assertEquals(2, json(catalog).path("tasks").size(), catalog.body());
            assertFalse(catalog.body().contains("outside_node"));
            assertEquals(404, send(one, "/api/tasks/outside_node", null, member, null).statusCode());
            var outsideStart = send(one, "/api/tasks/outside_node/actions",
                    Map.of("action", "START", "expectedRevision", PlatformTest.revision(two.tasks, "outside_node")),
                    member, "task_role_reject_start_outside");
            assertEquals(404, outsideStart.statusCode(), outsideStart.body());
            var readOnlyStart = send(one, "/api/tasks/reports/actions",
                    Map.of("action", "START", "expectedRevision", PlatformTest.revision(three.tasks, "reports")),
                    member, "task_role_reject_start_reports");
            assertEquals(403, readOnlyStart.statusCode(), readOnlyStart.body());
            String startId = "task_role_start_orders";
            var start = send(two, "/api/tasks/orders/actions",
                    Map.of("action", "START", "expectedRevision", PlatformTest.revision(three.tasks, "orders")), member, startId);
            assertEquals(202, start.statusCode(), start.body());
            awaitTaskCommand(one, "orders", startId, member);

            var revoked = taskRoleMutation(three, login(one, administrator, SECRET), "DELETE", role,
                    "task_role_remove_orders", Map.of("expectedRevision", json(readable).path("revision").asText()));
            assertEquals(200, revoked.statusCode(), revoked.body());
            assertEquals(409, send(two, "/api/cluster/tasks", null, member, null).statusCode());
            var refreshed = refreshSession(three, member);
            assertEquals(401, send(two, "/api/session", null, member, null).statusCode());
            var after = json(refreshed);
            assertEquals(Model.JSON.valueToTree(List.of("reports")), after.path("taskScope"));
            assertEquals(Model.JSON.valueToTree(List.of("TASK_READ")), after.path("permissions"));

            String featureRole = "/api/accounts/roles/shift";
            var feature = taskRoleMutation(two, login(one, administrator, SECRET), "PUT", featureRole,
                    "feature_role_create_shift", Map.of("expectedRevision", json(revoked).path("revision").asText(),
                            "name", "Shift", "members", List.of("task-member"), "grants", List.of(
                                    Map.of("permission", "NODE_READ", "scope", "ALL", "resourceIds", List.of()),
                                    Map.of("permission", "TASK_CONTROL", "scope", "SELECTED", "resourceIds", List.of("orders")))));
            assertEquals(200, feature.statusCode(), feature.body());
            var scoped = login(three, "task-member", NEXT);
            var authorizedNodes = send(one, "/api/nodes?limit=1", null, scoped, null);
            assertEquals(200, authorizedNodes.statusCode(), authorizedNodes.body());
            var visibleNodes = json(authorizedNodes);
            assertEquals(1, visibleNodes.path("nodes").size());
            assertEquals("c", visibleNodes.path("nodes").get(0).path("id").asText());
            assertFalse(visibleNodes.path("nodes").get(0).has("tasks"));
            assertTrue(visibleNodes.path("next").isNull());
            assertEquals(403, send(one, "/api/nodes/c/settings", null, scoped, null).statusCode());
            String stopId = "feature_role_stop_orders";
            var stop = send(one, "/api/tasks/orders/actions",
                    Map.of("action", "STOP", "expectedRevision", PlatformTest.revision(three.tasks, "orders")), scoped, stopId);
            assertEquals(202, stop.statusCode(), stop.body());
            awaitTaskCommand(two, "orders", stopId, scoped);
            var removed = taskRoleMutation(three, login(two, administrator, SECRET), "DELETE", featureRole,
                    "feature_role_remove_shift", Map.of("expectedRevision", json(feature).path("revision").asText()));
            assertEquals(200, removed.statusCode(), removed.body());
            assertEquals(409, send(one, "/api/nodes", null, scoped, null).statusCode());
            var renewed = refreshSession(three, scoped);
            assertEquals(401, send(one, "/api/session", null, scoped, null).statusCode());
            var activeMember = new Session(renewed.headers().firstValue("Set-Cookie").orElseThrow().split(";", 2)[0],
                    json(renewed).path("csrfToken").asText());
            assertEquals(403, send(one, "/api/nodes", null, activeMember, null).statusCode());

        }
    }

    @Test
    void delegatedAuditDetailIsAuthorizedAgainAtTheExecutionNode() throws Exception {
        Map<String, Integer> peers;
        try (var a = socket(); var b = socket(); var c = socket()) {
            peers = Map.of("a", a.getLocalPort(), "b", b.getLocalPort(), "c", c.getLocalPort());
        }
        String administrator = "audit-admin";
        String auditor = "sql-reviewer";
        String password = "isolated-h2-audit-password";
        try (var ignored = java.sql.DriverManager.getConnection("jdbc:h2:" + home.resolve("auditdb"), "sa", password)) {
            assertFalse(ignored.isClosed());
        }
        var database = org.h2.tools.Server.createTcpServer("-tcpPort", "0", "-baseDir", home.toString()).start();
        try (var one = new Entry(config("a", peers)); var two = new Entry(config("b", peers));
             var three = new Entry(config("c", peers))) {
            one.server.start(); two.server.start(); three.server.start();
            ready(one, two, three);
            var setup = send(one, "/api/setup", enrollment(administrator, SETUP), null, null);
            assertEquals(201, setup.statusCode(), setup.body());
            var admin = login(three, administrator, SECRET);
            String connectionId = "governed-audit-fixture";
            var saved = send(two, "/api/connections", Map.of("id", connectionId, "name", "Audit fixture",
                    "product", "H2_DATABASE", "endpoint", "jdbc:h2:tcp://127.0.0.1:" + database.getPort() + "/auditdb",
                    "username", "sa", "credential", password, "roles", Map.of("SOURCE", Map.of())),
                    admin, "governed_audit_connection");
            assertEquals(201, saved.statusCode(), saved.body());
            String statement = "SELECT 'audited private row' AS NOTE";
            var executed = send(two, "/api/v1/connections/" + connectionId + "/sql", Map.of(
                    "revision", json(saved).path("revision").asText(), "role", "SOURCE", "limit", 10, "sql", statement),
                    admin, "governed_audit_query");
            assertEquals(200, executed.statusCode(), executed.body());

            var accounts = json(send(one, "/api/accounts", null, admin, null));
            var created = send(two, "/api/accounts", Map.of("id", auditor, "role", "AUDITOR", "enabled", true,
                    "token", VIEWER, "expectedRevision", accounts.path("revision").asText()), admin, "governed_audit_user");
            assertEquals(201, created.statusCode(), created.body());
            var tokenHeaders = new String[]{"Authorization", "Bearer " + VIEWER};
            String audit = "/api/cluster/audit?connection=" + connectionId + "&type=SQL_EXECUTION";
            PlatformTest.await(() -> {
                var page = BrowserSessionsTest.request(one.server, "GET", audit, tokenHeaders);
                return page.status == 200 && Model.JSON.readTree(page.text).path("events").size() == 1;
            });
            var summary = BrowserSessionsTest.request(one.server, "GET", audit, tokenHeaders);
            assertEquals(200, summary.status, summary.text);
            assertFalse(summary.text.contains("audited private row"));
            var event = Model.JSON.readTree(summary.text).at("/events/0");
            assertEquals("b", event.path("originNodeId").asText());
            String detail = "/api/cluster/audit/sql-details/" + event.path("sequence").asLong();
            assertEquals(403, BrowserSessionsTest.request(one.server, "GET", detail, tokenHeaders).status);

            var grant = Map.of("permission", "AUDIT_DETAIL_READ", "scope", "ALL", "resourceIds", List.of());
            String rolePath = "/api/accounts/roles/audit-details";
            var role = taskRoleMutation(three, login(one, administrator, SECRET), "PUT", rolePath,
                    "governed_audit_role", Map.of("expectedRevision", json(created).path("revision").asText(),
                            "name", "Original SQL", "grants", List.of(grant), "members", List.of()));
            assertEquals(200, role.statusCode(), role.body());
            String membershipPath = "/api/accounts/" + auditor + "/memberships";
            var membership = taskRoleMutation(one, login(three, administrator, SECRET), "PUT", membershipPath,
                    "governed_audit_membership", Map.of("expectedRevision", json(role).path("revision").asText(),
                            "roleIds", List.of("audit-details")));
            assertEquals(200, membership.statusCode(), membership.body());

            for (var controller : List.of(one, two, three)) {
                var original = BrowserSessionsTest.request(controller.server, "GET", detail, tokenHeaders);
                assertEquals(200, original.status, original.text);
                assertEquals(statement, Model.JSON.readTree(original.text).path("statement").asText());
                assertEquals("audited private row", Model.JSON.readTree(original.text).at("/results/0/rows/0/0").asText());
                assertEquals(403, BrowserSessionsTest.request(controller.server, "GET", "/api/accounts", tokenHeaders).status);
            }
            var revoked = taskRoleMutation(three, login(one, administrator, SECRET), "PUT", membershipPath,
                    "governed_audit_membership_revoke", Map.of("expectedRevision", json(membership).path("revision").asText(),
                            "roleIds", List.of()));
            assertEquals(200, revoked.statusCode(), revoked.body());
            assertEquals(403, BrowserSessionsTest.request(one.server, "GET", detail, tokenHeaders).status);
            assertEquals(200, BrowserSessionsTest.request(two.server, "GET", audit, tokenHeaders).status);
        } finally {
            database.stop();
        }
    }

    private void awaitTaskCommand(Entry entry, String task, String request, Session session) throws Exception {
        String route = "/api/tasks/" + task + "/control-commands/" + request;
        PlatformTest.await(() -> {
            var reply = send(entry, route, null, session, null);
            assertEquals(200, reply.statusCode(), reply.body());
            String phase = json(reply).path("phase").asText();
            assertFalse(phase.equals("REJECTED") || phase.equals("UNKNOWN"), reply.body());
            return phase.equals("SUCCEEDED");
        });
    }

    private HttpResponse<String> taskRoleMutation(Entry entry, Session session, String method, String path,
                                                  String id, Object body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(entry.origin() + path)).timeout(Duration.ofSeconds(15))
                .header("Origin", PUBLIC_ORIGIN).header("Content-Type", "application/json")
                .header("Cookie", session.cookie()).header("X-CSRF-Token", session.csrf())
                .header("X-Request-ID", id)
                .method(method, HttpRequest.BodyPublishers.ofString(Model.JSON.writeValueAsString(body))).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private void ready(Entry first, Entry second, Entry third) throws Exception {
        PlatformTest.await(() -> send(first, "/readyz", null, null, null).statusCode() == 200
                && send(second, "/readyz", null, null, null).statusCode() == 200
                && send(third, "/readyz", null, null, null).statusCode() == 200);
    }

    private HttpResponse<String> refreshSession(Entry entry, Session session) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(entry.origin() + "/api/session")).timeout(Duration.ofSeconds(15))
                .header("Cookie", session.cookie()).header("X-Rivomesh-Session-Refresh", "1").GET().build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response.body());
        assertTrue(response.headers().firstValue("Set-Cookie").isPresent());
        assertNotEquals(session.csrf(), json(response).path("csrfToken").asText());
        return response;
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

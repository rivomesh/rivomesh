package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class PlatformAuditTest {
    @TempDir Path directory;
    PlatformConfig config(){PlatformConfig c=new PlatformConfig();c.port=0;c.authToken=PlatformTest.TOKEN;c.pollMillis=100;c.tasksDirectory=directory.resolve("tasks").toString();c.dataDirectory=directory.resolve("data").toString();return c;}
    @Test void platformTimelineSurvivesRetentionAndReopen() throws Exception {
        var scope = new AuditProjection(null,null,"admin",null,null);
        try (var store = new AuditStore(directory, 3)) {
            for (String action : List.of("GET_PLATFORM_TENANTS","ACCOUNT_TENANT_SAVE","GET_TASKS","POST_OIDC_SETTINGS")) {
                var event = new AuditStore.Event();
                event.kind = action.startsWith("ACCOUNT_") ? "ACCOUNT_COMMITTED" : "HTTP_END";
                event.action = action;
                event.httpStatus = 200;
                store.append(event);
            }
            var first = store.auditTimeline(null,1,Map.of(),scope);
            assertTrue(first.get("events").toString().contains("POST_OIDC_SETTINGS"));
            assertNotNull(first.get("next"));
            var second = store.auditTimeline((String) first.get("next"),1,Map.of(),scope);
            assertTrue(second.get("events").toString().contains("ACCOUNT_TENANT_SAVE"));
            assertNull(second.get("next"));
        }
        try (var store = new AuditStore(directory, 3)) {
            assertEquals(2, ((List<?>) store.auditTimeline(null,10,Map.of(),scope).get("events")).size());
            assertEquals(3, ((List<?>) store.auditTimeline(null,10,Map.of()).get("events")).size());
        }
    }

    @Test void authenticationDenialsAndConfigReadsAreAuditedWithoutSecrets()throws Exception{
        PlatformConfig c=config();String viewer="audit-viewer-private-token-at-least24";c.users.add(PlatformTest.user("reader",PlatformConfig.Role.VIEWER,viewer));
        try(TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers());ConsoleServer server=new ConsoleServer(c,service)){
            service.create(Model.JSON.writeValueAsString(PlatformTest.task("audit_task")),"create_audit_task");server.start();String base="http://127.0.0.1:"+server.port();
            assertEquals(401,PlatformTest.http(base,"/api/session","invalid-private-token",null,null).status);
            assertEquals(403,PlatformTest.http(base,"/api/tasks",viewer,"not-json-secret-body","private-request-header").status);
            assertEquals(403,PlatformTest.http(base,"/api/audit",viewer,null,null).status);
            assertEquals(403,PlatformTest.http(base,"/api/tasks/audit_task/configuration",viewer,null,null).status);
            assertEquals(200,PlatformTest.http(base,"/api/tasks/audit_task/configuration",PlatformTest.TOKEN,null,null).status);
            assertEquals(404,PlatformTest.http(base,"/api/unknown-private-path?secret=unknown-private-query",PlatformTest.TOKEN,null,null).status);
            assertEquals(400,PlatformTest.http(base,"/api/audit?after=1&after=2",PlatformTest.TOKEN,null,null).status);
            PlatformTest.Response exported=PlatformTest.http(base,"/api/audit/export?limit=100",PlatformTest.TOKEN,null,null);assertEquals(200,exported.status);
            String text=Model.JSON.writeValueAsString(service.auditPage(0,0,1000));
            for(String secret:Arrays.asList(viewer,PlatformTest.TOKEN,"invalid-private-token","not-json-secret-body","private-request-header","source-secret","target-secret","url-secret","unknown-private-path","unknown-private-query"))assertFalse(text.contains(secret),secret);
            assertTrue(text.contains("UNAUTHORIZED"));assertTrue(text.contains("FORBIDDEN"));assertTrue(text.contains("reader"));assertTrue(text.contains("GET_CONFIGURATION"));assertTrue(text.contains("GET_AUDIT_EXPORT"));assertTrue(text.contains(AuditStore.hash("private-request-header")));
        }
    }
    @Test void managedAuditorCanReadAndExportSummariesButCannotReadSqlDetailsOrOtherResources() throws Exception {
        var config = config();
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.secureCookie = false;
        String auditor = "fixture-managed-auditor-token-at-least-32";
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, service)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            var accounts = auditJson(base, "/api/accounts");
            var created = BrowserSessionsTest.requestJson(server, "POST", "/api/accounts", Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "id", "audit-reviewer",
                    "role", "AUDITOR", "enabled", true, "token", auditor),
                    "Authorization", "Bearer " + PlatformTest.TOKEN, "X-Request-ID", "create_auditor_role");
            assertEquals(201, created.status, created.text);

            String sql = "SELECT 'restricted-original-sql'";
            var admin = service.authenticate("Bearer " + PlatformTest.TOKEN);
            var begin = service.auditBegin("EXECUTE_NATIVE_SQL", null, admin, "127.0.0.1", null, "review-connection");
            begin.sql = WorkspaceSqlAudit.start(sql, "fixture-revision", "local", "SOURCE")
                    .finished("EXECUTED", 5, 1L, null, false, null);
            begin.operationHash = AuditStore.hash("auditor-history-scope");
            service.auditComplete(begin, 200, null, WorkspaceSqlDetail.statementOnly(sql));

            var browser = BrowserSessionsTest.login(server, auditor);
            assertEquals(200, browser.status, browser.text);
            var signedIn = Model.JSON.readTree(browser.text);
            assertEquals(Model.JSON.valueToTree(List.of("AUDIT_READ")), signedIn.path("permissions"));
            String query = "/api/audit?order=desc&type=SQL_EXECUTION&connection=review-connection";
            var overview = BrowserSessionsTest.request(server, "GET", query, "Cookie", browser.cookie());
            assertEquals(200, overview.status, overview.text);
            var rows = Model.JSON.readTree(overview.text).path("events");
            assertEquals(1, rows.size());
            assertEquals("SELECT ?", rows.get(0).path("sql").path("statement").asText());
            assertFalse(overview.text.contains("restricted-original-sql"));
            var proof = BrowserSessionsTest.request(server, "GET", "/api/audit/export?limit=100", "Cookie", browser.cookie());
            assertEquals(200, proof.status, proof.text);
            assertTrue(Model.JSON.readTree(proof.text).hasNonNull("throughHash"));
            assertFalse(proof.text.contains("restricted-original-sql"));

            String detail = "/api/audit/sql-details/" + rows.get(0).path("id").asText();
            assertEquals(sql, auditJson(base, detail).path("statement").asText());
            for (String path : List.of(detail, "/api/cluster/audit/sql-details/1", "/api/tasks", "/api/v1/tasks",
                    "/api/cluster/tasks", "/api/nodes", "/api/connections", "/api/connection-status", "/api/query-connections",
                    "/api/connections/review-connection/query-profile", "/api/accounts", "/api/capabilities",
                    "/api/session/settings", "/api/oidc/settings")) {
                assertEquals(403, BrowserSessionsTest.request(server, "GET", path, "Cookie", browser.cookie()).status, path);
            }
            for (String path : List.of("/api/tasks/review/actions", "/api/connections/review-connection/query",
                    "/api/v1/connections/review-connection/sql", "/api/accounts")) {
                var response = BrowserSessionsTest.requestJson(server, "POST", path, Map.of(), "Authorization", "Bearer " + auditor);
                assertEquals(403, response.status, path);
            }
            var detailGrant = BrowserSessionsTest.requestJson(server, "PUT", "/api/accounts/audit-reviewer/grants", Map.of(
                    "expectedRevision", Model.JSON.readTree(created.text).path("revision").asText(),
                    "grants", List.of(Map.of("permission", "AUDIT_DETAIL_READ", "scope", "ALL", "resourceIds", List.of()))),
                    "Authorization", "Bearer " + PlatformTest.TOKEN, "X-Request-ID", "grant_original_sql");
            assertEquals(200, detailGrant.status, detailGrant.text);
            assertEquals(409, BrowserSessionsTest.request(server, "GET", detail, "Cookie", browser.cookie()).status);
            var updatedSession = BrowserSessionsTest.request(server, "GET", "/api/session", "Cookie", browser.cookie(),
                    "X-Rivomesh-Session-Refresh", "1");
            assertEquals(200, updatedSession.status, updatedSession.text);
            assertEquals(Model.JSON.valueToTree(List.of("AUDIT_READ", "AUDIT_DETAIL_READ")),
                    Model.JSON.readTree(updatedSession.text).path("permissions"));
            var original = BrowserSessionsTest.request(server, "GET", detail, "Cookie", updatedSession.cookie());
            assertEquals(200, original.status, original.text);
            assertEquals(sql, Model.JSON.readTree(original.text).path("statement").asText());
            assertEquals(403, PlatformTest.http(base, "/api/accounts", auditor, null, null).status);

            var changed = BrowserSessionsTest.requestJson(server, "PUT", "/api/accounts/audit-reviewer", Map.of(
                    "expectedRevision", Model.JSON.readTree(detailGrant.text).path("revision").asText(),
                    "role", "VIEWER", "enabled", true, "taskIds", List.of()),
                    "Authorization", "Bearer " + PlatformTest.TOKEN, "X-Request-ID", "revoke_auditor_role");
            assertEquals(200, changed.status, changed.text);
            assertEquals(409, BrowserSessionsTest.request(server, "GET", query, "Cookie", updatedSession.cookie()).status);
            var reducedSession = BrowserSessionsTest.request(server, "GET", "/api/session", "Cookie", updatedSession.cookie(),
                    "X-Rivomesh-Session-Refresh", "1");
            assertEquals(200, reducedSession.status, reducedSession.text);
            assertEquals(403, BrowserSessionsTest.request(server, "GET", query, "Cookie", reducedSession.cookie()).status);
            assertEquals(403, PlatformTest.http(base, query, auditor, null, null).status);
            assertEquals(403, PlatformTest.http(base, detail, auditor, null, null).status);
            assertEquals(403, BrowserSessionsTest.request(server, "GET", detail, "Cookie", reducedSession.cookie()).status);
        }
    }

    @Test void filtersScannedEventsAndKeepsTheContinuousProofExport() throws Exception {
        PlatformConfig c=config();
        try (TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers());
             ConsoleServer server=new ConsoleServer(c,service)) {
            server.start();
            String base="http://127.0.0.1:"+server.port();
            var event=new AuditStore.Event();
            event.kind="SQL_TEST";
            event.actorId="alice";
            event.action="EXECUTE_NATIVE_SQL";
            event.status="RESPONSE_PREPARED";
            event.subjectId="saved-orders";
            event.nodeId="node-a";
            event.clientRequestHash=AuditStore.hash("original-request");
            event.sql=WorkspaceSqlAudit.start("SELECT * FROM orders WHERE key = 'private-value'",
                    "revision-1","node-a","SOURCE").finished("EXECUTED",14,2L,null,false,null);
            service.appendAudit(event);

            String filters="actor=alice&node=node-a&connection=saved-orders&action=EXECUTE_NATIVE_SQL&request=original-request";
            var filtered=PlatformTest.http(base,"/api/audit?"+filters,PlatformTest.TOKEN,null,null);
            assertEquals(200,filtered.status);
            var report=Model.JSON.readTree(filtered.text);
            assertTrue(report.path("filtered").asBoolean());
            assertEquals(1,report.path("events").size());
            assertEquals(2,report.path("events").get(0).path("sql").path("returnedRows").asLong());
            assertFalse(report.has("previousHash"));
            assertFalse(filtered.text.contains("private-value"));
            assertEquals(400,PlatformTest.http(base,"/api/audit/export?actor=alice",PlatformTest.TOKEN,null,null).status);
            var exported=PlatformTest.http(base,"/api/audit/export?limit=100",PlatformTest.TOKEN,null,null);
            assertEquals(200,exported.status);
            assertTrue(Model.JSON.readTree(exported.text).has("previousHash"));
        }
    }

    @Test void auditViewsAddActorDisplayNamesWithoutChangingTheChainExport() throws Exception {
        PlatformConfig config = config();
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, service)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            appendTimed(service, Instant.now().toString(), "legacy-admin", "display-name-event");
            for (String query : List.of("?action=AUDIT_ORDER_TEST", "?order=desc&action=AUDIT_ORDER_TEST")) {
                var row = auditJson(base, "/api/audit" + query).path("events").get(0);
                assertEquals("legacy-admin", row.path("actorId").asText());
                assertEquals("admin", row.path("actorDisplayName").asText());
            }
            var exported = auditJson(base, "/api/audit/export?limit=100");
            assertTrue(exported.has("previousHash"));
            assertFalse(exported.toString().contains("actorDisplayName"));
        }
    }

    @Test void preservesHistoricalActorNamesAndDerivesAuthorizationChangesFromCommittedGrants() throws Exception {
        var config = config();
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        String memberToken = "member-private-audit-token-at-least-32";
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, service)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            var member = auditAccountMutation(server, base, "POST", "/api/accounts", Map.of(
                    "id", "history-member", "displayName", "原值班员", "role", "MEMBER",
                    "enabled", true, "token", memberToken));
            assertEquals("history-member", member.path("subjectId").asText());
            var before = service.auditBegin("HISTORICAL_NAME_TEST", null, service.authenticate("Bearer " + memberToken),
                    "127.0.0.1", "actor_name_before");
            auditAccountMutation(server, base, "PUT", "/api/accounts/history-member", Map.of(
                    "displayName", "新值班员", "role", "MEMBER", "enabled", true));
            service.auditComplete(before, 200, null);

            var next = service.auditBegin("HISTORICAL_NAME_TEST", null, service.authenticate("Bearer " + memberToken),
                    "127.0.0.1", "actor_name_after");
            service.auditComplete(next, 200, null);
            var grant = Map.of("permission", "WORKSPACE_READ", "scope", "SELECTED", "resourceIds", List.of("orders"));
            auditAccountMutation(server, base, "PUT", "/api/accounts/history-member/grants", Map.of("grants", List.of(grant)));
            auditAccountMutation(server, base, "PUT", "/api/accounts/roles/report-viewers", Map.of(
                    "name", "报告查看者", "grants", List.of(grant), "members", List.of()));
            auditAccountMutation(server, base, "PUT", "/api/accounts/history-member/memberships",
                    Map.of("roleIds", List.of("report-viewers")));

            String historical = java.net.URLEncoder.encode("原值班", java.nio.charset.StandardCharsets.UTF_8);
            var matches = auditJson(base, "/api/audit?order=desc&type=OPERATION&action=HISTORICAL_NAME_TEST&actorName=" + historical);
            var row = matches.at("/events/0");
            assertEquals(1, matches.path("events").size());
            assertEquals("history-member", row.path("actorId").asText());
            assertEquals("原值班员", row.path("actorDisplayName").asText());
            assertEquals("EVENT", row.path("actorNameSource").asText());
            var all = auditJson(base, "/api/audit?order=desc&type=OPERATION&action=HISTORICAL_NAME_TEST&actor=history-member");
            assertEquals("新值班员", all.at("/events/0/actorDisplayName").asText());
            assertEquals("原值班员", all.at("/events/1/actorDisplayName").asText());
            var direct = auditJson(base, "/api/audit?order=desc&action=ACCOUNT_DIRECT_GRANTS_SAVE").at("/events/0");
            assertEquals("DIRECT", direct.at("/authorizationChange/source").asText());
            assertEquals("NONE", direct.at("/authorizationChange/grantScopes/WORKSPACE_READ/before/scope").asText());
            assertEquals("orders", direct.at("/authorizationChange/grantScopes/WORKSPACE_READ/after/resources/ids/0").asText());
            var role = auditJson(base, "/api/audit?order=desc&action=ACCOUNT_ROLE_SAVE").at("/events/0");
            assertEquals("ROLE", role.at("/authorizationChange/source").asText());
            assertEquals("报告查看者", role.at("/authorizationChange/roleName").asText());
            var membership = auditJson(base, "/api/audit?order=desc&action=ACCOUNT_MEMBERSHIPS_SAVE").at("/events/0");
            assertEquals("report-viewers", membership.at("/authorizationChange/roles/added/ids/0").asText());

            var exported = auditJson(base, "/api/audit/export?limit=100");
            assertFalse(exported.toString().contains(memberToken));
            String previousHash = exported.path("previousHash").asText();
            for (var event : exported.path("events")) {
                var payload = (com.fasterxml.jackson.databind.node.ObjectNode) event.deepCopy();
                String hash = payload.remove("hash").asText();
                assertEquals(previousHash, payload.remove("previousHash").asText());
                assertEquals(hash, AuditStore.chain(payload.path("sequence").asLong(), previousHash, payload.toString()));
                previousHash = hash;
            }
            assertEquals(exported.path("throughHash").asText(), previousHash);
        }
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers())) {
            var rows = service.auditTimeline(null, 10, Map.of("actor", "history-member", "type", "OPERATION"));
            var raw = Model.JSON.valueToTree(rows).at("/events/1/migrationAnchor/eventContext/actorNameAtEvent");
            assertEquals("原值班员", raw.asText());
        }
    }

    private static com.fasterxml.jackson.databind.JsonNode auditAccountMutation(ConsoleServer server, String base,
            String method, String route, Map<String,Object> input) throws Exception {
        var revision = auditJson(base, "/api/accounts").path("revision").asText();
        var body = new LinkedHashMap<>(input);
        body.put("expectedRevision", revision);
        var response = BrowserSessionsTest.requestJson(server, method, route, body,
                "Authorization", "Bearer " + PlatformTest.TOKEN, "X-Request-ID", UUID.randomUUID().toString());
        assertEquals("POST".equals(method) ? 201 : 200, response.status, response.text);
        return Model.JSON.readTree(response.text);
    }

    @Test void timelineOrdersLateAndTiedEventsAcrossPagesAndKeepsTheChainExport() throws Exception {
        PlatformConfig config = config();
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, service)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            String oldest = "2024-01-01T00:00:00Z";
            String tied = "2024-01-01T00:00:00.000000001Z";
            appendTimed(service, tied, "alice", "first-tie");
            appendTimed(service, oldest, "alice", "oldest");
            appendTimed(service, tied, "alice", "last-tie");
            appendTimed(service, "2024-01-01T00:00:00.000000002Z", "bob", "newest");

            String search = "/api/audit?order=desc&action=AUDIT_ORDER_TEST";
            var newest = auditJson(base, search + "&limit=2");
            var events = newest.path("events");
            assertEquals("newest", events.get(0).path("code").asText());
            assertEquals("last-tie", events.get(1).path("code").asText());

            // A row arriving with an older event time must not enter a previously opened window.
            appendTimed(service, "2023-01-01T00:00:00Z", "alice", "delayed");
            String cursor = java.net.URLEncoder.encode(newest.path("next").asText(), java.nio.charset.StandardCharsets.UTF_8);
            var older = auditJson(base, search + "&limit=2&before=" + cursor);
            assertEquals("first-tie", older.path("events").get(0).path("code").asText());
            assertEquals("oldest", older.path("events").get(1).path("code").asText());
            assertTrue(older.path("next").isNull());

            var refreshed = auditJson(base, search + "&limit=20&actor=alice");
            assertEquals(4, refreshed.path("events").size());
            assertEquals("delayed", refreshed.path("events").get(3).path("code").asText());
            var ranged = auditJson(base, search + "&from=" + tied + "&to=" + tied);
            assertEquals(2, ranged.path("events").size());
            assertEquals("last-tie", ranged.path("events").get(0).path("code").asText());
            assertEquals("first-tie", ranged.path("events").get(1).path("code").asText());

            long firstSequence = events.get(1).path("sequence").asLong() - 2;
            var export = auditJson(base, "/api/audit/export?limit=4&after=" + (firstSequence - 1)
                    + "&through=" + events.get(0).path("sequence").asLong());
            assertEquals("first-tie", export.path("events").get(0).path("code").asText());
            assertEquals("oldest", export.path("events").get(1).path("code").asText());
            assertEquals("last-tie", export.path("events").get(2).path("code").asText());
            assertEquals("newest", export.path("events").get(3).path("code").asText());
            assertEquals(export.path("throughHash"), export.path("events").get(3).path("hash"));
            assertEquals(400, PlatformTest.http(base, search + "&before=broken", PlatformTest.TOKEN, null, null).status);
        }
    }

    @Test void sqlExecutionFilterFindsCompletedQueriesBeyondRecentHttpTraffic() throws Exception {
        PlatformConfig config = config();
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, service)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            for (String kind : List.of("HTTP_BEGIN", "HTTP_END")) {
                var event = new AuditStore.Event();
                event.kind = kind;
                event.action = "EXECUTE_NATIVE_SQL";
                event.actorId = "legacy-admin";
                event.subjectId = "reporting";
                var summary = WorkspaceSqlAudit.start("SELECT 42", "revision", "local", "SQL");
                event.sql = kind.equals("HTTP_END") ? summary.finished("EXECUTED", 12, 1L, null, false, null) : summary;
                service.appendAudit(event);
            }
            for (int i = 0; i < 2100; i++) {
                var request = new AuditStore.Event();
                request.kind = "HTTP_END";
                request.action = "GET_TASKS";
                service.appendAudit(request);
            }
            var recent = auditJson(base, "/api/audit?order=desc&limit=100");
            assertTrue(java.util.stream.StreamSupport.stream(recent.path("events").spliterator(), false)
                    .noneMatch(row -> row.has("sql")));
            var filtered = auditJson(base, "/api/audit?order=desc&type=SQL_EXECUTION&connection=reporting");
            assertEquals(1, filtered.path("events").size());
            assertTrue(filtered.path("next").isNull());
            var result = filtered.path("events").get(0);
            assertEquals("legacy-admin", result.path("actorId").asText());
            assertEquals("EXECUTE_NATIVE_SQL", result.path("action").asText());
            assertEquals("HTTP_END", result.path("kind").asText());
            assertTrue(result.path("sql").path("statement").asText().startsWith("SELECT"));
            assertEquals(1, result.path("sql").path("returnedRows").asLong());
            assertEquals(400, PlatformTest.http(base, "/api/audit?type=OTHER", PlatformTest.TOKEN, null, null).status);
        }
    }

    @Test void operationsKeepTheActualTaskActionAndExcludeRoutinePolling() throws Exception {
        PlatformConfig config = config();
        try (var service = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, service)) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            var created = BrowserSessionsTest.requestJson(server, "POST", "/api/tasks",
                    Map.of("config", PlatformTest.task("audit_operations")), "Authorization", "Bearer " + PlatformTest.TOKEN,
                    "X-Request-ID", "create_audit_operations");
            assertEquals(201, created.status, created.text);
            String revision = Model.JSON.readTree(created.text).path("revision").asText();
            var checked = BrowserSessionsTest.requestJson(server, "POST", "/api/tasks/audit_operations/actions",
                    Map.of("action", "CHECK", "expectedRevision", revision), "Authorization", "Bearer " + PlatformTest.TOKEN,
                    "X-Request-ID", "check_audit_operations");
            assertEquals(202, checked.status, checked.text);
            assertEquals(200, PlatformTest.http(base, "/api/tasks", PlatformTest.TOKEN, null, null).status);
            assertEquals(401, PlatformTest.http(base, "/api/tasks", "audit-denied-bearer-token", null, null).status);

            var events = auditJson(base, "/api/audit?order=desc&type=OPERATION").path("events");
            var results = java.util.stream.StreamSupport.stream(events.spliterator(), false).toList();
            assertTrue(results.stream().noneMatch(event -> "HTTP_BEGIN".equals(event.path("kind").asText())));
            assertFalse(results.stream().anyMatch(event -> "GET_TASKS".equals(event.path("action").asText())
                    && event.path("httpStatus").asInt() == 200));
            assertTrue(results.stream().anyMatch(event -> "GET_TASKS".equals(event.path("action").asText())
                    && event.path("httpStatus").asInt() == 401));
            var creation = results.stream().filter(event -> "POST_TASKS".equals(event.path("action").asText()))
                    .findFirst().orElseThrow();
            assertEquals("audit_operations", creation.path("taskId").asText());
            var attempt = results.stream().filter(event -> "POST_TASK_ACTION_CHECK".equals(event.path("action").asText()))
                    .findFirst().orElseThrow();
            assertEquals("audit_operations", attempt.path("taskId").asText());
            assertEquals("legacy-admin", attempt.path("actorId").asText());
            assertEquals(202, attempt.path("httpStatus").asInt());
            assertTrue(attempt.hasNonNull("nodeId"));
            var matching = auditJson(base, "/api/audit?order=desc&type=OPERATION&action=POST_TASK_ACTION").path("events");
            assertEquals(1, matching.size());
            assertEquals(attempt.path("sequence"), matching.get(0).path("sequence"));
            assertTrue(auditJson(base, "/api/audit?order=desc&action=GET_TASKS").path("events").size() >= 4);
        }
    }

    static void appendTimed(TaskService service, String at, String actor, String code) throws Exception {
        var event = new AuditStore.Event();
        event.kind = "AUDIT_ORDER_TEST";
        event.action = "AUDIT_ORDER_TEST";
        event.at = at;
        event.actorId = actor;
        event.code = code;
        service.appendAudit(event);
    }

    private static com.fasterxml.jackson.databind.JsonNode auditJson(String base, String path) throws Exception {
        var response = PlatformTest.http(base, path, PlatformTest.TOKEN, null, null);
        assertEquals(200, response.status, response.text);
        return Model.JSON.readTree(response.text);
    }

    @Test void sqlAuditElidesQuotedValuesCommentsAndUnclassifiedTokens() {
        String sql="/* private comment */ UPDATE sensitive_table SET password='hidden password', value=$x$ secret SELECT $x$ "
                +"WHERE \"private key\"=20261209";
        String statement=WorkspaceSqlAudit.preview(sql);
        assertTrue(statement.startsWith("UPDATE ? SET ? = ? , ? = ? WHERE ? = ?"));
        for(String privateText:List.of("private comment","sensitive_table","hidden password","secret","private key","20261209"))
            assertFalse(statement.contains(privateText));
    }
    @Test void workspaceHistorySurvivesRestartAndFollowsAuditRetention() throws Exception {
        String firstScope = AuditStore.hash("first-scope"), secondScope = AuditStore.hash("second-scope");
        try (var store = new AuditStore(directory, 2)) {
            store.append(workspaceExecution(firstScope, "SELECT 'private-first-value'", 1L));
            store.append(workspaceExecution(secondScope, "UPDATE example SET id=14", 2L));
            assertEquals("SELECT ?",store.workspaceHistory(firstScope).getFirst().statement());
            assertTrue(store.workspaceHistory(AuditStore.hash("other-account")).isEmpty());
        }
        try (var store = new AuditStore(directory, 2)) {
            assertEquals(1L,store.workspaceHistory(firstScope).getFirst().returnedRows());
            assertEquals(2L,store.workspaceHistory(secondScope).getFirst().returnedRows());
            store.append(workspaceExecution(secondScope, "SELECT 20", 3L));
            assertTrue(store.workspaceHistory(firstScope).isEmpty());
            assertEquals(List.of(3L, 2L),store.workspaceHistory(secondScope).stream()
                    .map(AuditStore.WorkspaceEntry::returnedRows).toList());
            assertEquals(2,((List<?>)store.page(0,0,100).get("events")).size());
        }
    }

    @Test void originalSqlDetailSurvivesRestartAndExpiresWithItsAuditRecord() throws Exception {
        String sql = "SELECT 'literal-in-sensitive-audit' /* 保存原文 */";
        var event = workspaceExecution(AuditStore.hash("detail-scope"), sql, 12);
        var rows = java.util.stream.IntStream.range(0, 12)
                .mapToObj(index -> Arrays.asList("sensitive-result-" + index, null)).toList();
        var execution = new NativeSqlWorkspace.Execution(List.of(
                new NativeSqlWorkspace.Tabular(List.of("value", "nullable"), rows, null, false),
                new NativeSqlWorkspace.Tabular(List.of(), List.of(), 2, false)), 5, false);
        var detail = WorkspaceSqlDetail.completed(sql, execution);
        assertFalse(detail.toString().contains(sql));
        assertFalse(detail.toString().contains("sensitive-result-"));
        assertEquals(detail, Model.JSON.readValue(Model.JSON.writeValueAsBytes(detail), WorkspaceSqlDetail.class));
        assertEquals(10, detail.results().getFirst().rows().size());
        assertTrue(detail.previewLimited());
        assertNull(detail.results().getFirst().rows().getFirst().get(1));
        assertEquals(2, detail.results().getLast().affectedRows());
        try (var store = new AuditStore(directory, 2)) {
            store.append(event, detail);
            store.append(event, detail);
            assertThrows(AuditStore.Unavailable.class, () -> store.append(event, WorkspaceSqlDetail.statementOnly(sql)));
            var report = Model.JSON.writeValueAsString(store.page(0, 0, 2));
            assertFalse(report.contains("literal-in-sensitive-audit"));
            assertFalse(report.contains("sensitive-result-"));
            assertEquals(detail, store.workspaceSqlDetail(event.id).orElseThrow());
            var page = Model.JSON.valueToTree(store.page(0, 0, 2));
            var row = page.at("/events/0");
            var origin = new WorkspaceSqlDetail.Origin(event.id, "local", store.identity(), 1, row.path("hash").asText());
            assertEquals(detail, store.workspaceSqlDetail(event.id, origin).orElseThrow());
            assertTrue(store.workspaceSqlDetail(event.id, new WorkspaceSqlDetail.Origin(event.id, "local",
                    store.identity(), 1, AuditStore.ZERO)).isEmpty());
            assertTrue(store.workspaceSqlDetail(event.id, new WorkspaceSqlDetail.Origin(event.id, "local",
                    java.util.UUID.randomUUID().toString(), 1, origin.hash())).isEmpty());
        }
        try (var store = new AuditStore(directory, 2)) {
            assertEquals(detail, store.workspaceSqlDetail(event.id).orElseThrow());
            store.append(workspaceExecution(AuditStore.hash("detail-scope"), "SELECT 2", 1));
            store.append(workspaceExecution(AuditStore.hash("detail-scope"), "SELECT 3", 1));
            assertTrue(store.workspaceSqlDetail(event.id).isEmpty());
        }
    }

    @Test void clusterSqlDetailReplyRequiresTheRequestRecipientAndExactOrigin() throws Exception {
        var event = workspaceExecution(AuditStore.hash("detail-scope"), "SELECT 12", 1);
        var origin = new WorkspaceSqlDetail.Origin(event.id, "node-1", java.util.UUID.randomUUID().toString(),
                10, AuditStore.hash("original-execution"));
        var detail = WorkspaceSqlDetail.statementOnly("SELECT 'private-cluster-literal'");
        var recipient = RatisReplyRecipient.create();
        var sealed = RatisAuditSqlReply.seal(detail, origin, RatisReplyRecipient.encode(recipient));
        assertFalse(Model.JSON.writeValueAsString(sealed).contains("private-cluster-literal"));
        assertEquals(detail, sealed.open(origin, recipient));
        assertThrows(java.security.GeneralSecurityException.class, () -> sealed.open(origin, RatisReplyRecipient.create()));
        var anotherExecution = new WorkspaceSqlDetail.Origin(origin.eventId(), origin.nodeId(),
                origin.storeId(), origin.sequence(), AuditStore.hash("another-execution"));
        assertThrows(TaskService.Conflict.class, () -> sealed.open(anotherExecution, recipient));
    }

    private static AuditStore.Event workspaceExecution(String scope, String sql, long rows) {
        var event = new AuditStore.Event();
        event.kind="HTTP_END";
        event.action="EXECUTE_NATIVE_SQL";
        event.operationHash=scope;
        event.sql=WorkspaceSqlAudit.start(sql,"revision","local","SOURCE").finished("EXECUTED",5,rows,null,false,null);
        return event;
    }
    @Test void asyncResultsAndActorsSurviveControllerRestart()throws Exception{
        PlatformConfig c=config();AccessControl.Principal actor=new AccessControl.Principal("audited_operator",PlatformConfig.Role.OPERATOR);
        try(TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers())){
            service.create(Model.JSON.writeValueAsString(PlatformTest.task("audit_async")),"create_audit_async");service.command("audit_async","CHECK",PlatformTest.revision(service,"audit_async"),"check_audit_async",-1,null,actor);
            PlatformTest.await(()->PlatformTest.operations(service,"audit_async").contains("SUCCEEDED"));
        }
        try(TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers())){
            List<?> events=(List<?>)service.auditPage(0,0,1000).get("events");List<Map<?,?>> matching=new ArrayList<>();for(Object item:events){Map<?,?> event=(Map<?,?>)item;if(AuditStore.hash("check_audit_async").equals(event.get("operationHash")))matching.add(event);}
            assertEquals(2,matching.size());assertEquals("PENDING",matching.get(0).get("status"));assertEquals("SUCCEEDED",matching.get(1).get("status"));assertEquals("audited_operator",matching.get(1).get("actorId"));
        }
    }
    @Test void auditFailureBlocksHttpMutationAndDurableOutboxReplaysOnRestart()throws Exception{
        PlatformConfig c=config();TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers());ConsoleServer server=new ConsoleServer(c,service);
        service.create(Model.JSON.writeValueAsString(PlatformTest.task("audit_failure")),"create_audit_failure");server.start();String base="http://127.0.0.1:"+server.port();
        java.lang.reflect.Field field=TaskService.class.getDeclaredField("audit");field.setAccessible(true);((AuditStore)field.get(service)).close();
        String revision=PlatformTest.revision(service,"audit_failure");
        String body="{\"action\":\"START\",\"expectedRevision\":\""+revision+"\"}";
        PlatformTest.Response rejected=PlatformTest.http(base,"/api/tasks/audit_failure/actions",PlatformTest.TOKEN,body,"audit_blocked_start");assertEquals(503,rejected.status);assertTrue(rejected.text.contains("AUDIT_UNAVAILABLE"));assertEquals(revision,PlatformTest.revision(service,"audit_failure"));
        // Model an already-accepted asynchronous result reaching the registry while the audit volume is unavailable.
        service.command("audit_failure","CHECK",revision,"outbox_check_request",-1);
        PlatformTest.await(()->PlatformTest.operations(service,"audit_failure").contains("SUCCEEDED"));server.close();assertThrows(java.io.IOException.class,service::close);
        TaskService.Registry saved=Model.JSON.readValue(Files.readAllBytes(Paths.get(c.dataDirectory,"controller.json")),TaskService.Registry.class);assertEquals(2,saved.auditOutbox.size());
        try(TaskService reopened=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers())){
            String text=Model.JSON.writeValueAsString(reopened.auditPage(0,0,1000));assertTrue(text.contains(AuditStore.hash("outbox_check_request")));
            TaskService.Registry drained=Model.JSON.readValue(Files.readAllBytes(Paths.get(c.dataDirectory,"controller.json")),TaskService.Registry.class);assertTrue(drained.auditOutbox.isEmpty());
        }
    }
    @Test void deletingAuditDatabaseCannotSilentlyStartANewHistory()throws Exception{
        PlatformConfig c=config();try(TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers())){}
        Files.delete(Paths.get(c.dataDirectory,"audit/events.mv.db"));
        java.io.IOException failure=assertThrows(java.io.IOException.class,()->new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers()));assertEquals("AUDIT_STORE_IDENTITY_CHANGED",failure.getMessage());
    }
    @Test void crashAfterAuditCommitBeforeOutboxRemovalDoesNotDuplicateEvent()throws Exception{
        PlatformConfig c=config();try(TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers())){}
        AuditStore.Event pending=AuditStoreTest.event();pending.kind="OPERATION_COMMITTED";pending.action="CHECK";
        try(AuditStore store=new AuditStore(Paths.get(c.dataDirectory),c.auditMaxEvents)){store.append(pending);}
        Path registry=Paths.get(c.dataDirectory,"controller.json");TaskService.Registry saved=Model.JSON.readValue(Files.readAllBytes(registry),TaskService.Registry.class);saved.auditOutbox.add(pending);PrivateFiles.write(registry,Model.JSON.writeValueAsBytes(saved));
        try(TaskService service=new TaskService(c,new PlatformTest.Backend(),new PlatformTest.Workers())){long count=((List<?>)service.auditPage(0,0,1000).get("events")).stream().filter(item->pending.id.equals(((Map<?,?>)item).get("id"))).count();assertEquals(1,count);}
    }
}

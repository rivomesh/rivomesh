package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

final class WorkspaceReaderRolesTest {
    @TempDir Path directory;
    private static final String ADMIN = PlatformTest.TOKEN;
    private static final String READER = "workspace-role-test-reader-token-at-least-32";

    @Test void messageConnectionRolesApplyWithoutAdditionalSwitches() throws Exception {
        var config = new PlatformConfig();
        config.port = 0;
        config.authToken = ADMIN;
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.secureCookie = false;
        config.dataDirectory = directory.resolve("data").toString();
        config.tasksDirectory = directory.resolve("tasks").toString();
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "id", "analyst",
                    "role", "MEMBER", "enabled", true, "token", READER), 201);

            String base = "/api/connections/events";
            var saved = call(server,"POST","/api/connections",ADMIN,Map.of(
                    "id","events","name","Events","product","KAFKA","endpoint","kafka://127.0.0.1:9092",
                    "username","","roles",Map.of("SOURCE",Map.of())),201);
            String revision = saved.path("revision").asText();
            call(server,"PUT","/api/accounts/roles/event-reader",ADMIN,Map.of(
                    "expectedRevision",accounts.path("revision").asText(),"name","Event readers",
                    "grants",List.of(Map.of("permission","WORKSPACE_READ","scope","ALL","resourceIds",List.of())),
                    "members",List.of("analyst")),200);
            assertFalse(saved.has("workspaceReadCapability"));
            var view = call(server,"GET","/api/query-connections",READER,null,200)
                    .path("connections").get(0).path("nativeRead");
            assertTrue(view.path("messageDirectory").asBoolean());
            assertTrue(view.has("messageCursor"));
            String version=view.required("version").asText();
            call(server,"POST",base+"/query/native",READER,Map.of("revision",revision,
                    "accessVersion","wrong","resource",Map.of()),403);
            var expected=Map.of("expectedRevision",revision);
            call(server,"POST",base+"/archive",ADMIN,expected,200);
            assertTrue(call(server,"GET","/api/query-connections",READER,null,200).required("connections").isEmpty());
            var restored=call(server,"POST",base+"/restore",ADMIN,expected,200);
            assertEquals(revision,restored.required("revision").asText());
            var refreshed=call(server,"GET","/api/query-connections",READER,null,200)
                    .required("connections").get(0).required("nativeRead");
            assertNotEquals(version,refreshed.required("version").asText());
            assertEquals(1,call(server,"GET","/api/query-connections",READER,null,200).required("connections").size());
            var rebound=call(server,"PUT",base,ADMIN,Map.of("expectedRevision",revision,"name","Events",
                    "endpoint","kafka://127.0.0.1:9093","username","","roles",Map.of("SOURCE",Map.of())),200);
            assertNotEquals(revision,rebound.required("revision").asText());
            assertEquals(1,call(server,"GET","/api/query-connections",READER,null,200).required("connections").size());
            var stale=call(server,"POST",base+"/query/native",READER,Map.of("revision",revision,
                    "accessVersion",refreshed.required("version").asText(),"resource",Map.of()),409).required("code");
            assertEquals("CONNECTION_REVISION_CHANGED",stale.asText());
        }
    }

    @Test void roleOnlyExposesItsConnectionAndRevokesAccess() throws Exception {
        var config = new PlatformConfig();
        config.port = 0;
        config.authToken = ADMIN;
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.sessions.secureCookie = false;
        config.dataDirectory = directory.resolve("data").toString();
        config.tasksDirectory = directory.resolve("tasks").toString();
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "id", "analyst",
                    "role", "MEMBER", "enabled", true, "token", READER), 201);

            String allowed = provision(server, "reports");
            String denied = provision(server, "other");
            var outside = call(server, "GET", "/api/connections/other/query-profile?revision=" + denied, ADMIN, null, 200);
            call(server, "PUT", "/api/connections/other/query-profile/readers", ADMIN,
                    Map.of("expectedRevision", denied, "expectedProfileRevision",
                            outside.path("profile").path("profileRevision").asText(), "readers", List.of("analyst")), 200);

            var session = call(server, "GET", "/api/session", READER, null, 200);
            assertTrue(session.path("permissions").isEmpty());
            call(server, "GET", "/api/query-connections?limit=20", READER, null, 403);
            for (String path : List.of("/api/accounts", "/api/tasks", "/api/v1/tasks", "/api/tasks/abc/configuration",
                    "/api/connections", "/api/connection-status", "/api/connections/reports", "/api/capabilities",
                    "/api/audit", "/api/nodes")) call(server, "GET", path, READER, null, 403);
            call(server, "POST", "/api/tasks/abc/actions", READER, Map.of(), 403);
            call(server, "PUT", "/api/connections/reports/query-profile", READER, Map.of(), 403);

            String role = "/api/accounts/roles/reports-read";
            var requested = Map.of("expectedRevision", accounts.path("revision").asText(),
                    "name", "Reports readers", "grants", List.of(Map.of("permission", "WORKSPACE_READ", "scope", "SELECTED",
                            "resourceIds", List.of("reports"))), "members", List.of("analyst"));
            call(server, "PUT", role, READER, requested, 403);
            var granted = call(server, "PUT", role, ADMIN, requested, 200);
            for (String retired : List.of("/api/accounts/workspace-roles/reports-read", "/api/accounts/task-roles/reports-read",
                    "/api/accounts/roles/imported/workspace/reports-read")) {
                call(server, "PUT", retired, ADMIN, requested, 404);
            }
            var connections = call(server, "GET", "/api/query-connections?limit=20", READER, null, 200).path("connections");
            assertEquals(1, connections.size());
            assertEquals("reports", connections.get(0).path("id").asText());
            assertEquals("reports", call(server, "GET", "/api/connections/reports/query-profile?revision=" + allowed,
                    READER, null, 200).path("profile").path("connectionId").asText());
            call(server, "GET", "/api/connections/other/query-profile?revision=" + denied, READER, null, 403);
            call(server, "POST", "/api/connections/other/query", READER,
                    query(denied, "SELECT id FROM public.report"), 403);
            if (System.getenv("RIVOMESH_TEST_WORKSPACE_ROLE_JDBC") != null) {
                var result = call(server, "POST", "/api/connections/reports/query", READER,
                        query(allowed, "SELECT id FROM public.report"), 200);
                assertEquals("42", result.path("rows").get(0).get(0).asText());
            }
            var rejectedWrite = call(server, "POST", "/api/connections/reports/query", READER,
                    query(allowed, "UPDATE irp_adapter.irp_banner SET name = \"111\" WHERE id = 1"), 403);
            assertEquals("CONNECTION_QUERY_READ_ONLY", rejectedWrite.path("code").asText());

            var browser = BrowserSessionsTest.login(server, READER);
            assertEquals(200, browser.status, browser.text);
            call(server, "DELETE", role, ADMIN, Map.of("expectedRevision", granted.path("revision").asText()), 200);
            assertEquals(409, BrowserSessionsTest.request(server, "GET", "/api/query-connections", "Cookie", browser.cookie()).status);
            var retained = BrowserSessionsTest.request(server, "GET", "/api/session", "Cookie", browser.cookie(),
                    "X-Rivomesh-Session-Refresh", "1");
            assertEquals(200, retained.status, retained.text);
            assertTrue(Model.JSON.readTree(retained.text).path("permissions").isEmpty());
            assertEquals(403, BrowserSessionsTest.request(server, "GET", "/api/query-connections", "Cookie", retained.cookie()).status);
            call(server, "GET", "/api/query-connections?limit=20", READER, null, 403);
            call(server, "GET", "/api/connections/reports/query-profile?revision=" + allowed, READER, null, 403);
            call(server, "GET", "/api/tasks", READER, null, 403);
        }
    }

    @Test void featureWorkspaceReadUsesExistingProfileAndRejectsOtherResourcesAndWrites() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            String allowed = provision(server, "reports");
            String denied = provision(server, "other");
            accounts = call(server, "PUT", "/api/accounts/roles/readers", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "name", "Analysts", "members", List.of(),
                    "grants", List.of(Map.of("permission", "WORKSPACE_READ", "scope", "SELECTED",
                            "resourceIds", List.of("reports")))), 200);
            var create = Model.JSON.createObjectNode().put("expectedRevision", accounts.path("revision").asText())
                    .put("id", "analyst").put("role", "MEMBER").put("enabled", true).put("token", READER);
            create.putArray("roleIds").add("missing-role");
            call(server, "POST", "/api/accounts", ADMIN, create, 404);
            create.putArray("roleIds").add("readers");
            var created = call(server, "POST", "/api/accounts", ADMIN, create, 201);
            assertEquals("analyst", created.path("roles").path("readers").path("members").get(0).asText());
            var visible = call(server, "GET", "/api/query-connections", READER, null, 200).path("connections");
            assertEquals(1, visible.size());
            assertEquals("reports", visible.get(0).path("id").asText());
            call(server, "GET", "/api/connection-status", READER, null, 403);
            call(server, "POST", "/api/connections/other/query", READER,
                    query(denied, "SELECT id FROM public.report"), 403);
            if (System.getenv("RIVOMESH_TEST_WORKSPACE_ROLE_JDBC") != null) {
                var result = call(server, "POST", "/api/connections/reports/query", READER,
                        query(allowed, "SELECT id FROM public.report"), 200);
                assertEquals("42", result.path("rows").get(0).get(0).asText());
            }
            call(server, "POST", "/api/connections/reports/query", READER,
                    query(allowed, "DELETE FROM public.report"), 403);
            call(server, "POST", "/api/v1/connections/reports/sql", READER,
                    query(allowed, "SELECT id FROM public.report"), 403);
        }
    }

    @Test void submitGrantInheritsOnlyReadsOnEligibleConnectionsWithoutADeploymentCa() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            for (String id : List.of("allowed-write", "other-write")) {
                call(server, "POST", "/api/connections", ADMIN, Map.of(
                        "id", id, "name", id, "product", "OPENGAUSS",
                        "endpoint", "jdbc:postgresql://db.example/app", "username", "writer",
                        "credential", "fixture-owner-password"), 201);
            }
            var files = call(server, "POST", "/api/connections", ADMIN, Map.of(
                    "id", "files", "name", "Files", "product", "PARQUET",
                    "endpoint", "parquet://local/reports", "roles", Map.of("SOURCE", Map.of())), 201);
            var outside = call(server, "GET", "/api/connections/other-write", ADMIN, null, 200);
            var initial = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            var created = call(server, "POST", "/api/accounts", ADMIN, Map.of(
                    "expectedRevision", initial.path("revision").asText(), "id", "submitter",
                    "role", "MEMBER", "enabled", true, "token", READER), 201);
            assertFalse(call(server, "GET", "/api/session", READER, null, 200).path("workspaceWritesAvailable").asBoolean());
            call(server, "GET", "/api/workspace-write-connections", READER, null, 403);
            var role = call(server, "PUT", "/api/accounts/roles/submitters", ADMIN, Map.of(
                    "expectedRevision", created.path("revision").asText(), "name", "Submitters", "members", List.of("submitter"),
                    "grants", List.of(Map.of("permission", "WORKSPACE_WRITE_SUBMIT", "scope", "SELECTED",
                            "resourceIds", List.of("allowed-write")))), 200);
            var session = call(server, "GET", "/api/session", READER, null, 200);
            assertTrue(session.path("workspaceWritesAvailable").asBoolean());
            assertTrue(session.path("connectionQueryAvailable").asBoolean());
            var visible = call(server, "GET", "/api/workspace-write-connections", READER, null, 200).path("connections");
            assertEquals(1, visible.size());
            assertEquals("allowed-write", visible.get(0).path("id").asText());
            assertFalse(visible.get(0).has("problem"));
            assertEquals("WORKSPACE_WRITE_SUBMIT", visible.get(0).path("actions").get(0).asText());
            assertTrue(visible.get(0).path("workspaceWrites").asBoolean());
            var queryDirectory = call(server, "GET", "/api/query-connections", READER, null, 200).path("connections");
            assertEquals(1, queryDirectory.size());
            assertEquals("allowed-write", queryDirectory.get(0).path("id").asText());
            call(server, "GET", "/api/connections/other-write/query-profile?revision="
                    + outside.path("revision").asText(), READER, null, 403);
            call(server, "GET", "/api/v1/connections/other-write/write-profile", READER, null, 403);
            var definition = call(server, "GET", "/api/connections/allowed-write", ADMIN, null, 200);
            var profile = call(server, "GET", "/api/v1/connections/allowed-write/write-profile?revision="
                    + definition.path("revision").asText(), READER, null, 200);
            assertTrue(profile.isNull() || profile.path("profile").isNull());
            assertTrue(call(server, "GET", "/api/connections/allowed-write/query-profile?revision="
                    + definition.path("revision").asText(), READER, null, 200)
                    .path("profile").path("usesConnectionCredential").asBoolean());

            var all = call(server, "PUT", "/api/accounts/roles/submitters", ADMIN, Map.of(
                    "expectedRevision", role.path("revision").asText(), "name", "Submitters", "members", List.of("submitter"),
                    "grants", List.of(Map.of("permission", "WORKSPACE_WRITE_SUBMIT", "scope", "ALL", "resourceIds", List.of()))), 200);
            var allQueries = call(server, "GET", "/api/query-connections", READER, null, 200).path("connections");
            assertEquals(2, allQueries.size());
            assertEquals("other-write", allQueries.get(1).path("id").asText());
            call(server, "POST", "/api/connections/files/file-preview", READER,
                    Map.of("revision", files.path("revision").asText(), "sql", "SELECT * FROM example"), 403);

            call(server, "PUT", "/api/accounts/roles/submitters", ADMIN, Map.of(
                    "expectedRevision", all.path("revision").asText(), "name", "Reviewers", "members", List.of("submitter"),
                    "grants", List.of(Map.of("permission", "WORKSPACE_WRITE_APPROVE", "scope", "ALL", "resourceIds", List.of()))), 200);
            assertFalse(call(server, "GET", "/api/session", READER, null, 200).path("connectionQueryAvailable").asBoolean());
            call(server, "GET", "/api/query-connections", READER, null, 403);
        }
    }

    private String provision(ConsoleServer server, String id) throws Exception {
        String endpoint = System.getenv("RIVOMESH_TEST_WORKSPACE_ROLE_JDBC");
        if (endpoint == null) endpoint = "jdbc:postgresql://db.example/" + id;
        var revision = call(server, "POST", "/api/connections", ADMIN,
                Map.of("id", id, "name", id, "product", "POSTGRESQL", "endpoint", endpoint,
                        "username", "owner", "credential", "test-owner-password"), 201).path("revision").asText();
        var input = Model.JSON.createObjectNode().put("expectedRevision", revision).putNull("expectedProfileRevision")
                .put("login", "query_reader").put("credential", "fixture-reader-password");
        input.putArray("tables").addObject().put("schema", "public").put("table", "report")
                .putArray("columns").addObject().put("name", "id").put("type", "INTEGER").put("redacted", false);
        call(server, "PUT", "/api/connections/" + id + "/query-profile", ADMIN, input, 200);
        return revision;
    }

    // Isolated PG-compatible fixture with public.report in postgres and second_db and no CONNECT on private_db.
    @Test @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named="RIVOMESH_TEST_MULTI_DATABASE_PORT", matches="[0-9]+")
    void connectionReadGrantFollowsSelectedDatabase() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "id", "analyst",
                    "role", "MEMBER", "enabled", true, "token", READER), 201);
            String endpoint = "jdbc:postgresql://127.0.0.1:" + System.getenv("RIVOMESH_TEST_MULTI_DATABASE_PORT") + "/postgres";
            var saved = call(server, "POST", "/api/connections", ADMIN, Map.of(
                    "id", "pg", "name", "Reporting", "product", System.getenv().getOrDefault("RIVOMESH_TEST_MULTI_DATABASE_PRODUCT", "POSTGRESQL"),
                    "endpoint", endpoint, "username", "report_reader", "credential", "Fixture_Reader@741"), 201);
            String revision = saved.path("revision").asText();
            call(server, "PUT", "/api/accounts/roles/readers", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "name", "Readers",
                    "members", List.of("analyst"), "grants", List.of(Map.of("permission", "WORKSPACE_READ",
                            "scope", "SELECTED", "resourceIds", List.of("pg")))), 200);
            String catalog = "/api/connections/pg/query-catalog?revision=" + revision;
            var roots = call(server, "GET", catalog, READER, null, 200);
            var databases = Model.JSON.convertValue(roots.path("databases"), List.class);
            assertTrue(databases.containsAll(List.of("postgres", "second_db")), roots::toString);
            assertFalse(databases.contains("private_db"));
            assertFalse(databases.contains("template1"));
            call(server, "GET", catalog + "&database=private_db", READER, null, 403);
            call(server, "GET", catalog + "&database=second_db&schema=public&table=report", READER, null, 200);
            String route = "/api/connections/pg/query";
            if ("1".equals(System.getenv("WS_PAGE_TEST"))) {
                var start=Map.of("expectedRevision",revision,"schema","public","table","report",
                        "database","second_db","queryId",UUID.randomUUID().toString());
                var first=call(server,"POST",route,READER,start,200);
                assertEquals(50,first.path("rows").size());
                assertEquals(103,first.path("totalLoaded").asInt());
                assertFalse(first.path("truncated").asBoolean());
                var next=new java.util.HashMap<String,Object>(start);
                next.remove("queryId");
                next.put("pageToken",first.get("pageToken").asText());
                next.put("start",100);
                assertEquals(3,call(server,"POST",route,READER,next,200).path("rows").size());
                next.put("start",0);
                assertEquals(first.get("rows"),call(server,"POST",route,READER,next,200).get("rows"));
                next.put("database","postgres");
                call(server,"POST",route,READER,next,409);
            }
            var body = new java.util.HashMap<>(query(revision, "SELECT id FROM public.report"));
            assertEquals("1", call(server, "POST", route, READER, body, 200).at("/rows/0/0").asText());
            body.put("database", "second_db");
            body.put("queryId", UUID.randomUUID().toString());
            assertEquals("2", call(server, "POST", route, READER, body, 200).at("/rows/0/0").asText());
            body.put("database", "private_db");
            body.put("queryId", UUID.randomUUID().toString());
            call(server, "POST", route, READER, body, 403);
            body.put("database", "second_db");
            body.put("queryId", UUID.randomUUID().toString());
            body.put("sql", "DELETE FROM public.report");
            assertEquals("CONNECTION_QUERY_READ_ONLY", call(server, "POST", route, READER, body, 403).path("code").asText());
        }
    }

    @Test void openGaussUsesTheSavedSourceLoginOnlyForRoleScopedReads() throws Exception {
        var config = PlatformTest.config(directory);
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        String jdbc = System.getenv("RIVOMESH_TEST_OPENGAUSS_WORKSPACE_JDBC");
        String databaseLogin = System.getenv().getOrDefault("RIVOMESH_TEST_OPENGAUSS_WORKSPACE_LOGIN", "owner");
        String databasePassword = System.getenv().getOrDefault("RIVOMESH_TEST_OPENGAUSS_WORKSPACE_PASSWORD", "fixture-owner-password");
        try (var tasks = new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
             var server = new ConsoleServer(config, tasks)) {
            server.start();
            var accounts = call(server, "GET", "/api/accounts", ADMIN, null, 200);
            accounts = call(server, "POST", "/api/accounts", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "id", "analyst",
                    "role", "MEMBER", "enabled", true, "token", READER), 201);
            String endpoint = jdbc == null ? "jdbc:postgresql://db.example/postgres" : jdbc;
            var saved = call(server, "POST", "/api/connections", ADMIN, Map.of(
                    "id", "gauss", "name", "openGauss", "product", "OPENGAUSS", "endpoint", endpoint,
                    "username", databaseLogin, "credential", databasePassword), 201);
            var other = call(server, "POST", "/api/connections", ADMIN, Map.of(
                    "id", "other-gauss", "name", "Other openGauss", "product", "OPENGAUSS", "endpoint", endpoint,
                    "username", databaseLogin, "credential", databasePassword), 201);
            String revision = saved.path("revision").asText(), otherRevision = other.path("revision").asText();
            call(server, "GET", "/api/connections/gauss/query-profile?revision=" + revision, READER, null, 403);
            var role = call(server, "PUT", "/api/accounts/roles/gauss-readers", ADMIN, Map.of(
                    "expectedRevision", accounts.path("revision").asText(), "name", "openGauss readers",
                    "members", List.of("analyst"), "grants", List.of(Map.of("permission", "WORKSPACE_READ",
                            "scope", "SELECTED", "resourceIds", List.of("gauss")))), 200);
            var listed = call(server, "GET", "/api/query-connections", READER, null, 200).path("connections");
            assertEquals(1, listed.size());
            assertEquals("gauss", listed.get(0).path("id").asText());
            var profile = call(server, "GET", "/api/connections/gauss/query-profile?revision=" + revision, READER, null, 200)
                    .path("profile");
            assertTrue(profile.path("usesConnectionCredential").asBoolean());
            assertFalse(profile.has("credential"));
            call(server, "POST", "/api/connections/other-gauss/query", READER,
                    query(otherRevision, "SELECT id FROM public.workspace_probe"), 403);
            call(server, "POST", "/api/v1/connections/gauss/sql", READER, Map.of(), 403);
            if (jdbc != null) {
                var catalog = call(server, "GET", "/api/connections/gauss/query-catalog?revision=" + revision, READER, null, 200);
                assertTrue(catalog.path("relations").toString().contains("workspace_probe"));
                assertFalse(catalog.path("relations").toString().contains("workspace_probe_view"));
                var result = call(server, "POST", "/api/connections/gauss/query", READER,
                        Map.of("expectedRevision", revision, "queryId", UUID.randomUUID().toString(),
                                "sql", "SELECT id, title FROM public.workspace_probe WHERE id = ?",
                                "parameters", List.of(42), "limit", 10), 200);
                assertEquals("42", result.path("rows").get(0).get(0).asText());
                assertEquals("fixture", result.path("rows").get(0).get(1).asText());
                var rejected = call(server, "POST", "/api/connections/gauss/query", READER,
                        query(revision, "DELETE FROM public.workspace_probe"), 403);
                assertEquals("CONNECTION_QUERY_READ_ONLY", rejected.path("code").asText());
                call(server, "POST", "/api/connections/gauss/query", READER,
                        query(revision, "SELECT id FROM public.workspace_probe_view"), 403);
            }
            call(server, "DELETE", "/api/accounts/roles/gauss-readers", ADMIN,
                    Map.of("expectedRevision", role.path("revision").asText()), 200);
            call(server, "GET", "/api/query-connections", READER, null, 403);
        }
    }

    @Test void retiredSeedRolesCannotCreateAnUnscopedAccount() {
        var config = PlatformTest.config(directory);
        var seed = new PlatformConfig.User();
        seed.id = "reader";
        seed.token = "old-seed-credential-00000000000000";
        config.users = List.of(seed);
        for (var role : List.of(PlatformConfig.Role.WORKSPACE_READER, PlatformConfig.Role.TASK_MEMBER)) {
            seed.role = role;
            assertThrows(IllegalArgumentException.class,config::validateAccess);
        }
        seed.role = PlatformConfig.Role.MEMBER;
        config.validateAccess();
    }

    @Test void oldRoleFormatsConvertToTheSameUnifiedRoleDirectoryWithoutLosingAccess() throws Exception {
        var config = PlatformTest.config(directory);
        for (int format : List.of(AccountDirectory.LEGACY_FORMAT, AccountDirectory.CANONICAL_FORMAT)) {
            var state = AccountDirectory.configured(config);
            state.managed = true;
            state.identity = UUID.randomUUID().toString();
            state.revision = UUID.randomUUID().toString();
            state.version = 1;
            state.formatVersion = format;
            var analyst = upgradedFixtureUser("analyst", PlatformConfig.Role.WORKSPACE_READER);
            analyst.nodeIds = List.of("reports-node");
            analyst.grants = List.of(
                    new AccountGrants.Grant(AccountGrants.Permission.WORKSPACE_READ, AccountGrants.Scope.SELECTED, List.of("personal")),
                    new AccountGrants.Grant(AccountGrants.Permission.CONNECTION_READ, AccountGrants.Scope.SELECTED, List.of("status-only")),
                    new AccountGrants.Grant(AccountGrants.Permission.WORKSPACE_WRITE_SUBMIT, AccountGrants.Scope.SELECTED, List.of("changes")),
                    new AccountGrants.Grant(AccountGrants.Permission.WORKSPACE_WRITE_EXECUTE, AccountGrants.Scope.ALL, List.of()));
            var operator = upgradedFixtureUser("operator", PlatformConfig.Role.TASK_MEMBER);
            state.users.put(analyst.id, analyst);
            state.users.put(operator.id, operator);
            state.roles.put("same-id", new AccountGrants.Role("Existing role", List.of(), List.of()));
            var workspace = new AccountDirectory.WorkspaceRole("reports", List.of("analyst"));
            var task = new AccountDirectory.TaskRole(List.of("orders"), AccountDirectory.TaskPermission.CONTROL, List.of("operator"));
            if (format == AccountDirectory.LEGACY_FORMAT) {
                state.workspaceRoles.put("same-id", workspace);
                state.taskRoles.put("same-id", task);
            } else {
                var workspaceRole = ImportedAccountRole.of("same-id", workspace);
                var taskRole = ImportedAccountRole.of("same-id", task);
                state.importedRoles.put(workspaceRole.key(), workspaceRole);
                state.importedRoles.put(taskRole.key(), taskRole);
            }
            assertThrows(IllegalArgumentException.class, () -> AccountDirectory.validate(state));
            AccountDirectory.validateForMigration(state);
            var oldView = Model.JSON.valueToTree(AccountDirectory.view(state));
            assertFalse(oldView.has("workspaceRoles"));
            assertFalse(oldView.has("taskRoles"));
            assertFalse(oldView.toString().contains("WORKSPACE_WRITE_EXECUTE"));
            var previous = state.unifiedRoles();
            assertEquals(3, previous.size());
            assertEquals("Existing role", previous.get("same-id").name());
            var before = AccountDirectory.migrationPrincipal(state, analyst);
            assertEquals(AccountGrants.ResourceScope.selected(List.of("reports", "personal")), before.readableConnections);
            assertEquals(AccountGrants.ResourceScope.selected(List.of("status-only")), before.grants.scope(AccountGrants.Permission.CONNECTION_READ));
            assertEquals(AccountGrants.ResourceScope.selected(List.of("changes")), before.workspaceWriteScope());
            assertFalse(before.grants.allows(AccountGrants.Permission.WORKSPACE_WRITE_EXECUTE));
            assertTrue(before.node("reports-node"));
            assertFalse(before.node("other-node"));
            assertTrue(AccountDirectory.migrationPrincipal(state, operator).operatesTask("orders"));

            var actor = AccountDirectory.migrationPrincipal(state, state.users.get("legacy-admin"));
            var migrated = Model.JSON.readValue(Model.JSON.writeValueAsBytes(state), AccountDirectory.State.class);
            migrated.migrateRoles();
            var restarted = Model.JSON.readValue(Model.JSON.writeValueAsBytes(migrated), AccountDirectory.State.class);
            AccountDirectory.validate(restarted);
            assertFalse(restarted.needsRoleMigration());
            assertEquals(previous, restarted.roles);
            for (var entry : state.users.entrySet()) {
                var original = AccountDirectory.migrationPrincipal(state, entry.getValue());
                var converted = AccountDirectory.principal(restarted, restarted.users.get(entry.getKey()));
                for (var permission : AccountGrants.Permission.values()) {
                    assertEquals(original.grants.scope(permission), converted.grants.scope(permission),
                            entry.getKey() + " / " + permission);
                }
                assertEquals(original.nodeIds, converted.nodeIds);
                assertEquals(original.taskIds, converted.taskIds);
                assertEquals(original.workspaceWriteScope(), converted.workspaceWriteScope());
            }
            assertEquals(PlatformConfig.Role.MEMBER, restarted.users.get("analyst").role);
            assertEquals(PlatformConfig.Role.MEMBER, restarted.users.get("operator").role);
            assertEquals(before.readableConnections, AccountDirectory.principal(restarted, restarted.users.get("analyst")).readableConnections);
            assertTrue(AccountDirectory.principal(restarted, restarted.users.get("operator")).operatesTask("orders"));
            assertFalse(AccountDirectory.principal(restarted, restarted.users.get("operator")).operatesTask("private"));

            var roleId = previous.entrySet().stream()
                    .filter(role -> role.getValue().members().contains("analyst")).findFirst().orElseThrow().getKey();
            var update = Model.JSON.valueToTree(Map.of("expectedRevision", state.revision,
                    "name", "Reports readers", "members", List.of("analyst"),
                    "grants", List.of(Map.of("permission", "WORKSPACE_READ", "scope", "SELECTED", "resourceIds", List.of("another")))));
            var edited = AccountDirectory.mutate(restarted, "ROLE_SAVE", roleId, update, "role_update", actor, null).state;
            assertFalse(edited.needsRoleMigration());
            assertTrue(AccountDirectory.principal(edited, edited.users.get("analyst")).readableConnections.contains("another"));
            assertEquals(AccountGrants.ResourceScope.selected(List.of("personal", "another")),
                    AccountDirectory.principal(edited, edited.users.get("analyst")).readableConnections);
        }
    }

    private static AccountDirectory.User upgradedFixtureUser(String id, PlatformConfig.Role role) {
        var user = new AccountDirectory.User();
        user.id = id;
        user.role = role;
        user.tokenHash = AccountDirectory.hash("old-format-test-" + id);
        return user;
    }

    private static Map<String,Object> query(String revision, String sql) {
        return Map.of("expectedRevision", revision, "queryId", UUID.randomUUID().toString(), "sql", sql,
                "parameters", List.of(), "limit", 10);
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

package io.github.rivomesh.platform;

import java.nio.file.Path;
import java.nio.file.Files;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.TenantOwnership.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantAuditTest {
    @Test void exportAndSearchBothRequireAnActiveAuditGrant(@TempDir Path dir) throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","MEMBER",OP),"create_audit_reader");
        }
        Files.createDirectories(root.resolve("connections"));
        Files.createDirectories(root.resolve("managed-files"));
        Path stage = dir.resolve("stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TenantDirectory.Login.TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port();
            var client = HttpClient.newHttpClient();
            var handler = HttpResponse.BodyHandlers.ofString();
            var other = request(revision(tasks)).put("name","Other").put("status","ACTIVE");
            other.putArray("loginMethods").add("TOKEN");
            var participants = other.putObject("members");
            participants.putArray("legacy-admin").add("TENANT_ADMIN");
            participants.putArray("reader").add("TENANT_AUDITOR");
            var created = http(base,"PUT","/api/platform/tenants/other",ROOT,other.toString(),"audit_create_other");
            assertEquals(200,created.status,created.json.toString());
            HttpRequest previous = null;
            for (var role : List.of("TENANT_AUDITOR","TENANT_MEMBER")) {
                var edit = request(revision(tasks)).put("name","Default").put("status","ACTIVE");
                edit.putArray("loginMethods").add("TOKEN");
                var members = edit.putObject("members");
                members.putArray("legacy-admin").add("TENANT_ADMIN");
                members.putArray("reader").add(role);
                var saved = http(base,"PUT","/api/platform/tenants/default",ROOT,edit.toString(),"audit_role_"+role);
                assertEquals(200,saved.status,saved.json.toString());
                var choices = http(base,"GET","/api/session",OP,null,null).json.required("tenantChoices");
                assertEquals(2,choices.size());
                var session = choices.get("default".equals(choices.get(0).required("id").asText()) ? 0 : 1);
                for (var choice : choices) {
                    if (!choice.required("auditAvailable").asBoolean()) continue;
                    String id = choice.required("id").asText();
                    var export = HttpRequest.newBuilder(URI.create(base+"/api/tenants/"+id+"/audit/export"))
                            .header("Authorization","Bearer "+OP)
                            .header("X-Authorization-Revision",choice.required("revision").asText()).build();
                    var download = client.send(export,handler);
                    assertEquals(200,download.statusCode(),download.body());
                    var events = io.github.rivomesh.Model.JSON.readTree(download.body()).required("events");
                    assertFalse(events.isEmpty());
                    for (var event : events) {
                        assertEquals(id,event.required("tenantId").asText());
                        assertEquals(id,event.required("subjectId").asText());
                    }
                }
                boolean allowed = role.equals("TENANT_AUDITOR");
                assertEquals(allowed,session.required("auditAvailable").asBoolean());
                if (previous != null) assertEquals(409,client.send(previous,handler).statusCode());
                for (String suffix : List.of("","/export")) {
                    previous = HttpRequest.newBuilder(URI.create(base+"/api/tenants/default/audit"+suffix+"?limit=1"))
                            .header("Authorization","Bearer "+OP)
                            .header("X-Authorization-Revision",session.required("revision").asText()).build();
                    var response = client.send(previous,handler);
                    assertEquals(allowed ? 200 : 403,response.statusCode(),response.body());
                    if (allowed) {
                        assertTrue(response.body().contains("ACCOUNT_TENANT_SAVE"),response.body());
                        assertFalse(response.body().contains("migrationAnchor"));
                    }
                }
            }
        }
    }

    @Test void historicalEventsAreScopedBeforePagingWithoutChangingTheChain(@TempDir Path data) throws Exception {
        var owners = new TenantOwnership(List.of(
                new Assignment(new Resource(Kind.TASK,"shared-id"),"red"),
                new Assignment(new Resource(Kind.CONNECTION,"shared-id"),"blue")));
        var red = new AuditProjection("red",owners,"v1",null,null);
        var blue = new AuditProjection("blue",owners,"v1",null,null);
        try (var store = new AuditStore(data,1000)) {
            for (String id : List.of("first","other","second","unknown")) {
                var event = new AuditStore.Event();
                event.at = "2026-01-01T00:00:00Z";
                event.actorId = id;
                event.status = "OK";
                if (id.equals("other")) {
                    event.kind = "WORKSPACE_WRITE_FINISHED";
                    event.subjectId = "shared-id";
                    event.workspaceTable = "hidden_table";
                } else {
                    event.kind = "TASK_COMMITTED";
                    event.taskId = id.equals("unknown") ? "unassigned" : "shared-id";
                }
                store.append(event);
            }
            var original = store.page(0,0,100);
            var page = store.auditTimeline(null,1,Map.of(),red);
            assertEquals("second",actor(page));
            assertFalse(page.containsKey("through"));
            var cursor = (String)page.get("next");
            assertNotNull(cursor);
            assertThrows(TaskService.Conflict.class,()->store.auditTimeline(cursor,1,Map.of(),blue));
            var last = store.auditTimeline(cursor,1,Map.of(),red);
            assertEquals("first",actor(last));
            assertNull(last.get("next"));
            var writes = store.auditTimeline(null,1,Map.of("type","WORKSPACE_CHANGE"),blue);
            assertEquals("other",actor(writes));
            assertFalse(writes.toString().contains("hidden_table"));
            assertEquals(List.of(),store.auditTimeline(null,10,Map.of(),new AuditProjection(null,owners,"v1",null,null)).get("events"));
            assertEquals(original,store.page(0,0,100));
        }
    }

    private static Object actor(Map<String,Object> page) {
        var events = (List<?>)page.get("events");
        assertEquals(1,events.size());
        return ((Map<?,?>)events.get(0)).get("actorId");
    }
}

package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.util.*;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantTaskLifecycleTest {
    @TempDir Path directory;
    final HttpClient client = HttpClient.newHttpClient();
    String base, revision, token = OP, tenantId = "default";

    private com.fasterxml.jackson.databind.JsonNode call(String path, Object body, String request, int status) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(base+"/api/tenants/"+tenantId+"/tasks"+path))
                .header("Authorization","Bearer "+token).header("X-Authorization-Revision",revision);
        if (body != null) builder.header("X-Request-ID",request).header("Content-Type","application/json")
                .method(path.endsWith("/tuning") || path.endsWith("/configuration") || path.endsWith("/configuration/connections") ? "PUT" : "POST",
                        HttpRequest.BodyPublishers.ofString(Model.JSON.writeValueAsString(body)));
        var operation = builder.build();
        var response = client.send(operation,HttpResponse.BodyHandlers.ofString());
        // Reconciliation can briefly own the task between a successful preview and a PUT.
        // Replay only the identical request and revision. Never retry authorization or stale writes.
        for (int attempt = 0; status == 200 && operation.method().equals("PUT") && attempt < 10
                && response.statusCode() == 409
                && "TASK_BUSY".equals(Model.JSON.readTree(response.body()).path("code").asText()); attempt++) {
            assertFalse(response.body().contains("example.test"));
            Thread.sleep(50);
            response = client.send(operation,HttpResponse.BodyHandlers.ofString());
        }
        assertEquals(status,response.statusCode(),path+" "+response.body());
        assertFalse(response.body().contains("example.test"));
        return Model.JSON.readTree(response.body());
    }

    private void verifySelectedGrants() throws Exception {
        String path="/api/tenants/default/settings";
        var page=http(base,"GET",path,ADMIN,null,null);
        assertEquals(200,page.status);
        assertTrue(page.json.at("/resourceChoices/WORKSPACE_WRITE_SUBMIT").toString().contains("warehouse"));
        assertTrue(page.json.at("/resourceChoices/WORKSPACE_WRITE_APPROVE").toString().contains("warehouse"));
        assertTrue(page.json.path("tenantRoles").toString().contains("CHANGE_APPROVER"));
        assertEquals(3,page.json.path("assignableFiles").size());
        assertEquals(page.json.required("tenantPermissions"),page.json.required("assignablePermissions"));
        for (var permission : List.of("CONNECTION_USE","CONNECTION_CONFIGURE","CONNECTION_ARCHIVE","WORKSPACE_WRITE_DIRECT"))
            assertTrue(page.json.at("/resourceChoices/"+permission).toString().contains("warehouse"),permission);
        var tenant=page.json.required("tenant");
        var draft=Model.JSON.createObjectNode().put("expectedRevision",page.json.required("revision").asText());
        for (String field : List.of("name","status","loginMethods","members","selectedGrants","customRoles"))
            if (tenant.has(field)) draft.set(field,tenant.get(field).deepCopy());
        var reader=draft.withObject("/members").withArray("reader");
        if (!reader.toString().contains("TENANT_MEMBER")) reader.add("TENANT_MEMBER");
        reader.removeAll().add("TENANT_MEMBER");
        var selected = draft.withObject("/selectedGrants").putArray("reader");
        selected.addObject().put("permission","WORKSPACE_READ").put("scope","SELECTED")
                .putArray("resourceIds").add("warehouse");
        var granted = http(base,"PUT",path,ADMIN,draft.toString(),"read_one_connection");
        assertEquals(200,granted.status,granted.json.toString());
        var choice = http(base,"GET","/api/session",NEW,null,null).json.at("/tenantChoices/0");
        assertTrue(choice.path("queryAvailable").asBoolean());
        assertFalse(choice.required("taskMenuAvailable").asBoolean());
        assertFalse(choice.required("connectionMenuAvailable").asBoolean());
        assertFalse(choice.path("workspaceWritesAvailable").asBoolean());
        var request = HttpRequest.newBuilder(URI.create(base+"/api/tenants/default/query-connections"))
                .header("Authorization","Bearer "+NEW).header("X-Authorization-Revision",choice.required("revision").asText());
        var directory = client.send(request.build(),HttpResponse.BodyHandlers.ofString());
        assertEquals(200,directory.statusCode(),directory.body());
        var results = Model.JSON.readTree(directory.body());
        assertEquals(1,results.path("connections").size());
        assertEquals("warehouse",results.at("/connections/0/id").asText());
        assertTrue(results.path("unavailable").isEmpty());
        assertFalse(directory.body().contains("test-only"));
        draft.put("expectedRevision",granted.json.required("revision").asText());
        selected.removeAll();
        draft.withObject("/selectedGrants").withArray("reader").addObject().put("permission","WORKSPACE_WRITE_SUBMIT")
                .put("scope","SELECTED").putArray("resourceIds").add("warehouse");
        var saved=http(base,"PUT",path,ADMIN,draft.toString(),"delegate_to_reader");
        assertEquals(200,saved.status,saved.json.toString());
        var stored=http(base,"GET",path,ADMIN,null,null).json.at("/tenant/selectedGrants/reader");
        assertTrue(stored.toString().contains("warehouse"));
        draft.put("expectedRevision",saved.json.required("revision").asText());
        draft.withObject("/customRoles").putArray("reviewers");
        reader.add("reviewers");
        var scope=draft.putObject("roleScopes").putObject("reviewers");
        scope.putArray("files").add("FILE_USER");
        scope.putArray("grants").addObject().put("permission","WORKSPACE_WRITE_APPROVE")
                .put("scope","SELECTED").putArray("resourceIds").add("warehouse");
        draft.put("confirmed",true);
        var assigned=http(base,"PUT",path,ADMIN,draft.toString(),"assign_scoped_reviewers");
        assertEquals(200,assigned.status,assigned.json.toString());
        var settings=http(base,"GET",path,ADMIN,null,null).json;
        assertEquals(scope,settings.at("/tenant/roleScopes/reviewers"));
        var session=http(base,"GET","/api/session",NEW,null,null).json;
        assertTrue(session.path("tenantChoices").toString().contains("FILE_USER"),session.path("tenantChoices").toString());
        draft.put("expectedRevision",settings.required("revision").asText());
        draft.putObject("roleScopes");
        draft.withObject("/customRoles").remove("reviewers");
        draft.set("members",tenant.required("members"));
        draft.set("selectedGrants",tenant.path("selectedGrants").isObject()?tenant.path("selectedGrants"):Model.JSON.createObjectNode());
        var restored=http(base,"PUT","/api/platform/tenants/default",ROOT,draft.toString(),"restore_reader_grants");
        assertEquals(200,restored.status,restored.json.toString());
    }

    @Test void importedTaskAndDiagnosticsRequireOwnershipAndLiveMembership() throws Exception {
        exerciseLifecycle(false);
    }

    @Test void migratedTenantAdminRetainsTaskAccessOnReauthorization() throws Exception {
        exerciseLifecycle(true);
    }

    private void exerciseLifecycle(boolean migrated) throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = directory;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"builder","MEMBER",OP),"create_builder");
            change(tasks,ROOT,"CREATE",null,user(tasks,"manager","MEMBER",ADMIN),"create_manager");
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","VIEWER",NEW),"create_reader");
            var grants = request(revision(tasks));
            var rows = grants.putArray("grants");
            rows.addObject().put("permission","TASK_CREATE").put("scope","ALL").putArray("resourceIds");
            rows.addObject().put("permission","CONNECTION_USE").put("scope","ALL").putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","builder",grants,"grant_builder");
            if (!migrated) {
                grants.put("expectedRevision",revision(tasks));
                rows.addObject().put("permission","CONNECTION_CREATE").put("scope","ALL").putArray("resourceIds");
                change(tasks,ROOT,"DIRECT_GRANTS_SAVE","manager",grants,"grant_manager");
            }
        }
        Files.createDirectories(root.resolve("managed-files"));
        Object extraTarget = null;
        var draft = new LinkedHashMap<String,Object>(Map.of("id","orders_sync","sourceScope","orders",
                "table","invoice","targetScope","reporting"));
        try (var connections = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            var from = connections.save(null,Model.JSON.valueToTree(Map.of("id","source","name","Orders",
                    "product","MYSQL","endpoint","jdbc:mysql://example.test:3306/orders","username","reader",
                    "roles",Map.of("SOURCE",Map.of("database","orders")))));
            var to = connections.save(null,Model.JSON.valueToTree(Map.of("id","warehouse","name","Warehouse",
                    "product","POSTGRESQL","endpoint","jdbc:postgresql://example.test:5432/warehouse","username","writer","credential","test-only",
                    "roles",Map.of("SINK",Map.of("businessSchema","reporting")))));
            if (migrated) connections.save(null,Model.JSON.valueToTree(Map.of("id","zgauss","name","Gauss",
                    "product","GAUSSDB","endpoint","jdbc:postgresql://example.test:8001,backup.test:8002/orders","username","reader",
                    "credential","test-only","roles",Map.of("SINK",Map.of()))));
            if (!migrated) {
                var backup = connections.save(null,Model.JSON.valueToTree(Map.of("id","warehouse2","name","Warehouse 2",
                        "product","POSTGRESQL","endpoint","jdbc:postgresql://example.test:5432/warehouse2","username","writer",
                        "roles",Map.of("SINK",Map.of("businessSchema","replica")))));
                extraTarget=Map.of("id","warehouse2","revision",backup.get("revision"));
            }
            draft.put("source",Map.of("id","source","revision",from.get("revision")));
            draft.put("target",Map.of("id","warehouse","revision",to.get("revision")));
        }
        var stage = directory.resolve("stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TenantDirectory.Login.TOKEN);
        var candidate = TenantPreflight.read(stage.resolve("controller.candidate"));
        var tenant = candidate.accounts.tenants.get("default");
        var members = new LinkedHashMap<>(tenant.members());
        members.put("builder",Set.of("TENANT_MEMBER","DATA_DEVELOPER","TENANT_ADMIN"));
        members.put("manager",migrated ? Set.of("TENANT_ADMIN") : Set.of("TENANT_MEMBER","DATA_DEVELOPER","CONNECTION_CREATOR"));
        members.put("reader",Set.of("TENANT_VIEWER"));
        candidate.accounts.tenants.put("default",new TenantDirectory.Tenant(tenant.name(),tenant.status(),
                tenant.loginMethods(),members,tenant.customRoles(),tenant.selectedGrants(),tenant.version(),
                Map.of(TenantDirectory.Quota.TASKS,1L,TenantDirectory.Quota.CONCURRENT_TASKS,1L)));
        candidate.accounts.tenants.put("other",new TenantDirectory.Tenant("Other",tenant.status(),tenant.loginMethods(),
                Map.of("builder",Set.of("TENANT_ADMIN","TASK_OPERATOR","DATA_DEVELOPER")),Map.of(),Map.of(),1));
        if (migrated) {
            TenantRoleMigration.migrate(candidate, Map.of());
            var event = AccountDirectory.event(candidate.accounts,"TENANT_ROLES_MIGRATE","default",null);
            event.actorId = "tenant-migration";
            candidate.auditOutbox.add(event);
        }
        Files.write(root.resolve("controller.json"),Model.JSON.writeValueAsBytes(candidate));
        var backend = new PlatformTest.Backend();
        var workers = new PlatformTest.Workers();
        try (var tasks = new TaskService(config,backend,workers); var server = new ConsoleServer(config,tasks)) {
            server.start();
            base = "http://127.0.0.1:"+server.port();
            if (migrated) verifySelectedGrants();
            revision = http(base,"GET","/api/session/tenants/default",OP,null,null).json.required("revision").asText();
            if (migrated) {
                var directory = base+"/api/tenants/default/connections";
                var request = HttpRequest.newBuilder(URI.create(directory)).header("Authorization","Bearer "+OP)
                        .header("X-Authorization-Revision", revision);
                var handler = HttpResponse.BodyHandlers.ofString();
                var row = Model.JSON.readTree(client.send(request.build(),handler).body()).at("/connections/0");
                assertTrue(row.path("canReadMetrics").asBoolean());
                assertTrue(row.path("canEdit").asBoolean());
                assertFalse(row.has("credential"));
                var edit = request.copy().header("Content-Type","application/json").header("X-Request-ID","edit_connection")
                        .PUT(HttpRequest.BodyPublishers.ofString("{\"expectedRevision\":\"stale\"}"));
                assertEquals(403,client.send(edit.uri(URI.create(directory+"/foreign")).build(),handler).statusCode());
                assertEquals(409,client.send(edit.uri(URI.create(directory+"/"+row.path("id").asText())).build(),handler).statusCode());
                var connection = directory+"/"+row.required("id").asText();
                assertEquals(200,client.send(request.uri(URI.create(connection+"/metrics?days=1")).build(),handler).statusCode());
                assertEquals(403,client.send(request.uri(URI.create(directory+"/foreign/metrics")).build(),handler).statusCode());
                var probe = request.copy().header("Content-Type","application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"expectedRevision\":\"stale\"}"));
                for (String command : List.of("gauss-source-options","gauss-replication-slot")) {
                    assertEquals(403,client.send(probe.uri(URI.create(directory+"/foreign/"+command)).build(),handler).statusCode());
                }
                var staleProbe = client.send(probe.uri(URI.create(connection+"/gauss-source-options")).build(),handler);
                assertEquals(409,staleProbe.statusCode(),staleProbe.body());
                assertTrue(staleProbe.body().contains("CONNECTION_REVISION_CHANGED"));
                var tenantBase = base+"/api/tenants/default";
                var products = client.send(request.uri(URI.create(tenantBase+"/connection-products")).build(),handler);
                assertTrue(products.body().contains("KAFKA") && products.body().contains("REDIS_STREAMS"));
                var options = client.send(request.uri(URI.create(tenantBase+"/wizard-connections")).build(),handler);
                assertEquals(200,options.statusCode(),options.body());
                assertTrue(options.body().contains("SOURCE"));
                var queries = client.send(request.uri(URI.create(tenantBase+"/query-connections?limit=1")).build(),handler);
                assertEquals(200,queries.statusCode(),queries.body());
                assertEquals("source",Model.JSON.readTree(queries.body()).at("/unavailable/0/id").asText());
                var page = client.send(request.uri(URI.create(tenantBase+"/query-connections?after=source")).build(),handler);
                var available = Model.JSON.readTree(page.body()).path("connections");
                assertEquals("warehouse",available.at("/0/id").asText(),page.body());
                assertEquals("zgauss",available.at("/1/id").asText(),page.body());
                var writes = client.send(request.uri(URI.create(tenantBase+"/workspace-write-connections")).build(),handler);
                assertEquals(200,writes.statusCode(),writes.body());
                for (var permission : WorkspaceWrites.WRITE_PERMISSIONS)
                    assertTrue(writes.body().contains(permission.name()),writes.body());
                var gauss = Model.JSON.readTree(client.send(request.uri(URI.create(directory)).build(),handler).body()).at("/connections/2");
                assertEquals("zgauss",gauss.required("id").asText());
                var payload = Map.of("expectedRevision",gauss.required("revision"),"name","Edited",
                        "endpoint",gauss.required("endpoint"),"username",gauss.required("username"),"roles",Map.of("SINK",Map.of()));
                var change = request.copy().uri(URI.create(directory+"/zgauss")).header("Content-Type","application/json")
                        .header("X-Request-ID","edit_gauss").PUT(HttpRequest.BodyPublishers.ofString(Model.JSON.writeValueAsString(payload)));
                var edited = client.send(change.build(),handler);
                assertEquals(200,edited.statusCode(),edited.body());
                assertEquals("Edited",Model.JSON.readTree(edited.body()).required("name").asText());
                assertFalse(edited.body().contains("test-only"));
                var rename = Map.of("name","Sales", "expectedRevision",row.required("metadataRevision").asText());
                var update = request.uri(URI.create(connection+"/metadata")).header("X-Request-ID","rename_sales")
                        .header("Content-Type","application/json")
                        .PUT(HttpRequest.BodyPublishers.ofString(Model.JSON.writeValueAsString(rename)));
                var saved = client.send(update.build(),handler);
                assertEquals(200,saved.statusCode(),saved.body());
            }
            assertTrue(call("",null,null,200).path("canImport").asBoolean());
            var foreign = new LinkedHashMap<>(draft);
            foreign.put("source",Map.of("id","unowned","revision",UUID.randomUUID().toString()));
            call("/import/preview",foreign,"preview_foreign",403);
            call("",foreign,"import_foreign",403);
            call("/import/preview",draft,"preview_draft",200);
            assertTrue(call("",null,null,200).path("tasks").isEmpty());
            if (!migrated) {
                token=ADMIN;
                revision=http(base,"GET","/api/session/tenants/default",token,null,null).json.required("revision").asText();
                assertTrue(call("",null,null,200).path("canImport").asBoolean());
            }
            var multi = new LinkedHashMap<>(draft);
            multi.put("additionalTargets", List.of(Map.of("target",foreign.get("source"),"targetScope","replica")));
            call("/import/preview",multi,"preview_other_sink",403);
            if (!migrated) {
                multi.put("additionalTargets", List.of(Map.of("target",extraTarget,"targetScope","replica")));
                call("/import/preview",multi,"preview_second_sink",200);
                multi.put("additionalTargets", List.of(Map.of("target",extraTarget,"targetScope","wrong")));
                call("/import/preview",multi,"preview_wrong_scope",400);
                multi.put("additionalTargets", List.of(Map.of("target",draft.get("target"),"targetScope","reporting")));
                call("/import/preview",multi,"duplicate_sink",400);
                var create=HttpRequest.newBuilder(URI.create(base+"/api/tenants/default/connections"))
                        .header("Authorization","Bearer "+token).header("X-Authorization-Revision",revision)
                        .header("X-Request-ID","create_extra").header("Content-Type","application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("""
                            {"id":"extra","name":"Extra","product":"POSTGRESQL","endpoint":"jdbc:postgresql://example.test:5432/newdb",
                             "username":"writer","roles":{"SINK":{"businessSchema":"reporting"}}}
                            """)).build();
                var result=client.send(create,HttpResponse.BodyHandlers.ofString());
                assertEquals(201,result.statusCode(),result.body());
                token=OP;
                revision=http(base,"GET","/api/session/tenants/default",token,null,null).json.required("revision").asText();
            }
            Object creation = draft;
            if (migrated) {
                var source = Model.JSON.valueToTree(draft.get("source"));
                var target = Model.JSON.valueToTree(draft.get("target"));
                var pins = Map.of("source",Map.of("id","source","revision",source.path("revision"),"role","SOURCE"),
                        "targets",Map.of("target-1",Map.of("id","warehouse","revision",target.path("revision"),"role","SINK")));
                var document = Model.JSON.readTree("""
                        {"formatVersion":1,"pipelineId":"orders_sync","nodeId":"console-worker",
                         "source":{"type":"MYSQL","clusterId":"orders-source","serverId":4202635627},
                         "databases":["orders"],"targets":[{"id":"target-1","product":"POSTGRESQL","metadataSchema":"sync_meta",
                         "mappings":{"orders":"reporting"},"uniquePolicy":"DOWNGRADE_BUSINESS"}],
                         "journal":{"mode":"LOCAL","maxBytes":1073741824,"namespace":"sync_log"}}
                        """);
                creation = Map.of("config",document,"bindings",pins);
                call("/import/preview",creation,"preview_full_draft",200);
            }
            call("",creation,"import_draft",201);
            call("",creation,"import_draft",201);
            var second = new LinkedHashMap<>(draft);
            second.put("id","other_sync");
            assertTrue(call("",second,"second_import",409).toString().contains("TENANT_QUOTA_TASKS"));
            var task = call("/orders_sync",null,null,200).at("/tasks/0");
            assertTrue(task.path("actions").toString().contains("START"),task.toString());
            assertTrue(task.path("canTune").asBoolean());
            var tuning = Map.of("expectedRevision",task.required("revision").asText(),"tuning",Map.of("chunkSize",999));
            call("/unowned/tuning",tuning,"foreign_tune",403);
            call("/orders_sync/tuning",tuning,"tune_orders",200);
            task = call("/orders_sync",null,null,200).at("/tasks/0");
            assertEquals(999,task.at("/tuning/chunkSize").intValue());
            if (migrated) {
                var saved = call("/orders_sync/configuration",null,null,200);
                var editable = (com.fasterxml.jackson.databind.node.ObjectNode)saved.required("config");
                editable.put("chunkSize",998);
                var edit = Map.of("expectedRevision",saved.required("revision"),"config",editable);
                assertTrue(call("/orders_sync/configuration/validate",edit,"validate_config",200).path("changedPaths").toString().contains("chunkSize"));
                call("/orders_sync/configuration",edit,"edit_config",200);
                task = call("/orders_sync",null,null,200).at("/tasks/0");
                assertEquals(998,task.at("/tuning/chunkSize").intValue());
                call("/orders_sync/configuration",edit,"stale_config",409);
                saved=call("/orders_sync/configuration",null,null,200);
                editable=(com.fasterxml.jackson.databind.node.ObjectNode)saved.required("config");
                call("/orders_sync/actions",Map.of("action","FAILURE_REVIEW","expectedRevision",saved.required("revision"),
                        "subscriptionId","missing","errorCount",1),"unknown_review",400);
                call("/unowned/recovery-plans",Map.of("subscriptionId","target-1"),"unknown_plan",403);
                call("/orders_sync/validations?limit=20",null,null,200);
                call("/unowned/validations?limit=20",null,null,403);
                call("/orders_sync/actions",Map.of("action","RESUME_TARGET","expectedRevision",saved.required("revision"),
                        "subscriptionId","missing","errorCount",1),"unknown_target",400);
                call("/orders_sync/actions",Map.of("action","REPAIR_PLAN","expectedRevision",saved.required("revision")),
                        "missing_plan",400);
                var bindingPath="/orders_sync/configuration/connections";
                assertEquals(editable,call(bindingPath,null,null,200).required("config"));
                var yaml=saved.required("yaml").asText();
                call("/orders_sync/configuration/validate",Map.of("yaml",yaml,"expectedRevision",saved.required("revision")),"yaml_preview",200);
                var backupKey=java.util.Base64.getEncoder().encodeToString(new byte[32]);
                var archive=TaskConfigurationBackup.create("orders_sync",yaml,backupKey);
                call("/orders_sync/configuration/backup/validate",Map.of("archive",archive,"backupKey",backupKey,
                        "expectedRevision",saved.required("revision")),"backup_preview",200);
                var same=Map.of("expectedRevision",saved.required("revision"),"bindings",Map.of("source",draft.get("source")));
                call(bindingPath+"/validate",same,"preview_binding",200);
                call(bindingPath+"/validate",Map.of("expectedRevision",saved.required("revision"),
                        "bindings",Map.of("source",Map.of("id","foreign","revision",UUID.randomUUID().toString()))),"foreign_binding",403);
                call("/orders_sync/configuration/route-cutover",Map.of("expectedRevision","stale","config",editable),"stale_routes",409);
                var added=editable.deepCopy();
                added.withArray("targets").add(added.withArray("targets").get(0).deepCopy());
                ((com.fasterxml.jackson.databind.node.ObjectNode)added.at("/targets/1")).put("id","new-target");
                added.withObject("/connectionBindings/targets").putObject("new-target").put("role","SINK")
                        .put("id","foreign").put("revision",UUID.randomUUID().toString());
                call("/orders_sync/configuration/validate",Map.of("expectedRevision",saved.required("revision"),"config",added),"foreign_target",403);
                var bindings = editable.remove("connectionBindings");
                editable.put("pipelineId","second_sync");
                call("/import/preview",Map.of("yaml",yaml.replace("orders_sync","second_sync")),"preview_yaml",409);
                call("/import/preview",Map.of("bindings",bindings,"config",editable),"preview_full",409);
            }
            var action = Map.of("expectedRevision",task.required("revision").asText(),"action","ARCHIVE_TASK");
            call("/unowned/actions",action,"reject_foreign",403);
            var original = revision;
            tenantId = "other";
            revision = http(base,"GET","/api/session/tenants/other",OP,null,null).json.required("revision").asText();
            assertTrue(call("",null,null,200).path("tasks").isEmpty());
            call("/orders_sync",null,null,403);
            call("/import/preview",draft,"foreign_preview",403);
            call("",draft,"foreign_import",403);
            call("/orders_sync/actions",action,"foreign_archive",403);
            call("/orders_sync/tuning",tuning,"foreign_tuning",403);
            call("/orders_sync/diagnostics",null,null,403);
            call("/orders_sync/diagnostic-bundle",null,null,403);
            call("/orders_sync/metrics?metric=pending_transactions&days=1",null,null,403);
            call("/orders_sync/diagnostics",Map.of("days",1),"foreign_prune",403);
            tenantId = "default";
            token = NEW;
            revision = http(base,"GET","/api/session/tenants/default",token,null,null).json.required("revision").asText();
            var readOnly = call("/orders_sync",null,null,200).at("/tasks/0");
            assertEquals("source",readOnly.at("/connectionBindings/source/id").asText());
            assertEquals("warehouse",readOnly.at("/connectionBindings/targets/target-1/id").asText());
            assertEquals(Model.JSON.valueToTree(draft.get("source")).path("revision"),readOnly.at("/connectionBindings/source/revision"));
            assertEquals(3,readOnly.at("/connectionBindings/source").size());
            assertTrue(readOnly.path("actions").isEmpty());
            assertFalse(readOnly.path("canCleanupDiagnostics").asBoolean());
            call("/orders_sync/actions",action,"reader_archive",403);
            call("/orders_sync/diagnostics",Map.of("days",1),"reader_cleanup",403);
            assertFalse(call("/orders_sync/diagnostics",null,null,200).has("failureContexts"));
            call("/orders_sync/diagnostics?decodeProgress=true",null,null,403);
            call("/orders_sync/configuration",null,null,403);
            call("/orders_sync/configuration/connections",null,null,403);
            call("/orders_sync/validations?limit=20",null,null,403);
            call("/orders_sync/gaps",Map.of("subscriptionId","target-1"),"reader_gap",403);
            call("/orders_sync/failure-evidence/"+UUID.randomUUID(),null,null,403);
            call("/orders_sync/actions",Map.of("action","SKIP_TRANSACTION","expectedRevision",task.required("revision")),"reader_skip",403);
            call("/orders_sync/actions",Map.of("action","VALIDATE","expectedRevision",task.required("revision")),"reader_validate",403);
            call("/orders_sync/actions",Map.of("action","REPAIR_EXECUTE","expectedRevision",task.required("revision")),"reader_repair",403);
            call("/orders_sync/configuration/connections",Map.of(),"reader_rebind",403);
            call("/orders_sync/configuration/target-addition",Map.of(),"reader_add",403);
            call("/orders_sync/configuration/route-cutover",Map.of(),"reader_route",403);
            call("/orders_sync/capture-recovery",null,null,403);
            call("/orders_sync/gauss-ddl/review",Map.of("expectedRevision","x","failureGeneration",1),"reviewDenied",403);
            call("/orders_sync/gauss-ddl/apply",Map.of("expectedRevision",UUID.randomUUID().toString(),"failureGeneration",1,"approvedSha256","a".repeat(64)),UUID.randomUUID().toString(),403);
            token = OP;
            revision = original;
            call("/orders_sync/actions",Map.of("expectedRevision",task.required("revision").asText(),
                    "action","DELETE_ARCHIVED_TASK"),"reject_delete",403);
            call("/orders_sync/actions",action,"archive_orders",202);
            call("/orders_sync/actions",action,"archive_orders",202);
            task = call("/orders_sync",null,null,200).at("/tasks/0");
            assertEquals("ARCHIVED",task.path("desired").asText());
            call("/orders_sync/actions",Map.of("expectedRevision",task.required("revision").asText(),
                    "action","RESTORE_ARCHIVED_TASK"),"restore_orders",202);
            for (var endpoint : List.of("diagnostics","diagnostic-bundle","metrics"))
                call("/unowned/"+endpoint,null,null,403);
            call("/orders_sync/diagnostics",null,null,200);
            call("/orders_sync/diagnostic-bundle",null,null,200);
            var logs = root.resolve("logs");
            for (String name : List.of("orders_sync.log.events.1","orders_sync.log.failures","unowned.log.events.1")) {
                var file = Files.writeString(logs.resolve(name),"");
                Files.setLastModifiedTime(file,java.nio.file.attribute.FileTime.fromMillis(1));
            }
            call("/unowned/diagnostics",Map.of("days",1),"foreign_cleanup",403);
            assertEquals(1,call("/orders_sync/diagnostics",Map.of("days",1),"cleanup_orders",200)
                    .required("removedSegments").intValue());
            assertTrue(Files.exists(logs.resolve("orders_sync.log.failures")));
            assertTrue(Files.exists(logs.resolve("unowned.log.events.1")));
            task = call("/orders_sync",null,null,200).at("/tasks/0");
            synchronized (backend) {
                backend.initialize("orders_sync");
                backend.states.get("orders_sync").put("generation","generation-1");
                backend.states.get("orders_sync").put("pending_transactions",7L);
                backend.states.get("orders_sync").put("phase","SNAPSHOT");
                backend.states.get("orders_sync").put("maxBytes",1048576L);
                backend.states.get("orders_sync").put("pendingBytes",4096L);
                backend.states.get("orders_sync").put("identityBytes",-1L);
                backend.states.get("orders_sync").put("completed_tables",2L);
                backend.states.get("orders_sync").put("table_count",4L);
                backend.states.get("orders_sync").put("snapshot_rows","9007199254740993");
                backend.states.get("orders_sync").put("snapshotAcknowledgments",Map.of("target-1",2L,"foreign",9L));
                backend.states.get("orders_sync").put("snapshotAcknowledgedRows",Map.of("target-1",121L));
                backend.states.get("orders_sync").put("subscriptions",List.of(
                        Map.of("id","target-1","acknowledged",42L,"errorCode","private-marker"),
                        Map.of("id","not-configured","acknowledged",55L)));
            }
            var start = Map.of("expectedRevision",task.required("revision").asText(),"action","START");
            call("/orders_sync/actions",start,"start_orders",202);
            PlatformTest.await(() -> workers.active.get() == 1);
            call("/orders_sync/actions",start,"start_orders",202);
            assertEquals(1,workers.starts.get());
            PlatformTest.await(() -> tasks.workspaceMetricsSubject("orders_sync",null) != null);
            PlatformTest.await(() -> "RUNNING".equals(tasks.view("orders_sync").get("workerState")));
            var snapshot = call("",null,null,200).at("/tasks/0");
            assertTrue(snapshot.path("statusAvailable").asBoolean());
            assertEquals("RUNNING",snapshot.path("workerState").asText());
            assertTrue(snapshot.path("workerSlotOccupied").asBoolean());
            var status = (com.fasterxml.jackson.databind.node.ObjectNode)snapshot.required("status").deepCopy();
            assertEquals(1048576L,status.remove("maxBytes").asLong());
            assertEquals(4096L,status.remove("pendingBytes").asLong());
            assertEquals(0,status.remove("error_count").asInt());
            token = NEW;
            revision = http(base,"GET","/api/session/tenants/default",token,null,null).json.required("revision").asText();
            var readerStatus = call("/orders_sync",null,null,200).at("/tasks/0/status");
            assertEquals("RUNNING",readerStatus.required("run_state").asText());
            assertFalse(readerStatus.has("error_count"));
            token = OP;
            revision = original;
            assertFalse(status.has("identityBytes"));
            assertEquals("target-1",snapshot.at("/destinations/0/id").asText());
            assertEquals(Model.JSON.valueToTree(Map.of("run_state","RUNNING","pending_transactions",7,
                    "phase","SNAPSHOT","completed_tables",2,"table_count",4,"snapshot_rows","9007199254740993",
                    "snapshotAcknowledgments",Map.of("target-1",2),"snapshotAcknowledgedRows",Map.of("target-1","121"),"subscriptions",
                    List.of(Map.of("id","target-1","acknowledged",42)))),status);
            if (migrated) {
                token = ADMIN;
                revision = http(base,"GET","/api/session/tenants/default",token,null,null).json.required("revision").asText();
                var details = call("/orders_sync",null,null,200).at("/tasks/0");
                assertFalse(details.required("operations").isEmpty());
                assertFalse(details.at("/operations/0").has("result"));
                WorkerDiagnostics.observeFailure(logs.resolve("orders_sync.log"), """
                        {"at":"2026-12-07T02:12:14Z","phase":"SOURCE_DECODE","code":"GAUSSDB_CDC_CSN_ORDER_INVALID",
                         "gaussCnOrder":{"kind":"REPEATED_CSN","lastCsn":"20","nextCsn":"20","wirePosition":"20",
                         "currentCsn":"0","payload":"private-marker"}}
                        """);
                var bundle = call("/orders_sync/diagnostic-bundle",null,null,200);
                assertEquals("REPEATED_CSN",bundle.at("/failureContexts/0/gaussCnOrder/kind").asText());
                assertFalse(bundle.toString().contains("private-marker"));
                assertFalse(bundle.has("sourceEndpoints"));
                var history = call("/orders_sync/configuration",null,null,200);
                assertTrue(history.has("versions"));
                assertTrue(history.path("yaml").asText().contains("orders_sync"));
                assertFalse(history.toString().contains("jdbc:"));
                call("/unowned/configuration",null,null,403);
                call("/unowned/capture-recovery",null,null,403);
                call("/orders_sync/gauss-ddl/review",Map.of("expectedRevision",UUID.randomUUID().toString(),"failureGeneration",1),"staleReview",409);
                call("/orders_sync/gauss-ddl/apply",Map.of("expectedRevision",UUID.randomUUID().toString(),"failureGeneration",1,"approvedSha256","a".repeat(64)),UUID.randomUUID().toString(),409);
            }
            var metrics = call("/orders_sync/metrics?metric=pending_transactions&days=1",null,null,200);
            assertTrue(metrics.path("buckets").isArray());
            token = OP;
            revision = original;
            call("/orders_sync/actions",Map.of("expectedRevision",PlatformTest.revision(tasks,"orders_sync"),
                    "action","PAUSE"),"pause_orders",202);
            PlatformTest.await(() -> backend.pauses.get() == 1 && workers.active.get() == 0
                    && "PAUSED".equals(((Map<?,?>) tasks.view("orders_sync").get("status")).get("run_state")));
            task = call("/orders_sync",null,null,200).at("/tasks/0");
            assertTrue(task.path("actions").toString().contains("RESUME"),task.toString());
            call("/orders_sync/actions",Map.of("expectedRevision",task.required("revision").asText(),
                    "action","RESUME","errorCount",task.required("errorCount").longValue()),"resume_orders",202);
            PlatformTest.await(() -> backend.resumes.get() == 1 && workers.active.get() == 1);
            revision = "stale";
            call("/orders_sync/diagnostics",null,null,409);
            assertEquals(1,workers.active.get());
        }
        try (var reopened = new TaskService(config,backend,workers)) {
            PlatformTest.await(() -> workers.active.get() == 1);
            assertEquals("RUNNING",reopened.view("orders_sync").get("desired"));
            try (var server = new ConsoleServer(config,reopened)) {
                server.start();
                base = "http://127.0.0.1:"+server.port();
                revision = http(base,"GET","/api/session/tenants/default",OP,null,null).json.required("revision").asText();
                if (migrated) {
                    var pinned = Model.JSON.valueToTree(draft.get("source")).required("revision").asText();
                    Map<String,Object> rotated;
                    try (var registry = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
                        registry.rotateDelegatedCredential("source",Model.JSON.valueToTree(Map.of(
                                "expectedRevision",pinned,"credential","rotated-test-only")),AccountGrants.ResourceScope.ALL,null);
                        rotated = registry.get("source");
                    }
                    call("/orders_sync/actions",Map.of("expectedRevision",PlatformTest.revision(reopened,"orders_sync"),
                            "action","PAUSE"),"pause_rotated",202);
                    PlatformTest.await(() -> backend.pauses.get() == 2 && workers.active.get() == 0);
                    var paused = call("/orders_sync",null,null,200).at("/tasks/0");
                    assertEquals("PAUSED",paused.path("desired").asText());
                    assertEquals(pinned,paused.at("/connectionBindings/source/revision").asText());
                    var rejected = call("/orders_sync/actions",Map.of("expectedRevision",paused.required("revision").asText(),
                            "action","RESUME","errorCount",paused.required("errorCount").longValue()),"resume_rotated",409);
                    assertEquals("CONNECTION_REVISION_CHANGED",rejected.path("code").asText());
                    var bindingPath = "/orders_sync/configuration/connections";
                    var patch = Map.of("expectedRevision",paused.required("revision"),"bindings",
                            Map.of("source",Map.of("id","source","revision",rotated.get("revision"),"role","SOURCE")));
                    call(bindingPath+"/validate",patch,"preview_rotated",200);
                    call(bindingPath,patch,"save_rotated",200);
                    var updated = call("/orders_sync",null,null,200).at("/tasks/0");
                    assertEquals(rotated.get("revision"),updated.at("/connectionBindings/source/revision").asText());
                    assertEquals("PAUSED",updated.path("desired").asText());
                }
                call("/orders_sync/actions",Map.of("expectedRevision",PlatformTest.revision(reopened,"orders_sync"),
                        "action","STOP"),"stop_orders",202);
                PlatformTest.await(() -> workers.active.get() == 0);
                if (migrated) {
                    for (var product : Map.of("KAFKA","kafka://broker:9092","REDIS_STREAMS","redis://broker:6379/0").entrySet()) {
                        var id = product.getKey().toLowerCase(java.util.Locale.ROOT);
                        var input = Map.of("name",id,"id",id,"product",product.getKey(),"endpoint",product.getValue(),
                                "username","","roles",Map.of("SINK",Map.of()));
                        var create = HttpRequest.newBuilder(URI.create(base+"/api/tenants/default/connections"))
                                .header("Authorization","Bearer "+OP).header("X-Authorization-Revision",revision)
                                .header("X-Request-ID","create_"+id).header("Content-Type","application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(Model.JSON.writeValueAsString(input)));
                        var response = client.send(create.build(),HttpResponse.BodyHandlers.ofString());
                        assertEquals(201,response.statusCode(),response.body());
                        revision = http(base,"GET","/api/session/tenants/default",OP,null,null).json.required("revision").asText();
                    }
                }
            }
        }
    }
}

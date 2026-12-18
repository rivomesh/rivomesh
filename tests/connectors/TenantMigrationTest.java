package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static org.junit.jupiter.api.Assertions.*;

class TenantMigrationTest {
    @TempDir Path dir;

    @Test void roleCutoverPreservesNarrowScopesAndRequiresExplicitSensitiveGrants() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        try (var service = fixture.service(config)) {
            activate(service);
            change(service,ROOT,"CREATE",null,user(service,"reader","MEMBER",OP),"create_reader_role");
            var grant = request(revision(service));
            grant.putArray("grants").addObject().put("permission","WORKSPACE_READ").put("scope","SELECTED")
                    .putArray("resourceIds").add("db1");
            change(service,ROOT,"DIRECT_GRANTS_SAVE","reader",grant,"grant_reader_role");
        }
        var registry = TenantPreflight.read(Path.of(config.dataDirectory,"controller.json"));
        var state = registry.accounts;
        state.tenants.put("default",new TenantDirectory.Tenant("Default",TenantDirectory.Status.ACTIVE,Set.of(TOKEN),
                java.util.Map.of("legacy-admin",Set.of("TENANT_ADMIN"),"reader",Set.of("DATA_EXECUTOR","DATA_READER","FILE_USER")),
                java.util.Map.of(),java.util.Map.of(),1));
        state.tenantOwners = List.of("db1","db2").stream().map(id -> new TenantOwnership.Assignment(
                new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,id),"default")).toList();
        state.users.get("reader").nodeIds = List.of("east");
        var previous = state.revision;
        TenantRoleMigration.migrate(registry,java.util.Map.of());
        assertNotEquals(previous,state.revision);
        assertEquals(List.of("east"),state.users.get("reader").nodeIds);
        assertTrue(state.users.get("reader").grants.isEmpty());
        var member = TenantDirectory.membership(state,"reader",TOKEN,"default");
        assertEquals(Set.of("db1"),member.grants().scope(AccountGrants.Permission.WORKSPACE_READ).ids());
        assertFalse(member.grants().allows(AccountGrants.Permission.WORKSPACE_WRITE_DIRECT));
        assertEquals(List.of("FILE_USER"),member.fileRoles());
        var admin = TenantDirectory.membership(state,"legacy-admin",TOKEN,"default");
        assertEquals(Set.of("FILE_MANAGER","FILE_USER","FILE_DOWNLOADER"),Set.copyOf(admin.fileRoles()));
        var grants = admin.grants();
        for (var permission : List.of("TASK_CREATE","TASK_READ","TASK_CONTROL","CONNECTION_CREATE","CONNECTION_USE",
                "CONNECTION_CONFIGURE","CONNECTION_TEST","CONNECTION_ARCHIVE","AUDIT_READ","WORKSPACE_READ"))
            assertTrue(grants.allows(AccountGrants.Permission.valueOf(permission)),permission);
        for (var permission : List.of("WORKSPACE_WRITE_DIRECT","WORKSPACE_WRITE_APPROVE","WORKSPACE_WRITE_SUBMIT"))
            assertTrue(grants.allows(AccountGrants.Permission.valueOf(permission)),permission);
        var read = new TenantDirectory.ConnectionAccess("default",new TenantOwnership(state.tenantOwners),
                "fixture",grants,new AccountGrants.Effective(admin.selectedGrants()),admin.permissions(),admin.roles()).reader("legacy-admin");
        assertTrue(read.mayRead("db1") && read.mayRead("db2"));
        assertFalse(read.mayRead("foreign"));
        assertEquals(Set.of("TENANT_ADMIN"),state.tenants.get("default").members().get("legacy-admin"));
        var view = Model.JSON.valueToTree(AccountDirectory.view(state));
        assertEquals(6,view.required("tenantRoles").size());
        assertEquals(3,view.required("defaultRoles").size());
        var update = (com.fasterxml.jackson.databind.node.ObjectNode)view.at("/tenants/default");
        update.withObject("/members").withArray("reader").add("CHANGE_APPROVER");
        assertEquals("TENANT_SENSITIVE_CONFIRMATION_REQUIRED",assertThrows(TaskService.Conflict.class,
                ()->TenantDirectory.save(state,"default",update,"legacy-admin",false)).getMessage());
        update.put("confirmed",true);
        TenantDirectory.save(state,"default",update,"legacy-admin",false);
        assertTrue(TenantDirectory.membership(state,"reader",TOKEN,"default").grants()
                .allows(AccountGrants.Permission.WORKSPACE_WRITE_APPROVE));
        assertTrue(TenantRoleMigration.migrate(registry,java.util.Map.of()).isEmpty());
    }

    @Test void interruptedUploadHasNoVisibleHeadAndCanResumeAfterRestart() throws Exception {
        var files = new ManagedFiles(dir,null,null,()->{});
        String id = java.util.UUID.randomUUID().toString();
        var csv = Model.JSON.createObjectNode().put("kind","CSV").put("name","first.csv").put("base64","YSxiCg==");
        assertThrows(IOException.class,()->files.upload(id,csv,null,(published,writes) -> {
            assertFalse(published);
            throw new IOException("controller unavailable");
        }));
        var restarted = new ManagedFiles(dir,null,null,()->{});
        assertTrue(restarted.list("").files().isEmpty());
        assertThrows(java.util.NoSuchElementException.class,()->restarted.download(id,1));
        var different = csv.deepCopy().put("base64","YyxkCg==");
        assertThrows(TaskService.Conflict.class,()->restarted.upload(id,different,null,(published,writes) -> fail()));
        var saved = restarted.upload(id,csv,null,(published,writes) -> assertFalse(published));
        assertEquals(id,saved.id());
        assertEquals("YSxiCg==",restarted.download(id,1).base64());
        assertThrows(SecurityException.class,()->restarted.upload(id,csv,null,(published,writes) -> {
            assertTrue(published);
            throw new SecurityException("FORBIDDEN");
        }));
    }

    @Test void tenantFileRolesSeparateUseDownloadAndVersionManagement() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","MEMBER",OP),"create_file_reader");
        }
        var files = new ManagedFiles(root.resolve("managed-files"),null,null,()->{});
        var csv = Model.JSON.createObjectNode().put("kind","CSV").put("name","first.csv").put("base64","YSxiCg==");
        var first = files.upload(null,csv,null);
        Files.createDirectories(root.resolve("connections"));
        Path stage = dir.resolve("file-stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        var orphan = files.upload(null,csv.put("name","unassigned.csv"),null);
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port(),url = base+"/api/tenants/default/managed-files";
            var client = java.net.http.HttpClient.newHttpClient();
            var handler = java.net.http.HttpResponse.BodyHandlers.ofString();
            java.net.http.HttpRequest previous = null;
            for (var role : List.of("FILE_USER","FILE_DOWNLOADER","FILE_MANAGER")) {
                var edit = request(revision(tasks)).put("name","Default").put("status","ACTIVE");
                edit.putArray("loginMethods").add("TOKEN");
                var members = edit.putObject("members");
                members.putArray("legacy-admin").add("TENANT_ADMIN");
                members.putArray("reader").add(role);
                var saved = http(base,"PUT","/api/platform/tenants/default",ROOT,edit.toString(),"file_role_"+role);
                assertEquals(200,saved.status,saved.json.toString());
                var session = http(base,"GET","/api/session",OP,null,null).json;
                assertEquals(role,session.at("/tenantChoices/0/fileRoles/0").asText());
                var call = java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                        .header("Authorization","Bearer "+OP).header("Content-Type","application/json")
                        .header("X-Authorization-Revision",session.at("/tenantChoices/0/revision").asText());
                if (previous != null) assertEquals(409,client.send(previous,handler).statusCode());
                previous = call.build();
                var list = client.send(previous,handler);
                assertEquals(200,list.statusCode(),list.body());
                assertEquals(1,Model.JSON.readTree(list.body()).required("files").size());
                assertFalse(list.body().contains("unassigned"));
                String versions = url+"/"+first.id()+"/versions";
                assertEquals(403,client.send(call.uri(java.net.URI.create(url+"/"+orphan.id()+"/versions/1")).build(),handler).statusCode());
                assertEquals(200,client.send(call.uri(java.net.URI.create(versions)).build(),handler).statusCode());
                assertEquals(role.equals("FILE_DOWNLOADER")?200:403,
                        client.send(call.uri(java.net.URI.create(versions+"/1")).build(),handler).statusCode());
                var create = call.uri(java.net.URI.create(url)).setHeader("X-Request-ID","create_csv_1");
                var createBody = java.net.http.HttpRequest.BodyPublishers.ofString(csv.put("name","new.csv").toString());
                var created = client.send(create.POST(createBody).build(),handler);
                assertEquals(role.equals("FILE_MANAGER")?201:403,created.statusCode(),created.body());
                if (role.equals("FILE_MANAGER")) {
                    assertEquals(created.body(),client.send(create.build(),handler).body());
                    var changed = java.net.http.HttpRequest.BodyPublishers.ofString(csv.put("name","other.csv").toString());
                    assertEquals(409,client.send(create.POST(changed).build(),handler).statusCode());
                    var page = client.send(previous,handler);
                    assertEquals(200,page.statusCode(),page.body());
                    assertEquals(2,Model.JSON.readTree(page.body()).required("files").size());
                }
                var input = csv.put("name","next.csv").put("expectedVersion",1);
                var uploaded = client.send(call.uri(java.net.URI.create(versions)).POST(
                        java.net.http.HttpRequest.BodyPublishers.ofString(input.toString())).build(),handler);
                boolean manager = role.equals("FILE_MANAGER");
                assertEquals(manager?201:403,uploaded.statusCode(),uploaded.body());
                var archive = call.uri(java.net.URI.create(url+"/"+first.id()+"/archive"));
                assertEquals(manager?409:403,client.send(archive.POST(java.net.http.HttpRequest.BodyPublishers
                        .ofString("{\"expectedVersion\":1}")).build(),handler).statusCode());
                assertFalse(files.entry(first.id()).archived());
                if (manager) {
                    assertEquals(200,client.send(archive.POST(java.net.http.HttpRequest.BodyPublishers
                            .ofString("{\"expectedVersion\":2}")).build(),handler).statusCode());
                    assertTrue(files.entry(first.id()).archived());
                }
            }
            assertEquals(2,files.entry(first.id()).version());
        }
        try (var restarted = fixture.service(config); var server = new ConsoleServer(config,restarted)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port();
            var revision = http(base,"GET","/api/session",OP,null,null).json.at("/tenantChoices/0/revision").asText();
            var list = java.net.http.HttpRequest.newBuilder(java.net.URI.create(base+"/api/tenants/default/managed-files"))
                    .header("Authorization","Bearer "+OP).header("X-Authorization-Revision",revision).build();
            var response = java.net.http.HttpClient.newHttpClient().send(list,java.net.http.HttpResponse.BodyHandlers.ofString());
            assertEquals(200,response.statusCode(),response.body());
            assertTrue(response.body().contains("new.csv"));
            assertFalse(response.body().contains("unassigned"));

            var other = request(revision(restarted)).put("name","Other").put("status","ACTIVE");
            other.putArray("loginMethods").add("TOKEN");
            var members = other.putObject("members");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.putArray("reader").add("FILE_MANAGER").add("FILE_DOWNLOADER");
            var added = http(base,"PUT","/api/platform/tenants/other",ROOT,other.toString(),"create_other_files");
            assertEquals(200,added.status,added.json.toString());
            var context = http(base,"GET","/api/session/tenants/other",OP,null,null);
            var otherUrl = base+"/api/tenants/other/managed-files";
            var call = java.net.http.HttpRequest.newBuilder(java.net.URI.create(otherUrl))
                    .header("Authorization","Bearer "+OP).header("Content-Type","application/json")
                    .header("X-Authorization-Revision",context.json.required("revision").asText());
            var client = java.net.http.HttpClient.newHttpClient();
            var handler = java.net.http.HttpResponse.BodyHandlers.ofString();
            var empty = client.send(call.build(),handler);
            assertEquals(200,empty.statusCode(),empty.body());
            assertEquals(0,Model.JSON.readTree(empty.body()).required("files").size());
            for (var file : Model.JSON.readTree(response.body()).required("files")) {
                String foreign = otherUrl+"/"+file.required("id").asText();
                assertEquals(403,client.send(call.uri(java.net.URI.create(foreign+"/versions/1")).build(),handler).statusCode());
            }
            var second = client.send(call.uri(java.net.URI.create(otherUrl)).header("X-Request-ID","create_csv_1")
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(csv.put("name","other.csv").toString())).build(),handler);
            assertEquals(201,second.statusCode(),second.body());
            assertFalse(response.body().contains(Model.JSON.readTree(second.body()).required("id").asText()));
            var original = client.send(list,handler);
            assertEquals(200,original.statusCode(),original.body());
            assertEquals(response.body(),original.body());
        }
    }

    @Test void interruptedConnectionOnlyPublishesForOriginalTenantAndSignedRequest() throws Exception {
        var permission = AccountGrants.Permission.CONNECTION_CREATE;
        var grants = new AccountGrants.Effective(List.of(new AccountGrants.Grant(permission,AccountGrants.Scope.ALL,List.of())));
        var owners = new TenantOwnership(List.of());
        var key = "a".repeat(64);
        var access = new TenantDirectory.ConnectionAccess("north",owners,key,grants,grants,Set.of(permission),Set.of());
        var other = new TenantDirectory.ConnectionAccess("south",owners,key,grants,grants,Set.of(permission),Set.of());
        var input = Model.JSON.createObjectNode().put("id","pending-db").put("name","Reports").put("product","POSTGRESQL")
                .put("endpoint","jdbc:postgresql://db.example:5432/app").put("username","writer").put("credential","fixture-secret");
        input.putObject("roles").putObject("SINK");
        String request = "tenant_pending_test";
        try (var store = new ConnectionRegistry(dir,null,null,()->{})) {
            assertThrows(IOException.class,()->store.createDelegated(input,request,key,null,access,(id,writes) ->{
                assertEquals("pending-db",id);
                throw new IOException("interrupted");
            }));
        }
        var pending = dir.resolve("pending-db.pending");
        assertFalse(Files.readString(pending).contains("fixture-secret"));
        assertFalse(Files.exists(dir.resolve("pending-db.connection")));
        assertThrows(IOException.class,()->ConnectionRegistry.inspectBackup(dir,entry->fail()));
        try (var store = new ConnectionRegistry(dir,null,null,()->{})) {
            assertThrows(TaskService.Conflict.class,()->store.save(null,input));
            assertThrows(TaskService.Conflict.class,()->store.createDelegated(input,request,key,null,other,(id,writes) ->fail()));
            assertThrows(TaskService.Conflict.class,()->store.createDelegated(input.deepCopy().put("name","Replacement"),
                    request,key,null,access,(id,writes) ->fail()));
            var saved = store.createDelegated(input,request,key,null,access,(id,writes) ->assertEquals("pending-db",id));
            assertEquals("pending-db",saved.get("id"));
            assertTrue(store.creatorOwnsConnection("pending-db",key));
            assertFalse(Files.exists(pending));
        }
    }

    @Test void createOnlyGrantSurvivesMigrationAndIsBoundToTheActiveTenant() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"builder","MEMBER",OP),"create_builder");
            var grants = request(revision(tasks));
            grants.putArray("grants").addObject().put("permission","CONNECTION_CREATE").put("scope","ALL")
                    .putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","builder",grants,"grant_builder");
        }
        Files.createDirectories(root.resolve("connections"));
        var files = new ManagedFiles(root.resolve("managed-files"),null,null,()->{});
        var cert = files.upload(null,Model.JSON.createObjectNode().put("name","root.crt").put("kind","CA")
                .put("base64",java.util.Base64.getEncoder().encodeToString(ManagedFilesTest.testCa().getEncoded())),null);
        Path stage = dir.resolve("create-stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port(), prefix = base+"/api/tenants/default";
            var session = http(base,"GET","/api/session",OP,null,null).json;
            assertTrue(session.at("/tenantChoices/0/connectionCreateAvailable").asBoolean(),session.toString());
            var client = java.net.http.HttpClient.newHttpClient();
            var handler = java.net.http.HttpResponse.BodyHandlers.ofString();
            var call = java.net.http.HttpRequest.newBuilder(java.net.URI.create(prefix+"/connection-products"))
                    .header("Authorization","Bearer "+OP).header("Content-Type","application/json")
                    .header("X-Authorization-Revision",session.at("/tenantChoices/0/revision").asText());
            var choices = client.send(call.build(),handler);
            assertEquals(200,choices.statusCode(),choices.body());
            assertTrue(choices.body().contains("POSTGRESQL"));
            String url = prefix+"/connections";
            String address = "jdbc:postgresql://db.example:5432/app";
            var input = Model.JSON.createObjectNode().put("id","orders").put("name","Orders").put("product","POSTGRESQL")
                    .put("username","writer").put("credential","fixture-secret");
            input.putObject("roles").putObject("SINK");
            call.uri(java.net.URI.create(url)).header("X-Request-ID","create_orders");
            String secure = address+"?sslmode=verify-full&sslrootcert=rivomesh://files/"+cert.id()+"@1";
            input.put("endpoint",secure);
            assertEquals(403,client.send(call.POST(java.net.http.HttpRequest.BodyPublishers.ofString(input.toString())).build(),handler).statusCode());
            input.put("endpoint",address);
            var create = call.POST(java.net.http.HttpRequest.BodyPublishers.ofString(input.toString())).build();
            var result = client.send(create,handler);
            assertEquals(201,result.statusCode(),result.body());
            assertEquals("orders",Model.JSON.readTree(result.body()).required("id").asText());
            assertEquals(result.body(),client.send(create,handler).body());
            assertEquals(409,client.send(call.POST(java.net.http.HttpRequest.BodyPublishers.ofString(
                    input.deepCopy().put("name","Changed").toString())).build(),handler).statusCode());
            var page = client.send(call.GET().build(),handler);
            var rows = Model.JSON.readTree(page.body()).required("connections");
            assertEquals(1,rows.size());
            assertTrue(rows.get(0).has("probeRevision") && rows.get(0).path("canRename").asBoolean());
            assertFalse(page.body().contains("fixture-secret") || rows.get(0).has("archiveRevision") || rows.get(0).has("credentialRevision"));
            var patch = Model.JSON.createObjectNode().put("role","SINK")
                    .put("expectedRevision",rows.get(0).required("configurationRevision").asText());
            var settings = patch.putObject("settings").put("credential","invalid");
            call.uri(java.net.URI.create(url+"/orders/role-settings"));
            assertEquals(400,client.send(call.PUT(java.net.http.HttpRequest.BodyPublishers.ofString(patch.toString())).build(),handler).statusCode());
            settings.removeAll().put("businessSchema","reports");
            var update = call.PUT(java.net.http.HttpRequest.BodyPublishers.ofString(patch.toString())).build();
            var configured = client.send(update,handler);
            assertEquals(200,configured.statusCode(),configured.body());
            assertEquals("reports",Model.JSON.readTree(configured.body()).at("/configurationRoles/SINK/businessSchema").asText());
            assertEquals(409,client.send(update,handler).statusCode());
            var edit = request(revision(tasks)).put("name","Other").put("status","ACTIVE");
            edit.putArray("loginMethods").add("TOKEN");
            var members = edit.putObject("members");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.putArray("builder").add("CONNECTION_CREATOR").add("FILE_USER");
            assertEquals(200,http(base,"PUT","/api/platform/tenants/other",ROOT,edit.toString(),"other_builder").status);
            var context = http(base,"GET","/api/session/tenants/other",OP,null,null);
            call.uri(java.net.URI.create(base+"/api/tenants/other/connections"))
                    .setHeader("X-Authorization-Revision",context.json.required("revision").asText());
            assertEquals(403,client.send(call.POST(java.net.http.HttpRequest.BodyPublishers.ofString(input.toString())).build(),handler).statusCode());
            assertEquals(0,Model.JSON.readTree(client.send(call.GET().build(),handler).body()).required("connections").size());
            var tls = java.net.http.HttpRequest.BodyPublishers.ofString(input.put("id","tls-orders").put("endpoint",secure).toString());
            call.setHeader("X-Request-ID","create_orders_tls");
            assertEquals(403,client.send(call.POST(tls).build(),handler).statusCode());
            edit.put("name","Default").put("expectedRevision",revision(tasks));
            var changed = http(base,"PUT","/api/platform/tenants/default",ROOT,edit.toString(),"grant_default_ca");
            assertEquals(200,changed.status,changed.json.toString());
            var refreshed = http(base,"GET","/api/session/tenants/default",OP,null,null);
            call.uri(java.net.URI.create(url));
            assertEquals(409,client.send(call.build(),handler).statusCode());
            var accepted = client.send(call.setHeader("X-Authorization-Revision",
                    refreshed.json.required("revision").asText()).build(),handler);
            assertEquals(201,accepted.statusCode(),accepted.body());
            assertFalse(accepted.body().contains("fixture-secret"));
        }
    }

    @Test void offlineCutoverRequiresSettledWriteReceiptsAndKeepsBackupIntact() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) { activate(tasks); }
        Files.createDirectories(root.resolve("managed-files"));
        try (var store = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            var input = Model.JSON.createObjectNode().put("id","reports").put("name","Reports").put("product","POSTGRESQL")
                    .put("endpoint","jdbc:postgresql://127.0.0.1:1/app").put("username","writer").put("credential","fixture-secret");
            input.putObject("roles").putObject("SINK");
            store.save(null,input);
        }
        var node = "local-"+java.util.UUID.randomUUID();
        Files.writeString(root.resolve("node-id"),node);
        var ledger = new WorkspaceWriteStore(root.resolve("workspace-writes"),node);
        var id = java.util.UUID.randomUUID().toString();
        var intent = Model.JSON.createObjectNode().put("id",id).put("version",1).put("connectionId","reports")
                .put("expiresAt","2099-01-01T00:00:00Z");
        intent.putObject("proposer").put("id","private-account");
        var key = "intent-reports!"+id;
        var file = root.resolve("workspace-writes/"+key+".sealed");
        var stage = dir.resolve("cutover");
        for (String state : List.of("PROPOSED","APPROVED","EXECUTING","OUTCOME_UNKNOWN","COMMITTED")) {
            if (state.equals("COMMITTED")) intent.putObject("pendingAudit").put("actor","private-account");
            ledger.put(key,intent.put("state",state));
            var bytes = Files.readAllBytes(file);
            var report = TenantPreflight.inspectResources(root);
            assertFalse(report.toString().contains("private-account"));
            assertEquals(1,report.get(switch (state) {
                case "PROPOSED","APPROVED" -> "openWrites";
                case "COMMITTED" -> "pendingWriteAudits";
                default -> "uncertainWrites";
            }));
            assertEquals("TENANT_WORKSPACE_WRITES_PENDING",assertThrows(IOException.class,
                    () -> TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN)).getMessage());
            assertArrayEquals(bytes,Files.readAllBytes(file));
            assertFalse(Files.exists(stage));
        }
        intent.remove("pendingAudit");
        ledger.put(key,intent.put("state","APPROVED").put("expiresAt","2000-01-01T00:00:00Z"));
        assertEquals(0,TenantPreflight.inspectResources(root).get("openWrites"));
        Files.writeString(root.resolve("node-id"),"local-"+java.util.UUID.randomUUID());
        assertThrows(IOException.class,()->TenantPreflight.inspectResources(root));
        Files.writeString(root.resolve("node-id"),node);
        assertEquals(false,TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN).get("installed"));
    }

    @Test @org.junit.jupiter.api.Timeout(35)
    void tenantSocketFiltersInboxAndClosesOnCredentialRotation() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        config.sessions.secureCookie = false;
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"checker","MEMBER",OP),"create_checker");
            var grant = request(revision(tasks));
            grant.putArray("grants").addObject().put("permission","WORKSPACE_WRITE_APPROVE")
                    .put("scope","ALL").putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","checker",grant,"grant_checker");
        }
        Files.createDirectories(root.resolve("managed-files"));
        try (var store = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            var input = Model.JSON.createObjectNode().put("id","orders").put("name","Orders").put("product","POSTGRESQL")
                    .put("endpoint","jdbc:postgresql://127.0.0.1:1/app").put("username","writer").put("credential","fixture-secret");
            input.putObject("roles").putObject("SINK");
            store.save(null,input);
        }
        var stage = dir.resolve("ws-stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks);
             var client = java.net.http.HttpClient.newHttpClient()) {
            var ledger = new WorkspaceWriteStore(root.resolve("workspace-writes"),tasks.workspaceMetricsNodeId());
            String visible = java.util.UUID.randomUUID().toString();
            for (String connection : List.of("orders","foreign")) {
                var id = connection.equals("orders") ? visible : java.util.UUID.randomUUID().toString();
                ledger.put("intent-"+connection+"!"+id,java.util.Map.of("id",id,"connectionId",connection,
                        "proposer",java.util.Map.of("id","alice"),"state","PROPOSED","version",1,
                        "proposedAt","2026-01-01T00:00:00Z","expiresAt","2099-01-01T00:00:00Z",
                        "change",java.util.Map.of("operation","INSERT","values",java.util.Map.of("field","private-value"),"expected",java.util.Map.of())));
            }
            server.start();
            String origin = "http://127.0.0.1:"+server.port();
            var browser = BrowserSessionsTest.login(server,OP);
            assertEquals(200,browser.status,browser.text);
            String rev = Model.JSON.readTree(browser.text).at("/tenantChoices/0/revision").asText();
            String path = "/api/tenants/default/realtime?revision="+rev;
            var frames = new java.util.concurrent.LinkedBlockingQueue<String>();
            var socket = client.newWebSocketBuilder().header("Origin",origin).header("Cookie",browser.cookie())
                    .buildAsync(java.net.URI.create("ws://127.0.0.1:"+server.port()+path),new java.net.http.WebSocket.Listener() {
                        public java.util.concurrent.CompletionStage<?> onText(java.net.http.WebSocket ws,CharSequence text,boolean last) {
                            frames.add(text.toString());
                            ws.request(1);
                            return null;
                        }
                        public java.util.concurrent.CompletionStage<?> onClose(java.net.http.WebSocket ws,int code,String reason) {
                            frames.add("closed");
                            return null;
                        }
                    }).join();
            try {
                socket.sendText(browser.csrf(),true).join();
                var first = frames.poll(6,java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(first);
                assertTrue(first.contains(visible),first);
                assertFalse(first.contains("foreign") || first.contains("private-value"));
                var key = visible+"@PROPOSED";
                var marked = BrowserSessionsTest.requestJson(server,"POST","/api/tenants/default/notifications/read",
                        java.util.Map.of("keys",List.of(key)),"Cookie",browser.cookie(),"Origin",origin,
                        "X-CSRF-Token",browser.csrf(),"X-Authorization-Revision",rev,"X-Request-ID","read_notice_001");
                assertEquals(200,marked.status,marked.text);
                assertTrue(frames.poll(6,java.util.concurrent.TimeUnit.SECONDS).contains(key));
                change(tasks,ROOT,"TOKEN","checker",request(revision(tasks)).put("token",NEW),"rotate_checker");
                assertTrue(Model.JSON.readTree(frames.poll(6,java.util.concurrent.TimeUnit.SECONDS)).path("reauth").asBoolean());
                assertEquals("closed",frames.poll(6,java.util.concurrent.TimeUnit.SECONDS));
            } finally { socket.abort(); }
        }
    }

    @Test void tenantQueryRoutesRequireOwnershipEvenForGlobalSubmitters() throws Exception {
        exerciseWorkspace(1,"fixture-secret",false);
    }

    @Test @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named="RIVOMESH_MT27_TEST_PORT",matches="[0-9]+")
    void tenantApprovalAndDirectExecutionOnPostgres() throws Exception {
        exerciseWorkspace(Integer.parseInt(System.getenv("RIVOMESH_MT27_TEST_PORT")),
                java.util.Objects.requireNonNull(System.getenv("RIVOMESH_MT27_TEST_PASSWORD")),true);
    }

    private void exerciseWorkspace(int port,String password,boolean live) throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"analyst","MEMBER",OP),"tenant_create_analyst");
            var grants = request(revision(tasks));
            grants.putArray("grants").addObject().put("permission","WORKSPACE_WRITE_SUBMIT")
                    .put("scope","ALL").putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","analyst",grants,"grant_analyst");
            change(tasks,ROOT,"CREATE",null,user(tasks,"checker","MEMBER",NEW),"create_checker");
            var review = request(revision(tasks));
            review.putArray("grants").addObject().put("permission","WORKSPACE_WRITE_APPROVE")
                    .put("scope","ALL").putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","checker",review,"grant_checker");
            if (live) {
                change(tasks,ROOT,"CREATE",null,user(tasks,"executor","MEMBER",ADMIN),"create_executor");
            }
        }
        Files.createDirectories(root.resolve("managed-files"));
        try (var store = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            var input = Model.JSON.createObjectNode().put("id","reporting").put("name","Reports").put("product","POSTGRESQL")
                    .put("endpoint","jdbc:postgresql://127.0.0.1:"+port+"/reporting").put("username","writer").put("credential",password);
            input.putObject("roles").putObject("SINK").put("businessSchema","public");
            store.save(null,input);
        }
        Path stage = dir.resolve("connection-stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        var candidate = TenantPreflight.read(stage.resolve("controller.candidate"));
        if (live) {
            var initial = candidate.accounts.tenants.get("default");
            var members = new java.util.LinkedHashMap<>(initial.members());
            members.put("executor",Set.of("TENANT_ADMIN"));
            candidate.accounts.tenants.put("default",new TenantDirectory.Tenant(initial.name(),initial.status(),
                    initial.loginMethods(),members,initial.customRoles(),initial.selectedGrants(),initial.version()));
            TenantRoleMigration.migrate(candidate,java.util.Map.of());
            var event = AccountDirectory.event(candidate.accounts,"TENANT_ROLES_MIGRATE","default",null);
            event.actorId = "tenant-migration";
            candidate.auditOutbox.add(event);
        }
        Files.write(root.resolve("controller.json"),Model.JSON.writeValueAsBytes(candidate));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port();
            var session = http(base,"GET","/api/session",OP,null,null).json;
            var revision = session.at("/tenantChoices/0/revision").asText();
            var client = java.net.http.HttpClient.newHttpClient();
            var handler = java.net.http.HttpResponse.BodyHandlers.ofString();
            String url = base+"/api/tenants/default/query-connections";
            var call = java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                    .header("Authorization","Bearer "+OP).header("Content-Type","application/json");
            assertEquals(409,client.send(call.build(),handler).statusCode());
            call.header("X-Authorization-Revision",revision);
            var page = client.send(call.build(),handler);
            assertEquals(200,page.statusCode(),page.body());
            assertTrue(session.at("/tenantChoices/0/queryAvailable").asBoolean());
            var connection = Model.JSON.readTree(page.body()).at("/connections/0");
            assertEquals("reporting",connection.required("id").asText());
            String rev = connection.required("revision").asText();
            String path = "/connections/reporting/";
            String profile = path+"query-profile?revision="+rev;
            String tenant = base+"/api/tenants/default";
            var result = client.send(call.uri(java.net.URI.create(tenant+profile)).build(),handler);
            assertEquals(200,result.statusCode(),result.body());
            String history = path+"query/history?revision="+rev+"&profileRevision="
                    +Model.JSON.readTree(result.body()).required("profile").required("profileRevision").asText();
            var entries = client.send(call.uri(java.net.URI.create(tenant+history)).build(),handler);
            assertEquals(200,entries.statusCode(),entries.body());
            var cancel = java.net.http.HttpRequest.BodyPublishers.ofString(Model.JSON.createObjectNode()
                    .put("expectedRevision",rev).put("queryId",java.util.UUID.randomUUID().toString()).toString());
            var stopped = client.send(call.uri(java.net.URI.create(tenant+path+"query/cancel")).POST(cancel).build(),handler);
            assertEquals(200,stopped.statusCode(),stopped.body());
            assertFalse(Model.JSON.readTree(stopped.body()).required("cancelled").asBoolean());
            assertEquals(403,http(base,"GET","/api/query-connections",OP,null,null).status);
            assertTrue(session.at("/tenantChoices/0/workspaceWritesAvailable").asBoolean());
            var writes = client.send(call.uri(java.net.URI.create(tenant+"/workspace-write-connections")).GET().build(),handler);
            assertEquals(200,writes.statusCode(),writes.body());
            assertEquals(Model.JSON.createArrayNode().add("WORKSPACE_WRITE_SUBMIT"),
                    Model.JSON.readTree(writes.body()).at("/connections/0/actions"));
            String writePath = "/v1/connections/reporting/write-intents";
            var sql = java.net.http.HttpRequest.BodyPublishers.ofString(Model.JSON.createObjectNode()
                    .put("expectedRevision",rev).put("sql","INSERT INTO public.reports (id) VALUES (1)").toString());
            call.header("X-Request-ID","submit_analyst_sql");
            var proposed = client.send(call.uri(java.net.URI.create(tenant+writePath)).POST(sql).build(),handler);
            assertEquals(201,proposed.statusCode(),proposed.body());
            var intent = Model.JSON.readTree(proposed.body());
            assertEquals("PROPOSED",intent.required("state").asText());
            String detail = writePath+"/"+intent.required("id").asText();
            var approve = java.net.http.HttpRequest.BodyPublishers.ofString(Model.JSON.createObjectNode()
                    .put("expectedVersion",1).put("action","APPROVE").toString());
            assertEquals(403,client.send(call.uri(java.net.URI.create(tenant+detail)).POST(approve).build(),handler).statusCode());
            assertEquals(403,client.send(call.uri(java.net.URI.create(tenant+"/v1/connections/reporting/write-direct"))
                    .POST(sql).build(),handler).statusCode());
            var historyPage = client.send(call.uri(java.net.URI.create(tenant+writePath)).GET().build(),handler);
            assertEquals(200,historyPage.statusCode(),historyPage.body());
            assertTrue(historyPage.body().contains(intent.required("id").asText()));
            var reviewer = http(base,"GET","/api/session",NEW,null,null).json.at("/tenantChoices/0");
            assertFalse(reviewer.path("queryAvailable").asBoolean());
            assertTrue(reviewer.path("workspaceWritesAvailable").asBoolean());
            var review = java.net.http.HttpRequest.newBuilder(java.net.URI.create(tenant+detail))
                    .header("Authorization","Bearer "+NEW).header("Content-Type","application/json")
                    .header("X-Authorization-Revision",reviewer.required("revision").asText())
                    .header("X-Request-ID","approve_analyst_sql");
            String nativeAuditId = null;
            var approved = client.send(review.POST(approve).build(),handler);
            assertEquals(200,approved.statusCode(),approved.body());
            assertEquals("APPROVED",Model.JSON.readTree(approved.body()).required("state").asText());
            var execute = java.net.http.HttpRequest.BodyPublishers.ofString(Model.JSON.createObjectNode()
                    .put("expectedVersion",2).put("action","EXECUTE").toString());
            assertEquals(403,client.send(review.POST(execute).build(),handler).statusCode());
            if (live) {
                var committed = client.send(call.uri(java.net.URI.create(tenant+detail)).POST(execute).build(),handler);
                assertEquals("COMMITTED",Model.JSON.readTree(committed.body()).path("state").asText(),committed.body());
                var executor = http(base,"GET","/api/session",ADMIN,null,null).json.at("/tenantChoices/0");
                assertTrue(executor.path("tenantAdministrator").asBoolean());
                var sqlBase = tenant+"/v1/connections";
                assertEquals(403,client.send(call.uri(java.net.URI.create(sqlBase)).GET().build(),handler).statusCode());
                var manager = java.net.http.HttpRequest.newBuilder(java.net.URI.create(sqlBase))
                        .header("Authorization","Bearer "+ADMIN).header("Content-Type","application/json")
                        .header("X-Authorization-Revision",executor.required("revision").asText());
                var directory = client.send(manager.build(),handler);
                assertEquals(200,directory.statusCode(),directory.body());
                assertTrue(Model.JSON.readTree(directory.body()).at("/connections/0/nativeSql").asBoolean(),directory.body());
                assertFalse(directory.body().contains(password));
                var nativeInput = Model.JSON.createObjectNode().put("revision",rev).put("role","SINK").put("limit",10);
                for (String sqlText : List.of("SELECT * FROM public.reports","UPDATE public.reports SET id=1 WHERE id=1")) {
                    var nativeResult = client.send(manager.uri(java.net.URI.create(sqlBase+"/reporting/sql"))
                            .setHeader("X-Request-ID",java.util.UUID.randomUUID().toString())
                            .POST(java.net.http.HttpRequest.BodyPublishers.ofString(nativeInput.put("sql",sqlText).toString()))
                            .build(),handler);
                    assertEquals(200,nativeResult.statusCode(),nativeResult.body());
                }
                var sqlAudit = client.send(manager.uri(java.net.URI.create(tenant+"/audit?type=SQL_EXECUTION&limit=100")).GET().build(),handler);
                assertEquals(200,sqlAudit.statusCode(),sqlAudit.body());
                assertTrue(sqlAudit.body().contains("EXECUTE_NATIVE_SQL"),sqlAudit.body());
                assertFalse(sqlAudit.body().contains("UPDATE public"));
                var latestSql = Model.JSON.readTree(sqlAudit.body()).at("/events/0");
                assertTrue(latestSql.at("/sql/statement").asText().contains("UPDATE"));
                nativeAuditId = latestSql.required("id").asText();
                String detailPath = tenant+"/audit/sql-details/"+nativeAuditId;
                var original = client.send(manager.uri(java.net.URI.create(detailPath)).GET().build(),handler);
                assertEquals(200,original.statusCode(),original.body());
                assertTrue(original.body().contains("UPDATE public.reports"));
                assertEquals(403,client.send(call.uri(java.net.URI.create(detailPath)).GET().build(),handler).statusCode());
                var otherSql = client.send(manager.uri(java.net.URI.create(sqlBase+"/foreign/sql/history?revision="+rev+"&role=SINK")).GET().build(),handler);
                assertEquals(403,otherSql.statusCode(),otherSql.body());
                var direct = java.net.http.HttpRequest.newBuilder(java.net.URI.create(tenant+"/v1/connections/reporting/write-direct"))
                        .header("Authorization","Bearer "+ADMIN).header("Content-Type","application/json")
                        .header("X-Authorization-Revision",executor.required("revision").asText())
                        .header("X-Request-ID","direct_sql").POST(java.net.http.HttpRequest.BodyPublishers.ofString(
                                Model.JSON.createObjectNode().put("expectedRevision",rev)
                                        .put("sql","INSERT INTO public.reports (id) VALUES (2)").toString())).build();
                var written = client.send(direct,handler);
                assertEquals("COMMITTED",Model.JSON.readTree(written.body()).path("state").asText(),written.body());
                var audit = client.send(java.net.http.HttpRequest.newBuilder(java.net.URI.create(
                        tenant+"/audit?type=WORKSPACE_CHANGE&order=desc&limit=100"))
                        .header("Authorization","Bearer "+ADMIN)
                        .header("X-Authorization-Revision",executor.required("revision").asText()).build(),handler);
                assertEquals(200,audit.statusCode(),audit.body());
                var finished = Model.JSON.readTree(audit.body()).required("events").get(0);
                assertEquals("default",finished.path("tenantId").asText());
                assertEquals("reporting",finished.path("subjectId").asText());
                assertEquals("executor",finished.path("actorId").asText());
                assertEquals("WORKSPACE_WRITE_FINISHED",finished.path("kind").asText());
                assertFalse(audit.body().contains("INSERT INTO"));
                try (var db = java.sql.DriverManager.getConnection("jdbc:postgresql://127.0.0.1:"+port+"/reporting","writer",password);
                     var statement = db.createStatement();
                     var rows = statement.executeQuery("SELECT id FROM public.reports ORDER BY id")) {
                    for (int id : List.of(1,2)) {
                        assertTrue(rows.next());
                        assertEquals(id,rows.getInt(1));
                    }
                    assertFalse(rows.next());
                }
            } else {
                var revoke = request(revision(tasks));
                revoke.putArray("grants");
                change(tasks,ROOT,"DIRECT_GRANTS_SAVE","checker",revoke,"revoke_checker");
                var denied = client.send(call.uri(java.net.URI.create(tenant+detail)).POST(execute).build(),handler);
                assertTrue(Set.of(403,409).contains(denied.statusCode()),denied.body());
                var unchanged = client.send(call.GET().build(),handler);
                assertEquals(200,unchanged.statusCode(),unchanged.body());
                assertEquals("APPROVED",Model.JSON.readTree(unchanged.body()).required("state").asText());
            }

            var edit = request(revision(tasks)).put("name","Other").put("status","ACTIVE");
            edit.putArray("loginMethods").add("TOKEN");
            var members = edit.putObject("members");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.putArray("analyst").add(live ? "TENANT_ADMIN" : "DATA_WRITER");
            if (live) edit.put("confirmed",true);
            assertEquals(200,http(base,"PUT","/api/platform/tenants/other",ROOT,edit.toString(),"other_analyst").status);
            var context = http(base,"GET","/api/session/tenants/other",OP,null,null);
            call.setHeader("X-Authorization-Revision",context.json.required("revision").asText());
            String other = base+"/api/tenants/other";
            assertEquals(403,client.send(call.uri(java.net.URI.create(other+path+"query/cancel")).POST(cancel).build(),handler).statusCode());
            for (String endpoint : List.of(profile,history,path+"query-catalog?revision="+rev,writePath,detail))
                assertEquals(403,client.send(call.uri(java.net.URI.create(other+endpoint)).GET().build(),handler).statusCode());
            if (live) {
                var deniedDetail = client.send(call.uri(java.net.URI.create(other+"/audit/sql-details/"+
                        nativeAuditId)).GET().build(),handler);
                assertEquals(404,deniedDetail.statusCode(),deniedDetail.body());
                var current = http(base,"GET","/api/session/tenants/default",OP,null,null);
                var owner = call.copy().setHeader("X-Authorization-Revision",current.json.required("revision").asText());
                var query = java.net.URI.create(tenant+path+"query");
                var queryId = java.util.UUID.randomUUID().toString();
                var handle = Model.JSON.createObjectNode().put("expectedRevision",rev).put("queryId",queryId);
                var payload = handle.deepCopy().put("sql","SELECT id FROM public.reports").put("limit",10);
                payload.putArray("parameters");
                var stop = java.net.http.HttpRequest.BodyPublishers.ofString(handle.toString());
                // The table preflight uses NOWAIT. Hold only the fixture index until the SELECT actually waits.
                try (var db = java.sql.DriverManager.getConnection("jdbc:postgresql://127.0.0.1:"+port+"/reporting","writer",password);
                     var statement = db.createStatement()) {
                    db.setAutoCommit(false);
                    statement.execute("REINDEX INDEX public.reports_pkey");
                    var pending = client.sendAsync(owner.uri(query).POST(
                            java.net.http.HttpRequest.BodyPublishers.ofString(payload.toString())).build(),handler);
                    long deadline = System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(3);
                    while (true) {
                        if (pending.isDone()) fail("Query ended before cancellation: "+pending.get().body());
                        try (var rows = statement.executeQuery("SELECT 1 FROM pg_locks WHERE relation='public.reports_pkey'::regclass "
                                +"AND mode='AccessShareLock' AND NOT granted")) {
                            if (rows.next()) break;
                        }
                        assertTrue(System.nanoTime()<deadline,"Query did not reach PostgreSQL");
                        Thread.sleep(20);
                    }
                    assertEquals(403,client.send(call.uri(java.net.URI.create(other+path+"query/cancel")).POST(stop).build(),handler).statusCode());
                    assertFalse(pending.isDone());
                    var cancelled = client.send(owner.uri(java.net.URI.create(tenant+path+"query/cancel")).POST(stop).build(),handler);
                    assertEquals(200,cancelled.statusCode(),cancelled.body());
                    assertTrue(Model.JSON.readTree(cancelled.body()).required("cancelled").asBoolean());
                    var interrupted = pending.get(3,java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(409,interrupted.statusCode(),interrupted.body());
                    assertEquals("CONNECTION_QUERY_CANCELLED",Model.JSON.readTree(interrupted.body()).required("code").asText());
                    db.rollback();
                }
                payload.put("queryId",java.util.UUID.randomUUID().toString());
                var read = client.send(owner.uri(query).POST(java.net.http.HttpRequest.BodyPublishers.ofString(payload.toString())).build(),handler);
                assertEquals(200,read.statusCode(),read.body());
                assertEquals(2,Model.JSON.readTree(read.body()).required("rows").size());
                var recorded = client.send(owner.uri(java.net.URI.create(tenant+history)).GET().build(),handler);
                assertEquals(200,recorded.statusCode(),recorded.body());
                assertTrue(recorded.body().contains("CANCELLED"),recorded.body());
                assertEquals(403,client.send(call.uri(java.net.URI.create(other+history)).GET().build(),handler).statusCode());
            }
        }
    }

    @Test void migratedConnectionsPreserveCreatorAndSelectedRightsSeparately() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"operator","MEMBER",OP),"tenant_create_operator");
            change(tasks,ROOT,"CREATE",null,user(tasks,"manager","MEMBER",NEW),"tenant_create_manager");
            var grants = request(revision(tasks));
            var rows = grants.putArray("grants");
            for (String permission : List.of("CONNECTION_CREDENTIAL_ROTATE","CONNECTION_ARCHIVE"))
                rows.addObject().put("permission",permission).put("scope","SELECTED").putArray("resourceIds").add("shared");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","operator",grants,"tenant_grant_shared");
        }
        var original = TenantPreflight.read(root.resolve("controller.json"));
        var key = TaskService.queryReaderKey(original.accounts,"operator");
        Files.createDirectories(root.resolve("managed-files"));
        try (var store = new ConnectionRegistry(root.resolve("connections"),null,null,()->{})) {
            var input = Model.JSON.createObjectNode().put("id","created").put("name","Created").put("product","POSTGRESQL")
                    .put("endpoint","jdbc:postgresql://db.example:5432/app").put("username","writer").put("credential","fixture-secret");
            input.putObject("roles").putObject("SINK");
            store.createDelegated(input,"create_operator_connection",key,null);
            store.save(null,input.put("id","shared").put("name","Shared"));
            store.save(null,input.put("id","hidden").put("name","Hidden"));
        }
        Path stage = dir.resolve("connection-stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TOKEN);
        var directory = TenantPreflight.read(stage.resolve("controller.candidate")).accounts;
        com.fasterxml.jackson.databind.node.ObjectNode edit = Model.JSON.valueToTree(directory.tenants.get("default"));
        var appointment = edit.deepCopy();
        appointment.remove("version");
        appointment.withObject("/members").putArray("manager").add("TENANT_ADMIN");
        var selection = edit.putObject("selectedGrants").putArray("operator").addObject()
                .put("permission","CONNECTION_READ").put("scope","SELECTED");
        selection.putArray("resourceIds").add("shared");
        assertThrows(IllegalArgumentException.class,()->TenantDirectory.save(directory,"default",edit,"operator",true));
        TenantDirectory.save(directory,"default",edit,"legacy-admin",false);
        AccountDirectory.validate(directory);
        assertEquals(List.of("shared"),directory.tenants.get("default").selectedGrants().get("operator").get(0).resourceIds());
        selection.putArray("resourceIds").add("unowned");
        assertThrows(IllegalArgumentException.class,()->{
            TenantDirectory.save(directory,"default",edit,"legacy-admin",false);
            AccountDirectory.validate(directory);
        });
        Files.write(root.resolve("controller.json"),Files.readAllBytes(stage.resolve("controller.candidate")));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port();
            appointment.put("expectedRevision",revision(tasks));
            var saved = http(base,"PUT","/api/platform/tenants/default",ROOT,appointment.toString(),"appoint_manager");
            assertEquals(200,saved.status,saved.json.toString());
            var session = http(base,"GET","/api/session",OP,null,null).json;
            var revision = session.at("/tenantChoices/0/revision").asText();
            var client = java.net.http.HttpClient.newHttpClient();
            var handler = java.net.http.HttpResponse.BodyHandlers.ofString();
            String url = base+"/api/tenants/default/connections";
            var manager = http(base,"GET","/api/session",NEW,null,null).json.required("tenantChoices").get(0);
            assertFalse(manager.required("connectionCreateAvailable").asBoolean());
            assertFalse(manager.required("queryAvailable").asBoolean());
            assertFalse(manager.required("workspaceWritesAvailable").asBoolean());
            var catalog = java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                    .header("Authorization","Bearer "+NEW).header("X-Authorization-Revision",manager.required("revision").asText());
            var summary = client.send(catalog.build(),handler);
            assertEquals(200,summary.statusCode(),summary.body());
            assertEquals(3,Model.JSON.readTree(summary.body()).required("connections").size());
            assertFalse(summary.body().contains("fixture-secret") || summary.body().contains("db.example"));
            assertEquals(403,client.send(catalog.uri(java.net.URI.create(url+"/hidden/test"))
                    .header("Content-Type","application/json").POST(java.net.http.HttpRequest.BodyPublishers.ofString("{}"))
                    .build(),handler).statusCode());
            var call = java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                    .header("Authorization","Bearer "+OP).header("Content-Type","application/json");
            assertEquals(409,client.send(call.build(),handler).statusCode());
            call.header("X-Authorization-Revision",revision);
            var page = client.send(call.build(),handler);
            assertEquals(200,page.statusCode(),page.body());
            var list = Model.JSON.readTree(page.body()).required("connections");
            assertEquals(2,list.size(),list.toString());
            assertFalse(page.body().contains("fixture-secret") || page.body().contains("db.example"));
            var created = list.get(0);
            assertEquals("created",created.required("id").asText());
            assertTrue(created.has("probeRevision"));
            assertFalse(created.has("archiveRevision") || created.has("credentialRevision"));
            var shared = list.get(1);
            assertEquals("shared",shared.required("id").asText());
            assertFalse(shared.has("probeRevision"));
            var empty = java.net.http.HttpRequest.BodyPublishers.ofString("{}");
            for (String path : List.of("/created/archive","/hidden/test","/shared/test"))
                assertEquals(403,client.send(call.uri(java.net.URI.create(url+path)).POST(empty).build(),handler).statusCode(),path);
            assertEquals(403,client.send(call.uri(java.net.URI.create(url+"/created/credentials")).PUT(empty).build(),handler).statusCode());
            var rename = Model.JSON.createObjectNode().put("name","Renamed")
                    .put("expectedRevision",created.required("metadataRevision").asText());
            var changed = client.send(call.uri(java.net.URI.create(url+"/created/metadata"))
                    .PUT(java.net.http.HttpRequest.BodyPublishers.ofString(rename.toString())).build(),handler);
            assertEquals(200,changed.statusCode(),changed.body());
            var rotate = Model.JSON.createObjectNode().put("credential","replacement-fixture")
                    .put("expectedRevision",shared.required("credentialRevision").asText());
            var rotated = client.send(call.uri(java.net.URI.create(url+"/shared/credentials"))
                    .PUT(java.net.http.HttpRequest.BodyPublishers.ofString(rotate.toString())).build(),handler);
            assertEquals(200,rotated.statusCode(),rotated.body());
            assertFalse(rotated.body().contains("replacement-fixture"));
            var refreshed = client.send(call.uri(java.net.URI.create(url)).GET().build(),handler);
            var archive = Model.JSON.createObjectNode().put("expectedRevision",
                    Model.JSON.readTree(refreshed.body()).at("/connections/1/archiveRevision").asText());
            var archived = client.send(call.uri(java.net.URI.create(url+"/shared/archive"))
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(archive.toString())).build(),handler);
            assertEquals(200,archived.statusCode(),archived.body());
        }
    }

    @Test void offlineCopyIsReplayableAndOriginalRestoresWithoutTenantRights() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            var body = user(tasks,"reader","VIEWER",OP);
            body.putArray("taskIds").add("visible");
            change(tasks,ROOT,"CREATE",null,body,"create_migration_reader");
        }
        Path backup = dir.resolve("backup");
        Files.createDirectories(backup.resolve("connections"));
        Files.createDirectories(backup.resolve("managed-files"));
        var audit = Path.of(config.dataDirectory,"audit");
        Path rollback = dir.resolve("rollback");
        Files.createDirectories(rollback.resolve("audit"));
        try (var files = Files.list(audit)) {
            for (var path : files.toList())
                Files.copy(path,rollback.resolve("audit").resolve(path.getFileName()));
        }
        var registry = TenantPreflight.read(Path.of(config.dataDirectory,"controller.json"));
        registry.tasks.put("visible",new TaskService.Control());
        registry.tasks.put("hidden",new TaskService.Control());
        var file = backup.resolve("controller.json");
        Files.write(file,Model.JSON.writeValueAsBytes(registry));
        var original = Files.readAllBytes(file);
        var out = dir.resolve("stage");
        var result = TenantMigration.rehearse(backup,out,"legacy-admin",TOKEN);
        assertEquals(false,result.get("installed"));
        assertEquals(false,result.get("replayed"));
        assertArrayEquals(original,Files.readAllBytes(file));
        var candidate = TenantPreflight.read(out.resolve("controller.candidate"));
        assertNotEquals(registry.accounts.browserRevision(),candidate.accounts.browserRevision());
        assertEquals(registry.accounts.identity,candidate.accounts.identity);
        assertEquals(Model.JSON.valueToTree(registry.tasks),Model.JSON.valueToTree(candidate.tasks));
        var owners = new TenantOwnership(candidate.accounts.tenantOwners);
        var reader = TenantDirectory.membership(candidate.accounts,"reader",TOKEN,"default");
        assertEquals(Set.of("visible"),reader.tasks(owners).read().ids());
        assertFalse(reader.tasks(owners).control().available());
        assertFalse(TenantDirectory.membership(candidate.accounts,"legacy-admin",TOKEN,"default")
                .tasks(owners).read().available());
        assertNull(TenantDirectory.membership(candidate.accounts,"reader",TOKEN,"other"));
        Files.write(file,Files.readAllBytes(out.resolve("controller.candidate")));
        // Install only into the isolated fixture. No live application, database or worker is involved.
        Files.write(Path.of(config.dataDirectory,"controller.json"),Files.readAllBytes(file));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            assertTrue(Model.JSON.writeValueAsString(tasks.auditPage(0,0,1000)).contains("ACCOUNT_TENANT_MIGRATE"));
            String url = "http://127.0.0.1:"+server.port()+"/api/tenants/default/tasks";
            var client = java.net.http.HttpClient.newHttpClient();
            var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                    .header("Authorization","Bearer "+OP);
            var handler = java.net.http.HttpResponse.BodyHandlers.ofString();
            assertEquals(409,client.send(request.build(),handler).statusCode());
            String base = "http://127.0.0.1:"+server.port();
            var session = http(base,"GET","/api/session",OP,null,null).json;
            assertEquals("default",session.at("/tenantChoices/0/id").asText());
            assertTrue(session.required("permissions").isEmpty());
            assertFalse(session.has("taskScope"));
            assertEquals(403,http(base,"GET","/api/audit",OP,null,null).status);
            assertEquals(200,client.send(java.net.http.HttpRequest.newBuilder(java.net.URI.create(base+"/t/default/tasks")).build(),handler).statusCode());
            var platform = http(base,"GET","/api/session",ROOT,null,null).json;
            assertTrue(platform.path("platformOnly").asBoolean());
            assertTrue(platform.path("realtime").asBoolean());
            assertTrue(platform.path("webSocket").asBoolean());
            assertEquals("default",platform.at("/platformTenants/0/id").asText());
            var contextRequest = java.net.http.HttpRequest.newBuilder(java.net.URI.create(base+"/api/session"))
                    .header("Authorization","Bearer "+ROOT).header("X-Rivomesh-Tenant","default");
            var member = Model.JSON.readTree(client.send(contextRequest.build(),handler).body());
            assertTrue(member.required("canReturnToPlatform").asBoolean());
            assertEquals("MEMBER",member.required("role").asText());
            assertTrue(member.required("permissions").isEmpty());
            contextRequest.header("X-Authorization-Revision",member.at("/tenantChoices/0/revision").asText());
            for (String route : List.of("/api/accounts","/api/nodes","/api/tenants/other/connections"))
                assertEquals(403,client.send(contextRequest.uri(java.net.URI.create(base+route)).build(),handler).statusCode());
            assertEquals(200,client.send(contextRequest.uri(java.net.URI.create(base+"/api/tenants/default/connections")).build(),handler).statusCode());
            for (String route : List.of("/api/nodes","/api/capabilities")) {
                assertEquals(403,http(base,"GET",route,OP,null,null).status);
                assertEquals(200,http(base,"GET",route,ROOT,null,null).status);
            }
            var overview = http(base,"GET","/api/nodes",ROOT,null,null).json;
            assertTrue(overview.at("/nodes/0/state").isTextual());
            assertTrue(overview.at("/nodes/0/runningWorkers").isNumber());
            assertFalse(overview.has("executionPolicy") || overview.at("/nodes/0").has("tasks")
                    || overview.at("/nodes/0").has("advertiseUrl"));
            assertTrue(overview.at("/nodes/0/runtimeSettings").asBoolean());
            assertEquals(overview.at("/nodes/0/id"),platform.required("standaloneSettingsNode"));
            for (String resource : List.of("capabilities","operations/zh-CN/node-registry")) {
                var ref = java.net.URI.create(base+"/api/tenants/default/"+resource);
                assertEquals(200,client.send(contextRequest.uri(ref).build(),handler).statusCode());
                assertEquals(403,client.send(java.net.http.HttpRequest.newBuilder(ref)
                        .header("Authorization","Bearer "+OP).build(),handler).statusCode());
            }
            var node = "/api/nodes/"+overview.at("/nodes/0/id").asText();
            for (String path : List.of("/settings","/metrics?metric=running_workers&days=1","/diagnostics")) {
                assertEquals(200,http(base,"GET",node+path,ROOT,null,null).status,path);
                assertEquals(403,http(base,"GET",node+path,OP,null,null).status,path);
                assertEquals(403,client.send(contextRequest.uri(java.net.URI.create(base+node+path)).build(),handler).statusCode());
            }
            assertEquals(403,http(base,"GET",node+"/diagnostics?taskId=visible",ROOT,null,null).status);
            var raw = Model.JSON.createObjectNode();
            raw.putArray("controlEvents").add("private");
            raw.putArray("events").addObject().put("event","WORKER_EXITED").put("taskId","private")
                    .put("subscriptionId","private").put("code","private");
            var safe = WorkerDiagnostics.platformPage(raw);
            assertEquals("WORKER_EXITED",safe.at("/events/0/event").asText());
            assertFalse(safe.toString().contains("private"));
            assertFalse(platform.has("taskScope") || platform.has("workspaceWritesAvailable"));
            assertEquals(200,http(base,"GET","/api/accounts",ROOT,null,null).status);
            var platformAudit = http(base,"GET","/api/audit",ROOT,null,null);
            assertEquals(200,platformAudit.status);
            assertTrue(platformAudit.json.toString().contains("ACCOUNT_TENANT_MIGRATE"));
            assertFalse(platformAudit.json.toString().contains("migrationAnchor"));
            for (String route : List.of("/api/tenants/default/audit","/api/tenants/default/connections",
                    "/api/tenants/default/managed-files","/api/realtime"))
                assertEquals(403,http(base,"GET",route,ROOT,null,null).status,route);
            for (String token : List.of(ROOT,OP)) {
                for (String route : List.of("/api/tasks","/api/tasks/visible","/api/tasks/visible/diagnostic-bundle",
                        "/api/tasks/visible/configuration","/api/v1/tasks/visible","/api/connections","/api/managed-files",
                        "/api/v1/connections/shared/write-target","/api/query-connections","/api/workspace-write-connections",
                        "/api/cluster/audit"))
                    assertEquals(403,http(base,"GET",route,token,null,null).status,route);
                for (String route : List.of("/api/tasks/visible/actions","/api/tasks/delegated","/api/tasks/import/preview",
                        "/api/connections","/api/managed-files","/api/notifications/read"))
                    assertEquals(403,http(base,"POST",route,token,"{}","blocked_legacy_route").status,route);
            }
            var context = http(base,"GET","/api/session/tenants/default",OP,null,null);
            request.header("X-Authorization-Revision",candidate.accounts.revision);
            assertEquals(409,client.send(request.build(),handler).statusCode());
            request.setHeader("X-Authorization-Revision",context.json.required("revision").asText());
            var page = client.send(request.build(),handler);
            assertEquals(200,page.statusCode(),page.body());
            assertEquals("visible",Model.JSON.readTree(page.body()).at("/tasks/0/id").asText());
            assertFalse(page.body().contains("hidden"));
            // A valid tenant revision alone cannot authorize a legacy path.
            assertEquals(403,client.send(request.uri(java.net.URI.create(base+"/api/tasks/visible")).build(),handler).statusCode());
            assertEquals(403,client.send(request.uri(java.net.URI.create(url+"/hidden")).build(),handler).statusCode());
            assertEquals(200,client.send(request.uri(java.net.URI.create(url+"/visible")).build(),handler).statusCode());
            request.setHeader("Authorization","Bearer "+ROOT);
            assertEquals(403,client.send(request.build(),handler).statusCode());
            var admin = http(base,"GET","/api/session/tenants/default",ROOT,null,null);
            request.setHeader("X-Authorization-Revision",admin.json.required("revision").asText());
            assertEquals(403,client.send(request.build(),handler).statusCode());
            request.setHeader("X-Authorization-Revision",context.json.required("revision").asText());
            change(tasks,ROOT,"TOKEN","reader",AccountManagementTest.request(revision(tasks)).put("token",NEW),"rotate_default_reader");
            request.setHeader("Authorization","Bearer "+OP);
            assertEquals(401,client.send(request.build(),handler).statusCode());
            request.setHeader("Authorization","Bearer "+NEW);
            assertEquals(409,client.send(request.build(),handler).statusCode());
            var renewed = http(base,"GET","/api/session/tenants/default",NEW,null,null);
            request.setHeader("X-Authorization-Revision",renewed.json.required("revision").asText());
            assertEquals(200,client.send(request.build(),handler).statusCode());
            var tenants = http(base,"GET","/api/platform/tenants",ROOT,null,null);
            assertTrue(tenants.json.path("tenants").has("default"));
            var edit = AccountManagementTest.request(revision(tasks)).put("name","Default").put("status","ACTIVE");
            edit.putArray("loginMethods").add("TOKEN");
            edit.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
            var saved = http(base,"PUT","/api/platform/tenants/default",ROOT,edit.toString(),"revoke_default_reader");
            assertEquals(200,saved.status,saved.json.toString());
            assertEquals(403,client.send(request.build(),handler).statusCode());
            assertEquals(403,http(base,"GET","/api/session/tenants/default",NEW,null,null).status);
            assertTrue(http(base,"GET","/api/session",NEW,null,null).json.required("tenantChoices").isEmpty());
            assertEquals(403,http(base,"GET","/api/tasks",NEW,null,null).status);
        }
        var replay = dir.resolve("replay");
        assertEquals(true,TenantMigration.rehearse(backup,replay,"legacy-admin",TOKEN).get("replayed"));
        assertEquals(-1L,Files.mismatch(file,replay.resolve("controller.candidate")));
        assertThrows(IOException.class,()->TenantMigration.rehearse(backup,out,"legacy-admin",TOKEN));
        candidate.tasks.put("new-task",new TaskService.Control());
        Files.write(file,Model.JSON.writeValueAsBytes(candidate));
        assertThrows(IOException.class,()->TenantMigration.rehearse(backup,dir.resolve("conflict"),"legacy-admin",TOKEN));
        Files.write(file,Files.readAllBytes(out.resolve("controller.original")));
        assertArrayEquals(original,Files.readAllBytes(file));
        assertTrue(TenantPreflight.read(file).accounts.tenants.isEmpty());
        Files.copy(file,rollback.resolve("controller.json"));
        config.dataDirectory = rollback.toString();
        try (var restored = fixture.service(config)) {
            var before = restored.authenticate("Bearer "+OP);
            assertTrue(before.task("visible"));
            assertFalse(before.task("hidden"));
            assertEquals(registry.accounts.revision,revision(restored));
            assertFalse(Model.JSON.writeValueAsString(restored.auditPage(0,0,1000)).contains("ACCOUNT_TENANT_MIGRATE"));
        }
        for (var blocked : List.of("RUNNING","STOPPED")) {
            registry.tasks.get("visible").desired = blocked;
            if ("STOPPED".equals(blocked)) registry.tasks.remove("visible");
            Files.write(file,Model.JSON.writeValueAsBytes(registry));
            assertThrows(IOException.class,()->TenantMigration.rehearse(backup,dir.resolve("blocked"),"legacy-admin",TOKEN));
            assertFalse(Files.exists(dir.resolve("blocked")));
        }
    }
}

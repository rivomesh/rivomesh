package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.time.Clock;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantDirectoryTest {
    @TempDir Path dir;

    @Test void roleScopesKeepFilesAndConnectionActionsSeparate() throws Exception {
        var state = new AccountDirectory.State();
        state.formatVersion = AccountDirectory.TENANT_FORMAT;
        for (String user : java.util.List.of("owner","reader")) state.users.put(user,new AccountDirectory.User());
        state.tenantOwners = java.util.List.of(
                new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"db"),"north"),
                new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"other"),"north"));
        var body = Model.JSON.createObjectNode().put("name","North").put("status","ACTIVE").put("confirmed",true);
        body.putArray("loginMethods").add("TOKEN");
        var members = body.putObject("members");
        members.putArray("owner").add("TENANT_ADMIN");
        var reader = members.putArray("reader").add("TENANT_MEMBER");
        TenantDirectory.save(state,"north",body,"platform",false);
        reader.add("changes");
        body.putObject("customRoles").putArray("changes");
        var scope = body.putObject("roleScopes").putObject("changes");
        var files = scope.putArray("files");
        var rows = scope.putArray("grants");
        rows.addObject().put("permission","WORKSPACE_WRITE_SUBMIT").put("scope","SELECTED").putArray("resourceIds").add("db");
        TenantDirectory.save(state,"north",body,"owner",true);
        files.add("FILE_USER");
        TenantDirectory.save(state,"north",body,"owner",true);
        var ids = rows.addObject().put("permission","WORKSPACE_WRITE_APPROVE").put("scope","SELECTED").putArray("resourceIds").add("other");
        body.remove("confirmed");
        assertThrows(TaskService.Conflict.class,()->TenantDirectory.save(state,"north",body,"platform",false));
        body.put("confirmed",true);
        body.putObject("selectedGrants").putArray("reader").addObject().put("permission","WORKSPACE_WRITE_SUBMIT")
                .put("scope","SELECTED").putArray("resourceIds").add("other");
        TenantDirectory.save(state,"north",body,"platform",false);
        var tenant = state.tenants.get("north");
        assertEquals(tenant,Model.JSON.readValue(Model.JSON.writeValueAsBytes(tenant),TenantDirectory.Tenant.class));
        var member = TenantDirectory.membership(state,"reader",TenantDirectory.Login.TOKEN,"north");
        assertEquals(java.util.List.of("FILE_USER"),member.fileRoles());
        assertEquals(java.util.Set.of("db","other"),member.grants().scope(AccountGrants.Permission.WORKSPACE_WRITE_SUBMIT).ids());
        assertEquals(java.util.Set.of("other"),member.grants().scope(AccountGrants.Permission.WORKSPACE_WRITE_APPROVE).ids());
        ids.add("db");
        assertThrows(TaskService.Conflict.class,()->TenantDirectory.save(state,"north",body,"reader",false));
        ids.remove(1);
        reader.remove(1);
        TenantDirectory.save(state,"north",body,"owner",true);
        member = TenantDirectory.membership(state,"reader",TenantDirectory.Login.TOKEN,"north");
        assertTrue(member.fileRoles().isEmpty());
        assertEquals(java.util.Set.of("other"),member.grants().scope(AccountGrants.Permission.WORKSPACE_WRITE_SUBMIT).ids());
        assertFalse(member.grants().allows(AccountGrants.Permission.WORKSPACE_WRITE_APPROVE));
        ids.add("foreign");
        TenantDirectory.save(state,"north",body,"platform",false);
        assertThrows(IllegalArgumentException.class,()->TenantDirectory.validate(state));
    }

    @Test void resourceDelegationIsRestrictedToOwnedResourcesAndAdministrators() {
        var state = new AccountDirectory.State();
        state.formatVersion = AccountDirectory.TENANT_FORMAT;
        state.tenantOwners = java.util.List.of(
            new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.TASK,"sync"),"north"),
            new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"db"),"north"),
            new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"other"),"north"),
            new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"foreign"),"south"));
        var body = Model.JSON.createObjectNode().put("name","North").put("status","ACTIVE").put("confirmed",true);
        body.putArray("loginMethods").add("TOKEN");
        var members = body.putObject("members");
        members.putArray("owner").add("TENANT_ADMIN");
        members.putArray("reader").add("TENANT_VIEWER");
        TenantDirectory.save(state,"north",body,"owner",false);
        var grants = body.putObject("selectedGrants");
        members.withArray("reader").add("TENANT_MEMBER");
        var reader = grants.putArray("reader");
        reader.addObject().put("permission","TASK_CONTROL").put("scope","SELECTED").putArray("resourceIds").add("sync");
        var row = reader.addObject().put("permission","WORKSPACE_WRITE_SUBMIT").put("scope","SELECTED");
        var ids = row.putArray("resourceIds").add("db");
        TenantDirectory.save(state,"north",body,"owner",true);
        ids.add("foreign");
        assertThrows(SecurityException.class,()->TenantDirectory.save(state,"north",body,"owner",true));
        ids.remove(1);
        var choices = TenantDirectory.resourceChoices(state,"north","owner");
        assertEquals(java.util.Set.of("db","other"),choices.get(AccountGrants.Permission.WORKSPACE_WRITE_APPROVE));
        assertTrue(TenantDirectory.resourceChoices(state,"north","reader").isEmpty());
        for (var permission : TenantDirectory.ASSIGNABLE) {
            if (!permission.scoped()) assertFalse(choices.containsKey(permission));
            else assertEquals(permission.name().startsWith("TASK_") ? java.util.Set.of("sync") : java.util.Set.of("db","other"),
                    choices.get(permission),permission.name());
        }
        row.put("permission","WORKSPACE_WRITE_APPROVE");
        body.remove("confirmed");
        assertThrows(TaskService.Conflict.class,()->TenantDirectory.save(state,"north",body,"owner",true));
        body.put("confirmed",true);
        TenantDirectory.save(state,"north",body,"owner",true);
        ids.add("other");
        TenantDirectory.save(state,"north",body,"owner",true);
        ids.add("foreign");
        assertThrows(SecurityException.class,()->TenantDirectory.save(state,"north",body,"owner",true));
        grants.remove("reader");
        TenantDirectory.save(state,"north",body,"owner",true);
        assertFalse(state.tenants.get("north").selectedGrants().containsKey("reader"));
    }

    @Test void tenantAdminsDelegateBusinessPermissionsAndFilesOnlyToOtherMembers() {
        var state = new AccountDirectory.State();
        state.formatVersion = AccountDirectory.TENANT_FORMAT;
        var body = Model.JSON.createObjectNode().put("name","North").put("status","ACTIVE").put("confirmed",true);
        body.putArray("loginMethods").add("TOKEN");
        var members = body.putObject("members");
        members.putArray("owner").add("TENANT_ADMIN");
        var reader = members.putArray("reader").add("TENANT_MEMBER");
        TenantDirectory.save(state,"north",body,"owner",false);
        for (String role : java.util.List.of("TENANT_VIEWER","TASK_OPERATOR","DATA_DEVELOPER","TENANT_AUDITOR","CHANGE_APPROVER","FILE_MANAGER","FILE_USER","FILE_DOWNLOADER")) {
            reader.add(role);
            TenantDirectory.save(state,"north",body,"owner",true);
            assertTrue(state.tenants.get("north").members().get("reader").contains(role));
            reader.remove(1);
        }
        TenantDirectory.save(state,"north",body,"owner",true);
        for (String role : java.util.List.of("TENANT_ADMIN","DATA_EXECUTOR")) {
            reader.add(role);
            assertThrows(SecurityException.class,()->TenantDirectory.save(state,"north",body,"owner",true));
            reader.remove(1);
        }
        members.withArray("owner").add("TENANT_VIEWER");
        assertThrows(TaskService.Conflict.class,()->TenantDirectory.save(state,"north",body,"owner",true));
        members.putArray("owner").add("TENANT_ADMIN");
        var custom = body.putObject("customRoles").putArray("custom");
        for (var permission : TenantDirectory.ASSIGNABLE) custom.add(permission.name());
        reader.add("custom");
        body.remove("confirmed");
        assertThrows(TaskService.Conflict.class,()->TenantDirectory.save(state,"north",body,"owner",true));
        body.put("confirmed",true);
        TenantDirectory.save(state,"north",body,"owner",true);
        assertEquals(TenantDirectory.ASSIGNABLE,state.tenants.get("north").permissions("reader"));
        custom.add("NODE_RUNTIME_MANAGE");
        assertThrows(IllegalArgumentException.class,()->TenantDirectory.save(state,"north",body,"owner",true));
        custom.remove(custom.size()-1);
        custom.removeAll().add("AUDIT_READ");
        TenantDirectory.save(state,"north",body,"owner",true);
        assertEquals(java.util.Set.of(AccountGrants.Permission.AUDIT_READ),state.tenants.get("north").permissions("reader"));
    }

    @Test void directoryIsRevisionedAndDoesNotPromoteMembersToGlobalRoles() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        String path = "/api/platform/tenants/", choices = "/api/session/tenants";
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            activate(tasks);
            change(tasks, ROOT, "CREATE", null,user(tasks,"reader","MEMBER",OP),"create_tenant_reader");
            server.start();
            String url = "http://127.0.0.1:"+server.port();
            var body = request(revision(tasks)).put("name","North").put("status","ACTIVE");
            body.putArray("loginMethods").add("TOKEN");
            var members = body.putObject("members");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.putArray("reader").add("DATA_EXECUTOR");
            assertEquals(403,http(url,"PUT",path+"north",OP,body.toString(),"denied_save").status);
            assertEquals(403,http(url,"GET","/api/platform/tenants",OP,null,null).status);
            var saved = http(url,"PUT",path+"north",ROOT,body.toString(),"create_north");
            assertEquals(200,saved.status,saved.json.toString());
            var controller = Path.of(config.dataDirectory,"controller.json");
            var report = TenantPreflight.inspect(controller);
            assertFalse(report.containsKey("defaultTaskPreview"));
            assertTrue(report.containsKey("tenantRoleReview"));
            var snapshot = TenantPreflight.read(controller).accounts;
            var empty = TenantPreflight.tenantRoleReview(snapshot);
            assertEquals(0,empty.get("membershipsWithGrantGaps"));
            assertEquals(java.util.Map.of("WORKSPACE_WRITE_DIRECT",1),empty.get("futureResourceGrantGaps"));
            snapshot.tenantOwners = java.util.List.of(new TenantOwnership.Assignment(
                    new TenantOwnership.Resource(TenantOwnership.Kind.CONNECTION,"db1"),"north"));
            var review = TenantPreflight.tenantRoleReview(snapshot);
            assertEquals(1,review.get("platformMemberships"));
            assertEquals(java.util.Map.of("WORKSPACE_WRITE_DIRECT",1),review.get("missingPlatformGrantCounts"));
            assertFalse(review.toString().contains("reader") || review.toString().contains("db1"));
            assertTrue(http(url,"PUT",path+"north",ROOT,body.toString(),"create_north").json.path("replayed").asBoolean());
            assertEquals(409,http(url,"PUT",path+"south",ROOT,body.toString(),"create_stale").status);
            assertFalse(tasks.authenticate("Bearer "+OP).grants.allows(AccountGrants.Permission.WORKSPACE_WRITE_DIRECT));
            var page = http(url,"GET",choices,OP,null,null).json.path("tenants");
            assertEquals(1,page.size());
            assertEquals("north",page.get(0).path("id").asText());
            assertFalse(page.toString().contains("legacy-admin"));
            var north = http(url,"GET",choices+"/north",OP,null,null);
            assertEquals(200,north.status);
            assertEquals("WORKSPACE_WRITE_DIRECT",north.json.at("/tenant/permissions/0").asText());
            assertTrue(http(url,"GET",choices+"/north",ROOT,null,null).json.at("/tenant/permissions").isEmpty());
            assertEquals(403,http(url,"GET",choices+"/south",OP,null,null).status);
            body.put("expectedRevision",revision(tasks));
            body.put("id","south");
            assertEquals(400,http(url,"PUT",path+"north",ROOT,body.toString(),"deny_rename").status);
            body.remove("id");
            members.withArray("legacy-admin").add("DATA_EXECUTOR");
            assertEquals(409,http(url,"PUT",path+"north",ROOT,body.toString(),"deny_self_grant").status);
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            body.put("expectedRevision",revision(tasks)).put("name","South");
            assertEquals(200,http(url,"PUT",path+"south",ROOT,body.toString(),"create_south").status);
            assertEquals(2,http(url,"GET",choices,OP,null,null).json.path("tenants").size());
            body.put("expectedRevision",revision(tasks));
            var custom = body.putObject("customRoles");
            members.putArray("reader").add("reports");
            custom.putArray("reports").add("SESSION_REVOKE_ALL");
            assertEquals(400,http(url,"PUT",path+"south",ROOT,body.toString(),"deny_platform_grant").status);
            custom.putArray("reports").add("WORKSPACE_READ");
            assertEquals(200,http(url,"PUT",path+"south",ROOT,body.toString(),"custom_reports").status);
            assertEquals("[\"WORKSPACE_READ\"]",http(url,"GET",choices+"/south",OP,null,null)
                    .json.at("/tenant/permissions").toString());
            assertEquals("WORKSPACE_WRITE_DIRECT",http(url,"GET",choices+"/north",OP,null,null)
                    .json.at("/tenant/permissions/0").asText());
            body.put("expectedRevision",revision(tasks));
            custom.remove("reports");
            assertEquals(400,http(url,"PUT",path+"south",ROOT,body.toString(),"remove_assigned_role").status);
            custom.putArray("reports").add("WORKSPACE_READ");
            body.put("expectedRevision",revision(tasks));
            members.remove("legacy-admin");
            assertEquals(409,http(url,"PUT",path+"south",ROOT,body.toString(),"last_admin_check").status);
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            members.remove("reader");
            assertEquals(200,http(url,"PUT",path+"south",ROOT,body.toString(),"remove_reader").status);
            assertEquals(1,http(url,"GET",choices,OP,null,null).json.path("tenants").size());
            assertEquals(403,http(url,"GET",choices+"/south",OP,null,null).status);
            assertEquals(200,http(url,"GET",choices+"/north",OP,null,null).status);
            String revisionNorth = north.json.required("revision").asText();
            var actor = tasks.authenticate("Bearer "+OP);
            assertEquals(revisionNorth,tasks.tenantSession(actor,TenantDirectory.Login.TOKEN,"north",revisionNorth).get("revision"));
            assertThrows(TaskService.Conflict.class,()->tasks.tenantSession(actor,TenantDirectory.Login.TOKEN,
                    "north",http(url,"GET",choices+"/south",ROOT,null,null).json.required("revision").asText()));
            var renamed = request(revision(tasks)).put("name","North team").put("status","ACTIVE");
            renamed.putArray("loginMethods").add("TOKEN");
            var northMembers = renamed.putObject("members");
            northMembers.putArray("legacy-admin").add("TENANT_ADMIN");
            northMembers.putArray("reader").add("DATA_READER");
            assertEquals(200,http(url,"PUT",path+"north",ROOT,renamed.toString(),"edit_north").status);
            assertThrows(TaskService.Conflict.class,()->tasks.tenantSession(tasks.authenticate("Bearer "+OP),
                    TenantDirectory.Login.TOKEN,"north",revisionNorth));
            body.put("expectedRevision",revision(tasks)).put("status","SUSPENDED");
            assertEquals(200,http(url,"PUT",path+"south",ROOT,body.toString(),"pause_south").status);
            assertEquals(403,http(url,"GET",choices+"/south",ROOT,null,null).status);
            body.put("expectedRevision",revision(tasks)).put("status","ARCHIVED");
            assertEquals(200,http(url,"PUT",path+"south",ROOT,body.toString(),"archive_south").status);
            body.put("expectedRevision",revision(tasks)).put("status","ACTIVE");
            assertEquals(409,http(url,"PUT",path+"south",ROOT,body.toString(),"reuse_south").status);
            var audit = Model.JSON.writeValueAsString(tasks.auditPage(0,0,1000));
            assertTrue(audit.contains("ACCOUNT_TENANT_SAVE"));
            assertTrue(audit.contains("reader/DATA_EXECUTOR"));
            assertTrue(audit.contains("reports/WORKSPACE_READ"));
            assertFalse(audit.contains("legacy-admin/DATA_EXECUTOR"));
        }
        try (var tasks = fixture.service(config)) {
            var actor = tasks.authenticate("Bearer "+OP);
            assertEquals(1,Model.JSON.valueToTree(tasks.tenantDirectory(actor,TenantDirectory.Login.TOKEN,false)).path("tenants").size());
            assertEquals(0,Model.JSON.valueToTree(tasks.tenantDirectory(actor,TenantDirectory.Login.OIDC,false)).path("tenants").size());
        }
    }

    @Test void delegatedTenantSettingsCannotRevealOtherTenantsOrWidenGrants() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"owner","MEMBER",OP),"create_owner");
            server.start();
            String url = "http://127.0.0.1:"+server.port(), path = "/api/tenants/north/settings";
            var body = request(revision(tasks)).put("name","North").put("status","ACTIVE");
            body.putArray("loginMethods").add("TOKEN");
            var members = body.putObject("members");
            members.putArray("owner").add("TENANT_ADMIN").add("DATA_READER");
            members.putArray("legacy-admin").add("TENANT_ADMIN");
            assertEquals(200,http(url,"PUT","/api/platform/tenants/north",ROOT,body.toString(),"new_tenant").status);
            var view = http(url,"GET",path,OP,null,null);
            assertEquals(200,view.status);
            assertFalse(view.json.has("users"));
            assertEquals("[\"DATA_READER\"]",view.json.path("tenantRoles").toString());
            assertEquals("[\"WORKSPACE_READ\"]",view.json.path("assignablePermissions").toString());
            assertEquals(403,http(url,"GET","/api/tenants/south/settings",OP,null,null).status);
            body.put("expectedRevision",revision(tasks));
            var custom = body.putObject("customRoles");
            custom.putArray("reader").add("WORKSPACE_READ");
            members.withArray("legacy-admin").add("reader");
            var saved = http(url,"PUT",path,OP,body.toString(),"delegate_read");
            assertEquals(200,saved.status,saved.json.toString());
            assertEquals(2,saved.json.size());
            assertTrue(http(url,"PUT",path,OP,body.toString(),"delegate_read").json.path("replayed").asBoolean());
            body.put("expectedRevision",revision(tasks));
            custom.putArray("reader").add("WORKSPACE_WRITE_DIRECT");
            assertEquals(403,http(url,"PUT",path,OP,body.toString(),"delegate_write").status);
            assertEquals(409,http(url,"PUT","/api/platform/tenants/north",ROOT,body.toString(),"deny_custom_self").status);
            custom.putArray("reader").add("WORKSPACE_READ");
            members.withArray("legacy-admin").add("DATA_EXECUTOR");
            assertEquals(403,http(url,"PUT",path,OP,body.toString(),"deny_template").status);
            members.putArray("legacy-admin").add("TENANT_ADMIN").add("reader");
            members.withArray("legacy-admin").add("TENANT_MEMBER");
            assertEquals(403,http(url,"PUT",path,OP,body.toString(),"deny_selected_role").status);
            members.putArray("legacy-admin").add("TENANT_ADMIN").add("reader");
            members.putArray("guest").add("reader");
            assertEquals(403,http(url,"PUT",path,OP,body.toString(),"invite_unknown").status);
            members.remove("guest");
            body.put("authenticatedBy","OIDC");
            assertEquals(400,http(url,"PUT",path,OP,body.toString(),"fake_method").status);
            body.remove("authenticatedBy");
            body.put("status","SUSPENDED");
            assertEquals(403,http(url,"PUT",path,OP,body.toString(),"suspend_tenant").status);
            assertEquals("ACTIVE",http(url,"GET",path,OP,null,null).json.at("/tenant/status").asText());
            change(tasks,ROOT,"CREATE",null,user(tasks,"writer","MEMBER",java.util.UUID.randomUUID().toString()),"create_writer");
            body.put("status","ACTIVE").put("expectedRevision",revision(tasks));
            custom.putArray("writers").add("WORKSPACE_WRITE_DIRECT");
            members.putArray("writer").add("writers").add("DATA_EXECUTOR");
            assertEquals(200,http(url,"PUT","/api/platform/tenants/north",ROOT,body.toString(),"appoint_writer").status);
            body.put("expectedRevision",revision(tasks));
            members.putArray("writer").add("writers");
            assertEquals(403,http(url,"PUT",path,OP,body.toString(),"deny_revoke_template").status);
            members.withArray("writer").add("DATA_EXECUTOR");
            custom.putArray("writers").add("WORKSPACE_READ");
            assertEquals(403,http(url,"PUT",path,OP,body.toString(),"deny_redefine_writer").status);
            custom.putArray("writers").add("WORKSPACE_WRITE_DIRECT");
            String oldRevision = http(url,"GET","/api/session/tenants/north",OP,null,null).json.required("revision").asText();
            var oldActor = tasks.authenticate("Bearer "+OP);
            change(tasks,ROOT,"TOKEN","owner",request(revision(tasks)).put("token",NEW),"rotate_owner_token");
            assertEquals(401,http(url,"GET",path,OP,null,null).status);
            assertThrows(TaskService.Conflict.class,()->tasks.tenantSettings(oldActor,TenantDirectory.Login.TOKEN,"north"));
            assertEquals(200,http(url,"GET",path,NEW,null,null).status);
            assertThrows(TaskService.Conflict.class,()->tasks.tenantSession(tasks.authenticate("Bearer "+NEW),
                    TenantDirectory.Login.TOKEN,"north",oldRevision));
            body.put("status","ACTIVE");
            assertEquals(409,http(url,"PUT",path,NEW,body.toString(),"expired_revision").status);
        }
    }

    @Test void signInMethodIsBoundToTheStoredSessionAndSurvivesRotation() {
        var actor = new AccessControl.Principal("owner", PlatformConfig.Role.ADMIN);
        try (var sessions = new BrowserSessions(new PlatformConfig.Sessions(),new BrowserSessions.MemoryStore(4),Clock.systemUTC())) {
            for (var login : TenantDirectory.Login.values()) {
                var issued = sessions.create(actor,Long.MAX_VALUE,null,login);
                assertEquals(login,BrowserSessions.loginMethod(issued.id));
                var renewed = sessions.continueAfterAccountMutation(issued.id,issued.session,actor);
                assertNull(sessions.find(issued.id));
                assertEquals(login,BrowserSessions.loginMethod(renewed.id));
                var bytes = java.util.Base64.getUrlDecoder().decode(renewed.id);
                bytes[7]='1';
                var old = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
                assertNull(sessions.find(old));
                assertNull(BrowserSessions.loginMethod(old));
            }
        }
    }
}

package io.github.rivomesh.platform;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static org.junit.jupiter.api.Assertions.*;

class PlatformRolesTest {
    @Test void bothEditorsShareMembershipsAndKeepTenantIsolation(@TempDir Path dir) throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        Path root = Path.of(config.dataDirectory);
        try (var tasks = fixture.service(config)) {
            activate(tasks);
        }
        Files.createDirectories(root.resolve("connections"));
        Files.createDirectories(root.resolve("managed-files"));
        Path stage = dir.resolve("stage");
        TenantMigration.rehearse(root,stage,"legacy-admin",TenantDirectory.Login.TOKEN);
        var candidate = TenantPreflight.read(stage.resolve("controller.candidate"));
        TenantRoleMigration.migrate(candidate,java.util.Map.of());
        var event = AccountDirectory.event(candidate.accounts,"TENANT_ROLES_MIGRATE","default",null);
        event.actorId="tenant-migration";
        candidate.auditOutbox.add(event);
        Files.write(root.resolve("controller.json"),io.github.rivomesh.Model.JSON.writeValueAsBytes(candidate));
        try (var tasks = fixture.service(config); var server = new ConsoleServer(config,tasks)) {
            server.start();
            String base = "http://127.0.0.1:"+server.port();
            var custom = request(revision(tasks)).put("name","Guides");
            custom.putArray("members");
            custom.putArray("grants").addObject().put("permission","GUIDE_READ").put("scope","ALL").putArray("resourceIds");
            change(tasks,ROOT,"ROLE_SAVE","guides",custom,"create_guide_role");
            var create = user(tasks,"reader","AUDITOR",OP);
            create.remove("role");
            create.putArray("systemRoles").add("MEMBER").add("AUDITOR");
            create.putArray("roleIds").add("guides");
            change(tasks,ROOT,"CREATE",null,create,"create_role_reader");
            var rename = request(revision(tasks)).put("enabled",true).put("role","AUDITOR").put("displayName","Reviewer");
            change(tasks,ROOT,"UPDATE","reader",rename,"rename_platform_reader");
            var rows=read(tasks,ROOT).path("users");
            for (var row:rows) if ("reader".equals(row.path("id").asText())) assertEquals(2,row.path("systemRoles").size());
            var session = http(base,"GET","/api/session",OP,null,null).json;
            assertTrue(session.path("platformOnly").asBoolean());
            assertTrue(session.path("permissions").toString().contains("GUIDE_READ"));
            assertTrue(session.path("permissions").toString().contains("AUDIT_READ"));
            assertEquals(403,http(base,"GET","/api/accounts",OP,null,null).status);
            assertEquals(403,http(base,"GET","/api/tasks",OP,null,null).status);
            var members = request(revision(tasks));
            members.putArray("members");
            var result = http(base,"PUT","/api/accounts/system-roles/AUDITOR",ROOT,members.toString(),"remove_auditor_members");
            assertEquals(200,result.status,result.json.toString());
            assertFalse(tasks.authenticate("Bearer "+OP).audits());
            var delegated = http(base,"GET","/api/session",OP,null,null).json;
            assertTrue(delegated.path("platformOnly").asBoolean());
            assertFalse(delegated.path("permissions").toString().contains("AUDIT_READ"));
            assertEquals(403,http(base,"GET","/api/audit",OP,null,null).status);
            assertEquals(403,http(base,"PUT","/api/accounts/system-roles/ADMIN",OP,members.toString(),"delegate_denied").status);
            assertTrue(read(tasks,ROOT).at("/roles/guides/members").toString().contains("reader"));
            assertEquals(409,http(base,"PUT","/api/accounts/system-roles/ADMIN",ROOT,members.toString(),"stale_replacement").status);
            members.put("expectedRevision",revision(tasks));
            assertEquals(409,http(base,"PUT","/api/accounts/system-roles/ADMIN",ROOT,members.toString(),"last_administrator").status);
            var invalid = request(revision(tasks));
            invalid.putArray("members").add("legacy-admin");
            invalid.putArray("grants");
            assertEquals(400,http(base,"PUT","/api/accounts/system-roles/ADMIN",ROOT,invalid.toString(),"immutable_platform_permissions").status);
            var self = request(revision(tasks));
            self.putArray("roleIds").add("guides");
            assertEquals("ACCOUNT_SELF_GRANT",assertThrows(TaskService.Conflict.class,()->
                    change(tasks,ROOT,"MEMBERSHIPS_SAVE","legacy-admin",self,"reject_platform_self")).getMessage());
            var edit = request(revision(tasks)).put("enabled",true);
            edit.putArray("systemRoles").add("AUDITOR");
            edit.putArray("roleIds");
            change(tasks,ROOT,"UPDATE","reader",edit,"edit_role_reader");
            assertTrue(tasks.authenticate("Bearer "+OP).audits());
            assertTrue(read(tasks,ROOT).at("/roles/guides/members").isEmpty());
            var assign = request(revision(tasks));
            assign.putArray("systemRoles").add("MEMBER").add("ADMIN");
            assign.putArray("roleIds").add("guides");
            change(tasks,ROOT,"MEMBERSHIPS_SAVE","reader",assign,"grant_platform_admin");
            assertTrue(tasks.authenticate("Bearer "+OP).administers());
        }
        try (var tasks = fixture.service(config)) {
            assertTrue(tasks.authenticate("Bearer "+OP).administers());
            assertTrue(read(tasks,ROOT).at("/roles/guides/members").toString().contains("reader"));
        }
    }
}

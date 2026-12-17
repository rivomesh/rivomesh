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
import static io.github.rivomesh.platform.TenantDirectory.Login.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantMigrationLoginTest {
    @TempDir Path dir;

    @Test void migrationRequiresCredentialCoverageAndReplaysTheSameGrantSet() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = dir;
        var config = fixture.config();
        try (var tasks = fixture.service(config)) {
            activate(tasks);
            change(tasks,ROOT,"CREATE",null,user(tasks,"reader","VIEWER",OP),"create_reader");
            change(tasks,ROOT,"CREATE",null,user(tasks,"builder","MEMBER",NEW),"create_builder");
            change(tasks,ROOT,"CREATE",null,user(tasks,"unassigned","MEMBER",ADMIN),"create_unassigned");
            var grants = request(revision(tasks));
            grants.putArray("grants").addObject().put("permission","CONNECTION_CREATE").put("scope","ALL")
                    .putArray("resourceIds");
            change(tasks,ROOT,"DIRECT_GRANTS_SAVE","builder",grants,"grant_builder");
        }
        var source = Path.of(config.dataDirectory);
        Files.createDirectories(source.resolve("connections"));
        Files.createDirectories(source.resolve("managed-files"));
        var file = source.resolve("controller.json");
        var registry = TenantPreflight.read(file);
        registry.tasks.put("sales",new TaskService.Control());
        var builder = registry.accounts.users.get("builder");
        builder.tokenHash = null;
        builder.organizationEnrolledAt = java.time.Instant.now().toString();
        builder.externalIdentity = AccountDirectory.ExternalIdentity.of("https://id.example.test","private-subject");
        var unassigned = registry.accounts.users.get("unassigned");
        unassigned.tokenHash = null;
        unassigned.passwordVerifier = PasswordCredential.create("test-only-unassigned-credential");
        var original = Model.JSON.writeValueAsBytes(registry);
        Files.write(file,original);
        var stage = dir.resolve("stage");
        for (var input : List.of("TOKEN","PASSWORD,TOKEN","OIDC")) {
            assertEquals("TENANT_LOGIN_REQUIRED",assertThrows(IOException.class,()->
                    TenantMigration.rehearse(source,stage,"legacy-admin",TenantMigration.parseLogins(input))).getMessage());
            assertFalse(Files.exists(stage));
        }
        var report = TenantMigration.rehearse(source,stage,"legacy-admin",TenantMigration.parseLogins("TOKEN,OIDC"));
        assertFalse(report.toString().contains("builder"));
        assertArrayEquals(original,Files.readAllBytes(file));
        var candidate = stage.resolve("controller.candidate");
        var accounts = TenantPreflight.read(candidate).accounts;
        assertEquals(Set.of(TOKEN,OIDC),accounts.tenants.get("default").loginMethods());
        assertEquals(Set.of("CONNECTION_CREATOR"),TenantDirectory.membership(accounts,"builder",OIDC,"default").roles());
        assertEquals(Set.of("sales"),TenantDirectory.membership(accounts,"reader",TOKEN,"default")
                .tasks(new TenantOwnership(accounts.tenantOwners)).read().ids());
        var review = Model.JSON.readTree(stage.resolve("permission-review.json").toFile());
        assertEquals("OIDC",review.at("/builder/matchingLoginMethods/0").asText());
        assertEquals("TOKEN",review.at("/reader/matchingLoginMethods/0").asText());
        assertFalse(accounts.tenants.get("default").members().containsKey("unassigned"));
        assertFalse(review.at("/unassigned/hasLoginCredential").asBoolean(true));
        assertFalse(review.toString().contains("private-subject"));
        Files.write(file,Files.readAllBytes(candidate));
        var replay = dir.resolve("replay");
        assertEquals(true,TenantMigration.rehearse(source,replay,"legacy-admin",OIDC,TOKEN).get("replayed"));
        assertArrayEquals(Files.readAllBytes(candidate),Files.readAllBytes(replay.resolve("controller.candidate")));
        assertEquals(review,Model.JSON.readTree(replay.resolve("permission-review.json").toFile()));
        assertEquals("TENANT_REPLAY_CONFLICT",assertThrows(IOException.class,()->
                TenantMigration.rehearse(source,dir.resolve("widened"),"legacy-admin",TOKEN,OIDC,PASSWORD)).getMessage());
    }

    @Test void malformedOrDuplicateSelectionsDoNotSilentlyBroadenAccess() {
        for (var input : List.of("","TOKEN,","TOKEN,,OIDC","TOKEN,TOKEN","token","TOKEN,*")) {
            assertEquals("TENANT_LOGIN_INVALID",assertThrows(IOException.class,()->
                    TenantMigration.rehearse(dir,dir.resolve("rejected"),"admin",TenantMigration.parseLogins(input))).getMessage());
        }
    }
}

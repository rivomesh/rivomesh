package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;
import static io.github.rivomesh.platform.TenantOwnership.*;
import static io.github.rivomesh.platform.TenantOwnership.Kind.*;
import static io.github.rivomesh.platform.AccountGrants.ResourceScope;

class TenantPreflightTest {
    @TempDir Path dir;

    @Test void reviewedSurfaceMatchesConsoleAndDispatch() throws Exception {
        var root = Files.isDirectory(Path.of("docs/sdd")) ? Path.of(".") : Path.of("..");
        var lines = Files.readAllLines(root.resolve("docs/sdd/018-multi-tenancy/inventory.md"));
        var families = new HashSet<String>();
        for (var line : lines) if (line.matches("[|] [PMT] [|].*"))
            families.addAll(Arrays.asList(line.split("[|]")[2].trim().split(" ")));
        var routes = Pattern.compile("\"/api/((?:v1/)?[a-z0-9-]+)").matcher(Files.readString(
                root.resolve("runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java")));
        var found = new HashSet<String>();
        while (routes.find()) if (!routes.group(1).equals("v1")) found.add(routes.group(1));
        assertEquals(found, families);
        for (var type : List.of(TaskRequest.Kind.class, WorkspaceWriteRequest.Kind.class,
                AccountGrants.Permission.class, PlatformConfig.Role.class)) {
            String prefix = "| " + type.getEnclosingClass().getSimpleName() + "." + type.getSimpleName() + " | ";
            Set<String> reviewed = new HashSet<>();
            for (var line : lines) if (line.startsWith(prefix))
                for (String key : line.split("[|]")[3].trim().split(" ")) assertTrue(reviewed.add(key), key);
            assertEquals(Arrays.stream(type.getEnumConstants()).map(Enum::name).sorted().toList(),
                    reviewed.stream().sorted().toList(), prefix);
        }
    }

    @Test void restrictsAllSelectedAndCreatorGrantsByKindAndOwner() {
        var first = new Assignment(new Resource(TASK,"same"),"north");
        var other = new Assignment(new Resource(TASK,"other"),"south");
        var ownership = new TenantOwnership(List.of(first, first, other,
                new Assignment(new Resource(CONNECTION,"same"),"south"),
                new Assignment(new Resource(FILE,"certificate"),"north")));
        var all = ownership.restrict("north",TASK,ResourceScope.ALL);
        assertFalse(all.all());
        assertEquals(Set.of("same"),all.ids());
        var selected = ResourceScope.selected(List.of("other","missing"));
        var created = ResourceScope.selected(List.of("same"));
        assertEquals(all,ownership.restrict("north",TASK,selected.union(created)));
        assertEquals(Set.of("other"),ownership.restrict("south",TASK,selected.union(created)).ids());
        assertFalse(ownership.owns("north",CONNECTION,"same"));
        assertFalse(ownership.owns("south",FILE,"certificate"));
        assertFalse(ownership.owns(DEFAULT,TASK,"missing"));
        assertFalse(ownership.owns(null,TASK,"missing"));
        assertThrows(IllegalArgumentException.class, () -> new TenantOwnership(List.of(first,
                new Assignment(first.resource(),"south"))));
    }

    @Test void reportsOnlyCountsAndNeverChangesInput() throws Exception {
        var file = dir.resolve("controller.json");
        var state = new TaskService.Registry();
        state.localOidcProfile = "private-oidc";
        var task = new TaskService.Control();
        task.desired = "PAUSED";
        task.operations.add(new TaskService.Operation());
        state.tasks.put("private-task", task);
        byte[] original = Model.JSON.writeValueAsBytes(state);
        Files.write(file, original);
        var report = TenantPreflight.inspect(file);
        assertEquals(1, report.get("pendingOperations"));
        assertEquals(true, report.get("requiresDrain"));
        assertFalse(report.toString().contains("private"));
        assertFalse(report.containsKey("embeddedDirectory"));
        assertEquals(report, TenantPreflight.inspect(file));
        assertArrayEquals(original, Files.readAllBytes(file));
    }

    @Test void inspectsBothDirectoryFormatsAndDistinguishesSharedAuthorities() throws Exception {
        var file = dir.resolve("controller.json");
        var state = new TaskService.Registry();
        state.version = 2;
        state.accounts = AccountDirectory.initialPasswordAdmin("admin", java.util.UUID.randomUUID().toString());
        var task = new TaskService.Control();
        task.creatorGrant = "unknown";
        state.tasks.put("known", task);
        state.accounts.roles.put("test", new AccountGrants.Role("Example", List.of(
                new AccountGrants.Grant(AccountGrants.Permission.TASK_CONTROL, AccountGrants.Scope.ALL, List.of()),
                new AccountGrants.Grant(AccountGrants.Permission.TASK_READ, AccountGrants.Scope.SELECTED,
                        List.of("known","missing"))), List.of()));
        for (int format : List.of(1,2)) {
            state.accounts.formatVersion = format;
            Model.JSON.writeValue(file.toFile(),state);
            var report = TenantPreflight.inspect(file);
            var directory = (java.util.Map<?,?>) report.get("embeddedDirectory");
            var preview = (java.util.Map<?,?>) report.get("defaultTaskPreview");
            assertEquals(1,preview.get("accountsRequiringReview"));
            assertEquals(0,preview.get("candidateReadPairs"));
            assertEquals(2,preview.get("unrestrictedTaskScopes"));
            assertEquals(1,preview.get("unresolvedTaskReferences"));
            assertEquals(1,preview.get("unmatchedCreatorGrants"));
            assertEquals(format, directory.get("format"));
            assertEquals(1L, directory.get("activeAdministrators"));
            assertFalse(report.toString().contains(state.accounts.users.get("admin").passwordVerifier));
        }
        state.version = 3;
        state.accounts = null;
        state.sharedAccessIdentity = java.util.UUID.randomUUID().toString();
        state.sharedClusterId = "shared";
        Model.JSON.writeValue(file.toFile(),state);
        var shared = TenantPreflight.inspect(file);
        assertEquals("SHARED", shared.get("accountAuthority"));
        assertFalse(shared.containsKey("embeddedDirectory"));
        state.version = 4;
        state.globalTaskIdentity = java.util.UUID.randomUUID().toString();
        state.ownerDirectoryIdentity = java.util.UUID.randomUUID().toString();
        state.globalNodeId = "node";
        Model.JSON.writeValue(file.toFile(),state);
        assertEquals("GLOBAL", TenantPreflight.inspect(file).get("taskAuthority"));
    }

    @Test void creatorAndOperatorAccessCannotEscapeTaskOwnership() {
        var owners = new TenantOwnership(List.of(
                new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.TASK,"one"),"north"),
                new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.TASK,"two"),"south")));
        var member = new AccessControl.Principal("member",PlatformConfig.Role.MEMBER)
                .withOwnedTasks(List.of("one","two","unassigned"));
        var operator = new AccessControl.Principal("operator",PlatformConfig.Role.OPERATOR);
        for (var actor : List.of(member,operator)) {
            var result = actor.tenantTasks(owners,"north");
            assertEquals(java.util.Set.of("one"),result.control().ids());
            assertEquals(result.control(),result.read());
            assertFalse(result.read().all());
            assertFalse(actor.tenantTasks(owners,"missing").read().available());
        }
    }

    @Test void offlineResourcesRejectMissingKeysAndCorruptedVersionsWithoutRepairingTheBackup() throws Exception {
        Path files = Files.createDirectory(dir.resolve("managed-files"));
        Path registry = Files.createDirectory(dir.resolve("connections"));
        var store = new ManagedFiles(files,null,null,() -> {});
        var payload = Model.JSON.createObjectNode().put("kind","CSV").put("name","private-name.csv")
                .put("base64","YSxiCg==");
        var head = store.upload(null,payload,null);
        store.upload(head.id(),payload.put("expectedVersion",1),null);
        var report = TenantPreflight.inspectResources(dir);
        assertEquals(2,report.get("versions"));
        assertFalse(report.toString().contains("private-name"));
        Path record = Files.writeString(registry.resolve("test.connection"),"invalid");
        assertThrows(IOException.class,()->TenantPreflight.inspectResources(dir));
        assertFalse(Files.exists(registry.resolve("registry.key")));
        Files.delete(record);
        Path first = files.resolve("content-"+head.id()+"-1");
        String corrupt = Files.readString(first).replace("YSxiCg==","YSxjCg==");
        Files.writeString(first,corrupt);
        assertThrows(IOException.class,()->TenantPreflight.inspectResources(dir));
        assertEquals(corrupt,Files.readString(first));
    }

    @Test void missingGlobalAuthorityAndMalformedSnapshotsCannotLookEmpty() throws Exception {
        var file = dir.resolve("controller.json");
        for (String value : List.of("{}", "{\"version\":1,\"version\":1,\"tasks\":{},\"requests\":{},\"auditOutbox\":[]}",
                "{\"version\":4,\"tasks\":{},\"requests\":{},\"auditOutbox\":[]}", "{} {}")) {
            Files.writeString(file, value);
            assertThrows(IOException.class, () -> TenantPreflight.inspect(file));
        }
    }
}

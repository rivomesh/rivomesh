package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.PlatformTest.await;
import static org.junit.jupiter.api.Assertions.*;

final class TenantSchedulerTest {
    @TempDir Path home;

    private static PlatformTest.Backend backend(String task) {
        var backend = new PlatformTest.Backend();
        backend.initialize(task);
        backend.states.get(task).put("captured_sequence",0L);
        backend.states.get(task).put("covered_sequence",0L);
        return backend;
    }

    @Test void remoteSuspensionPersistsStopAndOtherTenantKeepsRunningAcrossOwnerRestart() throws Exception {
        var fixture = new GlobalControlHttpTest();
        fixture.directory = home;
        var a = fixture.config("a");
        var b = fixture.config("b");
        a.cluster.tenantNodes = b.cluster.tenantNodes = Map.of("a",List.of("north"),"b",List.of("south"));
        var seed = AccountDirectory.configured(a);
        for (String id : List.of("north","south")) {
            seed.tenants.put(id,new TenantDirectory.Tenant(id,TenantDirectory.Status.ACTIVE,
                    Set.of(TenantDirectory.Login.TOKEN),Map.of("legacy-admin",Set.of("TENANT_ADMIN")),Map.of(),Map.of(),1));
        }
        seed.tenantOwners = List.of("north","south").stream().map(id ->
                new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.TASK,id),id)).toList();
        new SharedAccessStore(a,seed,null,Map.of());
        var north = new PlatformTest.Workers();
        var south = new PlatformTest.Workers();
        var backend = backend("south");
        Path controller = Path.of(b.dataDirectory,"controller.json");
        try (var first = new TaskService(a,backend("north"),north); var one = new ConsoleServer(a,first)) {
            one.start();
            String api = fixture.base(one);
            var body = Model.JSON.createObjectNode().put("name","south").put("status","SUSPENDED");
            body.putArray("loginMethods").add("TOKEN");
            body.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
            try (var second = new TaskService(b,backend,south); var two = new ConsoleServer(b,second)) {
                two.start();
                for (var task : List.of("north","south")) {
                    var pipeline = PlatformTest.task(task);
                    if (task.equals("south")) pipeline.source.serverId++;
                    var create = Model.JSON.createObjectNode().put("ownerNodeId",task.equals("north") ? "a" : "b");
                    create.set("config",Model.JSON.valueToTree(pipeline));
                    var response = PlatformTest.http(api,"/api/tasks",ROOT,create.toString(),"global_create_"+task);
                    assertEquals(202,response.status,response.text);
                    await(() -> fixture.completed(api,task,"global_create_"+task));
                    fixture.action(api,task,"START","global_start_"+task,ROOT);
                    await(() -> fixture.completed(api,task,"global_start_"+task));
                }
                await(() -> north.active.get() == 1 && south.active.get() == 1);
                assertEquals("RUNNING",TenantPreflight.read(controller).tasks.get("south").desired);
                body.put("expectedRevision",revision(first));
                change(first,ROOT,TenantDirectory.SAVE,"south",body,"suspend_remote");
                await(() -> south.active.get() == 0 && "STOPPED".equals(second.view("south").get("desired")));
                assertEquals("STOPPED",TenantPreflight.read(controller).tasks.get("south").desired);
                assertEquals(1,north.active.get());
                assertEquals("RUNNING",first.view("north").get("desired"));
                await(() -> first.sharedAccess().drained(first.sharedAccess().accounts(),"south"));
            }
            // The previous owner's proof is stale after restart, even with unchanged task files.
            synchronized (backend) { backend.states.get("south").remove("covered_sequence"); }
            try (var restarted = new TaskService(b,backend,south); var server = new ConsoleServer(b,restarted)) {
                server.start();
                assertFalse(first.sharedAccess().drained(first.sharedAccess().accounts(),"south"));
                body.put("expectedRevision",revision(first)).put("status","ACTIVE").put("confirmed",true);
                assertEquals("TENANT_REMOTE_DRAIN_REQUIRED",assertThrows(TaskService.Conflict.class,
                        ()->change(first,ROOT,TenantDirectory.SAVE,"south",body,"premature_restart")).getMessage());
                synchronized (backend) { backend.states.get("south").put("covered_sequence",0L); }
                await(() -> first.sharedAccess().drained(first.sharedAccess().accounts(),"south"));
                change(first,ROOT,TenantDirectory.SAVE,"south",body,"reactivate_remote");
                assertEquals(TenantDirectory.Status.ACTIVE,restarted.sharedAccess().accounts().tenants.get("south").status());
                body.remove("confirmed");
                body.put("expectedRevision",revision(first)).put("status","SUSPENDED");
                change(first,ROOT,TenantDirectory.SAVE,"south",body,"suspend_again");
                await(() -> first.sharedAccess().drained(first.sharedAccess().accounts(),"south"));
                body.put("expectedRevision",revision(first)).put("status","ARCHIVED");
                change(first,ROOT,TenantDirectory.SAVE,"south",body,"archive_remote");
                assertEquals(TenantDirectory.Status.ARCHIVED,restarted.sharedAccess().accounts().tenants.get("south").status());
                assertEquals("STOPPED",restarted.view("south").get("desired"));
                assertEquals(0,south.active.get());
                assertEquals(1,south.starts.get());
                assertEquals(1,north.active.get());
                assertEquals(1,north.starts.get());
            }
        }
    }
}

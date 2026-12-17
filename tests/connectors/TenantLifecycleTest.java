package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.PlatformTest.await;
import static org.junit.jupiter.api.Assertions.*;

class TenantLifecycleTest {
    @TempDir Path dir;

    @Test void suspensionStopsOnlyOwnedWorkersAndReactivationRequiresVerifiedCheckpoint() throws Exception {
        var config = PlatformTest.config(dir);
        var backend = new PlatformTest.Backend();
        var workers = new PlatformTest.Workers();
        try (var service = new TaskService(config,backend,workers)) {
            activate(service);
            for (String id : List.of("sales","other")) {
                var task = PlatformTest.task(id);
                if (id.equals("other")) task.source.serverId++;
                service.create(Model.JSON.writeValueAsString(task),"create_"+id);
                backend.initialize(id);
                var body = request(revision(service)).put("name",id).put("status","ACTIVE");
                body.putArray("loginMethods").add("TOKEN");
                body.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
                change(service,ROOT,TenantDirectory.SAVE,id,body,"tenant_"+id);
            }
        }
        Path controller = Path.of(config.dataDirectory,"controller.json");
        var registry = TenantPreflight.read(controller);
        registry.accounts.tenantOwners = registry.tasks.keySet().stream().map(id ->
                new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.TASK,id),id)).toList();
        Files.write(controller,Model.JSON.writeValueAsBytes(registry));
        var body = Model.JSON.createObjectNode().put("name","sales").put("status","SUSPENDED");
        body.putArray("loginMethods").add("TOKEN");
        body.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
        try (var service = new TaskService(config,backend,workers)) {
            for (String id : registry.tasks.keySet())
                service.command(id,"START",PlatformTest.revision(service,id),"start_"+id,-1);
            await(()->workers.active.get()==2);
            body.put("expectedRevision",revision(service));
            change(service,ROOT,TenantDirectory.SAVE,"sales",body,"suspend_sales");
            assertThrows(TaskService.Conflict.class,()->service.command("sales","START",
                    PlatformTest.revision(service,"sales"),"restart_sales",-1));
            await(()->workers.active.get()==1);
            assertEquals("STOPPED",service.view("sales").get("desired"));
            assertEquals("RUNNING",service.view("other").get("desired"));
            await(()->read(service,ROOT).required("drainingTenants").isEmpty());
            body.put("expectedRevision",revision(service)).put("status","ACTIVE");
            assertEquals("TENANT_REACTIVATION_CONFIRMATION_REQUIRED",assertThrows(TaskService.Conflict.class,
                    ()->change(service,ROOT,TenantDirectory.SAVE,"sales",body,"enable_sales")).getMessage());
            body.put("confirmed",true);
            assertEquals("TENANT_CHECKPOINT_UNVERIFIED",assertThrows(TaskService.Conflict.class,
                    ()->change(service,ROOT,TenantDirectory.SAVE,"sales",body,"enable_sales")).getMessage());
            synchronized (backend) {
                backend.states.get("sales").put("captured_sequence","10");
                backend.states.get("sales").put("covered_sequence","9");
                backend.states.get("sales").put("sourcePosition","fixture");
            }
            awaitReactivation(service,body,"enable_sales");
            assertEquals("STOPPED",service.view("sales").get("desired"));
            assertEquals(2,workers.starts.get());
            body.remove("confirmed");
            body.put("expectedRevision",revision(service)).put("status","SUSPENDED");
            change(service,ROOT,TenantDirectory.SAVE,"sales",body,"suspend_again");
        }
        try (var service = new TaskService(config,backend,workers)) {
            await(()->service.view("sales").get("observedAt") != null);
            // The restarted scheduler has verified the old suspended version. Hold its next status
            // read until the quota edit and first activation attempt have both returned.
            synchronized (backend) {
                body.put("expectedRevision",revision(service));
                body.putObject("quotas").put("CONCURRENT_TASKS",1);
                change(service,ROOT,TenantDirectory.SAVE,"sales",body,"adjust_suspended_quota");
                body.put("expectedRevision",revision(service)).put("status","ACTIVE").put("confirmed",true);
                assertEquals("TENANT_CHECKPOINT_UNVERIFIED",assertThrows(TaskService.Conflict.class,
                        ()->change(service,ROOT,TenantDirectory.SAVE,"sales",body,"enable_after_restart")).getMessage());
            }
            awaitReactivation(service,body,"enable_after_restart");
            assertEquals("STOPPED",service.view("sales").get("desired"));
            assertEquals(1,read(service,ROOT).at("/tenants/sales/quotas/CONCURRENT_TASKS").asInt());
            body.remove("confirmed");
            body.put("expectedRevision",revision(service)).put("status","SUSPENDED");
            try (var query = service.reserveTenantWork(service.authenticate("Bearer "+ROOT),"sales",
                    TenantDirectory.Quota.CONCURRENT_QUERIES)) {
                change(service,ROOT,TenantDirectory.SAVE,"sales",body,"suspend_before_archive");
                assertEquals("sales",read(service,ROOT).at("/drainingTenants/0").asText());
                body.put("expectedRevision",revision(service)).put("status","ARCHIVED");
                assertEquals("TENANT_DRAIN_PENDING",assertThrows(TaskService.Conflict.class,
                        ()->change(service,ROOT,TenantDirectory.SAVE,"sales",body,"archive_sales")).getMessage());
            }
            change(service,ROOT,TenantDirectory.SAVE,"sales",body,"archive_sales");
        }
        try (var service = new TaskService(config,backend,workers)) {
            assertEquals("ARCHIVED",read(service,ROOT).at("/tenants/sales/status").asText());
            assertTrue(PlatformTest.operations(service,"sales").contains("START_REQUESTED"));
            assertThrows(TaskService.Conflict.class,()->service.command("sales","START",
                    PlatformTest.revision(service,"sales"),"archived_start",-1));
        }
    }

    private static void awaitReactivation(TaskService service,ObjectNode body,String requestId) throws Exception {
        await(()->{
            try {
                change(service,ROOT,TenantDirectory.SAVE,"sales",body,requestId);
                return true;
            } catch(TaskService.Conflict pending) {
                assertEquals("TENANT_CHECKPOINT_UNVERIFIED",pending.getMessage());
                return false;
            }
        });
    }
}

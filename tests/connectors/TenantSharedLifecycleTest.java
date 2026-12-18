package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantSharedStoreTest.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantSharedLifecycleTest {
    @TempDir Path dir;

    @Test void tenantValidationRequiresAdminAndRecoveryReceipts() {
        var request = TaskRequest.of(TaskRequest.Kind.ACTION,"orders");
        for (String action : List.of("VALIDATE","VALIDATE_RETRY","VALIDATE_CANCEL")) {
            request.action = action;
            assertTrue(request.tenantCommand());
            assertTrue(request.admin());
            assertFalse(request.routineControl());
            assertTrue(TaskService.tenantReviewAction(action));
            assertTrue(RecoveryReceipts.supports(request));
        }
        for (String action : List.of("UNKNOWN","REPAIR_EXECUTE","SKIP_TRANSACTION")) {
            request.action = action;
            assertFalse(request.tenantValidationCommand());
        }
    }

    private static ObjectNode edit(TaskService service,String status) {
        return edit(revision(service),"North",status);
    }

    private static ObjectNode edit(String revision,String name,String status) {
        var body = request(revision).put("name",name).put("status",status);
        body.putArray("loginMethods").add("TOKEN");
        body.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
        return body;
    }

    @Test void emptyTenantCanBeSuspendedConfirmedAndArchivedFromEitherJdbcNode() throws Exception {
        var fixture = new GlobalControlHttpTest();
        fixture.directory = dir;
        var a = fixture.config("a");
        var b = fixture.config("b");
        var services = new AccountManagementTest();
        String path = "/api/platform/tenants/north";
        String session = "/api/session/tenants/north";
        try (var first = services.service(a); var left = new ConsoleServer(a,first);
             var second = services.service(b); var right = new ConsoleServer(b,second)) {
            left.start();
            right.start();
            String one = fixture.base(left), two = fixture.base(right);
            assertEquals(200,http(one,"PUT",path,ROOT,edit(first,"ACTIVE").toString(),"create_north").status);
            assertEquals(200,http(two,"GET",session,ROOT,null,null).status);
            assertEquals(200,http(two,"PUT",path,ROOT,edit(second,"SUSPENDED").toString(),"pause_north").status);
            assertEquals(403,http(one,"GET",session,ROOT,null,null).status);
            var restore = edit(first,"ACTIVE");
            assertEquals(409,http(one,"PUT",path,ROOT,restore.toString(),"no_ack_restore").status);
            assertEquals(200,http(one,"PUT",path,ROOT,restore.put("confirmed",true).toString(),"restore_north").status);
            assertEquals(200,http(two,"GET",session,ROOT,null,null).status);
            assertEquals(200,http(one,"PUT",path,ROOT,edit(first,"SUSPENDED").toString(),"pause_again").status);
            assertEquals(200,http(two,"PUT",path,ROOT,edit(second,"ARCHIVED").toString(),"archive_north").status);
            assertEquals(403,http(one,"GET",session,ROOT,null,null).status);
            assertEquals(409,http(one,"PUT",path,ROOT,edit(first,"ACTIVE").put("confirmed",true).toString(),"reuse_north").status);
        }
        try (var reopened = services.service(a)) {
            var tenant = reopened.sharedAccess().accounts().tenants.get("north");
            assertEquals(TenantDirectory.Status.ARCHIVED,tenant.status());
            assertEquals(Set.of("TENANT_ADMIN"),tenant.members().get("legacy-admin"));
        }
    }

    @Test void sharedOwnershipAlonePreventsAssumingRemoteTasksAreDrained() throws Exception {
        var fixture = new GlobalControlHttpTest();
        fixture.directory = dir;
        var a = fixture.config("a");
        var b = fixture.config("b");
        var seed = AccountDirectory.configured(a);
        seedOwnedTask(seed);
        var first = new SharedAccessStore(a,seed,null,Map.of());
        try (var second = new AccountManagementTest().service(b)) {
            var initial = first.accounts();
            assertTrue(second.list().get("tasks") instanceof List<?> tasks && tasks.isEmpty());
            assertEquals("north",read(second,ROOT).required("tenantsWithTasks").required(0).asText());
            var suspend = edit(second,"SUSPENDED");
            assertEquals("TENANT_REMOTE_DRAIN_REQUIRED",assertThrows(TaskService.Conflict.class,
                    ()->change(second,ROOT,TenantDirectory.SAVE,"north",suspend,"stop_remote")).getMessage());
            var unchanged = first.accounts();
            assertEquals(initial.revision,unchanged.revision);
            assertEquals(initial.tenants,unchanged.tenants);
            assertEquals(seed.tenantOwners,unchanged.tenantOwners);
        }
    }

    private static void seedOwnedTask(AccountDirectory.State seed) {
        seed.tenants.put("north",new TenantDirectory.Tenant("North",TenantDirectory.Status.ACTIVE,
                Set.of(TenantDirectory.Login.TOKEN),Map.of("legacy-admin",Set.of("TENANT_ADMIN")),Map.of(),Map.of(),1));
        seed.tenantOwners = List.of(new TenantOwnership.Assignment(
                new TenantOwnership.Resource(TenantOwnership.Kind.TASK,"remote"),"north"));
    }

    @Test void ratisPeersAllowTheEmptyTenantToTransitionWithoutChangingTheOwnedTenant() throws Exception {
        var jdbc = new GlobalControlHttpTest();
        jdbc.directory = dir;
        var config = jdbc.config("a");
        var seed = AccountDirectory.configured(config);
        seedOwnedTask(seed);
        var imported = new SharedAccessStore(config,seed,null,Map.of()).accounts();
        var cluster = new TenantSharedStoreTest();
        cluster.home = dir;
        Map<String,Integer> ports;
        try (var a = socket(); var b = socket(); var c = socket()) {
            ports = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var fixture = new AccountManagementTest();
        fixture.directory = dir.resolve("local");
        try (var local = fixture.service(fixture.config());
             var a = cluster.new Peer(local,"a",ports);
             var b = cluster.new Peer(local,"b",ports);
             var c = cluster.new Peer(local,"c",ports)) {
            var peers = List.of(a,b,c);
            var elected = leader(peers);
            elected.seed(imported);
            var actor = AccountDirectory.authenticate(imported,"Bearer "+ROOT);
            assertEquals("TENANT_REMOTE_DRAIN_REQUIRED",assertThrows(TaskService.Conflict.class,
                    ()->elected.access.mutate(TenantDirectory.SAVE,"north",edit(imported.revision,"North","SUSPENDED"),
                            "suspend_remote",actor,true)).getMessage());
            int step = 0;
            for (String status : List.of("ACTIVE","SUSPENDED","ACTIVE","SUSPENDED","ARCHIVED")) {
                var state = elected.access.accounts();
                var body = edit(state.revision,"Empty",status);
                if (status.equals("ACTIVE") && step > 0) body.put("confirmed",true);
                elected.access.mutate(TenantDirectory.SAVE,"empty",body,"change_empty_"+step++,
                        AccountDirectory.authenticate(state,"Bearer "+ROOT),true);
                for (var peer : peers) {
                    var after = peer.access.accounts();
                    assertEquals(status,after.tenants.get("empty").status().name());
                    assertEquals(imported.tenants.get("north"),after.tenants.get("north"));
                    assertEquals(imported.tenantOwners,after.tenantOwners);
                }
            }
        }
    }
}

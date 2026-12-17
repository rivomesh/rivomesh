package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.*;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantSharedStoreTest.*;
import static io.github.rivomesh.platform.RatisControlStore.*;
import static org.junit.jupiter.api.Assertions.*;

class TenantRatisDrainTest {
    @TempDir Path dir;

    private static void transition(RatisManagedAccess access, String status, String requestId) throws Exception {
        var state = access.accounts();
        var edit = request(state.revision).put("name","North").put("status",status).put("confirmed",true);
        edit.putArray("loginMethods").add("TOKEN");
        edit.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
        access.mutate(TenantDirectory.SAVE,"north",edit,requestId,AccountDirectory.authenticate(state,"Bearer "+ROOT),true);
    }

    private record OldMutation(UUID requestId,List<Change> changes, ResourcePlan resources) {}

    @Test void checkedCasIsNeverSilentlyDecodedAsAnUnconditionalWrite() throws Exception {
        var update = List.of(new Change("tenant/drain/a",0,"ok"));
        var checks = new HashMap<String,Long>();
        for (int i=0;i<1200;i++) checks.put("tasks/owners/"+i,0L);
        var mutation = new Mutation(UUID.randomUUID(),update,null,checks);
        byte[] encoded = Model.JSON.writeValueAsBytes(mutation);
        assertEquals(mutation,Model.JSON.readValue(encoded,Mutation.class));
        assertThrows(com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException.class,
                () -> Model.JSON.readValue(encoded,OldMutation.class));
        var overflow = new ArrayList<>(update);
        for (int i=0;i<9;i++) overflow.add(new Change("tenant/runs/task/"+i,0,""));
        assertThrows(IllegalArgumentException.class,()->new Mutation(UUID.randomUUID(),overflow,null,checks));
        checks.put("another",0L);
        assertThrows(IllegalArgumentException.class,()->new Mutation(UUID.randomUUID(),update,null,checks));
        assertThrows(IllegalArgumentException.class,()->new Mutation(UUID.randomUUID(),update,null,Map.of("tenant/drain/a",0L)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"STOPPED","PAUSED","ARCHIVED"})
    void restoreAndArchiveRequireCurrentStoppedOwnerEvidence(String desired) throws Exception {
        var jdbc = new GlobalControlHttpTest();
        jdbc.directory = dir;
        var config = jdbc.config("a");
        var seed = AccountDirectory.configured(config);
        seed.tenants.put("north",new TenantDirectory.Tenant("North",TenantDirectory.Status.ACTIVE,
                Set.of(TenantDirectory.Login.TOKEN),Map.of("legacy-admin",Set.of("TENANT_ADMIN")),Map.of(),Map.of(),1));
        seed.tenantOwners = List.of(new TenantOwnership.Assignment(
                new TenantOwnership.Resource(TenantOwnership.Kind.TASK,"remote"),"north"));
        var imported = new SharedAccessStore(config,seed,null,Map.of()).accounts();
        var cluster = new TenantSharedStoreTest();
        cluster.home = dir;
        Map<String,Integer> ports;
        try (var a=socket();var b=socket();var c=socket()) {
            ports = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var fixture = new AccountManagementTest();
        fixture.directory = dir.resolve("local");
        var policy = Map.of("a",List.of("*"),"b",List.of("default"),"c",List.of("north","default"));
        var settings = peerConfig("a",ports,policy);
        try (var local = fixture.service(fixture.config());
             var a = cluster.new Peer(local,"a",ports);
             var b = cluster.new Peer(local,"b",ports);
             var c = cluster.new Peer(local,"c",ports)) {
            leader(List.of(a,b,c)).seed(imported);
            local.create(Model.JSON.writeValueAsString(PlatformTest.task("remote")),"create_remote");
            if ("ARCHIVED".equals(desired))
                local.command("remote",TaskRequest.ARCHIVE_TASK,PlatformTest.revision(local,"remote"),"archive_local",-1,
                        null,local.authenticate("Bearer "+ROOT));
            if ("PAUSED".equals(desired)) {
                local.command("remote","PAUSE",PlatformTest.revision(local,"remote"),"pause_local",-1);
                PlatformTest.await(()->"PAUSED".equals(local.nodeObservations().getFirst().workerState)
                        && !local.recoveryState("remote").operationPending());
            }
            assertEquals(desired,local.recoveryState("remote").desired());
            var lease = a.directory.register(a.node,local.nodeObservations());
            a.directory.admitTask("remote",a.node.ownerDirectoryId,lease);
            var store = a.directory.controlStore();
            if ("STOPPED".equals(desired)) {
                var checks = new HashMap<String,Long>();
                for (int i=0;i<1200;i++) checks.put("tasks/owners/"+i,0L);
                assertEquals(Status.APPLIED,store.mutate(new Mutation(UUID.randomUUID(),
                        List.of(new Change("tenant/drain/guard-test",0,"ok")),null,checks)).status());
                assertEquals(0,store.value("tasks/owners/1199").revision());
            }
            // Starting commands schedules immediate publication, so verify missing configuration first.
            assertThrows(TaskService.Conflict.class,()->transition(b.access,"SUSPENDED","no_configuration"));
            try (var commands = new RatisTaskCommands(local,a.directory,()->lease,settings,a.node.ownerDirectoryId)) {
                var access = new RatisManagedAccess(store,commands,settings);
                commands.publishConfigurations(lease);
                var changes = new ArrayList<Change>();
                var binding = a.directory.execution("remote","a","start",null);
                TenantTaskSlots.ratis(store,changes,binding,"START","start","QUEUED");
                assertEquals(Status.APPLIED,store.mutate(new Mutation(UUID.randomUUID(),changes)).status());
                transition(b.access,"SUSPENDED","fence_remote");
                var suspended = c.access.accounts();
                assertFalse(c.access.drained(suspended,"north"));
                assertThrows(TaskService.Conflict.class,()->transition(b.access,"ACTIVE","restore_early"));
                var control = local.recoveryState("remote");
                var proof = new TenantDrain.Proof("north",suspended.tenants.get("north").version(),"remote","a",
                        control.definition().fingerprint(),control.revision(),AuditStore.hash("checkpoint"),lease.epoch,lease.incarnation);
                String pending = RatisTaskCommands.activeKey("remote");
                var queued = store.mutate(new Mutation(UUID.randomUUID(),pending,0,"queued"));
                assertEquals(Status.APPLIED,queued.status());
                assertThrows(TaskService.Conflict.class,()->access.acknowledgeStop(proof));
                assertEquals(Status.REVISION_MISMATCH,store.mutate(new Mutation(UUID.randomUUID(),
                        List.of(new Change("tenant/drain/stale",0,"bad")),null,Map.of(pending,0L))).status());
                assertEquals(0,store.value("tenant/drain/stale").revision());
                assertEquals(Status.APPLIED,store.mutate(new Mutation(UUID.randomUUID(),pending,queued.revision(),"")).status());
                access.acknowledgeStop(proof);
                access.acknowledgeStop(proof);
                assertEquals("0",store.value("tenant/runs/count/north").value());
                assertTrue(c.access.drained(suspended,"north"));
                transition(b.access,"ACTIVE","restore_remote");
                transition(c.access,"SUSPENDED","suspend_again");
                assertThrows(TaskService.Conflict.class,()->access.acknowledgeStop(proof));
                var updated = new TenantDrain.Proof("north",access.accounts().tenants.get("north").version(),"remote","a",
                        proof.fingerprint(),proof.revision(),proof.checkpoint(),lease.epoch,lease.incarnation);
                access.acknowledgeStop(updated);
                a.directory.stopped(lease);
                assertFalse(b.access.drained(access.accounts(),"north"));
                assertThrows(TaskService.Conflict.class,()->transition(b.access,"ARCHIVED","archive_stale"));
                a.node.incarnation = UUID.randomUUID().toString();
                var next = a.directory.register(a.node,local.nodeObservations());
                assertThrows(TaskService.Conflict.class,()->access.acknowledgeStop(updated));
                try (var successor = new RatisTaskCommands(local,a.directory,()->next,settings,a.node.ownerDirectoryId)) {
                    new RatisManagedAccess(store,successor,settings).acknowledgeStop(new TenantDrain.Proof(
                            "north",updated.version(),"remote","a",updated.fingerprint(),updated.revision(),
                            updated.checkpoint(),next.epoch,next.incarnation));
                    transition(b.access,"ARCHIVED","archive_current");
                    assertEquals(TenantDirectory.Status.ARCHIVED,access.accounts().tenants.get("north").status());
                }
            }
        }
    }
}

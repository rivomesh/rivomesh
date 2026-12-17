package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class JdbcTenantDrainTest {
    @TempDir Path home;
    private ControlStore.Lease lease;
    private final String directory = UUID.randomUUID().toString();

    private PlatformConfig config(String node) {
        var fixture = new GlobalControlHttpTest();
        fixture.directory = home;
        var config = fixture.config(node);
        config.cluster.tenantNodes = Map.of("a",List.of("default"),"b",List.of("*"));
        config.cluster.leaseMillis = 60000;
        String port = System.getenv("RIVOMESH_MT_JDBC_PORT");
        if (port != null) {
            config.cluster.driver = "org.postgresql.Driver";
            config.cluster.url = "jdbc:postgresql://127.0.0.1:"+Integer.parseInt(port)+"/postgres";
            config.cluster.username = "postgres";
            config.cluster.password = System.getenv("POSTGRES_PASSWORD");
        }
        return config;
    }

    private static AccessControl.Principal actor(AccountDirectory.State state) {
        return AccountDirectory.authenticate(state,"Bearer "+PlatformTest.TOKEN);
    }

    private static void transition(SharedAccessStore authority,String status) throws Exception {
        var state = authority.accounts();
        var input = AccountManagementTest.request(state.revision).put("name","Default").put("status",status);
        input.putArray("loginMethods").add("TOKEN");
        input.putObject("members").putArray("legacy-admin").add("TENANT_ADMIN");
        if (status.equals("ACTIVE")) input.put("confirmed",true);
        authority.mutate(TenantDirectory.SAVE,"default",input,UUID.randomUUID().toString(),actor(state));
    }

    private String stopPayload(GlobalTaskStore tasks) throws Exception {
        var db = tasks.database();
        try (var c = db.connect(); var statement = db.prepare(c,"SELECT envelope FROM "+db.table("tenant_stop")
                +" WHERE cluster_id=? AND tenant_id='default' AND task_id='job'",config("a").cluster.id);
             var rows = statement.executeQuery()) {
            assertTrue(rows.next());
            return rows.getString(1);
        }
    }

    @Test void remoteStopIsBoundToOwnerLeaseConfigurationAndSuspension() throws Exception {
        var a = config("a");
        var b = config("b");
        var seed = AccountDirectory.configured(a);
        seed.tenants.put("default",new TenantDirectory.Tenant("Default",TenantDirectory.Status.ACTIVE,
                Set.of(TenantDirectory.Login.TOKEN),Map.of("legacy-admin",Set.of("TENANT_ADMIN")),Map.of(),Map.of(),1));
        seed.tenantOwners = List.of(new TenantOwnership.Assignment(new TenantOwnership.Resource(TenantOwnership.Kind.TASK,"job"),"default"));
        var owner = new SharedAccessStore(a,seed,null,Map.of());
        var remote = new SharedAccessStore(b,seed,owner.identity,Map.of());
        var tasks = new GlobalTaskStore(a.cluster,owner,a.cluster.taskKey,null,100);
        var agents = new AgentDirectory(a.cluster,owner,tasks);
        var commands = new DurableCommands(a.cluster,owner,tasks,20);
        var registry = new JdbcControlStore(a.cluster);
        var observation = ControlStoreTest.task("job");
        lease = registry.register(ControlStoreTest.node("a"),List.of(observation));
        agents.register(lease,directory);
        owner.bindTenantDrain(new JdbcTenantDrain(a,tasks,agents,commands,()->lease,directory));
        var other = new GlobalTaskStore(b.cluster,remote,b.cluster.taskKey,tasks.identity,100);
        remote.bindTenantDrain(new JdbcTenantDrain(b,other,new AgentDirectory(b.cluster,remote,other),
                new DurableCommands(b.cluster,remote,other,20),()->{throw new ControlStore.Fenced();},UUID.randomUUID().toString()));
        assertEquals("TENANT_REMOTE_DRAIN_REQUIRED",assertThrows(TaskService.Conflict.class,
                ()->transition(remote,"SUSPENDED")).getMessage());
        var yaml = Model.JSON.writeValueAsString(PlatformTest.task("job"));
        var definition = TaskDefinition.parse(yaml,Path.of(a.tasksDirectory),Path.of(a.dataDirectory),"a");
        var principal = actor(owner.accounts());
        var record = tasks.create("job","a",directory,yaml,"create_job",principal);
        tasks.service((c,state)-> {
            tasks.applied(c,record,record.configurationVersion);
            commands.reserveExisting(c,record,definition,true);
            return null;
        });
        var request = TaskRequest.of(TaskRequest.Kind.ACTION,"job");
        request.action = "START";
        request.revision = record.revision;
        request.requestId = "start_pending_job";
        commands.enqueue(request,principal);
        transition(remote,"SUSPENDED");
        var stopped = owner.accounts();
        var fingerprint = definition.fingerprint();
        var proof = new TenantDrain.Proof("default",stopped.tenants.get("default").version(),"job","a",fingerprint,
                observation.revision,AuditStore.hash("cut"),lease.epoch,lease.incarnation);
        assertFalse(remote.drained(stopped,"default"));
        assertThrows(TaskService.Conflict.class,()->owner.acknowledgeStop(proof));
        assertNull(commands.claim(request.requestId,agents,lease,directory));
        assertThrows(TaskService.Conflict.class,()->remote.acknowledgeStop(proof));
        assertThrows(TaskService.Conflict.class,()->owner.acknowledgeStop(new TenantDrain.Proof("default",proof.version(),
                "job","a","bad",proof.revision(),proof.checkpoint(),lease.epoch,lease.incarnation)));
        owner.acknowledgeStop(proof);
        var payload = stopPayload(tasks);
        tasks.service((c,state)-> {
            commands.retainExisting(c,record);
            try (var q = tasks.database().prepare(c,"SELECT COUNT(*) FROM "+tasks.database().table("tenant_run")
                    +" WHERE cluster_id=?",a.cluster.id); var row = q.executeQuery()) {
                assertTrue(row.next());
                assertEquals(0,row.getInt(1));
            }
            return null;
        });
        owner.acknowledgeStop(proof);
        assertEquals(payload,stopPayload(tasks));
        assertTrue(remote.drained(stopped,"default"));
        registry.stopped(lease);
        assertFalse(remote.drained(stopped,"default"));
        lease = registry.register(ControlStoreTest.node("a"),List.of(observation));
        agents.register(lease,directory);
        assertThrows(TaskService.Conflict.class,()->transition(remote,"ACTIVE"));
        assertThrows(TaskService.Conflict.class,()->transition(remote,"ARCHIVED"));
        assertThrows(TaskService.Conflict.class,()->owner.acknowledgeStop(proof));
        var renewed = new TenantDrain.Proof("default",proof.version(),"job","a",fingerprint,
                proof.revision(),proof.checkpoint(),lease.epoch,lease.incarnation);
        owner.acknowledgeStop(renewed);
        transition(remote,"ACTIVE");
        transition(remote,"SUSPENDED");
        assertThrows(TaskService.Conflict.class,()->owner.acknowledgeStop(renewed));
        assertFalse(remote.drained(remote.accounts(),"default"));
        owner.acknowledgeStop(new TenantDrain.Proof("default",owner.accounts().tenants.get("default").version(),
                "job","a",fingerprint,proof.revision(),proof.checkpoint(),lease.epoch,lease.incarnation));
        transition(remote,"ARCHIVED");
        var archived = owner.accounts();
        assertEquals(TenantDirectory.Status.ARCHIVED,archived.tenants.get("default").status());
        assertEquals(seed.tenantOwners,archived.tenantOwners);
        assertEquals(record.configurationVersion,tasks.get("job",actor(archived)).configurationVersion);
    }
}

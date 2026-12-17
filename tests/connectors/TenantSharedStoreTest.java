package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

import static io.github.rivomesh.platform.AccountManagementTest.*;
import static io.github.rivomesh.platform.TenantDirectory.Login.TOKEN;
import static org.junit.jupiter.api.Assertions.*;

class TenantSharedStoreTest {
    @TempDir Path home;

    private AccountDirectory.State migrated() throws Exception {
        var fixture = new AccountManagementTest();
        fixture.directory = home;
        var config = fixture.config();
        try (var local = fixture.service(config)) {
            activate(local);
            var reader = user(local,"reader","VIEWER",OP);
            reader.putArray("taskIds").add("visible");
            change(local,ROOT,"CREATE",null,reader,"create_migration_reader");
        }
        var backup = home.resolve("backup");
        Files.createDirectories(backup.resolve("connections"));
        Files.createDirectories(backup.resolve("managed-files"));
        var registry = TenantPreflight.read(Path.of(config.dataDirectory,"controller.json"));
        registry.tasks.put("visible",new TaskService.Control());
        registry.tasks.put("hidden",new TaskService.Control());
        Files.write(backup.resolve("controller.json"),Model.JSON.writeValueAsBytes(registry));
        var stage = home.resolve("stage");
        TenantMigration.rehearse(backup,stage,"legacy-admin",TOKEN);
        var candidate = TenantPreflight.read(stage.resolve("controller.candidate"));
        TenantRoleMigration.migrate(candidate,Map.of());
        assertTrue(TenantRoleMigration.migrate(candidate,Map.of()).isEmpty());
        return candidate.accounts;
    }

    private static void verify(AccountDirectory.State expected, AccountDirectory.State state) {
        assertEquals(AccountDirectory.TENANT_FORMAT,state.formatVersion);
        assertEquals(PlatformConfig.Role.MEMBER,state.users.get("reader").role);
        assertEquals(expected.identity,state.identity);
        assertEquals(expected.revision,state.revision);
        assertEquals(expected.version,state.version);
        assertEquals(expected.tenants,state.tenants);
        assertEquals(expected.tenantOwners,state.tenantOwners);
        var ownership = new TenantOwnership(state.tenantOwners);
        assertTrue(ownership.owns("default",TenantOwnership.Kind.TASK,"hidden"));
        var reader = TenantDirectory.membership(state,"reader",TOKEN,"default");
        assertEquals(Set.of("visible"),reader.tasks(ownership).read().ids());
        assertFalse(reader.tasks(ownership).control().available());
        assertNull(TenantDirectory.membership(state,"reader",TOKEN,"other"));
        assertEquals(AccountDirectory.tenantRevision(expected,"default","reader",TOKEN),
                AccountDirectory.tenantRevision(state,"default","reader",TOKEN));
    }

    private PlatformConfig jdbc(String node) {
        var c = new PlatformConfig();
        c.cluster = new ClusterConfig();
        c.cluster.id = "mt-" + home.getFileName();
        c.cluster.nodeId = node;
        c.cluster.sharedAccess = true;
        c.cluster.tenantNodes = Map.of("a",List.of("*"),"b",List.of("default"));
        String port = System.getenv("RIVOMESH_MT_JDBC_PORT");
        if (port == null) {
            c.cluster.driver = "org.h2.Driver";
            c.cluster.url = "jdbc:h2:mem:"+c.cluster.id+";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1";
            c.cluster.username = "sa";
            c.cluster.password = "";
        } else {
            c.cluster.driver = "org.postgresql.Driver";
            c.cluster.url = "jdbc:postgresql://127.0.0.1:"+Integer.parseInt(port)+"/postgres";
            c.cluster.username = "postgres";
            c.cluster.password = System.getenv("POSTGRES_PASSWORD");
        }
        return c;
    }

    @Test void twoJdbcNodesFenceStaleTaskEditorsAndReopenWithoutReimport() throws Exception {
        var seed = migrated();
        var a = jdbc("a");
        var b = jdbc("b");
        var first = new SharedAccessStore(a,seed,null,Map.of());
        var second = new SharedAccessStore(b,seed,first.identity,Map.of());
        var imported = first.accounts();
        assertEquals(seed.version+1,imported.version);
        assertEquals(seed.tenantOwners,imported.tenantOwners);
        assertEquals(seed.tenants,imported.tenants);
        verify(imported,second.accounts());
        if ("org.postgresql.Driver".equals(b.cluster.driver)) {
            // Force an actual TCP disconnect without stopping or reconfiguring the server.
            String url = b.cluster.url;
            try (var listener = socket(); var pool = Executors.newSingleThreadExecutor()) {
                listener.setSoTimeout(5000);
                var drop = pool.submit(() -> {
                    listener.accept().close();
                    return null;
                });
                b.cluster.url = "jdbc:postgresql://127.0.0.1:"+listener.getLocalPort()+"/postgres?socketTimeout=2";
                assertThrows(ControlStore.Unavailable.class,second::accounts);
                assertFalse(second.ready());
                drop.get(6,TimeUnit.SECONDS);
            } finally {
                b.cluster.url = url;
            }
            verify(imported,second.accounts());
            assertTrue(second.ready());
        }
        var key = GlobalTaskStoreFixture.key(1);
        var left = new GlobalTaskStore(a.cluster,first,key,null,100);
        var right = new GlobalTaskStore(b.cluster,second,key,left.identity,100);
        var actor = AccountDirectory.authenticate(imported,"Bearer "+ROOT);
        var task = left.create("visible","a",UUID.randomUUID().toString(),"initial","create_visible",actor);
        var gate = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var results = new ArrayList<Future<String>>();
            for (var writer : List.of(left,right)) results.add(pool.submit(() -> {
                String name = writer == left ? "left" : "right";
                gate.await(10,TimeUnit.SECONDS);
                try {
                    writer.update("visible",task.revision,name,"edit_task_"+name,actor);
                    return name;
                } catch (TaskService.Conflict stale) {
                    assertEquals("REVISION_CHANGED",stale.getMessage());
                    return "stale";
                }
            }));
            var outcomes = Set.of(results.getFirst().get(15,TimeUnit.SECONDS),results.getLast().get(15,TimeUnit.SECONDS));
            assertTrue(outcomes.contains("stale"));
            var reopened = new SharedAccessStore(jdbc("b"),seed,first.identity,Map.of());
            verify(imported,reopened.accounts());
            var recovered = new GlobalTaskStore(b.cluster,reopened,key,left.identity,100);
            var latest = recovered.get("visible",actor);
            assertTrue(outcomes.contains(latest.yaml));
            assertEquals(latest.revision,left.get("visible",actor).revision);
            assertEquals(latest.revision,recovered.update("visible",task.revision,latest.yaml,
                    "edit_task_"+latest.yaml,actor).revision);
        }
    }

    @Test void tenantAssignmentAndOperationMustSurviveDispatch() throws Exception {
        var config = jdbc("a");
        var first = new SharedAccessStore(config,migrated(),null,Map.of());
        var state = first.accounts();
        var assignments = Map.of("shared",List.of("*"),"exclusive",List.of("default"),
                "foreign",List.of("south"),"assigned",List.of("default","north"));
        for (String node : List.of("assigned","exclusive","shared")) {
            var binding = TenantExecution.require(state,"visible",node,"r1",assignments);
            assertTrue(TenantExecution.current(state,binding,"visible",node,"r1"));
            var changedLimit = new TenantExecution(binding.tenant(),binding.version(),binding.authorization(),
                    binding.task(),binding.node(),binding.operation(),binding.concurrentLimit() == null ? 1L : null);
            assertFalse(TenantExecution.current(state,changedLimit,"visible",node,"r1"));
            assertFalse(TenantExecution.current(state,binding,"visible",node,"r2"));
            assertFalse(TenantExecution.current(state,binding,"hidden",node,"r1"));
            assertFalse(TenantExecution.current(state,binding,"visible","foreign","r1"));
        }
        for (String node : List.of("foreign","unassigned"))
            assertThrows(TaskService.Conflict.class,()->TenantExecution.require(state,"visible",node,"r1",assignments));
        assertThrows(TaskService.Conflict.class,()->TenantExecution.require(state,"unowned","shared","r1",assignments));
        var actor = AccountDirectory.authenticate(state,"Bearer "+ROOT);
        var store = new GlobalTaskStore(config.cluster,first,GlobalTaskStoreFixture.key(1),null,100);
        var directory = UUID.randomUUID().toString();
        var task = store.create("visible","a",directory,"initial","create_visible",actor);
        var commands = new DurableCommands(config.cluster,first,store,10);
        var request = TaskRequest.of(TaskRequest.Kind.ACTION,"visible");
        request.requestId = "stop_visible";
        request.action = "STOP";
        request.revision = task.revision;
        commands.enqueue(request,actor);
        var edit = request(state.revision).put("name","Updated").put("status","ACTIVE");
        edit.putArray("loginMethods").add("TOKEN");
        edit.set("members",Model.JSON.valueToTree(state.tenants.get("default").members()));
        first.mutate(TenantDirectory.SAVE,"default",edit,"edit_directory",actor,true);
        var registry = new JdbcControlStore(config.cluster);
        var node = new ControlStore.Node();
        node.id = "a";
        node.incarnation = UUID.randomUUID().toString();
        var lease = registry.register(node,List.of());
        var agents = new AgentDirectory(config.cluster,first,store);
        agents.register(lease,directory);
        assertNull(commands.claim(request.requestId,agents,lease,directory));
        var updated = AccountDirectory.authenticate(first.accounts(),"Bearer "+ROOT);
        assertEquals("AUTHORIZATION_CHANGED",commands.view(request.requestId,updated).get("code"));
    }

    private AccountDirectory.State limited() throws Exception {
        var state = migrated();
        var t = state.tenants.get("default");
        state.tenants.put("default",new TenantDirectory.Tenant(t.name(),t.status(),t.loginMethods(),t.members(),
                t.customRoles(),t.selectedGrants(),t.version(),Map.of(TenantDirectory.Quota.TASKS,2L,
                TenantDirectory.Quota.CONCURRENT_TASKS,1L)));
        AccountDirectory.validate(state);
        return state;
    }

    private static TaskRequest start(String task, String revision) {
        var request = TaskRequest.of(TaskRequest.Kind.ACTION,task);
        request.action = "START";
        request.revision = revision;
        request.requestId = "start_"+task;
        return request;
    }

    @Test void jdbcLastSlotIsAtomicAndRejectedCommandReleasesIt() throws Exception {
        var seed = limited();
        var a = jdbc("a");
        var b = jdbc("b");
        var first = new SharedAccessStore(a,seed,null,Map.of());
        var second = new SharedAccessStore(b,seed,first.identity,Map.of());
        var left = new GlobalTaskStore(a.cluster,first,GlobalTaskStoreFixture.key(1),null,100);
        var right = new GlobalTaskStore(b.cluster,second,GlobalTaskStoreFixture.key(1),left.identity,100);
        var commands = List.of(new DurableCommands(a.cluster,first,left,10),new DurableCommands(b.cluster,second,right,10));
        var state = first.accounts();
        var actor = AccountDirectory.authenticate(state,"Bearer "+ROOT);
        String directory = UUID.randomUUID().toString();
        var ids = List.of("visible","hidden");
        var requests = new ArrayList<TaskRequest>();
        for (var id : ids)
            requests.add(start(id,left.create(id,"a",directory,"initial","create_"+id,actor).revision));
        var gate = new CyclicBarrier(2);
        int winner;
        try (var pool = Executors.newFixedThreadPool(2)) {
            var results = new ArrayList<Future<Integer>>();
            for (int index : List.of(0,1)) results.add(pool.submit(() -> {
                gate.await(10,TimeUnit.SECONDS);
                try {
                    commands.get(index).enqueue(requests.get(index),actor);
                    return index;
                } catch (TaskService.Conflict limit) {
                    assertEquals("TENANT_QUOTA_CONCURRENT_TASKS",limit.getMessage());
                    return -1;
                }
            }));
            var outcomes = Set.of(results.get(0).get(15,TimeUnit.SECONDS),results.get(1).get(15,TimeUnit.SECONDS));
            assertTrue(outcomes.contains(-1));
            winner = outcomes.contains(0) ? 0 : 1;
        }
        var held = requests.get(winner);
        var waiting = requests.get(1-winner);
        assertEquals("PENDING",commands.get(1-winner).enqueue(held,actor).get("status"));
        assertEquals(waiting.revision,left.get(waiting.taskId,actor).revision);
        var edit = request(state.revision).put("name","Changed").put("status","ACTIVE");
        edit.putArray("loginMethods").add("TOKEN");
        edit.set("members",Model.JSON.valueToTree(state.tenants.get("default").members()));
        first.mutate(TenantDirectory.SAVE,"default",edit,"edit_before_dispatch",actor,true);
        var registry = new JdbcControlStore(a.cluster);
        var lease = registry.register(ControlStoreTest.node("a"),List.of());
        var agents = new AgentDirectory(a.cluster,first,left);
        agents.register(lease,directory);
        assertNull(commands.getFirst().claim(held.requestId,agents,lease,directory));
        var fresh = AccountDirectory.authenticate(second.accounts(),"Bearer "+ROOT);
        assertEquals("REJECTED",commands.getLast().view(held.requestId,fresh).get("status"));
        assertEquals("PENDING",commands.getLast().enqueue(waiting,fresh).get("status"));
    }

    @Test void ratisRoutedCommandsAdmitQuotaWithAuditAndReleaseOnRejection() throws Exception {
        var state = limited();
        Map<String,Integer> peers;
        try (var a=socket(); var b=socket(); var c=socket()) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var fixture = new AccountManagementTest();
        fixture.directory = home.resolve("local");
        var config = fixture.config();
        config.authToken = null;
        config.accessMode = PlatformConfig.AccessMode.MANAGED;
        config.cluster = peerConfig("a",peers,Map.of("a",List.of("*"),"b",List.of("default"),"c",List.of("north","default")));
        try (var local = fixture.service(config);
             var source = new Peer(local,"a",peers);
             var owner = new Peer(local,"b",peers);
             var third = new Peer(local,"c",peers)) {
            leader(List.of(source,owner,third)).seed(state);
            local.bindRatisManagedAccess(source.access);
            var lease = source.directory.register(source.node,List.of());
            var remote = owner.directory.register(owner.node,List.of());
            for (String id : List.of("visible","hidden"))
                owner.directory.admitTask(id,owner.node.ownerDirectoryId,remote);
            var actor = AccountDirectory.authenticate(state,"Bearer "+ROOT);
            try (var ingress = new RatisTaskCommands(local,source.directory,()->lease,config.cluster,source.node.ownerDirectoryId)) {
                var first = start("visible",UUID.randomUUID().toString());
                var second = start("hidden",UUID.randomUUID().toString());
                assertEquals("QUEUED",ingress.route(first,actor).get("phase"));
                assertEquals("QUEUED",ingress.route(first,actor).get("phase"));
                assertEquals("TENANT_QUOTA_CONCURRENT_TASKS",assertThrows(TaskService.Conflict.class,
                        ()->ingress.route(second,actor)).getMessage());
                var entry = source.directory.controlStore().value(RatisTaskCommands.commandKey(first.requestId));
                var prior = Model.JSON.readValue(entry.value(),RatisTaskCommands.Command.class);
                assertTrue(ingress.finish(entry,prior,prior.completed("REJECTED","AUTHORIZATION_CHANGED")));
                assertEquals("QUEUED",ingress.route(second,actor).get("phase"));
            }
        }
    }

    @Test void ratisReservationsSurviveLeaderLossAndOnlyReleaseOnDefiniteOutcome() throws Exception {
        var state = limited();
        Map<String,Integer> peers;
        try (var a=socket(); var b=socket(); var c=socket()) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var fixture = new AccountManagementTest();
        fixture.directory = home.resolve("local");
        var live = new ArrayList<Peer>();
        try (var local = fixture.service(fixture.config())) {
            try {
                for (var id : peers.keySet()) live.add(new Peer(local,id,peers));
                var original = leader(live);
                original.seed(state);
                var store = original.directory.controlStore();
                var visible = original.directory.execution("visible","a","v1",null);
                var hidden = original.directory.execution("hidden","b","v2",null);
                var first = new ArrayList<RatisControlStore.Change>();
                var second = new ArrayList<RatisControlStore.Change>();
                TenantTaskSlots.ratis(store,first,visible,"START","first","QUEUED");
                TenantTaskSlots.ratis(live.getLast().directory.controlStore(),second,hidden,"START","second","QUEUED");
                assertEquals(RatisControlStore.Status.APPLIED,store.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),first)).status());
                assertEquals(RatisControlStore.Status.REVISION_MISMATCH,store.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),second)).status());
                live.remove(original);
                original.close();
                var next = leader(live).directory.controlStore();
                var changes = new ArrayList<RatisControlStore.Change>();
                TenantTaskSlots.ratis(next,changes,visible,"START","first","UNKNOWN");
                TenantTaskSlots.ratis(next,changes,visible,"START","first","QUEUED");
                assertTrue(changes.isEmpty());
                assertThrows(TaskService.Conflict.class,()->TenantTaskSlots.ratis(next,changes,hidden,"START","second","QUEUED"));
                TenantTaskSlots.ratis(next,changes,visible,"START","first","SUCCEEDED");
                assertEquals(RatisControlStore.Status.APPLIED,next.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),changes)).status());
                changes.clear();
                TenantTaskSlots.ratis(next,changes,visible,"START","retry","FAILED");
                TenantTaskSlots.ratis(next,changes,visible,"STOP","stop","FAILED");
                assertTrue(changes.isEmpty());
                TenantTaskSlots.ratis(next,changes,visible,"STOP","stop","SUCCEEDED");
                assertEquals(RatisControlStore.Status.APPLIED,next.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),changes)).status());
                changes.clear();
                TenantTaskSlots.ratis(next,changes,hidden,"START","second","QUEUED");
                assertEquals(RatisControlStore.Status.APPLIED,next.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),changes)).status());
                changes.clear();
                TenantTaskSlots.ratis(next,changes,hidden,"START","second","SUCCEEDED");
                assertEquals(RatisControlStore.Status.APPLIED,next.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),changes)).status());
                changes.clear();
                TenantTaskSlots.ratis(next,changes,hidden,"VALIDATE","validation","FAILED");
                assertEquals(RatisControlStore.Status.APPLIED,next.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),changes)).status());
                changes.clear();
                TenantTaskSlots.ratis(next,changes,visible,"CAPTURE_EXCLUDE","recovery","QUEUED");
                assertEquals(RatisControlStore.Status.APPLIED,next.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),changes)).status());
                changes.clear();
                assertThrows(TaskService.Conflict.class,()->TenantTaskSlots.ratis(next,changes,hidden,"RESUME_TARGET","again","QUEUED"));
            } finally {
                live.forEach(Peer::close);
            }
        }
    }

    static ServerSocket socket() throws Exception {
        return new ServerSocket(0,10,InetAddress.getByName("127.0.0.1"));
    }

    static ClusterConfig peerConfig(String id, Map<String,Integer> peers, Map<String,List<String>> policy) {
        var cluster = new ClusterConfig();
        cluster.id = "mt-ratis";
        cluster.nodeId = id;
        cluster.tenantNodes = policy;
        cluster.heartbeatMillis = 250;
        cluster.ratis = new ClusterConfig.Ratis();
        cluster.ratis.peers = peers;
        cluster.ratis.managedAccess = true;
        cluster.ratis.commandKey = GlobalTaskStoreFixture.key(1);
        cluster.ratis.bootstrapCodeSha256 = AccountDirectory.hash("S".repeat(43));
        return cluster;
    }

    final class Peer implements AutoCloseable {
        final RatisNodeDirectory directory;
        final RatisTaskCommands commands;
        final RatisManagedAccess access;
        final ControlStore.Node node = new ControlStore.Node();

        Peer(TaskService local, String id, Map<String,Integer> peers) throws Exception {
            this(local,id,peers,Map.of("a",List.of("*"),"b",List.of("default"),"c",List.of("north","default")));
        }

        Peer(TaskService local, String id, Map<String,Integer> peers, Map<String,List<String>> policy) throws Exception {
            var cluster = peerConfig(id,peers,policy);
            node.id = id;
            node.incarnation = UUID.randomUUID().toString();
            node.ownerDirectoryId = UUID.nameUUIDFromBytes(id.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
            node.runningCapacity = node.taskCapacity = 5;
            directory = new RatisNodeDirectory(cluster,home.resolve(id),2);
            commands = new RatisTaskCommands(local,directory,()->{ throw new ControlStore.Fenced(); },
                    cluster,node.ownerDirectoryId);
            access = new RatisManagedAccess(directory.controlStore(),commands,cluster);
            directory.bindManagedAccess(access);
        }

        // Install a fixture at exactly the JDBC import revision. Never open a deployed authority.
        void seed(AccountDirectory.State imported) throws Exception {
            assertNull(access.accounts());
            String key = "security/account-directory";
            String json = Model.JSON.writeValueAsString(imported);
            String signature = commands.payloadSignature(json);
            var envelope = new RatisManagedAccess.Envelope(signature,commands.stagePayload(key,signature,json));
            var mutation = new RatisControlStore.Mutation(UUID.randomUUID(),key,0,Model.JSON.writeValueAsString(envelope));
            assertEquals(RatisControlStore.Status.APPLIED,directory.controlStore().mutate(mutation).status());
        }

        @Override public void close() {
            commands.close();
            directory.close();
        }
    }

    static Peer leader(List<Peer> peers) throws Exception {
        long deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime()<deadline) {
            for (var peer : peers) if (peer.directory.controlStore().leader()) return peer;
            Thread.sleep(100);
        }
        throw new AssertionError("no elected leader");
    }

    @Test void automaticTakeoverRejectsForeignWorkersAndStaleReservations() throws Exception {
        var state = migrated();
        var policy = Map.of("a",List.of("default"),"b",List.of("foreign"),"c",List.of("default","other"));
        Map<String,Integer> peers;
        try (var a=socket(); var b=socket(); var c=socket()) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var fixture = new AccountManagementTest();
        fixture.directory = home.resolve("local");
        try (var local = fixture.service(fixture.config());
             var source = new Peer(local,"a",peers,policy);
             var foreign = new Peer(local,"b",peers,policy);
             var target = new Peer(local,"c",peers,policy)) {
            leader(List.of(source,foreign,target)).seed(state);
            var previous = source.directory.register(source.node,List.of());
            source.directory.admitTask("visible",source.node.ownerDirectoryId,previous);
            source.directory.stopped(previous);
            var denied = foreign.directory.register(foreign.node,List.of());
            var current = foreign.directory.ownership("visible",denied);
            assertEquals("TENANT_NODE_NOT_ASSIGNED",assertThrows(TaskService.Conflict.class,
                    ()->foreign.directory.automaticPlacement(current,denied,"blocked")).getMessage());
            var lease = target.directory.register(target.node,List.of());
            var planned = target.directory.automaticPlacement(current,lease,"candidate");
            assertFalse(planned.isEmpty());
            var actor = AccountDirectory.authenticate(state,"Bearer "+ROOT);
            var edit = request(state.revision).put("name","Changed").put("status","ACTIVE");
            edit.putArray("loginMethods").add("TOKEN");
            edit.set("members",Model.JSON.valueToTree(state.tenants.get("default").members()));
            source.access.mutate(TenantDirectory.SAVE,"default",edit,"tenant_before_takeover",actor,true);
            var store = target.directory.controlStore();
            assertEquals(RatisControlStore.Status.REVISION_MISMATCH,
                    store.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),planned)).status());
            var retried = target.directory.automaticPlacement(current,lease,"replacement");
            assertEquals(RatisControlStore.Status.APPLIED,
                    store.mutate(new RatisControlStore.Mutation(UUID.randomUUID(),retried)).status());
            assertEquals("c",target.directory.ownership("visible",lease).owner().nodeId());
            target.directory.stopped(lease);
            assertThrows(ControlStore.Fenced.class,()->target.directory.ownership("visible",lease));
        }
    }

    @Test void sameMigratedRevisionSurvivesLeaderLossAndSnapshotRestart() throws Exception {
        var imported = new SharedAccessStore(jdbc("a"),migrated(),null,Map.of()).accounts();
        var registry = new TaskService.Registry();
        registry.accounts = imported;
        Path file = home.resolve("controller.json");
        Files.write(file,Model.JSON.writeValueAsBytes(registry));
        verify(imported,TenantPreflight.read(file).accounts);
        Map<String,Integer> peers;
        try (var a=socket(); var b=socket(); var c=socket()) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var fixture = new AccountManagementTest();
        fixture.directory = home.resolve("local");
        var live = new ArrayList<Peer>();
        try (var local = fixture.service(fixture.config())) {
            try {
                for (var id : peers.keySet()) live.add(new Peer(local,id,peers));
                var original = leader(live);
                original.seed(imported);
                for (var peer : live) verify(imported,peer.access.accounts());
                var lease = original.directory.register(original.node,List.of());
                original.directory.admitTask("visible",original.node.ownerDirectoryId,lease);
                var operation = TaskRequest.of(TaskRequest.Kind.ACTION,"visible");
                operation.revision = UUID.randomUUID().toString();
                var binding = original.directory.execution("visible",original.node.id,operation.revision,null);
                var signed = new RatisTaskCommands.Payload(operation,RatisTaskCommands.Principal.from(
                        AccountDirectory.authenticate(imported,"Bearer "+ROOT)),binding);
                original.commands.checkExecution(signed,original.node.id);
                assertThrows(TaskService.Conflict.class,()->original.commands.checkExecution(signed,"unknown"));
                live.remove(original);
                original.close();
                var successor = leader(live);
                verify(imported,successor.access.accounts());
                var next = successor.directory.register(successor.node,List.of());
                assertEquals("RATIS_TASK_OWNER_MISMATCH",assertThrows(TaskService.Conflict.class,
                        ()->successor.directory.admitTask("visible",successor.node.ownerDirectoryId,next)).getMessage());
                var actor = AccountDirectory.authenticate(imported,"Bearer "+ROOT);
                var edit = request(imported.revision).put("name","Renamed").put("status","ACTIVE");
                edit.putArray("loginMethods").add("TOKEN");
                edit.set("members",Model.JSON.valueToTree(imported.tenants.get("default").members()));
                successor.access.mutate(TenantDirectory.SAVE,"default",edit,"tenant_after_election",actor,true);
                var updated = successor.access.accounts();
                assertThrows(TaskService.Conflict.class,()->successor.commands.checkExecution(signed,original.node.id));
                assertEquals(imported.version+1,updated.version);
                assertNotEquals(AccountDirectory.tenantRevision(imported,"default","reader",TOKEN),
                        AccountDirectory.tenantRevision(updated,"default","reader",TOKEN));
                for (var peer : live) {
                    verify(updated,peer.access.accounts());
                    assertThrows(TaskService.Conflict.class,()->peer.access.guard(actor));
                }
                successor.directory.stopped(next);
                live.forEach(Peer::close);
                live.clear();
                try (var files = Files.walk(home.resolve(successor.node.id))) {
                    assertTrue(files.anyMatch(path -> path.getFileName().toString().matches("snapshot\\.[0-9]+_[0-9]+")));
                }
                for (var id : peers.keySet()) live.add(new Peer(local,id,peers));
                leader(live);
                for (var peer : live) verify(updated,peer.access.accounts());
                var restarted = live.stream().filter(p->p.node.id.equals(successor.node.id)).findFirst().orElseThrow();
                var fresh = restarted.directory.register(restarted.node,List.of());
                assertTrue(fresh.epoch>next.epoch);
                assertThrows(ControlStore.Fenced.class,()->restarted.directory.heartbeat(next,successor.node,List.of()));
                assertEquals(original.node.id,restarted.directory.appliedTaskOwner("visible").nodeId());
            } finally {
                live.forEach(Peer::close);
            }
        }
    }

    private static com.fasterxml.jackson.databind.node.ObjectNode auditRole(AccountDirectory.State state,boolean grant) {
        var edit = request(state.revision).put("name","Default").put("status","ACTIVE");
        edit.putArray("loginMethods").add("TOKEN");
        var members = edit.putObject("members");
        members.putArray("legacy-admin").add("TENANT_ADMIN");
        var reader = members.putArray("reader").add("TENANT_MEMBER");
        if (grant) reader.add("TENANT_AUDITOR");
        return edit;
    }

    private static AuditProjection readerAudit(AccountDirectory.State state) {
        return AuditProjection.authorize(state,AccountDirectory.authenticate(state,"Bearer "+OP),TOKEN,"default",
                AccountDirectory.tenantRevision(state,"default","reader",TOKEN));
    }

    private static AuditProjection platformAudit(AccountDirectory.State state) {
        return AuditProjection.authorize(state,AccountDirectory.authenticate(state,"Bearer "+ROOT),TOKEN,null,null);
    }

    private static AuditStore.Event taskEvent(String id) {
        var event = new AuditStore.Event();
        event.taskId = id;
        event.nodeId = "a";
        event.kind = "TASK_OWNERSHIP";
        event.action = "CLAIM_TASK";
        event.status = "COMMITTED";
        event.subjectId = "private-node";
        return event;
    }

    private static void verifySummaries(Map<String,Object> tenant,Map<String,Object> platform) {
        var rows = Model.JSON.valueToTree(tenant).path("events");
        assertEquals(1,rows.size());
        assertEquals("visible",rows.get(0).path("taskId").asText());
        assertEquals("a",rows.get(0).path("nodeId").asText());
        assertFalse(tenant.toString().contains("private-node"));
        assertFalse(platform.toString().contains("visible"));
        assertTrue(platform.toString().contains("ACCOUNT_TENANT_SAVE"));
        assertFalse(platform.toString().contains("migrationAnchor"));
    }

    @Test void sharedJdbcAuditRejectsRevocationAndBrokenHistoricalChain() throws Exception {
        var seed = migrated();
        var config = jdbc("a");
        var first = new SharedAccessStore(config,seed,null,Map.of());
        var second = new SharedAccessStore(jdbc("b"),seed,first.identity,Map.of());
        var initial = first.accounts();
        assertThrows(SecurityException.class,()->readerAudit(initial));
        first.mutate(TenantDirectory.SAVE,"default",auditRole(initial,true),"grant_audit_reader",
                AccountDirectory.authenticate(initial,"Bearer "+ROOT));
        first.append(taskEvent("visible"));
        first.append(taskEvent("unassigned"));
        var foreign = taskEvent("visible");
        foreign.nodeId = "b";
        first.append(foreign);
        var missing = taskEvent("visible");
        missing.nodeId = null;
        first.append(missing);
        var active = second.accounts();
        var reader = readerAudit(active);
        var original = first.auditPage(0,0,100);
        verifySummaries(second.scopedAudit(reader,null,1,Map.of()),
                second.scopedAudit(platformAudit(active),null,10,Map.of()));
        assertEquals(original,first.auditPage(0,0,100));
        first.mutate(TenantDirectory.SAVE,"default",auditRole(active,false),"revoke_audit_reader",
                AccountDirectory.authenticate(active,"Bearer "+ROOT));
        assertThrows(TaskService.Conflict.class,()->second.scopedAudit(reader,null,1,Map.of()));
        assertThrows(SecurityException.class,()->readerAudit(second.accounts()));
        if ("org.h2.Driver".equals(config.cluster.driver)) {
            var db = new JdbcControlStore(config.cluster);
            try (var conn = db.connect()) {
                assertEquals(1,db.update(conn,"DELETE FROM "+db.table("audit_event")+" WHERE cluster_id=? AND event_seq=2",
                        config.cluster.id));
            }
            var platform = platformAudit(second.accounts());
            assertThrows(AuditStore.Unavailable.class,()->second.scopedAudit(platform,null,1,Map.of()));
        }
    }

    @Test @org.junit.jupiter.api.Timeout(60)
    void ratisAuditRequiresAnAnchoredDirectoryAndRejectsStaleReaders() throws Exception {
        var seed = migrated();
        Map<String,Integer> peers;
        try (var a=socket(); var b=socket(); var c=socket()) {
            peers = Map.of("a",a.getLocalPort(),"b",b.getLocalPort(),"c",c.getLocalPort());
        }
        var fixture = new AccountManagementTest();
        fixture.directory = home.resolve("local");
        try (var local=fixture.service(fixture.config()); var source=new Peer(local,"a",peers);
             var follower=new Peer(local,"b",peers); var other=new Peer(local,"c",peers)) {
            leader(List.of(source,follower,other));
            source.seed(seed);
            assertThrows(AuditStore.Unavailable.class,()->follower.access.scopedAudit(platformAudit(seed),null,1,Map.of()));
            source.access.mutate(TenantDirectory.SAVE,"default",auditRole(seed,true),"grant_audit_reader",
                    AccountDirectory.authenticate(seed,"Bearer "+ROOT),true);
            var store = source.directory.controlStore();
            var audit = new RatisCommandAudit(store,"mt-ratis");
            for (String task : List.of("visible","unassigned"))
                assertEquals(RatisControlStore.Status.APPLIED,store.mutate(new RatisControlStore.Mutation(
                        UUID.randomUUID(),audit.append(taskEvent(task)))).status());
            var original = audit.page(0,0,100);
            var active = follower.access.accounts();
            var reader = readerAudit(active);
            verifySummaries(follower.access.scopedAudit(reader,null,1,Map.of()),
                    other.access.scopedAudit(platformAudit(active),null,10,Map.of()));
            assertEquals(original,audit.page(0,0,100));
            source.access.mutate(TenantDirectory.SAVE,"default",auditRole(active,false),"revoke_audit_reader",
                    AccountDirectory.authenticate(active,"Bearer "+ROOT),true);
            assertThrows(TaskService.Conflict.class,()->follower.access.scopedAudit(reader,null,1,Map.of()));
            assertThrows(SecurityException.class,()->readerAudit(other.access.accounts()));
        }
    }
}

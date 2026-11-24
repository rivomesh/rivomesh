package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RatisNodeDirectoryTest {
    @TempDir Path directory;

    @Test
    void sharesNodeDirectoryAcrossTwoAuthenticatedHttpEntries() throws Exception {
        Map<String, Integer> peers;
        try (var first = loopbackPort(); var second = loopbackPort()) {
            peers = Map.of("a", first.getLocalPort(), "b", second.getLocalPort());
        }
        PlatformConfig a = config("a", peers);
        PlatformConfig b = config("b", peers);
        try (var first = tasks(a); var second = tasks(b);
             var one = new ConsoleServer(a, first); var two = new ConsoleServer(b, second)) {
            one.start();
            two.start();
            String oneUrl = "http://127.0.0.1:" + one.port();
            String twoUrl = "http://127.0.0.1:" + two.port();

            PlatformTest.await(() -> PlatformTest.http(oneUrl, "/readyz", null, null, null).status == 200);
            PlatformTest.await(() -> PlatformTest.http(twoUrl, "/readyz", null, null, null).status == 200);
            JsonNode initial = get(oneUrl, "/api/nodes?limit=1");
            assertEquals("RATIS", initial.path("controlBackend").asText());
            assertEquals(2, initial.path("raft").path("voters").asInt());
            assertEquals(2, initial.path("raft").path("requiredQuorum").asInt());
            assertEquals("LOOPBACK", initial.path("raft").path("transport").asText());
            assertEquals("LOCAL", initial.path("taskControlScope").asText());
            assertEquals("a", initial.path("localNodeId").asText());
            assertEquals("a", initial.path("nodes").get(0).path("id").asText());
            assertEquals("a", initial.path("next").asText());

            JsonNode otherPage = get(twoUrl, "/api/nodes?limit=1&after=a");
            assertEquals("b", otherPage.path("localNodeId").asText());
            assertEquals("b", otherPage.path("nodes").get(0).path("id").asText());
            assertEquals("HEALTHY", otherPage.path("nodes").get(0).path("state").asText());
            assertTrue(otherPage.path("next").isNull());
            assertEquals(401, PlatformTest.http(oneUrl, "/api/nodes", null, null, null).status);
        }
    }

    @Test
    void retainsRegistrationEpochAndFencesTheOldIncarnation() throws Exception {
        int port;
        try (var socket = loopbackPort()) {
            port = socket.getLocalPort();
        }
        PlatformConfig config = config("a", Map.of("a", port));
        Path data = Path.of(config.dataDirectory);
        ControlStore.Node original = node();
        ControlStore.Node replacement = node();
        ControlStore.Lease previous;
        String ownerDirectory = UUID.randomUUID().toString();
        try (var store = new RatisNodeDirectory(config.cluster, data)) {
            previous = store.register(original, List.of());
            assertEquals(1, previous.epoch);
            store.admitTask("orders", ownerDirectory, previous);
            assertEquals("NODE_ID_IN_USE", assertThrows(TaskService.Conflict.class,
                    () -> store.register(replacement, List.of())).getMessage());
            store.stopped(previous);
        }
        try (var store = new RatisNodeDirectory(config.cluster, data)) {
            ControlStore.Lease next = store.register(replacement, List.of());
            assertEquals(2, next.epoch);
            assertThrows(ControlStore.Fenced.class, () -> store.admitTask("orders", ownerDirectory, previous));
            assertEquals("RATIS_TASK_OWNER_MISMATCH", assertThrows(TaskService.Conflict.class,
                    () -> store.admitTask("orders", UUID.randomUUID().toString(), next)).getMessage());
            store.admitTask("orders", ownerDirectory, next);
            assertThrows(ControlStore.Fenced.class, () -> store.heartbeat(previous, original, List.of()));
            assertThrows(ControlStore.Fenced.class, () -> store.stopped(previous));
        }
        config.cluster.maximumNodes++;
        try (var store = new RatisNodeDirectory(config.cluster, data)) {
            assertEquals("CONTROL_RATIS_REGISTRY_POLICY_MISMATCH", assertThrows(TaskService.Conflict.class,
                    () -> store.register(replacement, List.of())).getMessage());
        }
    }

    @Test
    void fencesTheLocalWorkerOnQuorumLossAndWaitsForExitBeforeRestarting() throws Exception {
        Map<String, Integer> peers;
        try (var first = loopbackPort(); var second = loopbackPort()) {
            peers = Map.of("a", first.getLocalPort(), "b", second.getLocalPort());
        }
        PlatformConfig a = config("a", peers);
        PlatformConfig b = config("b", peers);
        a.cluster.heartbeatMillis = b.cluster.heartbeatMillis = 100;
        a.cluster.leaseMillis = b.cluster.leaseMillis = 1500;
        var backend = new PlatformTest.Backend();
        backend.initialize("orders");
        var firstWorker = new DelayedExitWorker();
        var started = new AtomicInteger();
        var workers = new PlatformTest.Workers();
        TaskWorker.Factory factory = (path, log, heap) -> started.incrementAndGet() == 1
                ? firstWorker : workers.start(path, log, heap);

        try (var first = new TaskService(a, backend, factory)) {
            first.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "create_rafter_orders");
            first.command("orders", "START", PlatformTest.revision(first, "orders"), "start_rafter_orders", -1);
            assertEquals(0, started.get());
            assertEquals("PENDING", Model.JSON.valueToTree(first.view("orders"))
                    .path("operations").path(0).path("status").asText());
            try (var one = new ConsoleServer(a, first)) {
                one.start();
                String url = "http://127.0.0.1:" + one.port();
                assertEquals(503, PlatformTest.http(url, "/readyz", null, null, null).status);
                assertEquals(0, started.get());
                try (var second = tasks(b); var two = new ConsoleServer(b, second)) {
                    two.start();
                    PlatformTest.await(() -> started.get() == 1);
                    assertFalse(firstWorker.fenced.get());
                }

                PlatformTest.await(firstWorker.fenced::get);
                assertTrue(firstWorker.alive());
                assertEquals(503, PlatformTest.http(url, "/readyz", null, null, null).status);

                try (var recovered = tasks(b); var two = new ConsoleServer(b, recovered)) {
                    two.start();
                    awaitRestoredQuorum(url);
                    assertEquals(1, started.get());
                    firstWorker.alive.set(false);
                    PlatformTest.await(() -> started.get() == 2 && workers.active.get() == 1);
                    assertEquals(2, get(url, "/api/nodes").path("localNodeEpoch").asLong());
                }
            }
        }
        a.cluster = null;
        assertEquals("RATIS_CONTROL_REQUIRED", assertThrows(java.io.IOException.class,
                () -> tasks(a)).getMessage());
    }

    @Test
    void admitsOnlyOneWorkerWhenTwoControllersStartTheSameTask() throws Exception {
        Map<String, Integer> peers;
        try (var first = loopbackPort(); var second = loopbackPort()) {
            peers = Map.of("a", first.getLocalPort(), "b", second.getLocalPort());
        }
        PlatformConfig a = config("a", peers);
        PlatformConfig b = config("b", peers);
        var firstWorkers = new PlatformTest.Workers();
        var secondWorkers = new PlatformTest.Workers();
        String yaml = Model.JSON.writeValueAsString(PlatformTest.task("orders"));
        try (var first = new TaskService(a, new PlatformTest.Backend(), firstWorkers);
             var second = new TaskService(b, new PlatformTest.Backend(), secondWorkers);
             var one = new ConsoleServer(a, first); var two = new ConsoleServer(b, second)) {
            requestTask(first, yaml);
            requestTask(second, yaml);
            one.start();
            two.start();
            PlatformTest.await(() -> firstWorkers.active.get() + secondWorkers.active.get() == 1
                    && (lastOperation(first).path("code").asText().equals("RATIS_TASK_OWNER_MISMATCH")
                    || lastOperation(second).path("code").asText().equals("RATIS_TASK_OWNER_MISMATCH")));
            var owner = firstWorkers.active.get() == 1 ? first : second;
            var other = owner == first ? second : first;
            assertEquals("FAILED", lastOperation(other).path("status").asText());
            owner.command("orders", "STOP", PlatformTest.revision(owner, "orders"), "stop_fixed_orders", -1);
            PlatformTest.await(() -> firstWorkers.active.get() + secondWorkers.active.get() == 0);
            other.command("orders", "START", PlatformTest.revision(other, "orders"), "retry_fixed_orders", -1);
            PlatformTest.await(() -> "RATIS_TASK_OWNER_MISMATCH".equals(lastOperation(other).path("code").asText()));
            assertEquals(1, firstWorkers.starts.get() + secondWorkers.starts.get());
        }
    }

    private static void requestTask(TaskService tasks, String yaml) throws Exception {
        tasks.create(yaml, "create_fixed_orders");
        tasks.command("orders", "START", PlatformTest.revision(tasks, "orders"), "start_fixed_orders", -1);
    }

    private static JsonNode lastOperation(TaskService tasks) {
        JsonNode operations = Model.JSON.valueToTree(tasks.view("orders")).path("operations");
        return operations.path(operations.size() - 1);
    }

    private static void awaitRestoredQuorum(String url) throws Exception {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(25).toNanos();
        while (PlatformTest.http(url, "/readyz", null, null, null).status != 200) {
            assertTrue(System.nanoTime() < deadline, "Ratis quorum did not recover");
            Thread.sleep(100);
        }
    }

    private static final class DelayedExitWorker implements TaskWorker {
        final AtomicBoolean fenced = new AtomicBoolean();
        final AtomicBoolean alive = new AtomicBoolean(true);

        @Override public boolean alive() { return alive.get(); }
        @Override public int exitCode() { return 137; }
        @Override public void fence() { fenced.set(true); }
        @Override public void stop() { alive.set(false); }
    }

    @Test
    void rejectsSharedTaskModeAndMixedJdbcAuthority() throws Exception {
        PlatformConfig config = config("a", Map.of("a", 12345));
        config.cluster.sharedTasks = true;
        assertEquals("CONTROL_RATIS_REGISTRY_ONLY",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
        config.cluster.sharedTasks = false;
        config.cluster.url = "jdbc:postgresql:sample";
        assertEquals("CONTROL_RATIS_REGISTRY_ONLY",
                assertThrows(IllegalArgumentException.class, config::validate).getMessage());
    }

    private static ControlStore.Node node() {
        var node = new ControlStore.Node();
        node.id = "a";
        node.incarnation = UUID.randomUUID().toString();
        return node;
    }

    private PlatformConfig config(String node, Map<String, Integer> peers) throws Exception {
        var helper = new PlatformTest();
        helper.directory = directory.resolve(node);
        PlatformConfig result = helper.config();
        result.cluster = new ClusterConfig();
        result.cluster.id = "ratis-test";
        result.cluster.nodeId = node;
        result.cluster.ratis = new ClusterConfig.Ratis();
        result.cluster.ratis.peers = peers;
        result.validate();
        return result;
    }

    private static ServerSocket loopbackPort() throws Exception {
        return new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
    }

    private static TaskService tasks(PlatformConfig config) throws Exception {
        return new TaskService(config, new PlatformTest.Backend(), new PlatformTest.Workers());
    }

    private static JsonNode get(String endpoint, String path) throws Exception {
        var response = PlatformTest.http(endpoint, path, PlatformTest.TOKEN, null, null);
        assertEquals(200, response.status);
        return Model.JSON.readTree(response.text);
    }
}

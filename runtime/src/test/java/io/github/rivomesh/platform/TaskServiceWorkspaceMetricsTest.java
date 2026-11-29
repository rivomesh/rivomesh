package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.platform.HistoricalMetrics.Subject;
import io.github.rivomesh.platform.WorkspaceMetrics.Metric;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class TaskServiceWorkspaceMetricsTest {
    @TempDir Path directory;

    @Test
    void collectsExistingStatusAndUsesTheStandaloneDirectoryIdentityAcrossRestart() throws Exception {
        PlatformConfig config = config();
        Backend backend = new Backend();
        String nodeId;
        Subject flow = Subject.dataFlow("orders", "generation-1");
        Subject target = Subject.subscription("orders", "pg", "generation-1");
        try (TaskService tasks = new TaskService(config, backend, new PlatformTest.Workers());
             NodeDirectory nodes = new NodeDirectory(config, tasks)) {
            nodeId = tasks.workspaceMetricsNodeId();
            assertNotNull(nodeId);
            assertEquals(nodeId, nodes.page("", 1).get("localNodeId"));
            assertEquals(nodeId, Files.readString(Path.of(config.dataDirectory).resolve("node-id")));
            tasks.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "create_metrics_orders");
            assertNull(tasks.workspaceMetricsSubject("orders", null));
            assertThrows(NoSuchElementException.class, () -> tasks.workspaceMetricsSubject("orders", "unknown"));

            backend.status = observed("generation-1", 7, 4);
            PlatformTest.await(() -> flow.equals(tasks.workspaceMetricsSubject("orders", null)));
            assertEquals(target, tasks.workspaceMetricsSubject("orders", "pg"));
            assertFalse(((Map<?, ?>) tasks.view("orders").get("status")).containsKey("generation"));
            WorkspaceMetrics metrics = tasks.workspaceMetrics();
            PlatformTest.await(() -> lastValue(metrics, flow, Metric.PENDING_TRANSACTIONS) instanceof Number value && value.intValue() == 7);
            PlatformTest.await(() -> lastValue(metrics, target, Metric.PENDING_TRANSACTIONS) instanceof Number value && value.intValue() == 4);
            PlatformTest.await(() -> lastValue(metrics, Subject.node(nodeId), Metric.RUNNING_WORKERS) instanceof Number value && value.intValue() == 0);

            backend.status = observed("generation-2", 9, 5);
            Subject recreated = Subject.dataFlow("orders", "generation-2");
            PlatformTest.await(() -> recreated.equals(tasks.workspaceMetricsSubject("orders", null)));
            PlatformTest.await(() -> lastValue(metrics, recreated, Metric.PENDING_TRANSACTIONS) instanceof Number value && value.intValue() == 9);
            assertEquals(7.0, lastValue(metrics, flow, Metric.PENDING_TRANSACTIONS));

            backend.unavailable = true;
            PlatformTest.await(() -> tasks.workspaceMetricsSubject("orders", null) == null);
            assertNull(tasks.workspaceMetricsSubject("orders", "pg"));
        }
        assertTrue(Files.isRegularFile(Path.of(config.dataDirectory, "telemetry", "workspace", "history.mv.db")));
        try (TaskService reopened = new TaskService(config, backend, new PlatformTest.Workers());
             NodeDirectory ignored = new NodeDirectory(config, reopened)) {
            assertEquals(nodeId, reopened.workspaceMetricsNodeId());
            assertEquals(7.0, lastValue(reopened.workspaceMetrics(), flow, Metric.PENDING_TRANSACTIONS));
        }
    }

    @Test
    void aBrokenTelemetryDirectoryLeavesWorkerControlsAndPollsAvailable() throws Exception {
        PlatformConfig config = config();
        Backend backend = new Backend();
        backend.status = observed("generation-1", 7, 4);
        Files.writeString(Files.createDirectories(Path.of(config.dataDirectory, "telemetry")).resolve("workspace"), "occupied");
        var workers = new PlatformTest.Workers();
        try (TaskService tasks = new TaskService(config, backend, workers);
             NodeDirectory ignored = new NodeDirectory(config, tasks)) {
            tasks.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "create_metrics_orders");
            Subject flow = Subject.dataFlow("orders", "generation-1");
            PlatformTest.await(() -> flow.equals(tasks.workspaceMetricsSubject("orders", null)));
            assertThrows(IOException.class, () -> tasks.workspaceMetrics().history(flow, Metric.PENDING_TRANSACTIONS, 1));
            tasks.command("orders", "START", PlatformTest.revision(tasks, "orders"), "start_metrics_orders", -1);
            PlatformTest.await(() -> workers.active.get() == 1);
            assertEquals(true, tasks.view("orders").get("statusAvailable"));
            assertEquals(flow, tasks.workspaceMetricsSubject("orders", null));
        }
    }

    @Test
    void servesWorkerSamplingAndLifecycleEvenWhenTheJournalIsUnavailable() throws Exception {
        var config = config();
        var backend = new Backend();
        var current = new AtomicReference<MeasuredWorker>();
        try (var tasks = new TaskService(config, backend, (path, log, heap) -> {
            var worker = new MeasuredWorker();
            current.set(worker);
            return worker;
        }); var server = new ConsoleServer(config, tasks)) {
            server.start();
            tasks.create(Model.JSON.writeValueAsString(PlatformTest.task("orders")), "create_runtime_metrics_orders");
            tasks.command("orders", "START", PlatformTest.revision(tasks, "orders"), "start_runtime_metrics_orders", -1);
            PlatformTest.await(() -> current.get() != null);
            backend.unavailable = true;
            var subject = WorkspaceMetrics.workerSubject("orders");
            var metrics = tasks.workspaceMetrics();
            PlatformTest.await(() -> lastValue(metrics, subject, Metric.WORKER_HEAP_USED) != null);
            assertNull(tasks.workspaceMetricsSubject("orders", null));

            var first = current.get();
            first.alive = false;
            PlatformTest.await(() -> current.get() != first);
            String node = tasks.workspaceMetricsNodeId();
            String endpoint = "http://127.0.0.1:" + server.port();
            String route = "/api/tasks/orders/metrics?metric=worker_lifecycle&days=1";
            PlatformTest.await(() -> lifecycleTotal(metrics.history(subject, Metric.WORKER_LIFECYCLE, 1), "RESTARTED") == 1);
            var response = PlatformTest.http(endpoint, route, PlatformTest.TOKEN, null, null);
            assertEquals(200, response.status, response.text);
            var taskHistory = Model.JSON.readTree(response.text);
            assertEquals(2, taskHistory.path("totals").path("START_ATTEMPT").asInt());
            assertEquals(1, taskHistory.path("totals").path("EXITED").asInt());
            assertEquals(1, taskHistory.path("totals").path("RESTARTED").asInt());
            assertEquals("LIFECYCLE", taskHistory.path("kind").asText());
            var heap = PlatformTest.http(endpoint, route.replace("worker_lifecycle", "worker_heap_used_bytes"), PlatformTest.TOKEN, null, null);
            assertEquals(55, Model.JSON.readTree(heap.text).path("buckets").path(0).path("latest").asInt(), heap.text);
            String controllerRoute = "/api/nodes/" + node + "/metrics?metric=controller_lifecycle&days=1";
            var controller = PlatformTest.http(endpoint, controllerRoute, PlatformTest.TOKEN, null, null);
            assertEquals(1, Model.JSON.readTree(controller.text).path("totals").path("READY").asInt(), controller.text);
        }
        try (var tasks = new TaskService(config, backend, new PlatformTest.Workers());
             var nodes = new NodeDirectory(config, tasks)) {
            var controller = tasks.workspaceMetrics().nodeHistory(tasks.workspaceMetricsNodeId(), Metric.CONTROLLER_LIFECYCLE, 1);
            assertEquals(1, lifecycleTotal(controller, "EXITED"));
        }
    }

    private static long lifecycleTotal(Map<String, Object> value, String event) {
        return ((Number) ((Map<?, ?>) value.get("totals")).get(event)).longValue();
    }

    private static final class MeasuredWorker implements TaskWorker {
        private final Instant ready = Instant.now();
        private final JvmTelemetry.Sample sample = new JvmTelemetry.Sample(ready, java.util.UUID.randomUUID().toString(),
                55, 1024, 5, -1, 12345, 100);
        private volatile boolean alive = true;

        @Override public boolean alive() { return alive; }
        @Override public int exitCode() { return 1; }
        @Override public void stop() { alive = false; }
        @Override public Instant readyAt() { return ready; }
        @Override public JvmTelemetry.Sample jvmSample() { return sample; }
    }

    private PlatformConfig config() {
        PlatformConfig config = new PlatformConfig();
        config.port = 0;
        config.authToken = PlatformTest.TOKEN;
        config.pollMillis = 100;
        config.dataDirectory = directory.resolve("data").toString();
        config.tasksDirectory = directory.resolve("tasks").toString();
        return config;
    }

    private static Map<String, Object> observed(String generation, long pending, long target) {
        return Map.of("generation", generation, "run_state", "RUNNING", "pending_transactions", pending,
                "subscriptions", List.of(Map.of("id", "pg", "pendingTransactions", Long.toString(target))));
    }

    private static Object lastValue(WorkspaceMetrics metrics, Subject subject, Metric series) throws Exception {
        List<?> buckets = (List<?>) metrics.history(subject, series, 1).get("buckets");
        return buckets.isEmpty() ? null : ((Map<?, ?>) buckets.getLast()).get("latest");
    }

    private static final class Backend implements TaskBackend {
        volatile Map<String, Object> status = Map.of();
        volatile boolean unavailable;

        @Override public Map<String, Object> status(TaskDefinition task) throws IOException {
            if (unavailable) throw new IOException("journal unavailable");
            return status;
        }

        @Override public Map<String, Object> check(TaskDefinition task) { return Map.of("tables", 1); }
    }
}

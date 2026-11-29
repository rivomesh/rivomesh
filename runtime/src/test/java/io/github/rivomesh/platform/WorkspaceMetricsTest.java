package io.github.rivomesh.platform;

import io.github.rivomesh.platform.HistoricalMetrics.Kind;
import io.github.rivomesh.platform.HistoricalMetrics.Lifecycle;
import io.github.rivomesh.platform.HistoricalMetrics.ProcessEvent;
import io.github.rivomesh.platform.HistoricalMetrics.ProcessRole;
import io.github.rivomesh.platform.HistoricalMetrics.Scope;
import io.github.rivomesh.platform.HistoricalMetrics.Subject;
import io.github.rivomesh.platform.WorkspaceMetrics.Metric;
import io.github.rivomesh.platform.WorkspaceMetrics.Observation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkspaceMetricsTest {
    private static final Instant NOW = Instant.parse("2026-11-27T13:30:00Z");
    private static final Instant FIRST = Instant.parse("2026-11-27T10:15:00Z");
    private static final Instant LATER = Instant.parse("2026-11-27T12:15:00Z");
    private static final Instant CONFIRMED = Instant.parse("2026-11-27T09:58:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    @TempDir Path directory;

    @Test
    void projectsOnlySupportedMetricsAndPreservesTheDeliveryObservationTime() {
        var snapshot = WorkspaceMetrics.taskSnapshot("orders", FIRST, status("generation-1", "node-a", "5"));
        Subject flow = Subject.dataFlow("orders", "generation-1");
        Subject target = Subject.subscription("orders", "warehouse", "generation-1");
        assertEquals(List.of(
                new Observation(Metric.PENDING_TRANSACTIONS.key(flow), FIRST, 5, null),
                new Observation(Metric.JOURNAL_PENDING_BYTES.key(flow), FIRST, 128, null),
                new Observation(Metric.PENDING_TRANSACTIONS.key(target), FIRST, 11, null),
                new Observation(Metric.DELIVERY_MILLIS.key(target), CONFIRMED, 117, null)), snapshot);
        assertTrue(WorkspaceMetrics.taskSnapshot("orders", FIRST, Map.of("pending_transactions", 1)).isEmpty());
        assertTrue(WorkspaceMetrics.taskSnapshot("/invalid", FIRST, status("generation-1", "node-a", "5")).isEmpty());
    }

    @Test
    void keysFollowTheJournalGenerationAcrossOwnerMovesAndSeparateRecreatedFlows() {
        List<Observation> original = WorkspaceMetrics.taskSnapshot("orders", FIRST, status("generation-1", "node-a", "5"));
        List<Observation> moved = WorkspaceMetrics.taskSnapshot("orders", LATER, status("generation-1", "node-b", "3"));
        List<Observation> recreated = WorkspaceMetrics.taskSnapshot("orders", LATER, status("generation-2", "node-b", "3"));
        assertEquals(original.stream().map(Observation::key).toList(), moved.stream().map(Observation::key).toList());
        assertTrue(recreated.stream().noneMatch(sample -> original.stream().anyMatch(old -> old.key().equals(sample.key()))));
    }

    @Test
    void skipsUnknownProgressAndCapsTheNumberOfSubscriptionsPerObservation() {
        List<Map<String, Object>> subscriptions = new ArrayList<>();
        subscriptions.add(Map.of("id", "clock-skew", "pendingTransactions", "0", "lastDeliveryTiming",
                Map.of("state", "CLOCK_SKEW", "millis", "15", "targetCommitObservedAt", CONFIRMED.toString())));
        subscriptions.add(Map.of("id", "invalid-values", "pendingTransactions", "-1", "lastDeliveryTiming",
                Map.of("state", "OBSERVED", "millis", "10", "targetCommitObservedAt", "not-an-instant")));
        subscriptions.add(Map.of("id", "unknown-progress", "pendingTransactions", 1.5));
        for (int i = 0; i < 200; i++) {
            subscriptions.add(Map.of("id", "target-" + i, "pendingTransactions", "2"));
        }
        var snapshot = WorkspaceMetrics.taskSnapshot("orders", FIRST, Map.of("generation", "generation-1",
                "pending_transactions", "9223372036854775808", "pendingBytes", -1L, "subscriptions", subscriptions));
        assertTrue(snapshot.size() < subscriptions.size());
        assertTrue(snapshot.stream().allMatch(sample -> sample.key().subject().scope() == Scope.SUBSCRIPTION
                && Metric.PENDING_TRANSACTIONS.id().equals(sample.key().metric())));
        assertEquals(0, snapshot.getFirst().value());
        assertTrue(snapshot.stream().noneMatch(sample -> sample.key().subject().id().equals("target-199")));
    }

    @Test
    void samplesRunningWorkersAndTreatsUnavailableMeasurementsAsUnknown() {
        ControlStore.Task alive = new ControlStore.Task();
        alive.workerState = "RUNNING";
        ControlStore.Task waiting = new ControlStore.Task();
        waiting.workerState = "QUEUED";
        List<Observation> snapshot = WorkspaceMetrics.localNodeSnapshot("local-node", FIRST, List.of(alive, waiting));
        assertEquals(new Observation(Metric.RUNNING_WORKERS.key(Subject.node("local-node")), FIRST, 1, null), snapshot.getFirst());
        assertTrue(snapshot.stream().anyMatch(sample -> sample.key().metric().equals(Metric.HEAP_USED_BYTES.id())));
        assertTrue(WorkspaceMetrics.nodeSnapshot("local-node", FIRST, "process-1", null, -1, -1).isEmpty());
        for (Observation sample : snapshot) {
            if (sample.key().kind() == Kind.COUNTER) assertNotNull(sample.counterEpoch());
        }
    }

    @Test
    void throttlesLocalPollsAndKeepsTheSameSeriesAfterAnExecutorMove() throws Exception {
        Subject flow = Subject.dataFlow("orders", "generation-1");
        Subject target = Subject.subscription("orders", "warehouse", "generation-1");
        try (WorkspaceMetrics metrics = new WorkspaceMetrics(directory, CLOCK)) {
            metrics.observeTask("orders", FIRST, status("generation-1", "node-a", "5"));
            metrics.observeTask("orders", FIRST.plusSeconds(30), status("generation-1", "node-a", "999"));
            // The second frame contains the same committed delivery observation and cannot add a second sample.
            metrics.observeTask("orders", LATER, status("generation-1", "node-b", "3"));
            metrics.observeTask("marker", LATER, status("generation-1", "node-b", "1"));
            waitForBuckets(metrics, Subject.dataFlow("marker", "generation-1"), Metric.PENDING_TRANSACTIONS, 1);
            var history = waitForBuckets(metrics, flow, Metric.PENDING_TRANSACTIONS, 2);
            assertEquals(List.of(5.0, 3.0), history.stream().map(bucket -> bucket.get("latest")).toList());
            assertEquals(List.of(1L, 1L), history.stream().map(bucket -> bucket.get("sampleCount")).toList());
            var delivery = waitForBuckets(metrics, target, Metric.DELIVERY_MILLIS, 1);
            assertEquals(CONFIRMED.toString(), delivery.getFirst().get("latestAt"));
            assertEquals(1L, delivery.getFirst().get("sampleCount"));
        }
        try (WorkspaceMetrics reopened = new WorkspaceMetrics(directory, CLOCK)) {
            assertEquals(2, buckets(reopened.history(flow, Metric.PENDING_TRANSACTIONS, 1)).size());
            assertEquals(1, buckets(reopened.history(target, Metric.DELIVERY_MILLIS, 1)).size());
            assertTrue(buckets(reopened.history(Subject.dataFlow("orders", "generation-2"), Metric.PENDING_TRANSACTIONS, 1)).isEmpty());
        }
    }

    @Test
    void processCounterUsesJvmEpochAndSerializesWideCountsAsDecimalStrings() throws Exception {
        Subject node = Subject.node("local-node");
        var initial = WorkspaceMetrics.nodeSnapshot("local-node", FIRST, "process-1", null, -1, 1).getFirst();
        var restarted = WorkspaceMetrics.nodeSnapshot("local-node", LATER, "process-2", null, -1, Long.MAX_VALUE).getFirst();
        assertEquals(initial.key(), restarted.key());
        assertNotEquals(initial.counterEpoch(), restarted.counterEpoch());
        try (HistoricalMetrics store = HistoricalMetrics.open(directory, CLOCK, 10)) {
            store.recordCounter(initial.key(), initial.observedAt(), initial.counterEpoch(), initial.value());
            store.recordCounter(restarted.key(), restarted.observedAt(), restarted.counterEpoch(), restarted.value());
        }
        try (WorkspaceMetrics metrics = new WorkspaceMetrics(directory, CLOCK)) {
            Map<String, Object> history = metrics.history(node, Metric.PROCESS_CPU_NANOS, 1);
            assertEquals("COUNTER", history.get("kind"));
            var buckets = buckets(history);
            assertTrue(buckets.getFirst().containsKey("change"));
            assertNull(buckets.getFirst().get("change"));
            assertEquals(Long.toString(Long.MAX_VALUE), buckets.getLast().get("change"));
            assertEquals(Long.toString(Long.MAX_VALUE), buckets.getLast().get("latest"));
            assertEquals(1L, buckets.getLast().get("resetCount"));
            assertThrows(IllegalArgumentException.class, () -> metrics.history(node, Metric.PROCESS_CPU_NANOS, 31));
            assertThrows(IllegalArgumentException.class, () -> metrics.history(node, Metric.DELIVERY_MILLIS, 1));
        }
    }

    @Test
    void keepsLifecycleAttemptsUniqueAcrossReopenAndIsolatesAssignmentsAndRoles() throws Exception {
        var task = WorkspaceMetrics.workerSubject("orders");
        var first = WorkspaceMetrics.assignedSubject(task, UUID.randomUUID());
        var next = WorkspaceMetrics.assignedSubject(task, UUID.randomUUID());
        var initial = new Lifecycle("node-a", ProcessRole.WORKER, task.id(), first.generation(),
                UUID.randomUUID(), ProcessEvent.START_ATTEMPT, FIRST, null);
        var takeover = new Lifecycle("node-b", ProcessRole.WORKER, task.id(), next.generation(),
                UUID.randomUUID(), ProcessEvent.START_ATTEMPT, LATER, null);
        try (WorkspaceMetrics metrics = new WorkspaceMetrics(directory, CLOCK)) {
            metrics.observeLifecycle(initial);
            metrics.observeLifecycle(initial);
            metrics.observeLifecycle(takeover);
            metrics.observeLifecycle(new Lifecycle("node-a", ProcessRole.CONTROLLER, null, null,
                    UUID.randomUUID(), ProcessEvent.START_ATTEMPT, FIRST, null));
            // This event is too old for retention and does not manufacture a new startup.
            metrics.observeLifecycle(new Lifecycle("node-a", ProcessRole.AGENT, null, null,
                    UUID.randomUUID(), ProcessEvent.START_ATTEMPT, NOW.minus(Duration.ofDays(31)), null));
        }
        try (WorkspaceMetrics metrics = new WorkspaceMetrics(directory, CLOCK)) {
            assertEquals(1L, total(metrics.history(first, Metric.WORKER_LIFECYCLE, 1), "START_ATTEMPT"));
            assertEquals(1L, total(metrics.history(next, Metric.WORKER_LIFECYCLE, 1), "START_ATTEMPT"));
            assertEquals(0L, total(metrics.nodeHistory("node-b", Metric.WORKER_LIFECYCLE, 1), "RESTARTED"));
            assertEquals(1L, total(metrics.nodeHistory("node-a", Metric.CONTROLLER_LIFECYCLE, 1), "START_ATTEMPT"));
            assertEquals(0L, total(metrics.nodeHistory("node-a", Metric.AGENT_LIFECYCLE, 30), "START_ATTEMPT"));
            metrics.observeLifecycle(new Lifecycle("node-a", ProcessRole.CONTROLLER, null, null,
                    UUID.randomUUID(), ProcessEvent.START_ATTEMPT, LATER, null));
        }
        try (WorkspaceMetrics metrics = new WorkspaceMetrics(directory, CLOCK)) {
            var history = metrics.nodeHistory("node-a", Metric.CONTROLLER_LIFECYCLE, 1);
            assertEquals(2L, total(history, "START_ATTEMPT"));
            assertEquals(1L, total(history, "RESTARTED"));
        }
    }

    @Test
    void reportsRoleSpecificSamplesWithMissingAndStaleStates() throws Exception {
        var worker = WorkspaceMetrics.workerSubject("orders");
        try (WorkspaceMetrics metrics = new WorkspaceMetrics(directory, CLOCK)) {
            metrics.observeLocalNode("agent-node", ProcessRole.AGENT, List.of());
            metrics.observeWorker(worker, new JvmTelemetry.Sample(FIRST, "worker-1", 22, 88, 12, 7, 67, 800));
            assertEquals(22.0, waitForBuckets(metrics, worker, Metric.WORKER_HEAP_USED, 1).getFirst().get("latest"));
            assertEquals("STALE", metrics.history(worker, Metric.WORKER_HEAP_USED, 1).get("sampleState"));
            assertEquals(FIRST.toString(), metrics.history(worker, Metric.WORKER_HEAP_USED, 1).get("lastSampleAt"));
            assertEquals("MISSING", metrics.nodeHistory("agent-node", Metric.CONTROLLER_HEAP_USED, 1).get("sampleState"));
            assertEquals("RECENT", metrics.nodeHistory("agent-node", Metric.AGENT_HEAP_USED, 1).get("sampleState"));
        }
    }

    @Test
    void workerSamplesUseOnlyTheBoundedVersionedNumericFrame() {
        var frame = JvmTelemetry.SAMPLE_PREFIX;
        assertEquals(new JvmTelemetry.Sample(FIRST, "worker-1", 22, 88, 12, 7, -1, 800),
                JvmTelemetry.read(frame + "22 88 12 7 -1 800", FIRST, "worker-1"));
        assertNull(JvmTelemetry.read(frame + "22 88 12 7 9223372036854775808 800", FIRST, "worker-1"));
        assertNull(JvmTelemetry.read(frame + "22 88 12 7 password 800", FIRST, "worker-1"));
        assertNull(JvmTelemetry.read(frame + "22 88 0 7 88 800", FIRST, "worker-1"));
        assertNull(JvmTelemetry.read(frame + "22 88 12 7 88 800 extra", FIRST, "worker-1"));
    }

    private static long total(Map<String, Object> history, String event) {
        return ((Number) ((Map<?, ?>) history.get("totals")).get(event)).longValue();
    }

    @Test
    void aTelemetryDirectoryFailureIsIndependentOfTheLiveObservation() throws Exception {
        var status = status("generation-1", "node-a", "5");
        Path unavailable = Files.createFile(directory.resolve("telemetry"));
        try (WorkspaceMetrics metrics = new WorkspaceMetrics(unavailable, CLOCK)) {
            assertDoesNotThrow(() -> metrics.observeTask("orders", FIRST, status));
            assertEquals(5, WorkspaceMetrics.taskSnapshot("orders", FIRST, status).getFirst().value());
            Subject flow = Subject.dataFlow("orders", "generation-1");
            assertThrows(IOException.class, () -> metrics.history(flow, Metric.PENDING_TRANSACTIONS, 1));
        }
    }

    private static Map<String, Object> status(String generation, String owner, String pending) {
        return Map.of("generation", generation, "owner", owner, "epoch", owner.equals("node-a") ? 1 : 2,
                "pending_transactions", pending, "pendingBytes", 128L, "capture_gtid", "gtid-content",
                "subscriptions", List.of(Map.of("id", "warehouse", "pendingTransactions", "11", "lastDeliveryTiming",
                        Map.of("state", "OBSERVED", "millis", "117", "targetCommitObservedAt", CONFIRMED.toString()))));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> buckets(Map<String, Object> history) {
        return (List<Map<String, Object>>) history.get("buckets");
    }

    private static List<Map<String, Object>> waitForBuckets(WorkspaceMetrics metrics, Subject subject, Metric metric, int count) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        do {
            var values = buckets(metrics.history(subject, metric, 1));
            if (values.size() == count) return values;
            Thread.sleep(Duration.ofMillis(20));
        } while (System.nanoTime() < until);
        return fail("Timed out waiting for hourly rollups");
    }
}

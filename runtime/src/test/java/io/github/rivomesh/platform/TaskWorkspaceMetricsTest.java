package io.github.rivomesh.platform;

import io.github.rivomesh.platform.HistoricalMetrics.Subject;
import io.github.rivomesh.platform.WorkspaceMetrics.Metric;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class TaskWorkspaceMetricsTest {
    private static final Instant BASE = Instant.parse("2026-11-27T13:30:00Z");
    private static final String DIRECTORY = "3430fca3-c70f-4790-98c0-1fd3601bbf15";
    private static final Subject FLOW = Subject.dataFlow("orders", "generation-1");

    @TempDir Path directory;

    @Test
    void keepsEachProvenAssignmentAndLegacyBucketsSeparateEvenWithinOneHour() throws Exception {
        var now = new AtomicReference<>(BASE);
        var clock = clock(now);
        var first = proof("a", 1);
        var active = new AtomicReference<>(first);
        var second = proof("b", 1);
        try (var metrics = new WorkspaceMetrics(directory, clock);
             var sampler = new TaskWorkspaceMetrics(metrics, task -> active.get(), clock)) {
            var original = waitForCapture(sampler, "orders");
            sampler.accept(original, now.get(), status(5));
            assertNull(sampler.prepare("orders", FLOW.generation()));
            var firstSeries = WorkspaceMetrics.assignedSubject(FLOW, first.assignment().id());
            await(() -> !buckets(metrics, firstSeries, Metric.PENDING_TRANSACTIONS).isEmpty());

            now.set(BASE.plusSeconds(60));
            active.set(second);
            sampler.accept(waitForCapture(sampler, "orders"), now.get(), status(3));
            var secondSeries = WorkspaceMetrics.assignedSubject(FLOW, second.assignment().id());
            await(() -> !buckets(metrics, secondSeries, Metric.PENDING_TRANSACTIONS).isEmpty());

            var firstBucket = buckets(metrics, firstSeries, Metric.PENDING_TRANSACTIONS).getFirst();
            var secondBucket = buckets(metrics, secondSeries, Metric.PENDING_TRANSACTIONS).getFirst();
            assertEquals(firstBucket.get("start"), secondBucket.get("start"));
            assertEquals(5.0, firstBucket.get("latest"));
            assertEquals(3.0, secondBucket.get("latest"));
            assertEquals(1L, secondBucket.get("sampleCount"));
            assertTrue(buckets(metrics, FLOW, Metric.PENDING_TRANSACTIONS).isEmpty());
            assertTrue(buckets(metrics, WorkspaceMetrics.assignedSubject(Subject.dataFlow("orders", "generation-2"),
                    second.assignment().id()), Metric.PENDING_TRANSACTIONS).isEmpty());
            var subscription = WorkspaceMetrics.assignedSubject(Subject.subscription("orders", "warehouse", FLOW.generation()),
                    first.assignment().id());
            assertTrue(buckets(metrics, subscription, Metric.DELIVERY_MILLIS).isEmpty());
        }
    }

    @Test
    void discardsStatusWhenTheLeaseChangesOrAuthorityCannotBeConfirmed() throws Exception {
        var now = new AtomicReference<>(BASE);
        var clock = clock(now);
        var first = proof("a", 1);
        var active = new AtomicReference<>(first);
        try (var metrics = new WorkspaceMetrics(directory, clock);
             var sampler = new TaskWorkspaceMetrics(metrics, task -> active.get(), clock)) {
            var capture = waitForCapture(sampler, "orders");
            active.set(new TaskWorkspaceMetrics.Proof(first.assignment(), UUID.randomUUID().toString(), 2));
            sampler.accept(capture, now.get(), status(5));
            waitForCapture(sampler, "marker");
            active.set(null);
            var series = WorkspaceMetrics.assignedSubject(FLOW, first.assignment().id());
            assertTrue(buckets(metrics, series, Metric.PENDING_TRANSACTIONS).isEmpty());
            now.set(BASE.plusSeconds(60));
            assertNull(sampler.prepare("orders", FLOW.generation()));
        }
    }

    private static TaskWorkspaceMetrics.Capture waitForCapture(TaskWorkspaceMetrics sampler, String task) throws Exception {
        var result = new AtomicReference<TaskWorkspaceMetrics.Capture>();
        await(() -> {
            result.set(sampler.prepare(task, FLOW.generation()));
            return result.get() != null;
        });
        return result.get();
    }

    private static TaskWorkspaceMetrics.Proof proof(String node, long epoch) {
        var assignment = WorkspaceOwnership.initial(node, DIRECTORY).assignments().getFirst();
        return new TaskWorkspaceMetrics.Proof(assignment, UUID.randomUUID().toString(), epoch);
    }

    private static Clock clock(AtomicReference<Instant> now) {
        return new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { throw new UnsupportedOperationException(); }
            @Override public Instant instant() { return now.get(); }
        };
    }

    private static Map<String, Object> status(int pending) {
        return Map.of("generation", FLOW.generation(), "pending_transactions", pending, "pendingBytes", 5,
                "subscriptions", List.of(Map.of("id", "warehouse", "pendingTransactions", pending,
                        "lastDeliveryTiming", Map.of("state", "OBSERVED", "millis", 20,
                                "targetCommitObservedAt", BASE.minusSeconds(30).toString()))));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> buckets(WorkspaceMetrics metrics, Subject subject, Metric metric) throws Exception {
        return (List<Map<String, Object>>) metrics.history(subject, metric, 1).get("buckets");
    }

    @FunctionalInterface private interface Ready { boolean get() throws Exception; }

    private static void await(Ready ready) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        do {
            if (ready.get()) return;
            Thread.sleep(Duration.ofMillis(10));
        } while (System.nanoTime() < until);
        fail("Timed out awaiting task telemetry");
    }
}

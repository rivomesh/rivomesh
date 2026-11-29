package io.github.rivomesh.platform;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;

import io.github.rivomesh.platform.HistoricalMetrics.CounterBucket;
import io.github.rivomesh.platform.HistoricalMetrics.GaugeBucket;
import io.github.rivomesh.platform.HistoricalMetrics.SeriesKey;
import io.github.rivomesh.platform.HistoricalMetrics.Subject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.rivomesh.platform.HistoricalMetrics.Kind.COUNTER;
import static io.github.rivomesh.platform.HistoricalMetrics.Kind.GAUGE;
import static io.github.rivomesh.platform.HistoricalMetrics.Result.*;
import static org.junit.jupiter.api.Assertions.*;

class HistoricalMetricsTest {
    private static final Instant NOW = Instant.parse("2026-11-27T13:30:00Z");
    private static final Instant LAST_HOUR = Instant.parse("2026-11-27T12:00:00Z");

    @TempDir Path directory;

    @Test
    void rollsUpGaugesAndKeepsMissingHoursSparse() throws Exception {
        Path telemetry = directory.resolve("local telemetry");
        SeriesKey connection = new SeriesKey(Subject.connection("crm"), "probe_latency_ms", GAUGE);
        Instant early = LAST_HOUR.minus(Duration.ofHours(2));
        try (HistoricalMetrics metrics = HistoricalMetrics.open(telemetry, fixed(), 20)) {
            assertEquals(RECORDED, metrics.recordGauge(connection, early, 12));
            assertEquals(RECORDED, metrics.recordGauge(connection, early.plusSeconds(60), 20));
            assertEquals(DUPLICATE, metrics.recordGauge(connection, early.plusSeconds(60), 100));
            assertEquals(OUT_OF_ORDER, metrics.recordGauge(connection, early.plusSeconds(30), 100));
            assertEquals(RECORDED, metrics.recordGauge(connection, LAST_HOUR, 7));

            assertEquals(List.of(
                    new GaugeBucket(early, early.plusSeconds(60), 2, 12, 20, 16, 20),
                    new GaugeBucket(LAST_HOUR, LAST_HOUR, 1, 7, 7, 7, 7)),
                    metrics.history(connection, early, NOW));
            assertEquals(List.of(), metrics.history(connection, early.plus(Duration.ofHours(1)), LAST_HOUR));
            assertEquals(1, metrics.history(connection, early.plusSeconds(600), LAST_HOUR).size());
        }
        assertTrue(Files.isRegularFile(telemetry.resolve("history.mv.db")));
    }

    @Test
    void preservesTheCounterBaselineAcrossRestartsAndExecutorMoves() throws Exception {
        SeriesKey rows = new SeriesKey(Subject.subscription("orders", "warehouse", "generation-1"), "applied_rows", COUNTER);
        Instant first = LAST_HOUR.minus(Duration.ofHours(2));
        try (HistoricalMetrics metrics = HistoricalMetrics.open(directory, fixed(), 20)) {
            assertEquals(RECORDED, metrics.recordCounter(rows, first, "first-executor", 100));
            assertEquals(List.of(new CounterBucket(first, first, 1, null, 0, 0, 100)),
                    metrics.history(rows, first, NOW));
        }
        try (HistoricalMetrics metrics = HistoricalMetrics.open(directory, fixed(), 20)) {
            assertEquals(DUPLICATE, metrics.recordCounter(rows, first, "first-executor", 100));
            assertEquals(RECORDED, metrics.recordCounter(rows, LAST_HOUR, "first-executor", 105));
            assertEquals(RECORDED, metrics.recordCounter(rows, LAST_HOUR.plusSeconds(10), "second-executor", 125));
            assertEquals(RECORDED, metrics.recordCounter(rows, LAST_HOUR.plusSeconds(20), "second-executor", 3));
            assertEquals(RECORDED, metrics.recordCounter(rows, LAST_HOUR.plusSeconds(30), "second-executor", 9));
            assertEquals(OUT_OF_ORDER, metrics.recordCounter(rows, LAST_HOUR.plusSeconds(5), "first-executor", 300));
            assertEquals(List.of(
                    new CounterBucket(first, first, 1, null, 0, 0, 100),
                    new CounterBucket(LAST_HOUR, LAST_HOUR.plusSeconds(30), 4, BigInteger.valueOf(139), 4, 2, 9)),
                    metrics.history(rows, first, NOW));
        }
    }

    @Test
    void keepsScopesAndGenerationsIndependentAndCountsLargeCounterChangesExactly() throws Exception {
        List<SeriesKey> keys = List.of(
                new SeriesKey(Subject.connection("crm"), "events", COUNTER),
                new SeriesKey(Subject.dataFlow("crm", "generation-1"), "events", COUNTER),
                new SeriesKey(Subject.subscription("crm", "crm", "generation-1"), "events", COUNTER),
                new SeriesKey(Subject.subscription("crm", "crm", "generation-2"), "events", COUNTER),
                new SeriesKey(Subject.subscription("accounting", "crm", "generation-1"), "events", COUNTER),
                new SeriesKey(Subject.node("crm"), "events", COUNTER));

        try (HistoricalMetrics metrics = HistoricalMetrics.open(directory, fixed(), 20)) {
            for (int i = 0; i < keys.size(); i++) {
                assertEquals(RECORDED, metrics.recordCounter(keys.get(i), LAST_HOUR, "initial", i));
            }
            SeriesKey node = keys.getLast();
            metrics.recordCounter(node, LAST_HOUR.plusSeconds(1), "reset-1", Long.MAX_VALUE);
            metrics.recordCounter(node, LAST_HOUR.plusSeconds(2), "reset-2", Long.MAX_VALUE);
            assertEquals(new CounterBucket(LAST_HOUR, LAST_HOUR.plusSeconds(2), 3,
                    BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO), 2, 2, Long.MAX_VALUE),
                    metrics.history(node, LAST_HOUR, NOW).getFirst());
            for (int i = 0; i < keys.size() - 1; i++) {
                assertEquals(new CounterBucket(LAST_HOUR, LAST_HOUR, 1, null, 0, 0, i),
                        metrics.history(keys.get(i), LAST_HOUR, NOW).getFirst());
            }
        }
    }

    @Test
    void retainsThirtyDaysAndReusesCapacityWithoutTouchingSynchronizationFiles() throws Exception {
        Path telemetry = directory.resolve("telemetry");
        Path checkpoint = Files.createDirectories(directory.resolve("journal")).resolve("checkpoint");
        Files.writeString(checkpoint, "source-position-42");
        SeriesKey old = new SeriesKey(Subject.dataFlow("old"), "backlog", GAUGE);
        SeriesKey active = new SeriesKey(Subject.dataFlow("active"), "backlog", GAUGE);
        SeriesKey next = new SeriesKey(Subject.dataFlow("new"), "backlog", GAUGE);
        SeriesKey later = new SeriesKey(Subject.dataFlow("later"), "backlog", GAUGE);
        Instant oldest = NOW.minus(HistoricalMetrics.RETENTION);
        MutableClock clock = new MutableClock(NOW);

        try (HistoricalMetrics metrics = HistoricalMetrics.open(telemetry, clock, 2)) {
            assertEquals(EXPIRED, metrics.recordGauge(old, oldest.minusMillis(1), 3));
            assertEquals(FUTURE, metrics.recordGauge(old, NOW.plus(Duration.ofHours(1)), 3));
            assertEquals(RECORDED, metrics.recordGauge(old, oldest, 3));
            assertEquals(RECORDED, metrics.recordGauge(active, LAST_HOUR, 2));
            assertEquals(CAPACITY_REACHED, metrics.recordGauge(next, LAST_HOUR, 1));
            assertEquals(1, metrics.history(old, Instant.MIN, Instant.MAX).size());

            clock.now = NOW.plusSeconds(600);
            assertEquals(List.of(), metrics.history(old, oldest.minusSeconds(3600), oldest.plusSeconds(300)));
            assertEquals(new HistoricalMetrics.Cleanup(0, 0), metrics.prune());
            clock.now = NOW.plus(Duration.ofHours(1));
            assertEquals(new HistoricalMetrics.Cleanup(1, 1), metrics.prune());
            assertEquals(RECORDED, metrics.recordGauge(next, NOW, 1));
            assertEquals(1, metrics.history(active, Instant.MIN, Instant.MAX).size());

            clock.now = NOW.plus(Duration.ofDays(31));
            assertEquals(RECORDED, metrics.recordGauge(later, clock.now, 7));
            assertEquals(List.of(), metrics.history(active, Instant.MIN, Instant.MAX));
            assertEquals(List.of(), metrics.history(next, Instant.MIN, Instant.MAX));
            assertEquals("source-position-42", Files.readString(checkpoint));
        }
    }

    @Test
    void serializesCapacityAndDeduplicationAcrossTwoDatabaseHandles() throws Exception {
        SeriesKey first = new SeriesKey(Subject.node("controller-1"), "heap_bytes", GAUGE);
        SeriesKey second = new SeriesKey(Subject.node("controller-2"), "heap_bytes", GAUGE);
        try (HistoricalMetrics one = HistoricalMetrics.open(directory, fixed(), 1);
             HistoricalMetrics two = HistoricalMetrics.open(directory, fixed(), 1);
             var writers = Executors.newFixedThreadPool(2)) {
            var oneInsert = writers.submit(() -> one.recordGauge(first, LAST_HOUR, 1));
            var twoInsert = writers.submit(() -> two.recordGauge(second, LAST_HOUR, 1));
            assertEquals(Set.of(RECORDED, CAPACITY_REACHED), Set.of(oneInsert.get(), twoInsert.get()));

            SeriesKey winner = oneInsert.get() == RECORDED ? first : second;
            Instant next = LAST_HOUR.plusSeconds(1);
            var oneNext = writers.submit(() -> one.recordGauge(winner, next, 2));
            var twoNext = writers.submit(() -> two.recordGauge(winner, next, 2));
            assertEquals(Set.of(RECORDED, DUPLICATE), Set.of(oneNext.get(), twoNext.get()));
            assertEquals(List.of(new GaugeBucket(LAST_HOUR, next, 2, 1, 2, 1.5, 2)),
                    two.history(winner, LAST_HOUR, NOW));
        }
    }

    @Test
    void rejectsInvalidSeriesAndValues() throws Exception {
        SeriesKey gauge = new SeriesKey(Subject.node("controller"), "heap_bytes", GAUGE);
        SeriesKey counter = new SeriesKey(Subject.node("controller"), "events", COUNTER);
        assertThrows(IllegalArgumentException.class, () -> Subject.subscription("", "target"));
        assertThrows(IllegalArgumentException.class, () -> new SeriesKey(Subject.node("controller"), "", GAUGE));
        assertThrows(IOException.class, () -> HistoricalMetrics.open(directory.resolve("telemetry;invalid"), fixed(), 4));
        try (HistoricalMetrics metrics = HistoricalMetrics.open(directory, fixed(), 4)) {
            assertThrows(IllegalArgumentException.class, () -> metrics.recordGauge(gauge, LAST_HOUR, Double.NaN));
            assertThrows(IllegalArgumentException.class, () -> metrics.recordGauge(counter, LAST_HOUR, 0));
            assertThrows(IllegalArgumentException.class, () -> metrics.recordCounter(counter, LAST_HOUR, "epoch", -1));
            assertThrows(IllegalArgumentException.class, () -> metrics.history(counter, NOW, LAST_HOUR));
        }
    }

    private static Clock fixed() { return Clock.fixed(NOW, ZoneOffset.UTC); }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) { this.now = now; }

        @Override public Instant instant() { return now; }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
    }
}

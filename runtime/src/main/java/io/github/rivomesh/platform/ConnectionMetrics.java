package io.github.rivomesh.platform;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Records connection-test timings independently of task workers and the control quorum. */
final class ConnectionMetrics implements AutoCloseable {
    private final Path directory;
    private final ThreadPoolExecutor writes = new ThreadPoolExecutor(0, 1, 15, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(64), job -> {
                Thread thread = new Thread(job, "rivomesh-connection-metrics");
                thread.setDaemon(true);
                return thread;
            }, new ThreadPoolExecutor.DiscardPolicy());
    private HistoricalMetrics store;
    private boolean closed;

    ConnectionMetrics(Path directory) {
        this.directory = directory;
    }

    void record(ConnectionRegistry.Definition tested) {
        var observation = tested.lastTest();
        writes.execute(() -> {
            try {
                metrics().recordGauge(key(tested.id()), Instant.parse(observation.observedAt()), observation.elapsedMillis());
            } catch (SQLException | IOException ignored) {
                // Journal and connection outcomes do not depend on optional telemetry.
            }
        });
    }

    Map<String, Object> history(String connection, int days) throws SQLException, IOException {
        if (days < 1 || days > 30) throw new IllegalArgumentException("CONNECTION_METRICS_RANGE_INVALID");
        Instant to = Instant.now(), from = to.minus(days, ChronoUnit.DAYS);
        List<Map<String, Object>> buckets = metrics().history(key(connection), from, to).stream()
                .map(HistoricalMetrics.GaugeBucket.class::cast)
                .map(bucket -> Map.<String, Object>of("start", bucket.start().toString(),
                        "latestAt", bucket.latestAt().toString(), "sampleCount", bucket.sampleCount(),
                        "minimum", bucket.minimum(), "maximum", bucket.maximum(), "average", bucket.average(),
                        "latest", bucket.latest())).toList();
        return Map.of("kind", "GAUGE", "from", from.toString(), "to", to.toString(), "buckets", buckets);
    }

    private static HistoricalMetrics.SeriesKey key(String connection) {
        return new HistoricalMetrics.SeriesKey(HistoricalMetrics.Subject.connection(connection),
                "probe_latency_ms", HistoricalMetrics.Kind.GAUGE);
    }

    private synchronized HistoricalMetrics metrics() throws SQLException, IOException {
        if (closed) throw new IOException("METRICS_STORE_CLOSED");
        if (store == null) store = HistoricalMetrics.open(directory);
        return store;
    }

    @Override public synchronized void close() {
        closed = true;
        writes.shutdownNow();
        if (store != null) {
            try { store.close(); }
            catch (SQLException ignored) { /* Shutdown of telemetry does not affect controller shutdown. */ }
        }
    }
}

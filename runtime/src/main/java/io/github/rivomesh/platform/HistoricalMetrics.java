package io.github.rivomesh.platform;

import io.github.rivomesh.api.EmbeddedStorage;
import io.github.rivomesh.api.EmbeddedStorage.FileMode;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/** Durable hourly telemetry for one collector. The database is independent of synchronization state. */
public final class HistoricalMetrics implements AutoCloseable {
    public static final Duration RETENTION = Duration.ofDays(30);
    public static final Duration BUCKET_WIDTH = Duration.ofHours(1);
    public static final int DEFAULT_MAX_SERIES = 1_000;
    private static final int PRUNE_BATCH = 2_048;
    private static final int LIFECYCLE_READ_LIMIT = 50;
    private static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    private static final Pattern METRIC = Pattern.compile("[a-z][a-z0-9_.-]{0,63}");

    public enum Scope { CONNECTION, DATA_FLOW, SUBSCRIPTION, NODE }
    public enum Kind { GAUGE, COUNTER }
    public enum Result { RECORDED, DUPLICATE, OUT_OF_ORDER, EXPIRED, FUTURE, CAPACITY_REACHED }

    enum ProcessRole { CONTROLLER, AGENT, WORKER }
    enum ProcessEvent { START_ATTEMPT, START_FAILED, READY, EXITED, RESTARTED }
    record Lifecycle(String nodeId, ProcessRole role, String taskId, String partition, UUID attempt,
                     ProcessEvent event, Instant observedAt, Integer exitCode) {
        Lifecycle {
            requireId(nodeId);
            Objects.requireNonNull(role);
            Objects.requireNonNull(attempt);
            Objects.requireNonNull(event);
            Objects.requireNonNull(observedAt);
            taskId = taskId == null ? "" : taskId;
            partition = partition == null ? "" : partition;
            if (role == ProcessRole.WORKER) {
                requireId(taskId);
                if (!partition.isEmpty()) requireId(partition);
            } else if (!taskId.isEmpty() || !partition.isEmpty()) {
                throw new IllegalArgumentException("METRICS_SUBJECT_INVALID");
            }
        }
    }
    record LifecycleHistory(List<Lifecycle> recent, Map<ProcessEvent, Long> totals, boolean more) {}

    /** A flow or subscription generation can distinguish a recreated resource that reused a name. */
    public record Subject(Scope scope, String id, String flowId, String generation) {
        public Subject {
            Objects.requireNonNull(scope);
            requireId(id);
            flowId = flowId == null ? "" : flowId;
            generation = generation == null ? "" : generation;
            if (scope == Scope.SUBSCRIPTION) requireId(flowId);
            else if (!flowId.isEmpty()) throw new IllegalArgumentException("METRICS_SUBJECT_INVALID");
            if (!generation.isEmpty()) {
                if (scope != Scope.DATA_FLOW && scope != Scope.SUBSCRIPTION) {
                    throw new IllegalArgumentException("METRICS_SUBJECT_INVALID");
                }
                requireId(generation);
            }
        }

        public static Subject connection(String id) { return new Subject(Scope.CONNECTION, id, null, null); }
        public static Subject dataFlow(String id) { return dataFlow(id, null); }
        public static Subject dataFlow(String id, String generation) {
            return new Subject(Scope.DATA_FLOW, id, null, generation);
        }
        public static Subject subscription(String flowId, String id) { return subscription(flowId, id, null); }
        public static Subject subscription(String flowId, String id, String generation) {
            return new Subject(Scope.SUBSCRIPTION, id, flowId, generation);
        }
        public static Subject node(String id) { return new Subject(Scope.NODE, id, null, null); }
    }

    public record SeriesKey(Subject subject, String metric, Kind kind) {
        public SeriesKey {
            Objects.requireNonNull(subject);
            Objects.requireNonNull(kind);
            if (metric == null || !METRIC.matcher(metric).matches()) {
                throw new IllegalArgumentException("METRICS_NAME_INVALID");
            }
        }
    }

    public sealed interface Bucket permits GaugeBucket, CounterBucket {
        Instant start();
        Instant latestAt();
        long sampleCount();
    }

    public record GaugeBucket(Instant start, Instant latestAt, long sampleCount,
                              double minimum, double maximum, double average, double latest) implements Bucket {}

    /** A null change indicates that the bucket only established a counter baseline. */
    public record CounterBucket(Instant start, Instant latestAt, long sampleCount,
                                BigInteger change, long intervalCount, long resetCount, long latest) implements Bucket {}

    public record Cleanup(int buckets, int series) {}

    private record Series(long id, long observedAt, String epoch, long counter) {}

    private final Connection database;
    private final Clock clock;
    private final int maxSeries;
    private long lastCleanupCutoff = Long.MIN_VALUE;

    public static HistoricalMetrics open(Path directory) throws IOException, SQLException {
        return open(directory, Clock.systemUTC(), DEFAULT_MAX_SERIES);
    }

    public static HistoricalMetrics open(Path directory, Clock clock, int maxSeries) throws IOException, SQLException {
        Objects.requireNonNull(clock);
        if (maxSeries < 1 || maxSeries > 10_000) throw new IllegalArgumentException("METRICS_CAPACITY_INVALID");
        PrivateFiles.directory(directory);
        Path file = directory.toRealPath().resolve("history.mv.db");
        if (Files.isSymbolicLink(file)) throw new IOException("METRICS_DATABASE_SYMLINK");
        String path = file.resolveSibling("history").toString().replace(File.separatorChar, '/');
        // Reject option delimiters and alternate path separators before opening the embedded store.
        if (path.indexOf(';') >= 0 || path.indexOf('\\') >= 0) throw new IOException("METRICS_DATABASE_PATH_INVALID");
        Connection database = DriverManager.getConnection(EmbeddedStorage.require().url(Path.of(path), FileMode.METRICS), "sa", "");
        try {
            PrivateFiles.ownerOnly(file);
            HistoricalMetrics metrics = new HistoricalMetrics(database, clock, maxSeries);
            metrics.initialize();
            metrics.prune();
            return metrics;
        } catch (IOException | SQLException | RuntimeException failure) {
            try { database.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private HistoricalMetrics(Connection database, Clock clock, int maxSeries) {
        this.database = database;
        this.clock = clock;
        this.maxSeries = maxSeries;
    }

    private void initialize() throws SQLException {
        try (Statement statement = database.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS metric_writer (id INT PRIMARY KEY)");
            statement.execute("MERGE INTO metric_writer (id) KEY (id) VALUES (1)");
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS metric_series (
                        id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                        entity_scope VARCHAR(16) NOT NULL,
                        entity_id VARCHAR(128) NOT NULL,
                        flow_id VARCHAR(128) NOT NULL,
                        generation VARCHAR(128) NOT NULL,
                        metric_name VARCHAR(64) NOT NULL,
                        metric_kind VARCHAR(8) NOT NULL,
                        observed_at BIGINT NOT NULL,
                        counter_epoch VARCHAR(128),
                        counter_value BIGINT,
                        UNIQUE (entity_scope, entity_id, flow_id, generation, metric_name, metric_kind)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS metric_bucket (
                        series_id BIGINT NOT NULL REFERENCES metric_series (id) ON DELETE CASCADE,
                        bucket_start BIGINT NOT NULL,
                        latest_at BIGINT NOT NULL,
                        sample_count BIGINT NOT NULL,
                        gauge_min DOUBLE PRECISION,
                        gauge_max DOUBLE PRECISION,
                        gauge_average DOUBLE PRECISION,
                        gauge_latest DOUBLE PRECISION,
                        counter_change NUMERIC(40, 0),
                        interval_count BIGINT NOT NULL,
                        reset_count BIGINT NOT NULL,
                        counter_latest BIGINT,
                        PRIMARY KEY (series_id, bucket_start)
                    )
                    """);
            statement.execute("CREATE INDEX IF NOT EXISTS metric_series_expiry ON metric_series (observed_at)");
            statement.execute("CREATE INDEX IF NOT EXISTS metric_bucket_expiry ON metric_bucket (bucket_start)");
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS metric_lifecycle (
                        node_id VARCHAR(128) NOT NULL,
                        process_role VARCHAR(16) NOT NULL,
                        task_id VARCHAR(128) NOT NULL,
                        task_partition VARCHAR(128) NOT NULL,
                        attempt UUID NOT NULL,
                        event_name VARCHAR(16) NOT NULL,
                        observed_at BIGINT NOT NULL,
                        exit_code INT,
                        PRIMARY KEY (node_id, process_role, attempt, event_name)
                    )
                    """);
            statement.execute("CREATE INDEX IF NOT EXISTS metric_lifecycle_node ON metric_lifecycle (node_id, process_role, observed_at)");
            statement.execute("CREATE INDEX IF NOT EXISTS metric_lifecycle_task ON metric_lifecycle (task_id, task_partition, observed_at)");
            statement.execute("CREATE INDEX IF NOT EXISTS metric_lifecycle_expiry ON metric_lifecycle (observed_at)");
        }
        database.setAutoCommit(false);
    }

    /** Records a gauge observation. Timestamps must increase within each series at millisecond precision. */
    public synchronized Result recordGauge(SeriesKey key, Instant observedAt, double value) throws SQLException {
        requireKind(key, Kind.GAUGE);
        if (!Double.isFinite(value)) throw new IllegalArgumentException("METRICS_VALUE_INVALID");
        return record(key, observedAt, value, null, null);
    }

    /**
     * Records a cumulative counter with strictly increasing millisecond timestamps. Use the same epoch while
     * preserving the accumulator. An epoch change or lower value records a reset and starts at zero.
     */
    public synchronized Result recordCounter(SeriesKey key, Instant observedAt, String epoch, long value) throws SQLException {
        requireKind(key, Kind.COUNTER);
        requireId(epoch);
        if (value < 0) throw new IllegalArgumentException("METRICS_VALUE_INVALID");
        return record(key, observedAt, null, epoch, value);
    }

    synchronized void recordLifecycle(Lifecycle observation) throws SQLException {
        Instant now = clock.instant(), oldest = now.minus(RETENTION);
        if (observation.observedAt().isBefore(oldest) || observation.observedAt().isAfter(now.plus(MAX_CLOCK_SKEW))) return;
        long cutoff = bucketStart(oldest.toEpochMilli());
        if (cutoff > lastCleanupCutoff) prune(cutoff);
        transaction(() -> {
            lockWriter();
            int inserted = insertLifecycle(observation, observation.event());
            if (inserted != 0 && observation.role() != ProcessRole.WORKER && observation.event() == ProcessEvent.START_ATTEMPT) {
                try (var query = prepare("""
                        SELECT 1 FROM metric_lifecycle
                        WHERE node_id=? AND process_role=? AND event_name=? AND attempt<>? AND observed_at>=?
                        FETCH FIRST 1 ROW ONLY
                        """, observation.nodeId(), observation.role().name(), ProcessEvent.START_ATTEMPT.name(),
                        observation.attempt(), oldest.toEpochMilli()); var rows = query.executeQuery()) {
                    if (rows.next()) insertLifecycle(observation, ProcessEvent.RESTARTED);
                }
            }
            return null;
        });
    }

    private int insertLifecycle(Lifecycle row, ProcessEvent event) throws SQLException {
        return update("""
                MERGE INTO metric_lifecycle dst
                USING (VALUES (CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(16)), CAST(? AS VARCHAR(128)),
                               CAST(? AS VARCHAR(128)), CAST(? AS UUID), CAST(? AS VARCHAR(16)),
                               CAST(? AS BIGINT), CAST(? AS INT))) incoming
                      (node_id, process_role, task_id, task_partition, attempt, event_name, observed_at, exit_code)
                ON dst.node_id=incoming.node_id AND dst.process_role=incoming.process_role
                   AND dst.attempt=incoming.attempt AND dst.event_name=incoming.event_name
                WHEN NOT MATCHED THEN INSERT (node_id, process_role, task_id, task_partition, attempt, event_name, observed_at, exit_code)
                VALUES (incoming.node_id, incoming.process_role, incoming.task_id, incoming.task_partition, incoming.attempt,
                        incoming.event_name, incoming.observed_at, incoming.exit_code)
                """, row.nodeId(), row.role().name(), row.taskId(), row.partition(), row.attempt(), event.name(),
                row.observedAt().toEpochMilli(), row.exitCode());
    }

    synchronized LifecycleHistory lifecycle(Subject subject, ProcessRole role, Instant start, Instant end) throws SQLException {
        String filter = """
                 WHERE process_role=? AND observed_at>=? AND observed_at<=? AND
                """ + (subject.scope() == Scope.NODE ? " node_id=?" : " task_id=? AND task_partition=?");
        Object[] parameters = subject.scope() == Scope.NODE
                ? new Object[]{role.name(), start.toEpochMilli(), end.toEpochMilli(), subject.id()}
                : new Object[]{role.name(), start.toEpochMilli(), end.toEpochMilli(), subject.id(), subject.generation()};
        return transaction(() -> {
            var totals = new EnumMap<ProcessEvent, Long>(ProcessEvent.class);
            try (var query = prepare("SELECT event_name, COUNT(*) FROM metric_lifecycle" + filter + " GROUP BY event_name",
                    parameters); var rows = query.executeQuery()) {
                while (rows.next()) totals.put(ProcessEvent.valueOf(rows.getString(1)), rows.getLong(2));
            }
            var recent = new ArrayList<Lifecycle>();
            try (var query = prepare("SELECT * FROM metric_lifecycle" + filter
                    + " ORDER BY observed_at DESC, attempt, event_name FETCH FIRST " + LIFECYCLE_READ_LIMIT + " ROWS ONLY",
                    parameters); var rows = query.executeQuery()) {
                while (rows.next()) recent.add(new Lifecycle(rows.getString("node_id"), role,
                        rows.getString("task_id"), rows.getString("task_partition"), rows.getObject("attempt", UUID.class),
                        ProcessEvent.valueOf(rows.getString("event_name")), Instant.ofEpochMilli(rows.getLong("observed_at")),
                        rows.getObject("exit_code", Integer.class)));
            }
            return new LifecycleHistory(List.copyOf(recent), Map.copyOf(totals),
                    totals.values().stream().mapToLong(Long::longValue).sum() > recent.size());
        });
    }

    private Result record(SeriesKey key, Instant observedAt, Double gauge, String epoch, Long counter) throws SQLException {
        Instant now = clock.instant();
        Instant oldest = now.minus(RETENTION);
        if (observedAt.isBefore(oldest)) return Result.EXPIRED;
        if (observedAt.isAfter(now.plus(MAX_CLOCK_SKEW))) return Result.FUTURE;
        long time = observedAt.toEpochMilli();
        long cutoff = bucketStart(oldest.toEpochMilli());
        if (cutoff > lastCleanupCutoff) prune(cutoff);
        return transaction(() -> {
            lockWriter();
            Series prior = series(key);
            if (prior != null && time <= prior.observedAt()) {
                return time == prior.observedAt() ? Result.DUPLICATE : Result.OUT_OF_ORDER;
            }
            long id;
            if (prior == null) {
                if (atCapacity()) return Result.CAPACITY_REACHED;
                id = insertSeries(key, time, epoch, counter);
            } else {
                update("UPDATE metric_series SET observed_at=?, counter_epoch=?, counter_value=? WHERE id=?",
                        time, epoch, counter, prior.id());
                id = prior.id();
            }
            long start = bucketStart(time);
            if (key.kind() == Kind.GAUGE) addGauge(id, start, time, gauge);
            else addCounter(id, start, time, epoch, counter,
                    prior != null && prior.observedAt() >= oldest.toEpochMilli() ? prior : null);
            return Result.RECORDED;
        });
    }

    /**
     * Returns buckets intersecting the requested time range, within the retained hours. Results are
     * ordered and sparse. Each bucket aggregates its full hour, including the partial current hour.
     * Counter change is assigned to the hour containing the newer observation.
     */
    public synchronized List<Bucket> history(SeriesKey key, Instant fromInclusive, Instant toExclusive) throws SQLException {
        Objects.requireNonNull(key);
        if (!fromInclusive.isBefore(toExclusive)) throw new IllegalArgumentException("METRICS_RANGE_INVALID");
        Instant now = clock.instant();
        Instant firstRetained = now.minus(RETENTION);
        Instant endOfCurrent = Instant.ofEpochMilli(bucketStart(now.toEpochMilli())).plus(BUCKET_WIDTH);
        Instant from = fromInclusive.isAfter(firstRetained) ? fromInclusive : firstRetained;
        Instant to = toExclusive.isBefore(endOfCurrent) ? toExclusive : endOfCurrent;
        if (!from.isBefore(to)) return List.of();
        long first = bucketStart(from.toEpochMilli());
        long last = bucketStart(to.minusNanos(1).toEpochMilli());
        return transaction(() -> {
            Subject subject = key.subject();
            List<Bucket> buckets = new ArrayList<>();
            try (PreparedStatement statement = prepare("""
                    SELECT bucket_start, latest_at, sample_count, gauge_min, gauge_max, gauge_average, gauge_latest,
                           counter_change, interval_count, reset_count, counter_latest
                    FROM metric_series JOIN metric_bucket ON metric_series.id = metric_bucket.series_id
                    WHERE entity_scope=? AND entity_id=? AND flow_id=? AND generation=? AND metric_name=? AND metric_kind=?
                      AND bucket_start BETWEEN ? AND ? ORDER BY bucket_start
                    """, subject.scope().name(), subject.id(), subject.flowId(), subject.generation(), key.metric(),
                    key.kind().name(), first, last); ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    Instant start = Instant.ofEpochMilli(rows.getLong("bucket_start"));
                    Instant latestAt = Instant.ofEpochMilli(rows.getLong("latest_at"));
                    long sampleCount = rows.getLong("sample_count");
                    if (key.kind() == Kind.GAUGE) {
                        buckets.add(new GaugeBucket(start, latestAt, sampleCount, rows.getDouble("gauge_min"),
                                rows.getDouble("gauge_max"), rows.getDouble("gauge_average"), rows.getDouble("gauge_latest")));
                    } else {
                        BigDecimal change = rows.getBigDecimal("counter_change");
                        buckets.add(new CounterBucket(start, latestAt, sampleCount,
                                change == null ? null : change.toBigIntegerExact(), rows.getLong("interval_count"),
                                rows.getLong("reset_count"), rows.getLong("counter_latest")));
                    }
                }
            }
            return List.copyOf(buckets);
        });
    }

    /** Discards expired buckets and series whose last observation is outside the retained hours. */
    public synchronized Cleanup prune() throws SQLException {
        return prune(bucketStart(clock.instant().minus(RETENTION).toEpochMilli()));
    }

    private Cleanup prune(long cutoff) throws SQLException {
        int buckets = 0;
        Cleanup batch;
        // Bound the delete transaction when reopening after an extended collector outage.
        do {
            batch = transaction(() -> {
                lockWriter();
                int removedBuckets = update("DELETE FROM metric_bucket WHERE bucket_start < ? FETCH FIRST ? ROWS ONLY",
                        cutoff, PRUNE_BATCH);
                int removedSeries = removedBuckets == PRUNE_BATCH ? 0
                        : update("DELETE FROM metric_series WHERE observed_at < ?", cutoff);
                return new Cleanup(removedBuckets, removedSeries);
            });
            buckets += batch.buckets();
        } while (batch.buckets() == PRUNE_BATCH);
        int lifecycleRemoved;
        do {
            lifecycleRemoved = transaction(() -> {
                lockWriter();
                return update("DELETE FROM metric_lifecycle WHERE observed_at < ? FETCH FIRST ? ROWS ONLY", cutoff, PRUNE_BATCH);
            });
        } while (lifecycleRemoved == PRUNE_BATCH);
        lastCleanupCutoff = Math.max(lastCleanupCutoff, cutoff);
        return new Cleanup(buckets, batch.series());
    }

    private void lockWriter() throws SQLException {
        try (PreparedStatement statement = prepare("SELECT id FROM metric_writer WHERE id=1 FOR UPDATE");
             ResultSet rows = statement.executeQuery()) {
            if (!rows.next()) throw new SQLException("METRICS_WRITER_LOCK_MISSING");
        }
    }

    private Series series(SeriesKey key) throws SQLException {
        Subject subject = key.subject();
        try (PreparedStatement statement = prepare("""
                SELECT id, observed_at, counter_epoch, counter_value FROM metric_series
                WHERE entity_scope=? AND entity_id=? AND flow_id=? AND generation=? AND metric_name=? AND metric_kind=?
                """, subject.scope().name(), subject.id(), subject.flowId(), subject.generation(), key.metric(), key.kind().name());
             ResultSet rows = statement.executeQuery()) {
            if (!rows.next()) return null;
            return new Series(rows.getLong(1), rows.getLong(2), rows.getString(3), rows.getLong(4));
        }
    }

    private boolean atCapacity() throws SQLException {
        try (PreparedStatement statement = prepare("SELECT COUNT(*) FROM metric_series");
             ResultSet rows = statement.executeQuery()) {
            rows.next();
            return rows.getInt(1) >= maxSeries;
        }
    }

    private long insertSeries(SeriesKey key, long time, String epoch, Long counter) throws SQLException {
        Subject subject = key.subject();
        try (PreparedStatement statement = database.prepareStatement("""
                INSERT INTO metric_series (entity_scope, entity_id, flow_id, generation, metric_name, metric_kind,
                                           observed_at, counter_epoch, counter_value) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, Statement.RETURN_GENERATED_KEYS)) {
            bind(statement, subject.scope().name(), subject.id(), subject.flowId(), subject.generation(), key.metric(),
                    key.kind().name(), time, epoch, counter);
            statement.executeUpdate();
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (!keys.next()) throw new SQLException("METRICS_SERIES_ID_MISSING");
                return keys.getLong(1);
            }
        }
    }

    private void addGauge(long id, long start, long time, double gauge) throws SQLException {
        double minimum = gauge;
        double maximum = gauge;
        double average = gauge;
        long count = 1;
        try (PreparedStatement statement = prepare("""
                SELECT sample_count, gauge_min, gauge_max, gauge_average FROM metric_bucket
                WHERE series_id=? AND bucket_start=?
                """, id, start); ResultSet rows = statement.executeQuery()) {
            if (rows.next()) {
                count += rows.getLong(1);
                minimum = Math.min(rows.getDouble(2), gauge);
                maximum = Math.max(rows.getDouble(3), gauge);
                double previous = rows.getDouble(4);
                average = Math.signum(previous) == Math.signum(gauge)
                        ? previous + (gauge - previous) / count
                        : previous * ((count - 1) / (double) count) + gauge / count;
            }
        }
        update("""
                MERGE INTO metric_bucket (series_id, bucket_start, latest_at, sample_count,
                                          gauge_min, gauge_max, gauge_average, gauge_latest, interval_count, reset_count)
                KEY (series_id, bucket_start) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0)
                """, id, start, time, count, minimum, maximum, average, gauge);
    }

    private void addCounter(long id, long start, long time, String epoch, long counter, Series prior) throws SQLException {
        long count = 1;
        long intervals = 0;
        long resets = 0;
        BigDecimal change = null;
        try (PreparedStatement statement = prepare("""
                SELECT sample_count, counter_change, interval_count, reset_count FROM metric_bucket
                WHERE series_id=? AND bucket_start=?
                """, id, start); ResultSet rows = statement.executeQuery()) {
            if (rows.next()) {
                count += rows.getLong(1);
                change = rows.getBigDecimal(2);
                intervals = rows.getLong(3);
                resets = rows.getLong(4);
            }
        }
        if (prior != null) {
            boolean reset = !epoch.equals(prior.epoch()) || counter < prior.counter();
            long delta = reset ? counter : counter - prior.counter();
            BigDecimal increment = BigDecimal.valueOf(delta);
            change = change == null ? increment : change.add(increment);
            intervals++;
            if (reset) resets++;
        }
        update("""
                MERGE INTO metric_bucket (series_id, bucket_start, latest_at, sample_count,
                                          counter_change, interval_count, reset_count, counter_latest)
                KEY (series_id, bucket_start) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, id, start, time, count, change, intervals, resets, counter);
    }

    private int update(String sql, Object... values) throws SQLException {
        try (PreparedStatement statement = prepare(sql, values)) {
            return statement.executeUpdate();
        }
    }

    private PreparedStatement prepare(String sql, Object... values) throws SQLException {
        PreparedStatement statement = database.prepareStatement(sql);
        try {
            bind(statement, values);
            return statement;
        } catch (SQLException failure) {
            try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    private static void bind(PreparedStatement statement, Object... values) throws SQLException {
        statement.setQueryTimeout(5);
        for (int i = 0; i < values.length; i++) statement.setObject(i + 1, values[i]);
    }

    @FunctionalInterface
    private interface Transaction<T> { T execute() throws SQLException; }

    private <T> T transaction(Transaction<T> transaction) throws SQLException {
        try {
            T value = transaction.execute();
            database.commit();
            return value;
        } catch (SQLException | RuntimeException failure) {
            try { database.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
            throw failure;
        }
    }

    private static long bucketStart(long millis) {
        long width = BUCKET_WIDTH.toMillis();
        return Math.floorDiv(millis, width) * width;
    }

    private static void requireId(String value) {
        if (value == null || !ID.matcher(value).matches()) throw new IllegalArgumentException("METRICS_ID_INVALID");
    }

    private static void requireKind(SeriesKey key, Kind kind) {
        if (key.kind() != kind) throw new IllegalArgumentException("METRICS_KIND_INVALID");
    }

    @Override
    public synchronized void close() throws SQLException {
        database.close();
    }
}

package io.github.rivomesh.platform;

import io.github.rivomesh.platform.HistoricalMetrics.CounterBucket;
import io.github.rivomesh.platform.HistoricalMetrics.GaugeBucket;
import io.github.rivomesh.platform.HistoricalMetrics.Kind;
import io.github.rivomesh.platform.HistoricalMetrics.Lifecycle;
import io.github.rivomesh.platform.HistoricalMetrics.ProcessEvent;
import io.github.rivomesh.platform.HistoricalMetrics.ProcessRole;
import io.github.rivomesh.platform.HistoricalMetrics.Scope;
import io.github.rivomesh.platform.HistoricalMetrics.SeriesKey;
import io.github.rivomesh.platform.HistoricalMetrics.Subject;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** Samples existing local observations into a separate telemetry store without polling control or journal storage. */
final class WorkspaceMetrics implements AutoCloseable {
    private static final int QUEUE_CAPACITY = 64;
    private static final int MAX_ADMISSION_KEYS = 512;
    private static final int MAX_SUBSCRIPTIONS_PER_OBSERVATION = 128;
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
    static final String WORKER_GENERATION = "worker-process";
    private static final long FRESH_MINUTES = 3;

    enum Metric {
        PENDING_TRANSACTIONS("pending_transactions", Kind.GAUGE, Scope.DATA_FLOW, Scope.SUBSCRIPTION),
        JOURNAL_PENDING_BYTES("journal_pending_bytes", Kind.GAUGE, Scope.DATA_FLOW),
        DELIVERY_MILLIS("delivery_latency_ms", Kind.GAUGE, Scope.SUBSCRIPTION),
        RUNNING_WORKERS("running_workers", Kind.GAUGE, Scope.NODE),
        HEAP_USED_BYTES("heap_used_bytes", Kind.GAUGE, Scope.NODE),
        PROCESS_CPU_NANOS("process_cpu_nanos", Kind.COUNTER, Scope.NODE),
        CONTROLLER_HEAP_USED("controller_heap_used_bytes", Kind.GAUGE, Scope.NODE),
        CONTROLLER_HEAP_MAX("controller_heap_max_bytes", Kind.GAUGE, Scope.NODE),
        CONTROLLER_THREADS("controller_threads", Kind.GAUGE, Scope.NODE),
        CONTROLLER_GC("controller_gc_millis", Kind.COUNTER, Scope.NODE),
        CONTROLLER_CPU("controller_cpu_nanos", Kind.COUNTER, Scope.NODE),
        CONTROLLER_UPTIME("controller_uptime_ms", Kind.GAUGE, Scope.NODE),
        AGENT_HEAP_USED("agent_heap_used_bytes", Kind.GAUGE, Scope.NODE),
        AGENT_HEAP_MAX("agent_heap_max_bytes", Kind.GAUGE, Scope.NODE),
        AGENT_THREADS("agent_threads", Kind.GAUGE, Scope.NODE),
        AGENT_GC("agent_gc_millis", Kind.COUNTER, Scope.NODE),
        AGENT_CPU("agent_cpu_nanos", Kind.COUNTER, Scope.NODE),
        AGENT_UPTIME("agent_uptime_ms", Kind.GAUGE, Scope.NODE),
        WORKER_HEAP_USED("worker_heap_used_bytes", Kind.GAUGE, Scope.DATA_FLOW),
        WORKER_HEAP_MAX("worker_heap_max_bytes", Kind.GAUGE, Scope.DATA_FLOW),
        WORKER_THREADS("worker_threads", Kind.GAUGE, Scope.DATA_FLOW),
        WORKER_GC("worker_gc_millis", Kind.COUNTER, Scope.DATA_FLOW),
        WORKER_CPU("worker_cpu_nanos", Kind.COUNTER, Scope.DATA_FLOW),
        WORKER_UPTIME("worker_uptime_ms", Kind.GAUGE, Scope.DATA_FLOW),
        CONTROLLER_LIFECYCLE("controller_lifecycle", ProcessRole.CONTROLLER, Scope.NODE),
        AGENT_LIFECYCLE("agent_lifecycle", ProcessRole.AGENT, Scope.NODE),
        WORKER_LIFECYCLE("worker_lifecycle", ProcessRole.WORKER, Scope.NODE, Scope.DATA_FLOW);

        private final String id;
        private final Kind kind;
        private final Set<Scope> scopes;
        private final ProcessRole lifecycle;

        Metric(String id, Kind kind, Scope... scopes) {
            this.id = id;
            this.kind = kind;
            this.scopes = Set.of(scopes);
            this.lifecycle = null;
        }

        Metric(String id, ProcessRole lifecycle, Scope... scopes) {
            this.id = id;
            this.kind = null;
            this.scopes = Set.of(scopes);
            this.lifecycle = lifecycle;
        }

        String id() { return id; }
        boolean workerProcess() { return id.startsWith("worker_"); }
        boolean hasSampleState() {
            return lifecycle == null && (workerProcess() || id.startsWith("controller_") || id.startsWith("agent_"));
        }

        static Metric named(Scope scope, String id) {
            for (Metric metric : values()) {
                if (metric.id.equals(id) && metric.scopes.contains(scope)) return metric;
            }
            throw new IllegalArgumentException("WORKSPACE_METRIC_INVALID");
        }

        SeriesKey key(Subject subject) {
            if (lifecycle != null || !scopes.contains(subject.scope())) throw new IllegalArgumentException("WORKSPACE_METRIC_INVALID");
            return new SeriesKey(subject, id, kind);
        }
    }

    private record JvmSeries(Metric heap, Metric heapMax, Metric threads, Metric gc, Metric cpu, Metric uptime) {}
    private static final JvmSeries CONTROLLER = new JvmSeries(Metric.CONTROLLER_HEAP_USED, Metric.CONTROLLER_HEAP_MAX,
            Metric.CONTROLLER_THREADS, Metric.CONTROLLER_GC, Metric.CONTROLLER_CPU, Metric.CONTROLLER_UPTIME);
    private static final JvmSeries AGENT = new JvmSeries(Metric.AGENT_HEAP_USED, Metric.AGENT_HEAP_MAX,
            Metric.AGENT_THREADS, Metric.AGENT_GC, Metric.AGENT_CPU, Metric.AGENT_UPTIME);
    private static final JvmSeries WORKER = new JvmSeries(Metric.WORKER_HEAP_USED, Metric.WORKER_HEAP_MAX,
            Metric.WORKER_THREADS, Metric.WORKER_GC, Metric.WORKER_CPU, Metric.WORKER_UPTIME);

    record Observation(SeriesKey key, Instant observedAt, long value, String counterEpoch) {}
    record Collector(String nodeId, String directory, String incarnation, long epoch) {
        boolean validFor(String node) {
            return node.equals(nodeId) && epoch > 0 && directory != null && directory.matches("[a-f0-9-]{36}")
                    && incarnation != null && incarnation.matches("[a-f0-9-]{36}");
        }
    }

    private final Path directory;
    private final Clock clock;
    private final LinkedHashMap<Subject, Instant> admitted = new LinkedHashMap<>(32, 0.75f, true);
    private final ThreadPoolExecutor writer = new ThreadPoolExecutor(0, 1, 15, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(QUEUE_CAPACITY), job -> {
                Thread thread = new Thread(job, "rivomesh-workspace-metrics");
                thread.setDaemon(true);
                return thread;
            });
    private HistoricalMetrics store;
    private volatile boolean closed;
    private boolean closing;

    WorkspaceMetrics(Path directory) { this(directory, Clock.systemUTC()); }

    WorkspaceMetrics(Path directory, Clock clock) {
        this.directory = Objects.requireNonNull(directory);
        this.clock = Objects.requireNonNull(clock);
    }

    void observeTask(String taskId, Instant observedAt, Map<String, ?> rawBackendStatus) {
        Subject subject = taskSubject(taskId, rawBackendStatus);
        if (subject != null) {
            submit(subject, observedAt, () -> taskSnapshot(subject, observedAt, rawBackendStatus));
        }
    }

    void observeLocalDelivery(String taskId, Instant observedAt, Map<String, ?> status) {
        Subject flow = taskSubject(taskId, status);
        if (flow != null) submit(flow, observedAt, () -> taskSnapshot(flow, observedAt, status).stream()
                .filter(sample -> Metric.DELIVERY_MILLIS.id().equals(sample.key().metric())).toList());
    }

    record AssignedBatch(Subject flow, Instant observedAt, List<Observation> samples) {}

    static AssignedBatch assignedTaskSnapshot(String taskId, UUID assignment, Instant observedAt, Map<String, ?> status) {
        Subject flow = taskSubject(taskId, status);
        if (flow == null) return null;
        Subject partition = assignedSubject(flow, assignment);
        var samples = taskSnapshot(partition, observedAt, status).stream()
                .filter(sample -> !Metric.DELIVERY_MILLIS.id().equals(sample.key().metric())).toList();
        return new AssignedBatch(partition, observedAt, samples);
    }

    void observeAssignedTask(AssignedBatch batch) {
        submit(batch.flow(), batch.observedAt(), batch::samples);
    }

    static Subject assignedSubject(Subject subject, UUID assignment) {
        if (subject.generation().isEmpty() || assignment == null) {
            throw new IllegalArgumentException("WORKSPACE_OWNERSHIP_INVALID");
        }
        return partitionSubject(subject, assignmentPartition(subject, assignment));
    }

    static String assignmentPartition(Subject subject, UUID assignment) {
        return AuditStore.hash(subject.generation() + "/" + assignment);
    }

    static Subject partitionSubject(Subject subject, String partition) {
        String generation = "assignment-" + partition;
        return switch (subject.scope()) {
            case DATA_FLOW -> Subject.dataFlow(subject.id(), generation);
            case SUBSCRIPTION -> Subject.subscription(subject.flowId(), subject.id(), generation);
            default -> throw new IllegalArgumentException("WORKSPACE_METRIC_INVALID");
        };
    }

    void observeLocalNode(String nodeId, ProcessRole role, List<ControlStore.Task> tasks) {
        if (!validId(nodeId)) return;
        Instant now = clock.instant();
        Subject subject = Subject.node(nodeId);
        submit(subject, now, () -> localNodeSnapshot(nodeId, now, role, tasks));
    }

    void observeWorker(Subject task, JvmTelemetry.Sample sample) {
        if (task == null || sample == null) return;
        submit(task, sample.observedAt(), () -> jvmSnapshot(task, WORKER, sample.observedAt(), sample));
    }

    void observeLifecycle(Lifecycle event) {
        synchronized (admitted) {
            if (closed || closing) return;
            try {
                writer.execute(() -> {
                    try { store().recordLifecycle(event); }
                    catch (IOException | SQLException unavailable) { /* Optional telemetry. */ }
                });
            } catch (RejectedExecutionException unavailable) { /* Optional telemetry. */ }
        }
    }

    static Subject workerSubject(String taskId) {
        return Subject.dataFlow(taskId, WORKER_GENERATION);
    }

    /** The durable journal generation survives executor moves. Ownership, lease epochs and revisions are excluded. */
    static Subject taskSubject(String taskId, Map<String, ?> rawBackendStatus) {
        if (!validId(taskId) || rawBackendStatus == null
                || !(rawBackendStatus.get("generation") instanceof String generation) || !validId(generation)) return null;
        return Subject.dataFlow(taskId, generation);
    }

    static List<Observation> taskSnapshot(String taskId, Instant observedAt, Map<String, ?> rawBackendStatus) {
        Subject subject = taskSubject(taskId, rawBackendStatus);
        return subject == null || observedAt == null ? List.of() : taskSnapshot(subject, observedAt, rawBackendStatus);
    }

    private static List<Observation> taskSnapshot(Subject flow, Instant observedAt, Map<String, ?> status) {
        List<Observation> observations = new ArrayList<>();
        addGauge(observations, flow, Metric.PENDING_TRANSACTIONS, observedAt, status.get("pending_transactions"));
        addGauge(observations, flow, Metric.JOURNAL_PENDING_BYTES, observedAt, status.get("pendingBytes"));

        // The raw PipelineBackend status contains the diagnostics list and omits revisions and credentials here.
        if (status.get("subscriptions") instanceof List<?> subscriptions) {
            int count = Math.min(subscriptions.size(), MAX_SUBSCRIPTIONS_PER_OBSERVATION);
            for (Object item : subscriptions.subList(0, count)) {
                if (!(item instanceof Map<?, ?> subscription) || !(subscription.get("id") instanceof String id)
                        || !validId(id)) continue;
                Subject subject = Subject.subscription(flow.id(), id, flow.generation());
                addGauge(observations, subject, Metric.PENDING_TRANSACTIONS, observedAt, subscription.get("pendingTransactions"));
                if (subscription.get("lastDeliveryTiming") instanceof Map<?, ?> timing
                        && "OBSERVED".equals(timing.get("state"))) {
                    // Keep the target acknowledgement time so re-reading a sample cannot fill missing hours.
                    Instant confirmed = instant(timing.get("targetCommitObservedAt"));
                    if (confirmed != null) {
                        addGauge(observations, subject, Metric.DELIVERY_MILLIS, confirmed, timing.get("millis"));
                    }
                }
            }
        }
        return List.copyOf(observations);
    }

    /** Reads this controller JVM and its local Worker observations. A null task list leaves Worker count unknown. */
    static List<Observation> localNodeSnapshot(String nodeId, Instant observedAt, List<ControlStore.Task> tasks) {
        return localNodeSnapshot(nodeId, observedAt, ProcessRole.CONTROLLER, tasks);
    }

    private static List<Observation> localNodeSnapshot(String nodeId, Instant observedAt, ProcessRole role, List<ControlStore.Task> tasks) {
        if (!validId(nodeId) || observedAt == null) return List.of();
        Long running = tasks == null ? null : tasks.stream().filter(task -> "RUNNING".equals(task.workerState)).count();
        var sample = JvmTelemetry.sample();
        var observations = new ArrayList<>(nodeSnapshot(nodeId, observedAt, sample.epoch(), running, sample.heapUsed(), sample.cpuNanos()));
        observations.addAll(jvmSnapshot(Subject.node(nodeId), role == ProcessRole.AGENT ? AGENT : CONTROLLER, observedAt, sample));
        return List.copyOf(observations);
    }

    private static List<Observation> jvmSnapshot(Subject subject, JvmSeries series, Instant observedAt, JvmTelemetry.Sample sample) {
        List<Observation> observations = new ArrayList<>(6);
        addGauge(observations, subject, series.heap(), observedAt, sample.heapUsed());
        addGauge(observations, subject, series.heapMax(), observedAt, sample.heapMax());
        addGauge(observations, subject, series.threads(), observedAt, sample.threads());
        addGauge(observations, subject, series.uptime(), observedAt, sample.uptimeMillis());
        addCounter(observations, subject, series.gc(), observedAt, sample.epoch(), sample.gcMillis());
        addCounter(observations, subject, series.cpu(), observedAt, sample.epoch(), sample.cpuNanos());
        return observations;
    }

    static List<Observation> nodeSnapshot(String nodeId, Instant observedAt, String processEpoch,
                                          Long running, long heapUsed, long processCpuNanos) {
        if (!validId(nodeId) || observedAt == null) return List.of();
        Subject node = Subject.node(nodeId);
        List<Observation> observations = new ArrayList<>(3);
        addGauge(observations, node, Metric.RUNNING_WORKERS, observedAt, running);
        addGauge(observations, node, Metric.HEAP_USED_BYTES, observedAt, heapUsed);
        addCounter(observations, node, Metric.PROCESS_CPU_NANOS, observedAt, processEpoch, processCpuNanos);
        return List.copyOf(observations);
    }

    private static void addGauge(List<Observation> observations, Subject subject, Metric metric, Instant observedAt, Object input) {
        Long value = nonnegativeLong(input);
        if (value != null) observations.add(new Observation(metric.key(subject), observedAt, value, null));
    }

    private static void addCounter(List<Observation> observations, Subject subject, Metric metric, Instant observedAt,
                                   String epoch, long value) {
        if (validId(epoch) && value >= 0) observations.add(new Observation(metric.key(subject), observedAt, value, epoch));
    }

    private static Long nonnegativeLong(Object value) {
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            long number = ((Number) value).longValue();
            return number < 0 ? null : number;
        }
        if (value instanceof String text && !text.isEmpty() && text.length() <= 19
                && text.chars().allMatch(character -> character >= '0' && character <= '9')) {
            try { return Long.parseLong(text); }
            catch (NumberFormatException overflow) { return null; }
        }
        return null;
    }

    private static Instant instant(Object value) {
        if (value instanceof String text && text.length() <= 40) {
            try { return Instant.parse(text); }
            catch (DateTimeException invalid) { return null; }
        }
        return null;
    }

    private static boolean validId(String id) { return id != null && ID.matcher(id).matches(); }

    /** Admit at most one queued frame per stable entity per UTC minute. No database work runs in the caller. */
    private void submit(Subject subject, Instant observedAt, Supplier<List<Observation>> snapshot) {
        Instant now = clock.instant();
        if (observedAt == null || observedAt.isBefore(now.minus(HistoricalMetrics.RETENTION))
                || observedAt.isAfter(now.plus(5, ChronoUnit.MINUTES))) return;
        Instant minute = observedAt.truncatedTo(ChronoUnit.MINUTES);
        synchronized (admitted) {
            if (closed || closing) return;
            Instant previous = admitted.get(subject);
            if (previous != null && !minute.isAfter(previous)) return;
            List<Observation> samples = snapshot.get();
            if (samples.isEmpty()) return;
            try {
                writer.execute(() -> write(samples));
                admitted.put(subject, minute);
                if (admitted.size() > MAX_ADMISSION_KEYS) admitted.pollFirstEntry();
            } catch (RejectedExecutionException fullOrClosed) {
                // Later local polls can fill the next available slot in the queue.
            }
        }
    }

    private void write(List<Observation> samples) {
        try {
            HistoricalMetrics metrics = store();
            for (Observation sample : samples) {
                if (closed) return;
                if (sample.key().kind() == Kind.GAUGE) {
                    metrics.recordGauge(sample.key(), sample.observedAt(), sample.value());
                } else {
                    metrics.recordCounter(sample.key(), sample.observedAt(), sample.counterEpoch(), sample.value());
                }
            }
        } catch (IOException | SQLException unavailable) {
            // Telemetry failures do not affect synchronization or control observations.
        }
    }

    Map<String, Object> history(Subject subject, Metric metric, int days) throws IOException, SQLException {
        if (days < 1 || days > 30) throw new IllegalArgumentException("WORKSPACE_METRICS_RANGE_INVALID");
        if (!metric.scopes.contains(subject.scope())) throw new IllegalArgumentException("WORKSPACE_METRIC_INVALID");
        Instant end = clock.instant();
        Instant start = end.minus(days, ChronoUnit.DAYS);
        if (metric.lifecycle != null) return lifecycleHistory(subject, metric.lifecycle, start, end);
        SeriesKey key = metric.key(subject);
        List<Map<String, Object>> buckets = store().history(key, start, end).stream().map(WorkspaceMetrics::bucketView).toList();
        var view = new LinkedHashMap<String, Object>(Map.of("kind", key.kind().name(), "from", start.toString(), "to", end.toString(),
                "buckets", buckets));
        if (metric.hasSampleState()) {
            Instant latest = buckets.isEmpty() ? null : Instant.parse((String) buckets.getLast().get("latestAt"));
            view.put("sampleState", latest == null ? "MISSING" : latest.isBefore(end.minus(FRESH_MINUTES, ChronoUnit.MINUTES)) ? "STALE" : "RECENT");
            if (latest != null) view.put("lastSampleAt", latest.toString());
        }
        return view;
    }

    private Map<String, Object> lifecycleHistory(Subject subject, ProcessRole role, Instant start, Instant end) throws IOException, SQLException {
        var history = store().lifecycle(subject, role, start, end);
        var totals = new LinkedHashMap<String, Long>();
        for (var event : ProcessEvent.values()) totals.put(event.name(), history.totals().getOrDefault(event, 0L));
        var recent = history.recent().stream().map(event -> {
            var row = new LinkedHashMap<String, Object>();
            row.put("observedAt", event.observedAt().toString());
            row.put("event", event.event().name());
            row.put("attempt", event.attempt().toString());
            if (!event.taskId().isEmpty()) row.put("taskId", event.taskId());
            if (event.exitCode() != null) row.put("exitCode", event.exitCode());
            return row;
        }).toList();
        return Map.of("kind", "LIFECYCLE", "role", role.name(), "from", start.toString(), "to", end.toString(),
                "totals", totals, "events", recent, "moreEvents", history.more());
    }

    Map<String, Object> nodeHistory(String nodeId, Metric metric, int days) throws IOException, SQLException {
        var view = new LinkedHashMap<>(history(Subject.node(nodeId), metric, days));
        view.put("nodeId", nodeId);
        view.put("coverage", "NODE_LOCAL");
        return view;
    }

    private static Map<String, Object> bucketView(HistoricalMetrics.Bucket bucket) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("start", bucket.start().toString());
        view.put("latestAt", bucket.latestAt().toString());
        view.put("sampleCount", bucket.sampleCount());
        switch (bucket) {
            case GaugeBucket gauge -> {
                view.put("minimum", gauge.minimum());
                view.put("maximum", gauge.maximum());
                view.put("average", gauge.average());
                view.put("latest", gauge.latest());
            }
            case CounterBucket counter -> {
                view.put("change", counter.change() == null ? null : counter.change().toString());
                view.put("intervalCount", counter.intervalCount());
                view.put("resetCount", counter.resetCount());
                view.put("latest", Long.toString(counter.latest()));
            }
        }
        return view;
    }

    private synchronized HistoricalMetrics store() throws IOException, SQLException {
        if (closed) throw new IOException("WORKSPACE_METRICS_CLOSED");
        if (store == null) store = HistoricalMetrics.open(directory, clock, HistoricalMetrics.DEFAULT_MAX_SERIES);
        return store;
    }

    @Override public void close() {
        synchronized (admitted) {
            if (closed || closing) return;
            closing = true;
            writer.shutdown();
        }
        try {
            if (!writer.awaitTermination(2, TimeUnit.SECONDS)) writer.shutdownNow();
        } catch (InterruptedException interrupted) {
            writer.shutdownNow();
            Thread.currentThread().interrupt();
        }
        synchronized (this) {
            closed = true;
            if (store == null) return;
            try { store.close(); }
            catch (SQLException ignored) { /* Shutdown of telemetry does not affect the controller. */ }
        }
    }
}

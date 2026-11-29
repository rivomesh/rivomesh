package io.github.rivomesh.platform;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Brackets an existing status read with authority checks on a separate bounded worker. */
final class TaskWorkspaceMetrics implements AutoCloseable {
    private static final int MAX_REMEMBERED_TASKS = 512;

    @FunctionalInterface
    interface Authority {
        Proof read(String taskId) throws Exception;
    }

    record Proof(WorkspaceOwnership.Assignment assignment, String incarnation, long epoch) {
        Proof {
            Objects.requireNonNull(assignment);
            Objects.requireNonNull(incarnation);
            if (epoch <= 0) throw new IllegalArgumentException("WORKSPACE_OWNERSHIP_INVALID");
        }
    }

    record Capture(String taskId, Instant minute, Proof proof) {}
    private record Attempt(Instant minute, String generation, Proof proof, Instant retryAt) {}

    private final WorkspaceMetrics metrics;
    private final Authority authority;
    private final Clock clock;
    private final LinkedHashMap<String, Attempt> attempts = new LinkedHashMap<>(32, 0.75f, true);
    private final ThreadPoolExecutor checks = new ThreadPoolExecutor(0, 1, 15, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(64), job -> {
                var thread = new Thread(job, "rivomesh-task-metrics-authority");
                thread.setDaemon(true);
                return thread;
            });
    private boolean closed;

    TaskWorkspaceMetrics(WorkspaceMetrics metrics, Authority authority, Clock clock) {
        this.metrics = Objects.requireNonNull(metrics);
        this.authority = Objects.requireNonNull(authority);
        this.clock = Objects.requireNonNull(clock);
    }

    Capture prepare(String taskId, String generation) {
        Instant now = clock.instant();
        Instant minute = now.truncatedTo(ChronoUnit.MINUTES);
        synchronized (attempts) {
            if (closed) return null;
            Attempt previous = attempts.get(taskId);
            if (previous != null && !minute.isAfter(previous.minute())) {
                if (!previous.minute().equals(minute)) return null;
                if (previous.proof() != null) {
                    attempts.put(taskId, new Attempt(minute, generation, null, null));
                    return new Capture(taskId, minute, previous.proof());
                }
                if (generation.equals(previous.generation())
                        && (previous.retryAt() == null || now.isBefore(previous.retryAt()))) return null;
            }
            Attempt pending = new Attempt(minute, generation, null, null);
            attempts.put(taskId, pending);
            if (attempts.size() > MAX_REMEMBERED_TASKS) attempts.pollFirstEntry();
            if (!enqueue(() -> prepare(taskId, pending))) attempts.remove(taskId, pending);
            return null;
        }
    }

    private void prepare(String taskId, Attempt pending) {
        Attempt result;
        try {
            result = new Attempt(pending.minute(), pending.generation(), current(taskId), null);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception unavailable) {
            result = new Attempt(pending.minute(), pending.generation(), null, clock.instant().plusSeconds(10));
        }
        synchronized (attempts) {
            if (!closed && attempts.get(taskId) == pending) {
                attempts.put(taskId, result);
            }
        }
    }

    void accept(Capture capture, Instant observedAt, Map<String, ?> status) {
        if (capture == null || observedAt.isBefore(capture.minute())
                || !observedAt.isBefore(capture.minute().plus(1, ChronoUnit.MINUTES))) return;
        var batch = WorkspaceMetrics.assignedTaskSnapshot(capture.taskId(), capture.proof().assignment().id(), observedAt, status);
        if (batch == null || batch.samples().isEmpty()) return;
        enqueue(() -> {
            if (capture.proof().equals(read(capture.taskId()))) metrics.observeAssignedTask(batch);
        });
    }

    Proof current(String taskId) throws Exception {
        return authority.read(taskId);
    }

    private Proof read(String taskId) {
        try { return current(taskId); }
        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); return null; }
        catch (Exception unavailable) { return null; }
    }

    private boolean enqueue(Runnable work) {
        try { checks.execute(work); return true; }
        catch (RejectedExecutionException fullOrClosed) { return false; }
    }

    @Override public void close() {
        synchronized (attempts) {
            closed = true;
            attempts.clear();
        }
        checks.shutdownNow();
    }
}

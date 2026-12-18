package io.github.rivomesh.platform;

import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.*;

/** One source observation per task entry. Authorization stays on each requesting thread. */
final class DecodeProgressSample {
    private static final long TTL = TimeUnit.SECONDS.toNanos(2);
    private static final Map<String,Object> UNAVAILABLE = Map.of("unavailable", true);
    private record Sample(Map<String,Object> data, long completed) {}
    private CompletableFuture<Sample> pending;

    private synchronized CompletableFuture<Sample> acquire(Executor executor, Callable<Map<String,Object>> probe) {
        if (pending != null && !pending.isCompletedExceptionally()) {
            var last = pending.getNow(null);
            if (last == null || System.nanoTime() - last.completed() < TTL) return pending;
        }
        pending = CompletableFuture.supplyAsync(() -> {
            try {
                return new Sample(probe.call(), System.nanoTime());
            } catch (Exception failure) {
                throw new CompletionException(failure);
            }
        }, executor);
        return pending;
    }

    Map<String,Object> read(Executor executor, Callable<Map<String,Object>> probe) throws Exception {
        try {
            // A late JDBC result can serve the next poll. Never cancel a probe shared by other readers.
            return acquire(executor, probe).get(2, TimeUnit.SECONDS).data();
        } catch (TimeoutException | RejectedExecutionException busy) {
            return UNAVAILABLE;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof SQLException) return UNAVAILABLE;
            if (failed.getCause() instanceof Exception cause) throw cause;
            throw failed;
        }
    }
}

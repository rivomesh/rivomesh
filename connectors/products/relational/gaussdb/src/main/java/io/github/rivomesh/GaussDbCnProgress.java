package io.github.rivomesh;

import io.github.rivomesh.GaussDbCnDecoding.BoundaryFailure;
import io.github.rivomesh.GaussDbCnDecoding.Commit;
import io.github.rivomesh.GaussDbCnDecoding.BoundaryFailure.ReplayFailure;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Per-stream state. Only completed transactions enter the queue; heartbeat CSNs never do. */
final class GaussDbCnProgress {
    // A reader LSN is local to one DN. It can justify waiting, never a commit or ACK.
    static final class Readers {
        private final Map<String,Long> high = new HashMap<>();

        boolean advanced(Map<String,Long> sample) {
            boolean advanced = false;
            for (var entry : sample.entrySet()) {
                var previous = high.putIfAbsent(entry.getKey(),entry.getValue());
                if (previous != null && Long.compareUnsigned(entry.getValue(),previous) > 0) {
                    high.put(entry.getKey(),entry.getValue());
                    advanced = true;
                }
            }
            return advanced;
        }
    }

    static final class ProofWait {
        private final Readers readers = new Readers();
        private final long start, limit, idle;
        private long lastSample, lastProgress;
        private int advances;

        ProofWait(long now, boolean manual) {
            this(now,manual ? 15 : 45,TimeUnit.MINUTES.toNanos(3));
        }

        private ProofWait(long now, int minutes, long idle) {
            start = lastSample = lastProgress = now;
            limit = TimeUnit.MINUTES.toNanos(minutes);
            this.idle = idle;
        }

        boolean due(long now) { return now-lastSample >= TimeUnit.SECONDS.toNanos(60); }

        void sample(long now, Map<String,Long> positions) {
            lastSample = now;
            if (readers.advanced(positions)) {
                lastProgress = now;
                advances++;
            }
        }

        boolean expired(long now) {
            return now-lastProgress >= idle || now-start >= limit;
        }

        int advances() { return advances; }
        long elapsedSeconds(long now) { return TimeUnit.NANOSECONDS.toSeconds(now-start); }
    }

    static final int NORMAL_BATCH = 256;
    static final int LIMIT = 1024;
    private static final long BURST_NANOS = TimeUnit.SECONDS.toNanos(1);
    static final long FLUSH_NANOS = TimeUnit.SECONDS.toNanos(10);
    static final long REPLAY_IDLE_NANOS = TimeUnit.MINUTES.toNanos(10);
    private final ArrayDeque<Long> empty = new ArrayDeque<>();
    private Commit latest;
    private long since, requireDurableThrough;
    private BoundaryFailure proof;
    private ProofWait replayWait;

    BoundaryFailure pendingProof() { return proof; }

    boolean retry(BoundaryFailure error, long durable, String approvedDdl, long now) {
        // Never retry a failed proof or replay the same interval twice. The
        // following BEGIN alone is insufficient: its commit must be durable.
        if (proof != null || Long.compareUnsigned(durable,requireDurableThrough) < 0
                || approvedDdl != null || !error.replayableAfter(durable)) return false;
        requireDurableThrough = error.followingCsn;
        proof = error;
        replayWait = new ProofWait(now,45,REPLAY_IDLE_NANOS);
        latest = null;
        return true;
    }

    // Time spent waiting for the old DN connections to close is not scan time.
    void reopened(long now) {
        replayWait = new ProofWait(now,45,REPLAY_IDLE_NANOS);
    }

    BoundaryFailure replayError(Exception error, boolean opening) {
        if (opening) {
            for (Throwable cause=error;cause!=null;cause=cause.getCause())
                if (cause instanceof java.sql.SQLException sql && "55P03".equals(sql.getSQLState()))
                    return proof.failedReplay(ReplayFailure.SLOT_BUSY);
            return proof.failedReplay(ReplayFailure.REOPEN);
        }
        if (error instanceof io.github.rivomesh.cdc.PipelineFailure && error.getCause()==proof) return proof;
        return proof.failedReplay(error instanceof io.github.rivomesh.cdc.PipelineFailure
                ? ReplayFailure.FRAME : ReplayFailure.READ);
    }

    boolean replaySampleDue(long now) {
        return proof != null && !replayWait.expired(now) && replayWait.due(now);
    }

    void sampleReplay(long now, Map<String,Long> positions) {
        if (replaySampleDue(now)) replayWait.sample(now,positions);
    }

    // After reopening, reproduce every buffered empty boundary and the interrupted
    // transaction. Don't deliver or acknowledge anything until the next BEGIN matches.
    boolean verifying(long openCsn, Commit commit, long durable, long now) {
        if (proof == null) return false;
        if (replayWait.expired(now)) throw proof.failedReplay(ReplayFailure.TIMEOUT);
        if (commit != null) {
            if (Long.compareUnsigned(commit.csn(), durable) <= 0) return true;
            if (commit.ddl() != null || !commit.changes().isEmpty()) throw proof.failedReplay(ReplayFailure.MISMATCH);
            if (!empty.isEmpty()) {
                if (empty.removeFirst() != commit.csn()) throw proof.failedReplay(ReplayFailure.MISMATCH);
            } else {
                if (latest != null || commit.csn() != proof.interruptedCsn) throw proof.failedReplay(ReplayFailure.MISMATCH);
                latest = commit;
            }
        } else if (openCsn != 0 && Long.compareUnsigned(openCsn, durable) > 0) {
            long expected = !empty.isEmpty() ? empty.getFirst()
                    : latest == null ? proof.interruptedCsn : proof.followingCsn;
            if (openCsn != expected) throw proof.failedReplay(ReplayFailure.MISMATCH);
            if (latest != null) {
                proof = null;
                replayWait = null;
                latest = null;
            }
        }
        return true;
    }

    Commit select(Commit commit, boolean inTransaction, long durable, String approvedDdl, long now) {
        if (proof != null) throw proof;
        if (commit != null) {
            if (!GaussDbCdcSource.skipEmptyCommit(commit,durable,approvedDdl)) {
                empty.clear();
                latest = null;
                return commit;
            }
            if (approvedDdl != null || Long.compareUnsigned(commit.csn(),durable) <= 0) return null;
            if (empty.isEmpty()) since = now;
            empty.addLast(commit.csn());
            latest = commit;
        }
        if (inTransaction || latest == null) return null;
        // Absorb dense runs of filtered commits without delaying sparse checkpoints.
        long deadline = empty.size() >= NORMAL_BATCH ? BURST_NANOS : FLUSH_NANOS;
        if (empty.size() < LIMIT && now - since < deadline) return null;
        Commit checkpoint = latest;
        empty.clear();
        latest = null;
        return checkpoint;
    }
}

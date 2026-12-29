package io.github.rivomesh.api;

import java.time.*;
import java.util.*;

/** Optional pull-only extension. The host owns authority and checkpoints. */
public interface WorkspaceObservation extends WorkspaceExtension {
    enum Shape { SERIES, PAGE, RECORD, POINT, EVENTS }
    enum Quality { GOOD, STALE, MISSING, PARTIAL, BAD }
    enum Outcome { ACCEPTED, CONFIRMED, CONFLICT, UNKNOWN }
    record Scope(String tenant, String actor, String connection, String revision, String policy,
                 String executor, String resource, String filter) {
        public Scope {
            for (var value : List.of(tenant,actor,connection,revision,policy,executor,resource,filter))
                if (value.isBlank() || value.length()>1024) throw new IllegalArgumentException();
        }
    }
    record Window(Instant from, Instant until, ZoneId zone, Duration step) {
        public Window {
            Objects.requireNonNull(zone);
            if (!from.isBefore(until) || step.isNegative() || step.isZero()) throw new IllegalArgumentException();
        }
        public boolean contains(Instant t) { return !t.isBefore(from) && t.isBefore(until); }
    }
    record Budget(int rows, int bytes, int series, int points, int concurrency, int millis) {
        public Budget {
            if (Math.min(Math.min(rows,bytes),Math.min(series,points))<1 || concurrency<1 || millis<1)
                throw new IllegalArgumentException();
        }
        public Budget intersect(Budget b) {
            return new Budget(Math.min(rows,b.rows),Math.min(bytes,b.bytes),Math.min(series,b.series),
                    Math.min(points,b.points),Math.min(concurrency,b.concurrency),Math.min(millis,b.millis));
        }
    }
    record Operation(Shape view, Budget budget, boolean resumable, boolean ordered,
                     boolean cancelRemote, int minimumIntervalMillis) {
        public Operation {
            Objects.requireNonNull(view);
            Objects.requireNonNull(budget);
            if (minimumIntervalMillis<1000) throw new IllegalArgumentException();
        }
    }
    /** Values must be projected and redacted by the adapter before leaving it. */
    record Sample(String id, String series, String value, String unit, String source,
                  Instant time,
                  Quality quality, Map<String,String> labels) {
        @com.fasterxml.jackson.annotation.JsonGetter("time")
        public String timestamp() { return time.toString(); }
        public Sample {
            labels=Map.copyOf(labels);
            Objects.requireNonNull(time);
            Objects.requireNonNull(quality);
            if (labels.size()>16 || value==null || value.length()>65536) throw new IllegalArgumentException();
            for (String text : List.of(id,series,unit,source))
                if (text.isBlank() || text.length()>256) throw new IllegalArgumentException();
            labels.forEach((k,v)->{ if (k.length()>64 || v.length()>256) throw new IllegalArgumentException(); });
        }
    }
    record Batch(List<Sample> items, String next, boolean gap, long dropped, int retryMillis) {
        public Batch {
            items=List.copyOf(items);
            if (next!=null && next.length()>1024 || dropped<0 || retryMillis<0) throw new IllegalArgumentException();
        }
    }
    interface Reader extends AutoCloseable {
        Batch pull(String cursor, Budget budget) throws Exception;
        /** Close local resources only. Must unblock an in-flight pull. */
        @Override void close();
    }
    Operation operation();
    Reader open(Scope scope, Window window) throws Exception;
    /** Separate privileged action. Never called when a viewer disconnects. */
    default Outcome cancel(String approvedOperation) { throw new UnsupportedOperationException(); }
}

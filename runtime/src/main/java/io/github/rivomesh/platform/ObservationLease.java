package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.WorkspaceObservation;
import io.github.rivomesh.api.WorkspaceObservation.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** One pull in flight. A cursor is reusable only inside its original authenticated scope. */
final class ObservationLease implements AutoCloseable {
    private static final ScheduledThreadPoolExecutor TIMER =
            new ScheduledThreadPoolExecutor(1,Thread.ofPlatform().daemon().factory());
    static { TIMER.setRemoveOnCancelPolicy(true); }
    record Resume(Scope scope, Window window, String cursor, List<String> recent) {
        Resume { recent=List.copyOf(recent); }
    }
    private final Scope scope;
    private final Window window;
    private final Operation operation;
    private final Budget budget;
    private final Reader reader;
    private final Runnable authorize;
    private final AtomicBoolean busy=new AtomicBoolean();
    private final AtomicBoolean closed=new AtomicBoolean();
    private final ScheduledFuture<?> expiry;
    private volatile Resume resume;
    private volatile long next;
    private volatile boolean waiting;
    private final long expires;

    ObservationLease(WorkspaceObservation provider, Scope scope, Window window, Budget limit,
                     Runnable authorize, Resume previous, int lifetimeMillis) throws Exception {
        this.scope=Objects.requireNonNull(scope);
        this.window=Objects.requireNonNull(window);
        this.authorize=authorize;
        operation=provider.operation();
        budget=limit.intersect(operation.budget()).intersect(new Budget(500,262144,128,500,1,30000));
        if (lifetimeMillis<1 || lifetimeMillis>300000) throw new IllegalArgumentException();
        authorize.run();
        if (previous!=null && (!operation.resumable() || !scope.equals(previous.scope())
                || !window.equals(previous.window()))) throw new SecurityException();
        resume=previous==null ? new Resume(scope,window,null,List.of()) : previous;
        reader=Objects.requireNonNull(provider.open(scope,window));
        expires=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(lifetimeMillis);
        expiry=TIMER.schedule(this::expireAsync,lifetimeMillis,TimeUnit.MILLISECONDS);
    }

    Resume checkpoint() {
        check();
        if (!operation.resumable()) throw new UnsupportedOperationException();
        return resume;
    }
    private void check() {
        if (System.nanoTime()-expires>=0) close();
        if (closed.get()) throw new IllegalStateException("OBSERVATION_CLOSED");
        try { authorize.run(); }
        catch (RuntimeException denied) { close(); throw denied; }
    }
    Batch read() throws Exception {
        check();
        if (!busy.compareAndSet(false,true)) throw new RejectedExecutionException();
        try {
            if (waiting && System.nanoTime()-next<0) throw new RejectedExecutionException();
            long until=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(budget.millis());
            var timeout=TIMER.schedule(this::expireAsync,budget.millis(),TimeUnit.MILLISECONDS);
            try {
                check();
                var raw=reader.pull(resume.cursor(),budget);
                check();
                if (raw.items().size()>Math.min(budget.rows(),budget.points())
                        || Model.JSON.writeValueAsBytes(raw).length>budget.bytes())
                    throw new IllegalArgumentException("OBSERVATION_BUDGET");
                var seen=new LinkedHashSet<>(resume.recent());
                var items=new ArrayList<Sample>();
                var series=new HashSet<String>();
                for (var sample : raw.items()) {
                    if (!window.contains(sample.time())) throw new IllegalArgumentException("OBSERVATION_WINDOW");
                    series.add(sample.series());
                    if (series.size()>budget.series()) throw new IllegalArgumentException("OBSERVATION_SERIES");
                    if (seen.add(sample.id())) items.add(sample);
                }
                while (seen.size()>1024) seen.removeFirst();
                int delay=Math.max(raw.retryMillis(),operation.minimumIntervalMillis());
                next=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(delay);
                waiting=true;
                check();
                if (System.nanoTime()-until>=0) throw new TimeoutException();
                resume=new Resume(scope,window,raw.next(),List.copyOf(seen));
                return new Batch(items,raw.next(),raw.gap() || raw.dropped()>0,raw.dropped(),delay);
            } catch (Exception failure) {
                close();
                throw failure;
            } finally { timeout.cancel(false); }
        } finally { busy.set(false); }
    }
    private void expireAsync() {
        // A blocking adapter close must not starve deadlines for unrelated leases.
        Thread.startVirtualThread(this::close);
    }
    @Override public void close() {
        if (closed.compareAndSet(false,true)) {
            if (expiry!=null) expiry.cancel(false);
            reader.close();
        }
    }
}

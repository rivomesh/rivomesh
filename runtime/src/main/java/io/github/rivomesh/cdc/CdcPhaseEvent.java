package io.github.rivomesh.cdc;

import jdk.jfr.Category;
import jdk.jfr.Enabled;
import jdk.jfr.Event;
import jdk.jfr.EventType;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;

import java.time.Instant;

/** Opt-in timing of successful CDC operations, correlated by the durable journal sequence. */
@Name("io.github.rivomesh.CdcPhase")
@Label("RivoMesh CDC phase")
@Category("RivoMesh")
@Enabled(false)
@StackTrace(false)
public final class CdcPhaseEvent extends Event {
    private static final EventType TYPE = EventType.getEventType(CdcPhaseEvent.class);

    @Label("Pipeline")
    String pipeline;
    @Label("Subscription")
    String subscription;
    @Label("Phase")
    String phase;
    @Label("Lease epoch")
    long epoch;
    @Label("Journal sequence")
    long sequence;
    @Label("Worker monotonic start")
    long startedNanos;
    @Label("Elapsed nanoseconds")
    long elapsedNanos;
    @Label("Source commit time available")
    boolean sourceCommitKnown;
    @Label("Source commit epoch second")
    long sourceCommitSecond;
    @Label("Source commit nanosecond of second")
    int sourceCommitNano;

    public static CdcPhaseEvent start(String pipeline) {
        if (pipeline == null || !TYPE.isEnabled()) return null;
        var event = new CdcPhaseEvent();
        event.pipeline = pipeline;
        event.startedNanos = System.nanoTime();
        event.begin();
        return event;
    }

    public static void finishAppend(CdcPhaseEvent event, long epoch, long sequence, Instant sourceCommittedAt) {
        if (event == null) return;
        if (sourceCommittedAt != null) {
            event.sourceCommitKnown = true;
            event.sourceCommitSecond = sourceCommittedAt.getEpochSecond();
            event.sourceCommitNano = sourceCommittedAt.getNano();
        }
        finish(event, "journalAppend", null, epoch, sequence);
    }

    public static void finish(CdcPhaseEvent event, String phase, String subscription, long epoch, long sequence) {
        if (event == null) return;
        event.elapsedNanos = System.nanoTime() - event.startedNanos;
        event.end();
        event.phase = phase;
        event.subscription = subscription;
        event.epoch = epoch;
        event.sequence = sequence;
        event.commit();
    }
}

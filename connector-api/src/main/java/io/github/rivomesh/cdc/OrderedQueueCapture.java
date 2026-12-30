package io.github.rivomesh.cdc;

import java.util.concurrent.atomic.AtomicBoolean;

/** Serial queue delivery. A broker acknowledgment follows a durable commit or a validated redelivery. */
public abstract class OrderedQueueCapture<P, M> implements MessageCaptureSource.Reader {
    protected record PendingDelivery<P>(P position, SourceTransaction transaction) {}

    private final SourceAdapter.Receiver receiver;
    private final String closeTimeoutCode;
    private final Thread thread;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile Exception failure;
    private P durable;

    protected OrderedQueueCapture(P initial, SourceAdapter.Receiver receiver, String threadName, String closeTimeoutCode) {
        this.durable = initial;
        this.receiver = receiver;
        this.closeTimeoutCode = closeTimeoutCode;
        thread = Thread.ofPlatform().name(threadName).daemon().unstarted(this::run);
    }

    protected abstract void subscribe(P position) throws Exception;
    protected abstract M receive() throws Exception;

    /** Return null only for a redelivery already covered by the durable position. */
    protected abstract PendingDelivery<P> prepare(P position, M message) throws Exception;

    protected abstract void acknowledge(M message) throws Exception;
    protected abstract Exception translateFailure(Exception error);

    public final void start() {
        thread.start();
    }

    private void run() {
        try {
            subscribe(durable);
            while (!closed.get()) {
                M message = receive();
                if (message == null || closed.get()) continue;
                var pending = prepare(durable, message);
                if (pending != null) {
                    receiver.committed(pending.transaction());
                    durable = pending.position();
                }
                if (!closed.get()) acknowledge(message);
            }
        } catch (Exception error) {
            if (!closed.get()) failure = translateFailure(error);
        }
    }

    @Override public final void check() throws Exception {
        var error = failure;
        if (error != null) throw error;
    }

    @Override public final void close() throws InterruptedException {
        if (closed.compareAndSet(false, true)) receiver.cancelled();
        thread.join(10_000);
        if (thread.isAlive()) throw new IllegalStateException(closeTimeoutCode);
    }
}

package io.github.rivomesh.cdc;

/** Poll a strictly contiguous feed and advance only after the receiver accepts a transaction. */
public final class OrderedChangeReader implements SourceAdapter.Stream {
    @FunctionalInterface public interface Poll { SourceTransaction next(long previous) throws Exception; }
    private volatile boolean stopped;
    private volatile Exception failure;
    private final Thread thread;
    private final SourceAdapter.Receiver receiver;
    public OrderedChangeReader(long initial,SourceAdapter.Receiver receiver,Poll poll) {
        this.receiver=receiver;
        thread=Thread.ofPlatform().daemon().name("ordered-change-reader").start(()->{
            try {
                long current=initial;
                while (!stopped) {
                    var tx=poll.next(current);
                    if (tx==null) { Thread.sleep(1000); continue; }
                    if (stopped) return;
                    receiver.committed(tx);
                    current++;
                }
            } catch(Exception error) { if (!stopped) failure=error; }
        });
    }
    @Override public void check() throws Exception { if (failure!=null) throw failure; }
    @Override public void close() throws InterruptedException {
        stopped=true;
        receiver.cancelled();
        thread.interrupt();
        thread.join(65000);
        if (thread.isAlive()) throw new IllegalStateException("OUTBOX_CLOSE_TIMEOUT");
    }
}

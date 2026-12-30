package io.github.rivomesh;

import io.github.rivomesh.cdc.SourceAdapter;
import java.sql.Connection;
import java.util.function.BooleanSupplier;

/** A slot reader owns its dedicated connection until the polling loop exits. */
public final class PgSlotReader implements SourceAdapter.Stream {
    @FunctionalInterface
    public interface Poll {
        void run(BooleanSupplier stopped) throws Exception;
    }

    private final Connection connection;
    private final SourceAdapter.Receiver receiver;
    private final Thread thread;
    private final String timeoutCode;
    private volatile boolean stopped;
    private volatile Exception failure;

    public PgSlotReader(String name, Connection connection, SourceAdapter.Receiver receiver, String timeoutCode, Poll poll) {
        this.connection = connection;
        this.receiver = receiver;
        this.timeoutCode = timeoutCode;
        this.thread = Thread.ofPlatform().daemon().name(name).unstarted(() -> {
            try (connection) {
                poll.run(() -> stopped);
            } catch (Exception e) {
                if (!stopped) failure = e;
            }
        });
    }

    public PgSlotReader start() {
        thread.start();
        return this;
    }

    @Override public void check() throws Exception {
        if (failure != null) throw failure;
    }

    @Override public void close() throws Exception {
        stopped = true;
        receiver.cancelled();
        thread.interrupt();
        connection.close();
        thread.join(10000);
        if (thread.isAlive()) throw new IllegalStateException(timeoutCode);
    }
}

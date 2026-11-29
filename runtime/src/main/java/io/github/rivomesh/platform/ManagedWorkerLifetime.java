package io.github.rivomesh.platform;

import java.io.IOException;

/** The controller owns the write end of this worker's standard-input pipe. */
public final class ManagedWorkerLifetime {
    static final String CONTROLLER_PIPE = "rivomesh.worker.controllerPipe";
    static final int CONTROLLER_LOST = 75;

    private ManagedWorkerLifetime() {}

    public static void monitorController() {
        if (!Boolean.getBoolean(CONTROLLER_PIPE)) return;
        Thread.ofPlatform().daemon().name("rivomesh-worker-controller-pipe").start(() -> {
            try {
                // The controller sends no bytes. A closed pipe means it can no longer renew authority.
                System.in.read();
            } catch (IOException closed) {
                // An unreadable pipe also loses its authority.
            }
            Runtime.getRuntime().halt(CONTROLLER_LOST);
        });
    }
}

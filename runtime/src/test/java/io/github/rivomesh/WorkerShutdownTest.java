package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class WorkerShutdownTest {
    @TempDir Path directory;
    private static final SourcePosition BASELINE = new SourcePosition(1, "GAUSSDB", "fixture", Map.of("lsn", "0/10"));

    @Test void sigtermLeavesTheCheckpointAndReleasesTheLeaseBeforeTheNextWorkerStarts() throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Path ready = directory.resolve("ready");
        Process worker = new ProcessBuilder(java, "-cp", cp, WorkerShutdownTest.class.getName(), directory.toString())
                .redirectErrorStream(true).redirectOutput(directory.resolve("worker.log").toFile()).start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!Files.exists(ready) && worker.isAlive() && System.nanoTime() < deadline) Thread.sleep(20);
            assertTrue(Files.exists(ready), () -> "Worker did not start. See " + directory.resolve("worker.log"));
            worker.destroy();
            assertTrue(worker.waitFor(8, TimeUnit.SECONDS));
            try (var journal = new JdbcJournal(settings(directory))) {
                assertEquals(BASELINE, journal.captured());
                var next = journal.claim("replacement", 30000);
                assertEquals(2, next.epoch);
                journal.release(next);
            }
        } finally {
            if (worker.isAlive()) worker.destroyForcibly();
        }
    }

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        try (var journal = new JdbcJournal(settings(directory))) {
            journal.initialize(Codec.sha256("fixture"), "generation", List.of("target"));
            var lease = journal.claim("original", 30000);
            journal.baseline(lease, BASELINE);
            var stopped = new AtomicBoolean();
            PipelineMain.runWithGracefulShutdown(() -> {
                try {
                    Files.createFile(directory.resolve("ready"));
                    while (!stopped.get()) Thread.sleep(10);
                    // Simulate draining an in-flight operation before giving up the lease.
                    Thread.sleep(250);
                } finally {
                    journal.release(lease);
                }
            }, () -> stopped.set(true));
        }
    }

    private static JdbcJournal.Settings settings(Path directory) {
        var settings = new JdbcJournal.Settings();
        settings.driver = "org.h2.Driver";
        settings.url = "jdbc:h2:file:" + directory.resolve("journal") + ";WRITE_DELAY=0";
        settings.pipelineId = "graceful-shutdown";
        return settings;
    }
}

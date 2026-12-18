package io.github.rivomesh.platform;

import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DecodeProgressSampleTest {
    @Test void simultaneousReadsAndShortRefreshShareOneProbe() throws Exception {
        var cache = new DecodeProgressSample();
        var count = new AtomicInteger();
        var gate = new CountDownLatch(1);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Callable<Map<String,Object>> probe = () -> {
                count.incrementAndGet();
                assertTrue(gate.await(1, TimeUnit.SECONDS));
                return Map.of("sent","100");
            };
            var first = workers.submit(() -> cache.read(workers,probe));
            var second = workers.submit(() -> cache.read(workers,probe));
            gate.countDown();
            assertEquals(Map.of("sent","100"),first.get());
            assertEquals(first.get(),second.get());
            assertEquals(first.get(),cache.read(workers,probe));
            assertEquals(1,count.get());
            new DecodeProgressSample().read(workers,probe);
            assertEquals(2,count.get());
            Thread.sleep(2050);
            cache.read(workers,probe);
            assertEquals(3,count.get());
        }
    }

    @Test void timeoutKeepsProbeAndFailuresDoNotPoisonLaterReads() throws Exception {
        var cache = new DecodeProgressSample();
        var late = new CompletableFuture<Runnable>();
        var unavailable = Map.of("unavailable",true);
        assertEquals(unavailable,cache.read(late::complete,()->Map.of("sent","101")));
        late.join().run();
        assertEquals(Map.of("sent","101"),cache.read(Runnable::run,()->fail("duplicate")));
        var retry = new DecodeProgressSample();
        assertEquals(unavailable,retry.read(r->{throw new RejectedExecutionException();},Map::of));
        assertEquals(unavailable,retry.read(Runnable::run,()->{throw new SQLException();}));
        assertThrows(SecurityException.class,()->retry.read(Runnable::run,()->{throw new SecurityException();}));
        assertEquals(Map.of("sent","102"),retry.read(Runnable::run,()->Map.of("sent","102")));
    }
}

package io.github.rivomesh.platform;

import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.util.UUID;

/** Numeric JVM observations only. Managed children send them over their existing private output pipe. */
public final class JvmTelemetry {
    static final String WORKER_SAMPLING = "rivomesh.worker.jvmTelemetry";
    static final String SAMPLE_PREFIX = "RIVOMESH_JVM_SAMPLE_1 ";
    private static final String EPOCH = UUID.randomUUID().toString();
    private static final int SAMPLE_VALUES = 6;

    public record Sample(Instant observedAt, String epoch, long heapUsed, long heapMax,
                         long threads, long gcMillis, long cpuNanos, long uptimeMillis) {}

    private JvmTelemetry() {}

    static Sample sample() {
        var heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        long gcMillis = ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(bean -> bean.getCollectionTime()).filter(value -> value >= 0).reduce(Long::sum).orElse(-1);
        long cpu = ManagementFactory.getOperatingSystemMXBean() instanceof OperatingSystemMXBean process
                ? process.getProcessCpuTime() : -1;
        return new Sample(Instant.now(), EPOCH, heap.getUsed(), heap.getMax(),
                ManagementFactory.getThreadMXBean().getThreadCount(), gcMillis, cpu,
                ManagementFactory.getRuntimeMXBean().getUptime());
    }

    public static void startManagedWorkerSampler() {
        if (!Boolean.getBoolean(WORKER_SAMPLING)) return;
        Thread.ofPlatform().daemon().name("rivomesh-worker-jvm-sampler").start(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    Sample sample = sample();
                    System.out.println(SAMPLE_PREFIX + sample.heapUsed() + " " + sample.heapMax() + " "
                            + sample.threads() + " " + sample.gcMillis() + " " + sample.cpuNanos() + " " + sample.uptimeMillis());
                    Thread.sleep(15_000);
                }
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException unavailable) {
                // Sampling is independent of the task.
            }
        });
    }

    static Sample read(String message, Instant receivedAt, String epoch) {
        if (!message.startsWith(SAMPLE_PREFIX)) return null;
        String[] fields = message.substring(SAMPLE_PREFIX.length()).split(" ", -1);
        if (fields.length != SAMPLE_VALUES) return null;
        long[] values = new long[SAMPLE_VALUES];
        try {
            for (int i = 0; i < fields.length; i++) {
                if (!fields[i].matches("-1|[0-9]{1,19}")) return null;
                values[i] = Long.parseLong(fields[i]);
            }
        } catch (NumberFormatException overflow) {
            return null;
        }
        if (values[0] < 0 || values[2] < 1 || values[5] < 0) return null;
        return new Sample(receivedAt, epoch, values[0], values[1], values[2], values[3], values[4], values[5]);
    }
}

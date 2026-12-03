package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Routes complete transactions to fixed partitions and restores each partition's native publication receipt. */
final class RabbitSuperStreamMessagePublisher implements ConfirmedPublisher {
    private static final String PROFILE = "RABBIT_SUPER_STREAM_V1:";
    private static final long TOPOLOGY_INTERVAL = Duration.ofSeconds(5).toNanos();
    private final RabbitStreamIngress.Settings settings;
    private final List<String> names;
    private final List<RabbitStreamMessagePublisher> partitions = new ArrayList<>();
    private long checkedAt;

    RabbitSuperStreamMessagePublisher(PipelineConfig.Target target, String binding) throws Exception {
        settings = RabbitStreamMessagePublisher.settings(target.url, target.username, target.password,
                target.messaging.stream, target.messaging.maxMessageBytes);
        names = verifyTopology(settings, target.messaging.superStreamPartitions);
        checkedAt = System.nanoTime();
        try {
            for (String name : names)
                partitions.add(new RabbitStreamMessagePublisher(settings.forStream(name), binding,
                        target.messaging.requestTimeoutMillis));
        } catch (Exception failure) {
            try { close(); } catch (Exception closing) { failure.addSuppressed(closing); }
            throw failure;
        }
    }

    static List<String> verifyTopology(RabbitStreamIngress.Settings settings, int partitionCount) throws Exception {
        var names = RabbitStreamIngress.partitionNames(settings.stream(), partitionCount);
        verifyTopology(settings, names);
        return names;
    }

    private static void verifyTopology(RabbitStreamIngress.Settings settings, List<String> names) throws Exception {
        try { RabbitStreamIngress.verifyPartitions(settings, names); }
        catch (RabbitStreamIngress.Failure failure) { throw RabbitStreamMessagePublisher.translated(failure); }
    }

    @Override public void prepare(Set<String> destinations) throws Exception {
        checkTopology();
        for (var partition : partitions) partition.prepare(destinations);
    }

    @Override public void require(Set<String> destinations) throws Exception {
        checkTopology();
        for (var partition : partitions) partition.require(destinations);
    }

    private void checkTopology() throws Exception {
        if (System.nanoTime() - checkedAt < TOPOLOGY_INTERVAL) return;
        verifyTopology(settings, names);
        checkedAt = System.nanoTime();
    }

    @Override public boolean requiresProgress() { return true; }

    @Override public void resumeProgress(String recorded) {
        if (recorded == null) return;
        if (!recorded.startsWith(PROFILE)) throw invalidReceipt();
        var receipts = Codec.decode(recorded.substring(PROFILE.length()), String[].class);
        if (receipts == null || receipts.length != names.size()) throw invalidReceipt();
        for (int index = 0; index < names.size(); index++) partitions.get(index).resumeProgress(receipts[index]);
    }

    private static IllegalStateException invalidReceipt() {
        return new IllegalStateException("RABBIT_SUPER_STREAM_TARGET_RECEIPT_INVALID");
    }

    @Override public String confirmedProgress() {
        var receipts = partitions.stream().map(RabbitStreamMessagePublisher::confirmedProgress).toList();
        return PROFILE + Codec.encode(receipts);
    }

    @Override public void publish(List<Message> messages) throws Exception {
        checkTopology();
        var batches = names.stream().map(name -> new ArrayList<Message>()).toList();
        for (var message : messages) {
            var event = Codec.decode(new String(message.body, StandardCharsets.UTF_8), MessageEvent.class);
            if ("SCHEMA".equals(event.kind)) {
                for (var batch : batches) batch.add(message);
            } else {
                if (event.transactionId == null || event.transactionId.isBlank())
                    throw new IllegalStateException("RABBIT_SUPER_STREAM_TRANSACTION_KEY_REQUIRED");
                int partition = partitionIndex(event.transactionId, names.size());
                batches.get(partition).add(message);
            }
        }
        for (int index = 0; index < names.size(); index++) partitions.get(index).publish(batches.get(index));
    }

    static int partitionIndex(String transaction, int count) {
        long hash = Long.parseLong(Codec.sha256(transaction).substring(0, 8), 16);
        return (int) (hash % count);
    }

    @Override public void close() throws Exception { RabbitSuperStreamCdcSource.closeAll(partitions); }
}

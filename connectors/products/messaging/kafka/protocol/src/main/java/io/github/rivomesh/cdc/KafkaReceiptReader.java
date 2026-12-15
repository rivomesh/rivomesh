package io.github.rivomesh.cdc;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Reads exact broker positions without joining or committing a consumer group. */
final class KafkaReceiptReader implements AutoCloseable {
    private final KafkaConsumer<String, byte[]> consumer;

    KafkaReceiptReader(KafkaMessagePublisher.Settings target) throws Exception {
        var settings = KafkaMessagePublisher.connectionProperties(target);
        settings.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        settings.setProperty("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        settings.setProperty("enable.auto.commit", "false");
        settings.setProperty("allow.auto.create.topics", "false");
        settings.setProperty("auto.offset.reset", "none");
        settings.setProperty("max.poll.records", "4");
        String fetchLimit = Integer.toString(target.maxMessageBytes() + 4096);
        settings.setProperty("fetch.max.bytes", fetchLimit);
        settings.setProperty("max.partition.fetch.bytes", fetchLimit);
        consumer = new KafkaConsumer<>(settings);
    }

    Map<TopicPartition, ConsumerRecord<String, byte[]>> read(Map<TopicPartition, Long> offsets, long deadline) throws Exception {
        consumer.assign(offsets.keySet());
        consumer.resume(offsets.keySet());
        offsets.forEach(consumer::seek);
        var result = new HashMap<TopicPartition, ConsumerRecord<String, byte[]>>();
        var outstanding = new HashMap<>(offsets);
        while (!outstanding.isEmpty()) {
            var batch = consumer.poll(Duration.ofMillis(Math.min(150, remainingMillis(deadline))));
            for (var partition : batch.partitions()) {
                Long offset = outstanding.remove(partition);
                if (offset == null) continue;
                var record = batch.records(partition).getFirst();
                if (record.offset() == offset) result.put(partition, record);
                consumer.pause(java.util.Set.of(partition));
            }
        }
        return result;
    }

    static long remainingMillis(long deadline) throws TimeoutException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) throw new TimeoutException("KAFKA_RECEIPT_READ_PENDING");
        return Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining));
    }

    @Override public void close() { consumer.close(Duration.ofMillis(200)); }
}

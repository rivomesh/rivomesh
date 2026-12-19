package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageBrowse;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** A single partition snapshot. No subscription, group identity or offset commit. */
public final class KafkaWorkspaceReader implements MessageBrowse {
    private final KafkaMessagePublisher.Settings settings;

    public KafkaWorkspaceReader(KafkaMessagePublisher.Settings settings) { this.settings = settings; }

    @Override public List<Item> read(Cursor cursor, Guard guard) throws Exception {
        var access = guard.require(cursor);
        if (!cursor.topic().equals(settings.topic()) || !cursor.position().matches("0|[1-9][0-9]{0,18}"))
            throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        long offset = Long.parseLong(cursor.position());
        var partition = new TopicPartition(cursor.topic(), cursor.partition());
        var properties = KafkaMessagePublisher.connectionProperties(settings);
        properties.remove("group.id");
        properties.put("enable.auto.commit","false");
        properties.put("allow.auto.create.topics","false");
        properties.put("isolation.level","read_committed");
        properties.put("auto.offset.reset","none");
        properties.put("max.poll.records",Integer.toString(cursor.limit()));
        properties.put("fetch.max.bytes","262144");
        properties.put("max.partition.fetch.bytes","262144");
        var consumer = new KafkaConsumer<>(properties,new ByteArrayDeserializer(),new ByteArrayDeserializer());
        var rows = new ArrayList<Item>();
        try {
            consumer.assign(List.of(partition));
            consumer.seek(partition,offset);
            var batch = consumer.poll(Duration.ofSeconds(5));
            for (var record : batch.records(partition))
                rows.add(Item.project(Long.toString(record.offset()),record.timestamp(),record.value(),access));
        } finally {
            consumer.close(Duration.ofMillis(250));
        }
        if (guard.require(cursor) != access) throw new SecurityException("FORBIDDEN");
        return List.copyOf(rows);
    }
}

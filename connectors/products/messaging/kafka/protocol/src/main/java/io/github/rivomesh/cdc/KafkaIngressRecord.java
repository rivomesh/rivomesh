package io.github.rivomesh.cdc;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.record.TimestampType;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

record KafkaIngressRecord(String cluster, String topicId, String topic, int partition, long offset, Long timestamp,
                          byte[] key, byte[] value, List<Header> headers) {
    static final String DATABASE = "kafka";
    static final String TABLE = "messages";
    private static final String TABLE_ID = TableSchema.identity(DATABASE, "", TABLE);

    record WireHeader(String key, String value) {}

    static TableSchema table() {
        var table = new TableSchema();
        table.id = TABLE_ID;
        table.database = DATABASE;
        table.name = TABLE;
        table.sourceEngine = "KAFKA";
        table.columns = List.of(column("source_cluster_id", TableSchema.Type.STRING, false),
                column("source_topic_id", TableSchema.Type.STRING, false),
                column("source_topic", TableSchema.Type.STRING, false),
                column("source_partition", TableSchema.Type.INT64, false),
                column("source_offset", TableSchema.Type.INT64, false),
                column("message_timestamp_ms", TableSchema.Type.INT64, true),
                column("message_key", TableSchema.Type.BYTES, true),
                column("message_value", TableSchema.Type.BYTES, true),
                column("message_headers", TableSchema.Type.JSON, false));
        table.primaryKey = List.of("source_cluster_id", "source_topic_id", "source_partition", "source_offset");
        table.identityKey = table.primaryKey;
        table.validate();
        return table;
    }

    private static TableSchema.Column column(String name, TableSchema.Type type, boolean nullable) {
        var column = new TableSchema.Column();
        column.name = name;
        column.type = type;
        column.sourceType = type.name();
        column.nullable = nullable;
        return column;
    }

    static KafkaIngressRecord from(KafkaIngressTransport.Topic topic, ConsumerRecord<byte[], byte[]> record) {
        if (!topic.name().equals(record.topic())) throw new IllegalStateException("KAFKA_SOURCE_TOPIC_CHANGED");
        return new KafkaIngressRecord(topic.cluster(), topic.id(), topic.name(), record.partition(), record.offset(),
                record.timestampType() == TimestampType.NO_TIMESTAMP_TYPE ? null : record.timestamp(),
                record.key(), record.value(), List.of(record.headers().toArray()));
    }

    SourceTransaction transaction(String generation, KafkaSourcePosition position) {
        var transaction = new SourceTransaction();
        transaction.id = position.transactionId(partition, offset);
        transaction.streamGeneration = generation;
        transaction.position = position.encode();
        var event = new Change();
        event.eventId = transaction.id + "/0";
        event.tableId = TABLE_ID;
        event.operation = Change.Operation.INSERT;
        event.after = List.of(Cell.value(cluster), Cell.value(topicId), Cell.value(topic),
                Cell.value(Integer.toString(partition)), Cell.value(Long.toString(offset)),
                Cell.value(timestamp == null ? null : Long.toString(timestamp)),
                Cell.value(base64(key)), Cell.value(base64(value)),
                Cell.value(Codec.encode(headers.stream().map(h -> new WireHeader(h.key(), base64(h.value()))).toList())));
        transaction.changes.add(event);
        return transaction;
    }

    static KafkaIngressRecord from(SourceTransaction transaction) {
        if (transaction.kind != SourceTransaction.Kind.DATA || transaction.changes.size() != 1)
            throw new IllegalArgumentException("KAFKA_RAW_RECORD_REQUIRED");
        var change = transaction.changes.getFirst();
        if (!TABLE_ID.equals(change.tableId) || change.schemaVersion != 1 || change.operation != Change.Operation.INSERT
                || change.after == null || change.after.size() != 9 || change.after.stream().anyMatch(c -> !c.present))
            throw new IllegalArgumentException("KAFKA_RAW_RECORD_REQUIRED");
        List<Cell> row = change.after;
        List<Header> headers = new ArrayList<>();
        for (WireHeader header : Codec.decode(row.get(8).value, WireHeader[].class))
            headers.add(new RecordHeader(header.key(), binary(header.value())));
        return new KafkaIngressRecord(row.get(0).value, row.get(1).value, row.get(2).value,
                Integer.parseInt(row.get(3).value), Long.parseLong(row.get(4).value),
                row.get(5).value == null ? null : Long.valueOf(row.get(5).value),
                binary(row.get(6).value), binary(row.get(7).value), headers);
    }

    private static String base64(byte[] bytes) {
        return bytes == null ? null : Base64.getEncoder().encodeToString(bytes);
    }

    private static byte[] binary(String value) {
        return value == null ? null : Base64.getDecoder().decode(value);
    }
}

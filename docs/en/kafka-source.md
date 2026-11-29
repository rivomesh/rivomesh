# Kafka source

[中文](../zh-CN/kafka-source.md)

Use a Kafka source to relay original messages to another Kafka topic, land them as PostgreSQL rows, or deliver to both. The verified profile uses Kafka 3.9.2 with two partitions and PostgreSQL 17.12 on local Docker. Validate your Kafka version, cluster topology, authentication and resource limits before production migration.

## Set up a task

1. Create the input topic and choose a consumer group dedicated to this task. Use `cleanup.policy=delete` and `unclean.leader.election.enable=false`. Keep all required offsets under Kafka retention during a backlog or an outage.
2. In **Connections**, set up Kafka with the **Source** role. Enter the main address as `kafka://host:port` and add optional bootstrap addresses as `host:port`. Configure the security protocol, SASL mechanism and credentials on the connection. With SSL, the optional PEM trust file path must exist on the executor. **Test connection** verifies broker access. The topic picker lists topics visible to the same connection credentials.
3. Create an incremental task. Select a topic, group and initial offset mode. **Earliest** starts at the first retained offset in each partition. **Latest** starts after the last committed record visible when the task starts. The task saves that initial boundary and reuses its own durable position on restart.
4. For PostgreSQL, choose the destination schema for `messages` and the separate management schema for receipts. Let the task create the business table or provide a table matching the projected shape and primary key. For Kafka, precreate a different destination topic with the same number of partitions. Select that topic and disable automatic creation.
5. Run **Check** on the worker and then start the task. The source principal needs topic Describe, DescribeConfigs and Read permissions and access to its consumer group for offset inspection and commits. The Kafka relay principal needs Describe and Produce on the destination topic and the permissions required by the broker for an idempotent producer.

For a standalone CLI task, use the equivalent configuration below. The console exports connection references with the endpoint and credentials on the connection.

```yaml
formatVersion: 1
pipelineId: kafka-orders
source:
  type: KAFKA
  clusterId: orders-event-stream
  kafka:
    bootstrapServers: [kafka:9092]
    topic: orders
    groupId: rivomesh-orders
    start: EARLIEST
databases: [kafka]
journal:
  mode: LOCAL
  path: data/kafka-orders
targets:
  - id: warehouse
    product: POSTGRESQL
    url: jdbc:postgresql://postgres:5432/warehouse
    username: rivomesh
    password: "${POSTGRES_PASSWORD}"
    metadataSchema: rivomesh_journal
    syncMode: INCREMENTAL_ONLY
    mappings: {kafka: landing}
  - id: relay
    product: KAFKA
    url: kafka://kafka:9092
    syncMode: INCREMENTAL_ONLY
    mappings: {kafka: relay}
    messaging:
      topic: orders-relay
      autoCreate: false
```

## Record format and delivery

| Field | PostgreSQL column type | Content |
| --- | --- | --- |
| `source_cluster_id`, `source_topic_id`, `source_topic` | TEXT | Broker cluster identifier, topic UUID and topic name |
| `source_partition`, `source_offset` | BIGINT | Original partition and zero-based offset |
| `message_timestamp_ms` | BIGINT | Broker record timestamp in milliseconds, when available |
| `message_key`, `message_value` | BYTEA | Original bytes. A null value stays SQL NULL, including Kafka tombstones. |
| `message_headers` | JSONB | An ordered array of header keys and Base64 values, including duplicates and null values |

The PostgreSQL business key is `(source_cluster_id, source_topic_id, source_partition, source_offset)`. The journal and destination transaction receipt prevent a committed task sequence from adding the row again. Kafka relay uses the original partition, binary key and value, and ordered headers. It passes through a known timestamp to the destination broker. The destination topic's timestamp policy determines what the broker stores.

Kafka relay is at-least-once. If Kafka accepted a publish before the worker could store its receipt, a recovered worker can publish the same record again. The relay writes the original payload and headers. If downstream processing requires deduplication, include an application-level event ID in the original record. The PostgreSQL sink does its own checkpointing independently of the Kafka relay.

## Recovery

- Broker offsets advance only after the worker durably journals the corresponding records. A failed capture callback leaves its records available for replay. If the journal is ahead of the broker offsets on restart, resume capture from the journal and reconcile the group offsets.
- If PostgreSQL is unavailable, source capture and the relay can continue while the journal has capacity. Restore the original PostgreSQL destination and resume pending records from its receipt. Keep the original journal across worker replacement.
- `KAFKA_SOURCE_DURABLE_OFFSET_OUTSIDE_RETENTION` indicates that a required offset is outside the retained range. Retain the original journal and restore the missing source data from an authorized recovery copy or plan a new task with a reviewed boundary.
- `KAFKA_SOURCE_GROUP_OR_OFFSET_CHANGED` indicates that the broker group has incompatible offsets or receipt metadata. Review ownership of the group and its offsets before retrying. Use a dedicated group per task and avoid resetting it manually.
- `KAFKA_SOURCE_TOPIC_OR_PARTITIONS_CHANGED` requires review of the broker cluster, topic UUID and partitions before restarting. Topic replacement, partition expansion and an alias that resolves to the source topic are rejected. Pause and plan an independent task for a different topic or partition set. Reserve topic lifecycle operations to administrators while a task is running.

The native fixture covers retained two-partition records, delayed Kafka confirmation, callback failure and replay, binary relay and SQL landing, broker restart, and worker takeover with the original journal on the same Docker host. Broker leader changes across physical hosts and separate storage failure domains require additional verification. [Native fixture](../../tests/kafka-ingress-run.py)

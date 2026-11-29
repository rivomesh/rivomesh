# NATS JetStream source

[中文](../zh-CN/nats-jetstream-source.md)

This profile reads one existing file-backed JetStream stream with Limits retention into PostgreSQL, Kafka, or both. Rivomesh creates a generation-specific durable pull consumer with explicit acknowledgements. Retain the stream during a migration and size its retention for the largest expected capture backlog. This profile consumes the whole stream in stream-sequence order. Subject filters, mirrors, sources, memory streams, and other retention modes need separate qualification.

## Configure and run

Select the **Source** role on a saved NATS JetStream connection and enter its endpoint and authentication details. The stream picker reads the streams visible to that identity. The task configures the stream, a durable consumer prefix and the starting position.

Use the standalone command line with the source block below. Enter a token in `source.password` when the connection has no username, or set both username and password for NATS user authentication. Use `tls://` with the executor JVM's trusted certificates when qualified for your environment. The fixture uses token authentication with the `nats://` endpoint.

```yaml
source:
  type: NATS_JETSTREAM
  clusterId: orders-jetstream
  password: "${NATS_TOKEN}"
  natsJetStream:
    url: nats://nats:4222
    stream: ORDERS
    durable: rivomesh-orders
    start: EARLIEST
databases: [jetstream]
```

Use `EARLIEST` to start at the first retained sequence or `LATEST` to start after the last sequence visible when the task is initialized. The task records the selected boundary before it creates its durable consumer. Additional bootstrap addresses belong in `source.natsJetStream.endpoints` and use the same scheme and authentication.

Give the source identity permission to read JetStream stream and consumer information, create its own durable consumer, read a retained message by sequence, pull messages and acknowledge deliveries. Configure the PostgreSQL destination for `INCREMENTAL_ONLY`. Map `jetstream` to the business schema and configure a different schema for receipts.

For Kafka, select `INCREMENTAL_ONLY`, configure a dedicated single-partition topic, and map `jetstream` to the event namespace. Disable broker-side automatic topic creation. Grant Rivomesh permission to explicitly create the topic or provision it with the Kafka destination policy and grant write access. Kafka receives RivoMesh V1 envelopes including `BEGIN`, `ROW`, and `COMMIT`. Row events retain the original sequence, subject, Base64 payload, and headers. Consumers deduplicate by `rivomesh_event_id` and use `COMMIT` to identify a complete transaction. An acknowledgement timeout can cause duplicate delivery. The two destinations recover their own checkpoints.

## Data and recovery

The database table stores the source ID, stream name, physical stream creation timestamp, native stream sequence, subject, message timestamp in milliseconds, binary payload, and a JSONB map of headers. A repeated header retains its list of values. The first four columns form the primary key.

JetStream acknowledgements follow durable journaling. If journaling fails, the durable pull consumer redelivers after its acknowledgement wait. If the journal already contains the entry, replay can confirm the original stream sequence without another insert. Worker recovery checks the original stream and durable consumer metadata, the broker acknowledgement floor, and the last still-retained payload. [JetStream consumers](https://docs.nats.io/concepts/jetstream/consumers) · [JetStream retention](https://docs.nats.io/concepts/jetstream)

- `NATS_SOURCE_RETENTION_GAP` or `NATS_SOURCE_SEQUENCE_GAP` means at least one required sequence cannot be proven. Preserve the journal and inspect the original stream's retained sequence range before restarting.
- `NATS_SOURCE_STREAM_CHANGED` means the physical stream was replaced or a different stream answered the request. Restore the original stream or approve a new task and boundary.
- `NATS_SOURCE_CONSUMER_SEQUENCE_AHEAD` or `NATS_SOURCE_CONSUMER_IDENTITY_CHANGED` means the native consumer no longer matches the task generation and checkpoint. Keep its original durable metadata and have the recovery administrator review the position.

Run `python3 tests/nats-ingress-run.py --relay-kafka` to verify NATS 2.11.8 feeding PostgreSQL 17.12 and Kafka 3.9.2 simultaneously. The fixture publishes while both targets are down, kills the original Worker, restarts the broker and targets using the original volumes, and compares native rows and Kafka envelopes after a successor resumes the same journal. [Native fixture](../../tests/nats-ingress-run.py)

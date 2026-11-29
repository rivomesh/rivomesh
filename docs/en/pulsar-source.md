# Pulsar source

[中文](../zh-CN/pulsar-source.md)

This profile reads a persistent, non-partitioned Pulsar topic through a durable Exclusive subscription and lands original messages in PostgreSQL. It reads from the earliest retained message and maintains one subscription per task generation. The producer sends individual, unchunked messages. Partitioned topics, producer batching, Shared and Key_Shared subscriptions, and geo-replication need separate profiles.

## Set up the topic

- Create the persistent topic before starting the task. Set topic property `rivomesh.ingress.instance` to a lowercase UUID unique to this physical topic. Keep it with the original topic. Allocate a new UUID when provisioning a replacement.
- Configure the Pulsar namespace in one cluster, unlimited topic retention, zero message TTL and disabled inactive topic deletion. Select a backlog quota policy that keeps the pending records. The worker verifies the applied settings before capture.
- Give the worker permission to read the topic metadata, applied policies, the subscription cursor and the original ledger entry used for resume validation. Grant consume access and permission to create the task-scoped subscription. Let Rivomesh manage its cursor and avoid manual reset or deletion. [Pulsar administration](https://pulsar.apache.org/docs/4.0.x/admin-api-topics/) · [Pulsar subscriptions](https://pulsar.apache.org/docs/4.0.x/concepts-messaging/)

## Configure and run

In the console, enable **Source** on the saved Pulsar connection and enter its admin URL, cluster, optional token, listener name and CA path. Select the saved source in the task and enter the topic and a task-specific subscription prefix. The connection probe checks the configured admin cluster and active brokers. The task verifies topic policies and opens its own subscription.

Use the standalone CLI with the source block below. The optional Pulsar token belongs in `source.password`. Configure `pulsar+ssl://` and `https://` together. The optional `tlsTrustCertsFilePath` names an absolute path on the execution node. Use `listenerName` to select a broker listener. The source test uses a direct plaintext listener.

```yaml
source:
  type: PULSAR
  clusterId: orders-pulsar
  pulsar:
    url: pulsar://pulsar:6650
    adminUrl: http://pulsar:8080
    cluster: standalone
    topic: persistent://public/default/orders
    subscription: rivomesh-orders
databases: [pulsar]
```

Set the PostgreSQL target to `INCREMENTAL_ONLY` and map `pulsar` to the business schema. Keep a separate schema for management receipts. Run `check` and then `run` with the task file.

## Message fields and recovery

The target `messages` table uses `source_id`, `topic_instance`, `ledger_id` and `entry_id` as its primary key. It also stores the topic name, publish time and optional event time in milliseconds, raw key and value as BYTEA, and message properties as JSONB.

Rivomesh commits the raw record and its native ledger and entry IDs to the journal before sending an individual acknowledgement. The worker requests confirmation of each acknowledgement. On restart, it verifies the original topic and subscription generation, checks the broker cursor, and compares the retained source entry with the last durable record. A replay of an already journaled entry leaves the PostgreSQL row unchanged.

- `PULSAR_SOURCE_TOPIC_CHANGED` indicates that the physical topic marker changed. Restore the original topic or create a new task after reviewing the data boundary.
- `PULSAR_SOURCE_SUBSCRIPTION_POSITION_CHANGED` or `PULSAR_SOURCE_SUBSCRIPTION_IDENTITY_CHANGED` indicates that the broker cursor or subscription ownership no longer agrees with the journal. Keep the journal and review subscription metadata before retrying.
- `PULSAR_SOURCE_RETAINED_MESSAGE_REQUIRED` or `PULSAR_SOURCE_RETAINED_CONTENT_CHANGED` indicates that the original ledger entry is absent or differs. Restore retained history or approve a new start boundary.
- `PULSAR_SOURCE_NON_BATCHED_MESSAGE_REQUIRED` pauses capture if the worker sees a batched or unsupported message. Keep the original subscription and review the unsupported producer profile.

[Native verification fixture](../../tests/pulsar-ingress-run.py)

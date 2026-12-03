# RocketMQ source

[中文](../zh-CN/rocketmq-source.md)

The RocketMQ source reads one existing single-queue topic on a standalone Broker. It can land original messages in PostgreSQL and deliver Rivomesh transaction envelopes to Kafka. Native Docker acceptance covers RocketMQ 5.5.0 and PostgreSQL 17.12. It uses native synchronous Pull and consumes the queue in order. The Broker must use synchronous disk flush, disable automatic topic creation, and keep the original retained history. Preserve at least the first retained record observed when the task initializes, which pins the queue's physical identity. The topic needs at least one record before startup.

## Configure and run

Use the NameServer URL, cluster, Broker name, topic and a task-specific consumer group prefix. Rivomesh derives the native group from the prefix and task generation. The standalone profile uses RocketMQ Remoting TCP and accepts either unauthenticated connections or ACL 2.0 signatures. TLS, Controller failover and multiple queues require separate qualification.

In Connections, enable the **Source** role and set the NameServer, alternate addresses, cluster and Broker. With ACL 2.0, enter the source AccessKey and SecretKey together. The connection probe verifies the Broker and synchronous disk profile. The task holds the topic, group prefix and initial mode. For CLI tasks, use `source.username` and supply `source.password` from the environment.

Ask the Broker administrator to enable ACL 2.0 authentication and authorization. The account needs to read Broker configuration, pull from the source topic, create the task's consumer group, and read and update its offsets. The isolated acceptance test uses a fixture administrator. For `ROCKETMQ_SOURCE_ACCESS_REJECTED`, check both credentials and permissions. After changing a credential, bind the existing task to the new connection revision to keep its group and offset. [RocketMQ ACL 2.0](https://rocketmq.apache.org/docs/bestPractice/06access/)

```yaml
source:
  type: ROCKETMQ
  clusterId: orders-rocketmq
  rocketmq:
    url: rocketmq://rocketnamesrv:9876
    cluster: DefaultCluster
    broker: broker-a
    topic: orders
    groupId: rivomesh-orders
    start: EARLIEST
databases: [rocketmq]
```

Use `EARLIEST` to read the first retained message or `LATEST` to start at the queue head observed at initialization. Put alternate NameServer addresses in `source.rocketmq.endpoints`. Configure PostgreSQL as `INCREMENTAL_ONLY`, map `rocketmq` to a business schema, and configure a separate management schema. To relay to Kafka, select an incremental Kafka destination, map `rocketmq` to its destination namespace and configure a dedicated topic. Kafka receives the event ID, original body, queue offset and properties inside the Rivomesh transaction envelopes. Use the task file with `check` and `run`.

## Data and recovery

PostgreSQL stores the logical source ID, native Broker and topic, pinned record hash, queue and CommitLog offsets, original Message ID, timestamps, keys, tags, binary body and JSON properties. The first four identity fields and queue offset identify each record. Mutable transport hints such as the current minimum and maximum offset are excluded.

Rivomesh durably stages each message before sending a native update of the group's next offset. It reads the committed offset back from the Broker without allowing the client to synthesize a zero value for an unknown group. On restart, it compares the original anchor and last captured record against the retained CommitLog and uses the journal's position to reconcile an older Broker offset. An ahead offset or changed retained content stops the task. [RocketMQ consumer types](https://rocketmq.apache.org/docs/featureBehavior/06consumertype/)

- `ROCKETMQ_SOURCE_RETENTION_GAP` or `ROCKETMQ_SOURCE_ANCHOR_CHANGED` indicates that retained history or the original queue changed. Preserve the journal and inspect the native ranges and CommitLog before recovery.
- `ROCKETMQ_SOURCE_BROKER_OFFSET_CHANGED` indicates that the Broker's group position cannot be reconciled with the task. Check group use and avoid changing its offset manually.
- `ROCKETMQ_SOURCE_STANDALONE_BROKER_REQUIRED` or `ROCKETMQ_SOURCE_SINGLE_QUEUE_REQUIRED` indicates that the native route is outside this profile.

Run `python3 tests/rocketmq-ingress-run.py --acl2 --relay-kafka --artifact /path/to/rivomesh.jar` to verify credential rejection, masked exports, acknowledgement after journaling and same-store restarts. [Native fixture](../../tests/rocketmq-ingress-run.py)

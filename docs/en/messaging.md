# Messaging targets: configuration, consumption and recovery

中文：[消息目标](../zh-CN/messaging.md). Example: [messaging-v1.yml](../../config/messaging-v1.yml). Source/journal operations: [manual](pipeline.md).

## Choose a CA for a broker connection

In Connections, add or edit a connection, enable the source or destination role and enter a TLS endpoint. For Kafka select SSL or SASL_SSL. Choose a CA file and version or upload one, insert the reference, then save and test the connection. Select the saved connection in the task. Each role pins a version independently. Uploading a new version leaves existing pins unchanged. Re-enter credentials when changing trust.

Kafka, Pulsar (`pulsar+ssl://`), RabbitMQ (`amqps://`, `rabbitmq-stream+tls://`), NATS JetStream (`tls://`), EMQX (`mqtts://`), ActiveMQ Classic (`activemqs://`), Artemis (`artemiss://`), Redis Streams (`rediss://`), IBM MQ (`ibmmqs://`).

Use `rivomesh://files/<UUID>@<version>` for server trust only. Do not upload client private keys.

## Implemented scope

Each supported message destination has its own delivery thread, publication and snapshot checkpoint, and error generation. The current profiles cover Kafka, Pulsar, RabbitMQ, RocketMQ, ActiveMQ Classic, Artemis, Redis Streams and NATS JetStream. They can run alongside SQL destinations. A stalled destination leaves other delivery threads running. All subscriptions govern journal retention.

The contract is **confirmed at-least-once publication**. The broker and journal database do not share a transaction. Lost confirmations, or a crash between confirmation and receipt persistence, can cause duplicates. Retries retain event IDs and content; consumers must deduplicate durably. A publisher checkpoint means broker confirmation, not completion of downstream business processing or readiness for cutover.

PostgreSQL 17.12 and Oracle Free 23.26.4.0.0 now pass snapshot, native transactions and source-checkpoint restart against all eight documented broker products. The fixtures confirm native positions and raw serialized bytes across storage-preserving broker failures. The defaults and registered fault domains vary by product. [PostgreSQL milestone](../verification/README.md#postgresql-source-milestone-and-native-wal-loss-boundaries) · [Oracle checkpoints](oracle-source.md)

### Routing and ordering

Kafka (2–32 partitions), Pulsar (2–30 partitions) and RocketMQ (2–24 queues) default to transaction ID or snapshot ID routing. Select **Route by row key** or set `messaging.routeByKey: true` to route snapshots and subsequent rows by the same table-qualified identity. Updates use the new key and deletes use the old key. A key change can move the row. This option does not accept arbitrary column expressions.

Schema is broadcast. In row-key mode BEGIN, COMMIT and snapshot boundaries also reach every partition. Deduplicate copies and retries by event ID. A local COMMIT does not prove all rows arrived. Assemble across workers using transaction ID, ordinal and expected counts before applying an atomic change. Order is per partition at publication, not completion order across concurrent workers. Change routing only at a reconciled cut with a fresh generation.

### Local multi-container recovery profiles

Each row links the native broker election or promotion and the corresponding resource, receipt or consumer checks. The gap tests interrupt journal persistence after broker confirmation and inspect the exact retry. An approved transaction skip keeps the preceding business receipt and advances only the selected subscription's logical cut. Consumers record the event ID with the business change, then acknowledge the delivery or commit their offset. [Non-Kafka notice evidence](../verification/README.md#native-non-kafka-destination-gap-notices) · [Native skip evidence](../verification/README.md#native-message-transaction-skip)

| Target | Local topology and recovery evidence |
| --- | --- |
| Kafka | KRaft election, in-sync replica fencing, original partition and consumer-group offsets. The replicated gap Topic verifies the exact retained notice and rejects a replacement UUID. [Quorum and offsets](../verification/README.md#replicated-kafka-publication-and-offsets) · [Gap replay](../verification/README.md#native-message-transaction-skip) |
| Pulsar | Two brokers, BookKeeper quorum and ZooKeeper election. The retained ledger entry and original delivery bytes survive recovery. An empty replacement Topic is refused. [Native receipts and deduplication](../verification/README.md#pulsar-original-topic-and-native-receipt-verification) · [Internal TLS](../verification/README.md#pulsar-authenticated-internal-links) |
| RabbitMQ | Three-member quorum queues and an optional three-member receipt stream. Loss of a majority holds the receipt while SQL continues. Original-volume recovery resumes the Worker and verifies AMQP redelivery and ACK. Lost queues and empty replacement streams are refused. [Cluster recovery](../verification/README.md#lg-04-local-message-cluster-acceptance) · [Receipt loss](../verification/README.md#rabbitmq-preceding-receipt-loss) |
| RocketMQ | Controller election and broker promotion with a synchronized-replica minimum. Topic loss holds the original receipt. A reopened group resumes from the committed offset. [Worker recovery](../verification/README.md#packaged-mysql-cdc-worker-with-rocketmq-controller-broker-recovery) · [Consumer settlement](../verification/README.md#artemis-and-rocketmq-native-gap-consumer-settlement) |
| ActiveMQ Classic | Shared KahaDB primary and backup with stable OpenWire and Jolokia entry. An exact retry and transacted consumer redelivery retain the same event ID. The publisher refuses ownership loss after purge and an older populated KahaDB backup. [KahaDB recovery](../verification/README.md#activemq-classic-shared-kahadb-failover) · [Resource loss](../verification/README.md#lg-04-local-message-cluster-acceptance) |
| ActiveMQ Artemis | Shared-store primary and backup with a stable Core entry. Queue loss after promotion preserves the preceding receipt. A non-destructive cursor rereads the acknowledged gap notice. [Shared store](../verification/README.md#artemis-shared-store-primary-and-backup) · [Lost queue](../verification/README.md#artemis-promoted-backup-queue-loss) · [Consumer settlement](../verification/README.md#artemis-and-rocketmq-native-gap-consumer-settlement) |
| Redis Streams | Promotion of the original AOF replica, two-copy confirmation and consumer pending-list recovery. Removal of the preceding native entry freezes publication. [Promotion and consumer group](../verification/README.md#redis-streams-promotion-and-pending-entry-recovery) · [Receipt loss](../verification/README.md#redis-streams-preceding-receipt-loss) |
| NATS JetStream | Three nodes with a replicated stream, native leader election and durable acknowledgement. The publisher refuses a missing or replaced stream or a missing saved entry. [Quorum and backlog](../verification/README.md#nats-jetstream-tls-and-quorum) · [Receipt loss](../verification/README.md#postgresql-to-jetstream-with-a-missing-confirmed-receipt) |

The console marks all eight targets **Verified** and shows the local multi-container scope. In the accepted profiles, consumers received the backlog after an original store returned or a replica with its original data took over. The two ActiveMQ shared-store processes use the same persisted directory. Redis promotion requires an operator or external failover manager. [Verification scope](../verification/README.md#lg-04-local-message-cluster-acceptance) · [Site acceptance](#site-acceptance)

## Configuration and UI

Select **RabbitMQ** and then **AMQP queues** or **Native Stream** in Connections and in the task wizard. Enable either or both roles on a saved connection and create separate connections if the roles require different accounts. For AMQP sources, configure the management API on the source role. The task still declares its queue or stream. The existing V1 YAML adapter IDs remain valid.

After enabling the roles in Connections, test the source and destination independently. All nine message targets have a **Test destination login** action. It uses the credentials for that role and records the executor and connection revision. The checks cover RocketMQ NameServer broker discovery, the Pulsar binary handshake, and ActiveMQ Classic OpenWire login. Redis Streams, NATS JetStream and Artemis also check service capabilities. The test creates no business topics, queues or consumer groups. Use task preflight to check the permissions and configuration of the selected resources.

A Kafka destination connection can save the security protocol, SASL mechanism, additional brokers and a CA PEM path for SSL or SASL_SSL. For local paths, mount the CA file at the same absolute path on the execution nodes. Select **Configure in the task** to keep the Kafka security settings of an existing task. When connection-level settings are enabled, tasks pinned to that revision use those settings. Topic and routing remain in the task. ActiveMQ connections accept the TLS schemes `activemqs://` for Classic and `artemiss://` for Artemis using the JVM trust store by default.

Choose a message product in the new task wizard, map each source database to a message namespace and add other SQL/message destinations. The UI provides topic/stream, Kafka security/SASL mechanism, Pulsar admin/cluster, RocketMQ prefix/cluster/broker/retention, token, replica count and size limit, masks credentials, and saves a stopped configuration. Import YAML for multiple endpoints or advanced deployment settings. Namespaces start with a letter and contain only letters, digits and underscores, up to 63 characters.

`url` and `messaging.endpoints` reject embedded credentials and query parameters. Use separate username/password fields or `messaging.token` for NATS. Passwords/tokens support `${ENV_NAME}` references and are excluded from events/status. Check opens connections and reads capabilities; it creates no business queues, streams or replication connection. Artemis uses a temporary non-durable management reply channel. Destination cards expose only product, mapping, consistency and consumer topic/stream names; connection URLs and credentials are excluded. A broker confirmation and the downstream consumer's business checkpoint are distinct.

| Setting | Meaning |
|---|---|
| `autoCreate` | Create resources before first publication. False requires pre-provisioning. Previously initialized missing resources are never recreated automatically |
| `replicas` | JetStream/Kafka replicas, Redis total copies (primary included), or the initial quorum queue member count; does not provision broker nodes |
| `maxMessageBytes` | Complete UTF-8 JSON envelope limit, default 1 MiB; broker limits also apply |
| `connectTimeoutMillis` / `requestTimeoutMillis` | Connection and confirmation/management timeout, 100–120000 ms |
| `endpoints` | Additional entrances to the same broker cluster, never independent replacement clusters |
| Kafka `topic` | Dedicated topic for this subscription; all mapped databases/tables share it |
| Kafka `securityProtocol` / `saslMechanism` | PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL; SASL supports PLAIN and SCRAM-SHA-256/512 |

For Rabbit's default `/` vhost use `amqp://host:5672` or `amqp://host:5672/%2f`. `amqp://host:5672/` selects an empty vhost name under the AMQP URI specification. Additional nodes must use the same scheme/vhost. `amqps://` and NATS `tls://` use JVM trust configuration by default. Username/password or token authentication is implemented; NKey/JWT files, certificate wizard and a complete TLS acceptance matrix remain pending.

## Resources and confirmation

Each namespace uses `namespace.__schema`, `namespace.__transactions` and `namespace.table`. Names containing routing syntax, excessive length, or a `__`/`_rm_` prefix use `_rm_` followed by SHA-256(table ID) for the table channel. The envelope/schema retain the original database/table names. Control channels are reserved.

Kafka writes all logical channels into `messaging.topic`, retaining the channel in the `rivomesh_channel` header. The default profile uses a dedicated single-partition topic, with acks=all, enable.idempotence=true and max.in.flight=1. This is not a native transactional Kafka producer; the same at-least-once contract applies. Replicas match configuration, min.insync.replicas is `replicas/2+1`, unclean election is disabled, retention.ms/bytes are -1 and cleanup.policy is delete. Plan consumer archival/retention; compaction must not silently evict history. Partition growth or policy changes require a plan. One partition has hardware throughput limits.

Every broker must disable `auto.create.topics.enable`; explicit first-time Admin creation remains available. Otherwise producer metadata refresh could recreate a deleted empty topic and conceal lost history. Preparation checks every broker and requires the relevant DescribeConfigs permission. Topics need Describe/DescribeConfigs/Write and initially Create. Existing replica/ISR/size/retention mismatches block rather than being overwritten. The stable Kafka clusterId is bound in the journal; reconnecting to another cluster raises `BROKER_IDENTITY_CHANGED`.

For replication factor 3, check the data partition's ISR separately from the KRaft controller quorum. The Rivomesh topic requires a minimum ISR of 2 and `acks=all`. Two of three controllers can still commit metadata while a particular topic has only one in-sync data replica. Use `kafka-topics.sh --bootstrap-server <broker>:9092 --describe --topic <topic>` to see the partition Leader and ISR, and `kafka-metadata-quorum.sh --bootstrap-server <broker>:9092 describe --status` for KRaft metadata. If the publication receipt is stalled with `KAFKA_RETRY` and too few replicas are in sync, restore original broker storage and wait for the partition ISR to recover. The staged source transaction keeps its original event IDs when retried. [Kafka KRaft guide](https://kafka.apache.org/39/operations/kraft/) · [Kafka 3.9.2 minimum ISR contract](https://kafka.apache.org/39/javadoc/constant-values.html#org.apache.kafka.common.config.TopicConfig.MIN_IN_SYNC_REPLICAS_DOC)

Stage event bytes and identifiers durably before committing a consumer group offset. Kafka commits the offset of the next record to read. Keep that offset separately from Rivomesh's publication receipt and use the event ID for replay deduplication. [Kafka consumer offset API](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

The [Kafka native fixture](../../tests/kafka-cluster-run.py) uses Apache Kafka 3.9.2, a one-partition RF3 topic, three KRaft voters and a broker-only node to isolate data ISR loss. It injects deterministic source transactions into the durable JDBC journal and uses the packaged Kafka transport and native consumer group commits. The fixture covers process failure with retained disk volumes. Live source CDC, TLS, controller-quorum loss, disk loss and workload capacity have separate acceptance scopes.

In the five-check Temurin 21 run, the partition elected a new leader after SIGKILL. With one replica in sync, Kafka still committed a metadata change while the publication receipt stayed at sequence 2. After the broker restarted, the publisher delivered the same retained transaction at sequence 3. The consumer reopened its offset at 7, staged six pending records, and committed 13. A fresh consumer then found no pending records and all 13 original event bodies remained readable.

#### Kafka partitioned publication

On Kafka 4.1.2, precreate a dedicated empty topic. Enter 2–32 partitions in the task wizard or set `messaging.kafkaPartitions` in YAML. RivoMesh records ownership through a `PUBLICATION_START` record and uses UUID-addressed Produce requests. The target account needs permission to read retained receipts. Keep write access exclusive to the target and preserve the original topic UUID and layout.

BEGIN, ROW and COMMIT use the transaction ID and share one physical partition. Snapshot records use their snapshot ID. SCHEMA reaches every partition. Original message keys and stable event IDs are preserved. Groups own their offsets and members share partition assignments. Consumers should recognize the ownership record and keep schemas available for their assigned partitions. Transactions can span several sends and there is no global order across partitions. Persist business results and event IDs before committing consumer offsets.

RivoMesh saves a confirmed offset and digest for each used partition. Restart checks the owner and the full cut. Changing the partition count or topic UUID, or losing a confirmed record, pauses the target. Keep the original topic and journal for cutover. Existing fixed-topic append, native Kafka relay and recovery notices use their single-partition profiles. [Protocol](https://kafka.apache.org/41/design/protocol/) · [Local acceptance](../sdd/016-downstream-message-consumption/acceptance.en.md)

#### Review the preceding Kafka receipts

When Kafka is paused on a complete incremental apply failure, pause the entire pipeline and use the target error generation.

```bash
java -jar rivomesh.jar review-kafka-recovery config.yml kafka 1
```

`PRECEDING_KAFKA_RECEIPTS_VERIFIED` reports the native offset and bytes digest of each mapped namespace's preceding `COMMIT` for the acknowledged sequence. The command reads at most the last 512 partition offsets with a group-less, read-committed consumer. It checks the bound cluster and the observed topic identity, rejects a moving partition view and rechecks the journal after the broker read. Missing evidence or a later visible `BEGIN`/`COMMIT` fails admission. The observed topic UUID describes this read. The journal's existing transport binding records the cluster only.

The result is recovery evidence for the preceding acknowledged transaction. A journal pause leaves any outstanding Kafka producer unconfirmed. A durable Kafka gap notice would require a separate, reviewed operation and broker fencing. This command leaves the original event, broker records, consumer offsets and journal acknowledgment in place. The focused native profile is `tests/kafka-cluster-run.py --only-recovery-review`.

In shared management, enable `cluster.recoveryReview` on Controllers and Agents running the same release. An administrator with access to the task and its assigned Agent can select **Review Kafka receipts** on a paused Kafka destination after pausing the entire task. The task history shows when the request completes. **View receipt** opens the verified offsets and digests. **Find receipt by request ID** works after the request leaves recent history or the Agent goes offline.

API clients send `POST /api/tasks/<task>/actions` with a stable `X-Request-ID` and a body such as `{"action":"REVIEW_KAFKA_RECEIPTS","expectedRevision":"<current task revision>","subscriptionId":"kafka","errorCount":1}`. HTTP 202 records admission for owner dispatch. Poll `GET /api/tasks/<task>/recovery-receipts/<request>` for the outcome. A successful receipt contains `kafkaReview`, including the observed epoch, error generation, sequence numbers and digests. `KAFKA_RECOVERY_PUBLICATION_UNCERTAIN` leaves the receipt without verified offsets. Use a new request ID and current revision for a fresh observation. A receipt describes its observation time and gives no approval to skip or replay the failed transaction.

Use `tests/kafka-cluster-run.py --only-managed-recovery-review` to exercise the packaged HTTP management flow against four KRaft brokers. The isolated fixture uses two loopback management entries with a shared H2 control store and checks replay through the second entry, lookup with the owner offline, partial-publication rejection and unchanged target progress.

#### Review a Kafka notice plan

An administrator can preview a failure notice for a pre-owned Kafka control topic. Set the optional `recoveryNotice` fields under the Kafka destination’s `messaging` configuration, and apply the configuration before reviewing the predecessor receipt.

```yaml
messaging:
  topic: sales.events
  recoveryNotice:
    controlTopic: rivomesh.sales.recovery
    clusterSha256: "<SHA-256 of KAFKA: followed by the native cluster ID>"
    topicId: "<Kafka topic UUID in its native string format>"
    reservationId: "<UUID for the pre-owned topic reservation>"
```

The control topic must differ from every configured Kafka business topic in the task. Management also checks logical destination conflicts across known bootstrap addresses. The planner verifies that the dedicated topic already exists in the original Kafka cluster, with one partition, at least three replicas, a majority minimum ISR, indefinite retention and automatic creation disabled. Publication stays blocked with `KAFKA_NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED` because logical endpoint claims cannot establish physical separation across every external or aliased destination.

Set `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1`, `unclean.leader.election.enable=false` and `remote.storage.enable=false` on the control topic. Use a `max.message.bytes` value from 2048 through 65536 and set `min.insync.replicas` to a majority of configured replicas. Set `auto.create.topics.enable=false` on all Brokers. The planner needs business-topic read access and access to Kafka topic and Broker configuration metadata.

Pause the entire task, run a new successful Kafka receipt review, and select **Review Kafka notice plan** inside its receipt. API clients can send `POST /api/tasks/<task>/kafka-notice-plan` with `{"expectedRevision":"<current task revision>","predecessorRequestId":"<successful review request ID>"}`. The owner rechecks the authenticated predecessor, task revision, administrator, original failure and Topic UUID. The response contains a deterministic plan digest and notice payload digest and always returns `executionAuthorized: false`. Generate a fresh receipt after a configuration or owner change, or when the original receipt predates the failure-content binding.

Use `tests/kafka-cluster-run.py --only-managed-notice-plan` to exercise the read-only plan through two management entries and a real Kafka cluster.

### Capture physical ownership for new business publications

Set `kafkaPhysicalOwnershipEvidence: true` in the managed owner Agent's startup configuration to observe new Kafka publications. The Agent checks the exact active shared configuration and the projected Worker file at launch. The Worker receives a signing key scoped to that configuration and owner directory. The first eligible COMMIT per configuration and journal generation records the physical Kafka Topic UUID, the confirmed offset and the exact payload digest. The publication checkpoint stages the proof. The successful subscription ACK and final proof commit in the same journal transaction.

On Linux and Docker, set the option at the root of the executing member's platform YAML and restart that member. For manual Kubernetes, edit the Agent ConfigMap's `platform.yml`, apply the manifest and roll out the Agent. With Helm, set `platform.kafkaPhysicalOwnershipEvidence=true` on the Agent release or on a combined shared-task release that runs Workers.

An enabled Worker checks the receipt tables and its SQL permissions before publication. With schema creation rights, it can provision missing receipt tables. If that check reports `KAFKA_PHYSICAL_JOURNAL_NOT_READY`, check the journal schema and the Worker's SELECT, INSERT and DELETE privileges on the pending receipt table and its SELECT and INSERT privileges on the history tables. MySQL receipt tables use InnoDB with utf8mb4_bin collation. PostgreSQL-protocol receipt tables use permanent ordinary tables. Leave the option disabled to keep using an ordinary journal without the receipt tables.

The shared control authority signs the issuing Agent's node, incarnation, lease epoch and lease time window. This proves the lease observed when the grant was issued. The journal stamps and signs the publication checkpoint and subscription ACK in UTC milliseconds. It compares only those two journal times, so clock differences between the control store, journal and Kafka cannot establish event order. If the journal clock goes backward between the writes, the business ACK still commits and that COMMIT remains unverified. A restart in the same configuration can preserve the original Agent witness on a pending receipt. Older physical receipts stay unchanged and lack the new member and time evidence. A newly observed COMMIT can supply the new evidence for the same configuration.

The Kafka business identity needs READ access to re-read the confirmed offsets. A WRITE-only identity continues to publish and ACK while its physical ownership remains unverified. The profile can read back up to 16 namespaces and retries an unavailable observation at most once every 30 seconds per Worker. The proof begins at its recorded ACK. Older writes and configurations remain unverified. No earlier evidence is backfilled and notice publication stays blocked.

Administrators can read exact retained evidence through either managed entry. With the task still paused, open a successful Kafka receipt review and choose **Check physical receipt**. API clients send `POST /api/tasks/<task>/kafka-physical-receipt` with `{"expectedRevision":"<current task revision>","predecessorRequestId":"<successful Kafka receipt review>"}`. The owner checks the current failure and verifies the saved signatures, exact preceding ACK and Kafka Topic identity. `VERIFIED` returns the receipt digest and its journal timestamps. `MISSING` includes older receipts that do not cover that exact ACK, unverified signatures and changed physical Topic identities. `UNREACHABLE` means an owner, journal or broker read could not complete. Refresh the predecessor review if the task or failure changes. This read provides no authorization to publish.

Native Kafka 3.9.2 testing uses TLS/SCRAM-SHA-512 and two Controller entries routed to the same Agent. A new Kafka Topic with the same name returns missing evidence. With Temurin 21, run `python3 tests/kafka-notice-writer-run.py --managed-physical-receipt <application-jar>` to exercise the retained receipt. [Native evidence](../verification/README.md#managed-signed-receipt-queries-with-a-native-kafka-broker)

The preview reports `catalogCoverage` for the managed task catalog. `VERIFIED_SINGLETON` covers one task, one configuration and one Kafka destination. For a bounded catalog with up to four tasks, eight total retained configuration versions and twelve Kafka routes, `VERIFIED_AT_REVIEW` checks the current physical Kafka cluster and Topic UUID of each business route. The check includes stopped tasks and retained versions offered by configuration history. The current owner reads broker metadata using each configuration on file. A physical match with the control topic returns `CONFLICT`, including when the task uses a different bootstrap alias.

When the catalog exceeds these limits, a broker or owner is unreachable, or a retained configuration can no longer be resolved, coverage is `INCOMPLETE`. A concurrent catalog or configuration update requires a new review. Each owner applies its current Worker secret-reference grants and protected environment rules before reading Kafka metadata. A revoked historical reference blocks that route's probe. Coverage describes where the retained configurations can connect today. Historical physical custody, wider Kafka authorization and approval evidence remain required for publication. All previews keep publication blocked.

An owner Agent can additionally inspect a dedicated writer with `kafkaNoticeWriters` in its private startup configuration. Each entry contains `taskId`, `targetId`, `clusterSha256`, `topicId`, `bootstrapServers`, `username` and `password`. Use Agent-only secret references for credentials and a trusted list of Kafka `host:port` bootstrap addresses. The writer connects to these addresses even when the task uses different aliases. The two roles must use distinct passwords and usernames. Both sessions use hostname-verified `SASL_SSL` with the Kafka target's SCRAM mechanism and the Agent JVM's trusted CA.

The preview reports `writerEntitlement` with the broker's observed effective permissions. The business identity needs metadata access to both topics and read-only access to the control topic. The dedicated identity needs `WRITE` and its implied `DESCRIBE` on the control topic and at least `DESCRIBE` on the selected business topic, with no permissions to mutate it. The check requires the broker's effective operation list for both roles. Installations can exercise the contract with `python3 tests/kafka-notice-writer-run.py <application-jar>`. A verified observation covers the reviewed roles and topics at that time. Publication remains blocked pending complete managed coverage, broader broker policy and approved transactional dispatch.

### Enroll a new task for first-send evidence

For a new task with a Kafka target and a `LOCAL` journal, set `kafkaHistoryFromFirstSend: true` at the task YAML root before creating it through a shared management entry. Enable `kafkaPhysicalOwnershipEvidence` on the owning Agent before starting the task. Standalone runs, external journals and changes to the enrollment setting on existing tasks are refused.

Task creation signs the initial configuration and assigned journal generation in the control store. Before the first Worker starts, the Agent commits the same origin and empty first-attempt records with the local journal job and subscriptions. It rechecks the live Agent lease and active configuration before marking the origin ready. Restart verifies the existing journal and generation. Keep the owner data directory and control-store backups together. If a ready journal is missing or its origin does not verify, stop and investigate its original storage. A replacement journal cannot be enrolled by restarting the task.

For each Kafka target, the journal commits a signed digest before the first business publish attempt. The digest binds the active configuration projection, journal generation, subscription, lease epoch and exact first wire batch. It contains no raw message data or credentials. Each schema, snapshot or incremental send runs the origin check. A failed or ambiguous first publish leaves the first attempt at `UNKNOWN`, including after ordinary business replay and ACK. Keeping one first attempt per Kafka subscription bounds storage. Later sends and broker-internal retries have no entries in this profile. When no physical Topic is configured, Produce uses the Topic name. First-intent evidence alone leaves historical ownership unresolved. Keep independent control-store and local journal backups coordinated.

### Bind new Kafka business routes to physical Topics

For the approval-and-dispatch profile, create each business Topic before creating the task. Set the following fields on every Kafka target, along with the normal endpoints, credentials, mappings and the Topic policy above.

```yaml
kafkaHistoryFromFirstSend: true
targets:
  - id: orders-kafka
    product: KAFKA
    messaging:
      autoCreate: false
      securityProtocol: SASL_SSL
      saslMechanism: SCRAM-SHA-512
      topic: orders.events
      physicalTopic:
        clusterSha256: "<SHA-256 of KAFKA: followed by the native cluster ID>"
        topicId: "<native business Topic UUID>"
```

Enter the UUID from Kafka's topic description and the cluster ID from Kafka's cluster administration API. The managed task signs these routes with the initial configuration and journal generation. The Worker sends schema, snapshots and incremental records to each assigned UUID with Produce v13. It saves the latest confirmed COMMIT offset and digest per target and configuration. The owner Agent verifies the exact native record when an administrator reviews a failure. A UUID change needs a newly enrolled task and a reviewed migration. Retained configurations that previously sent by name still block full-history approval. [Kafka 4.1 protocol](https://kafka.apache.org/41/design/protocol/)

Use Kafka 4.1 or later with transaction version 2 finalized for the dispatch profile. The packaged notice transport uses an isolated Kafka 4.1.2 SDK. Ordinary name-addressed synchronization uses the separate Kafka 3.9.2 SDK. Kafka's CLI or Admin API must report the original physical identifiers after failover. Same-name Topic recreation creates a different identity and requires a recovery decision.

Configure the writer on the owning Agent. Grant the business identity the cluster `DESCRIBE` operation to inspect ACLs affecting the reserved control Topic. Give the notice identity one literal `WRITE` grant on that Topic and transaction access to Rivomesh's `rivomesh-kafka-notice-` identifiers for its assigned notices. Keep Kafka administrators and their maintenance access under the broker's operational controls. Exclude external business writers from the dedicated control Topic. The native check verifies matching literal, wildcard and prefix ACLs before enabling dispatch. [Kafka authorization](https://kafka.apache.org/41/security/authorization-and-acls/)

### Publish an observed destination gap

For RabbitMQ with the [receipt stream](#rabbitmq-receipt-stream), Redis Streams, NATS JetStream, Pulsar, RocketMQ, ActiveMQ Classic and ActiveMQ Artemis, set `messaging.gapNotice: true` on the subscription. This setting preserves the existing business checkpoint. Kafka continues to use its own approval and dispatch flow below.

The native retries test on Artemis checks exact notice IDs and bytes, acknowledges them and reopens a cursor on the same non-destructive queue. A new cursor can reread acknowledged entries. Deduplicate by notice ID in the consumer's durable inbox. RocketMQ verifies exact offsets and bytes, commits the independent fixture consumer group's next offset after reading and reopens at that offset. The notices preserve the business checkpoint. [Artemis non-destructive queues](https://artemis.apache.org/components/artemis/documentation/latest/non-destructive-queues.html) · [Native checks](../verification/README.md#artemis-and-rocketmq-native-gap-consumer-settlement).

Pause the pipeline and wait for the Worker to release ownership. The failed subscription must have a complete incremental apply error and a retained native COMMIT for its last acknowledged transaction. From a trusted operator shell with access to the task configuration, journal and broker, review the current cut and use the returned SHA-256 to authorize publication.

```sh
java -jar rivomesh.jar plan-destination-gap config.yml subscription-id 3
java -jar rivomesh.jar dispatch-destination-gap config.yml subscription-id 3 APPROVED_SHA256
```

The review returns the dedicated broker resource in `plan.resource`. JetStream publishes on `<resource>.notice`. ActiveMQ Classic uses a separate companion `<resource>.receipts` queue. Grant the operator and consumers access to the exact recovery resources according to the product profile. If `messaging.autoCreate` is disabled, provision those resources and their native ownership records using the destination profile before dispatch.

Consumers of `RIVOMESH_DESTINATION_GAP_OBSERVED_V1` should use `noticeId` as their idempotency key. The record contains the task, stream generation, subscription, failed and acknowledged sequences, and approval-scope hash. It carries no row data. Successful dispatch stores the broker confirmation in the journal. Repeating the operation at the same paused cut returns that receipt. An interrupted send whose confirmation could not be recorded can reappear with the same notice ID. Broker confirmation records the send. Consumers record their own completion.

The failed transaction and all subscription checkpoints stay in place. The cut must still match the approval. A new publication requires verification of the preceding native receipt. Restore the original destination evidence before attempting recovery. Keep the command result with the incident record. The send operation is available through the standalone CLI.


### Skip a transaction rejected before send

For a new task on Redis Streams, JetStream, RabbitMQ, ActiveMQ Classic, Artemis, Pulsar or RocketMQ, enable `messaging.gapNotice: true` and `messaging.retainPublicationAttempts: true`. For RabbitMQ also enable its receipt stream. Configure these options from task creation so the journal starts recording attempts before the first business send.

Pause the whole task after `MESSAGE_TOO_LARGE`, retain the full failure evidence for the selected subscription and open its destination checkpoint review. The review requires the exact native predecessor and a recorded pre-send rejection. Check the task, subscription, failed position and predecessor before approving data loss through **Skip transaction**. A previously recorded send attempt requires a different recovery plan.

The dedicated native event has kind `RIVOMESH_DESTINATION_TRANSACTION_SKIPPED_V1`. Consumers can correlate the task, generation, target and failed sequence, and deduplicate by `noticeId`. The terminal journal receipt keeps the logical skip separate from the latest confirmed business receipt. After approval and confirmation, resume the selected subscription and pipeline explicitly. A lost journal commit requires forward retry of the original plan and event. Resume waits while that approval remains pending. The profile admits one skip between confirmed business transactions. Kafka's reserved-topic notice has a separate recovery protocol. [Native acceptance](../verification/README.md#native-message-transaction-skip)

Keep the acknowledged skip event and its original native resource until the next business transaction commits. When a publisher reopens at the logical gap, it verifies the event ID, confirmed native position and original resource before reopening the business writer. If that proof is missing, the subscription stops at the gap. Restore the original retained event from broker storage before retrying. An older duplicate with the same event ID does not replace the exact confirmation record.

### Approve, check and send a gap notice

Pause the task and open the successful Kafka receipt review. Preview the affected subscription and use **Record approval** when the managed catalog verifies the complete configured routes. The older profile offers **Record conditional approval**. Approval records bind the exact failure, actor, configuration version, control Topic UUID, route digest and notice payload. Re-review a changed configuration, writer entitlement or physical Topic.

API clients send `POST /api/tasks/<task>/kafka-notice-approvals` with `X-Request-ID`, `expectedRevision`, `predecessorRequestId` and `approvalScopeSha256`. A successful response is `RECORDED` for an eligible approval or `RECORDED_BLOCKED` when proof is missing. Both record types return `executionAuthorized: false`.

The original approver uses **Check sender prerequisites**. The equivalent route is `POST /api/tasks/<task>/kafka-notice-approvals/<request-id>/preflight` with `expectedRevision` and `approvalScopeSha256`. The service checks the original approval and audit record, revalidates the routes and writer, and reads the exact preceding ACK. `SENDER_READY` enables **Send gap notice**. A blocked check shows the missing evidence or broker requirements.

The send action posts to `/api/tasks/<task>/kafka-notice-approvals/<request-id>/dispatch` with the same two fields and a new stable `X-Request-ID`. Either entry can retrieve the delivery operation with `GET /api/tasks/<task>/recovery-receipts/<dispatch-request-id>`. An uncertain outcome stays visible until the owner verifies the native Kafka receipt. Reuse the same request ID after a lost HTTP reply. A successful notice records the physical Topic, native offset and payload digest. The failed source transaction, subscription ACKs, business Topics and consumer offsets remain at their original positions during notification.

If the owner is interrupted before Kafka commits, the ledger retains the exact native offset and waits. Only Kafka's terminal abort and exact retained bytes permit another attempt. On a lost commit response, the owner reads the original committed notice and preserves its receipt. A missing or changed control Topic leaves the operation unresolved.

### Approved Kafka transaction skip

For a paused subscription with durable `REJECTED_BEFORE_SEND` evidence, open the Kafka recovery receipt and choose **Skip Kafka transaction**. Enter a reason, review the proposed gap, record the approval, check sender prerequisites, and select **Confirm transaction skip**. This requires Kafka 4.1 transactional Topic UUID addressing, history verified from the first send, `retainPublicationAttempts: true`, a pinned business Topic UUID, and a separate reserved control Topic. The plan and approval API requests both include the exact `skipReason`. Preflight and dispatch use the recorded approval digest. Leave `skipReason` absent to use the advisory flow.

Kafka commits `RIVOMESH_KAFKA_TRANSACTION_SKIPPED_V1` on the control Topic. Consumers can deduplicate by `noticeId` and read the skipped stream sequence from the payload. This evidence represents a data omission for the selected Kafka subscription. The Agent reads back the exact record and commits the logical ACK, gap receipt, and publication-attempt transition together. It preserves the last physical business ACK and the other subscriptions. A lost journal commit keeps ordinary resume blocked, and the Agent retries the same dispatch and native offset after restart. A successful response includes `KAFKA_NOTICE_TRANSACTION_SKIPPED` and `nativeReceipt.skippedSequence`. Explicitly resume the subscription and task. When the business publisher reopens at the gap, it checks the original control Topic UUID and retained native record before sending the next business transaction.

This profile supports one skip between confirmed business transactions. A send attempt that might already have written business messages requires separate recovery. Keep the exact control record available while the subscription is at the gap. If the record or UUID is unavailable, recover the original control Topic and recheck the durable request.

The one-host, three-broker TLS fixture also enables mutual TLS on Kafka's inter-broker and KRaft controller listeners. Each broker has its own certificate and private key. The internal listener refuses a client that trusts the cluster certificates but presents no client certificate. The external listeners use TLS with SCRAM. Reproduce with `tests/kafka-notice-writer-run.py --managed-notice-dispatch --internal-mtls`. [Verification](../verification/README.md#native-message-transaction-skip)

```sh
python3 tests/kafka-cluster-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java-home "$JAVA_HOME" --output target/kafka-cluster-proof
```

Rabbit uses durable, nonexclusive, non-auto-delete queues, direct routing through the default exchange, persistent messages, publisher confirms and mandatory/return. Returns/nacks never advance the receipt. Quorum is the default; classic is selectable. Created queues use reject-publish overflow. Broker policies must not silently discard old/expired messages or dead-letter redeliveries without a recovery consumer. Production quorum requires multiple nodes and appropriate replicas. Single-node tests do not establish majority-loss or power-loss guarantees.

For three-node RabbitMQ, set `messaging.queueType: quorum` and `messaging.replicas: 3` before the first queue declaration. Use one broker as `url` and the other two as `messaging.endpoints`, all from the same cluster and virtual host with the same TLS mode. The replica setting is the initial declaration size. Verify actual `members`, `online` and `leader` with `rabbitmqctl list_queues -p / name type durable leader members online`. Publisher confirms from a quorum queue depend on the available majority. [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/4.1/quorum-queues) · [Publisher confirms](https://www.rabbitmq.com/docs/4.1/confirms)

If a leader fails and a majority remains, Rivomesh reconnects through a surviving endpoint while RabbitMQ elects the new leader. If the majority is unavailable, retain the RabbitMQ volumes and policies. Start one of the original replicas, confirm the majority has returned, then start the next replica. The native 4.1.4 fixture observed a Mnesia startup failure when two stopped brokers started together. Retrying the affected broker after its peer was ready restored all three original members. [RabbitMQ reliability](https://www.rabbitmq.com/docs/4.1/reliability)

A broker confirmation advances the publication receipt. A consumer should stage the original event ID and bytes before acknowledging and deduplicate retries by event ID across connections. The native profile received 19 deliveries with 18 distinct IDs. The repeated ID matched its original bytes, and manual ACK emptied all three queues after local staging. The consumer's acknowledgement and its business checkpoint have separate meanings. [RabbitMQ consumer acknowledgements](https://www.rabbitmq.com/docs/4.1/confirms)

Run the isolated profile against a frozen release artifact with Python 3.11 or later and a local Temurin 21 JDK. The fixture uses plain AMQP with loopback host bindings. It checks broker process failures, retained source positions, publication receipts, original consumer bytes and manual ACK on three persistent RabbitMQ nodes. The default profile uses MySQL GTIDs. Add `--source POSTGRESQL` to check native WAL LSNs and the original logical slot. TLS, storage loss, performance and consumer business transactions require separate acceptance. [Native fixture](../../tests/rabbit-quorum-run.py)

```sh
python3 tests/rabbit-quorum-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java-home "$JAVA_HOME" --output target/rabbit-quorum-proof
```

Add `--inter-node-tls` to the command above to test three RabbitMQ 4.1.4 nodes with TLS for Erlang distribution. The fixture verifies mutual authentication, leader failure, the majority requirement, backlog recovery and lost-queue refusal. Its AMQP client path uses the isolated test network. [RabbitMQ TLS for clustering](https://www.rabbitmq.com/docs/4.1/clustering-ssl) · [Verification](../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)

The 400-row recovery profile stages one additional PostgreSQL transaction while RabbitMQ has one live replica and verifies the same bytes after a majority returns. Pass `--source POSTGRESQL --inter-node-tls --recovery-load-rows 400 --limited-cpus 1` or set the quota to `2`. These local recovery measurements include broker restart and distinguish broker confirmation from durable consumer staging and ACK. [Measurements](../verification/README.md#rabbitmq-recovery-under-cpu-quotas)

#### Capture from and publish to IBM MQ

**Optional MySQL → IBM MQ Topic.** Leave the topic path empty for the existing local queue mode. To fan out, configure `messaging.topic: orders/events`, `messaging.stream: RM.PROOF` and `autoCreate: false` under messaging. Use a new target generation and an empty, dedicated local receipt queue with a unique DESCR marker. Grant the publisher PUT, INQ and BROWSE on that queue and PUB on the topic. Never give business consumers access to RM.PROOF.

Precreate the topic with PMSGDLV(ALL), persistent defaults and one durable subscription per independent application, each targeting its own persistent local queue. Workers share that application's queue. The publisher cannot count expected applications. Check all expected bindings before cutover. A publish with no matching subscription fails. MQPUT of the event batch and its receipt use one queue manager and syncpoint. Consumers commit independently and deduplicate by event ID after backout or uncertain commit. Preserve the first ownership record and all referenced receipts. Monitor MAXDEPTH and disk space, as receipts accumulate per batch and a failed receipt put rolls back publication.

IBM MQ local queues support incremental-only **IBM MQ → PostgreSQL** and **MySQL → IBM MQ**. Install the IBM Java client `com.ibm.mq.allclient.jar` and its dependencies on the console and executor classpath. The RivoMesh release and container exclude this SDK. The development container mounts `deploy/development/drivers`. On Linux use `java -cp 'rivomesh-app.jar:drivers/*' io.github.rivomesh.Main serve platform.yml`. Docker and Kubernetes can mount the driver directory read-only and launch with the same classpath.

Enable the source role, destination role or both on a saved IBM MQ connection. The address `ibmmq://host:1414/QM1/APP.SVRCONN` supplies host, port, queue manager and channel. Store MQCSP credentials in the connection for both roles. TLS uses an address such as `ibmmqs://host:1414/QM1/APP.SVRCONN?cipherSuite=TLS_AES_128_GCM_SHA256&peerName=CN%3Dmq.example`. Select a CA in the connection or use the default executor JVM trust store. Use the URL-encoded certificate peer DN for `peerName`. The connection probe checks login and TLS. Local native validation covered both directions over TCP and TLS, recovery after a broker restart on the original volume, and rejection of an incorrect peer DN.

Have the IBM MQ administrator pre-create a dedicated persistent local queue and set its description `DESCR` to `rivomesh:<new random UUID>`. Preserve the marker when restoring the original store and assign a new marker to a rebuilt queue. The source role needs `connect` and `inq` on the queue manager and `get` and `inq` on the queue. The destination role needs `connect` and `inq` on the queue manager and `put` and `inq` on the queue. IBM MQ 9.4.5.1 with an isolated LDAP service verified separate accounts on one saved connection and queue-level permission isolation. Use `source.ibmMq.queue` and `targets[].messaging.stream` in the task. Set destination `autoCreate: false`.

The source accepts persistent non-expiring messages with a native message ID and calls MQCMIT after durable journaling. PostgreSQL stores the original bytes, MQ format, CCSID and native ID. A redelivery with the same native ID produces a single row. The sink puts RivoMesh JSON events as persistent UTF-8 MQSTR messages and advances publication progress after MQCMIT. A lost commit response can cause replay. Consumers can deduplicate by JSON event `id`.

The worker checks the queue manager identifier, creation time and queue marker. It holds progress if a queue is replaced or its marker is missing. Restore the original queue and data volume and review offline gaps before resuming. Older copies of the same volume may lack recent messages. Multi-instance takeover, replicated failure domains, separate production ACLs and stale backup recovery warrant separate qualification. [Native end-to-end test](../../tests/ibm-mq-pipeline-native.py)

#### Land an EMQX MQTT durable session in PostgreSQL

Use one EMQX 5.8.8 broker with `durable_sessions.enable = true` and singleton discovery (`EMQX_CLUSTER__DISCOVERY_STRATEGY=singleton`). Keep the broker's original data directory. Create an **EMQX (MQTT)** connection with the source role and an account authorized to subscribe to the topic. Set the endpoint to `mqtt://host:1883` or `mqtts://host:8883`. MQTTS uses the executor's JVM trust store and verifies the broker hostname. The connection test checks login. Starting the task checks the QoS 1 subscription.

Choose one exact topic. Set the offline session expiry to 60–604800 seconds (default 86400) and the message size limit to at most 1 MiB (default 256 KiB). Choose an incremental-only PostgreSQL target and map `emqx` to the business schema. Capture starts with the task's successful subscription. Publishers use MQTT 5 QoS 1 without Retain or message expiry. Set one globally unique `rivomesh-event-id` MQTT user property per message and keep its ID and payload on retries.

The destination stores the original bytes as `messages.message_value` (`BYTEA`), along with the source identity, client ID, topic and event ID. The worker sends PUBACK after the journal commits. Identical redeliveries produce a single row. Reusing an ID with a changed payload halts capture and retains the checkpoint. A restart uses the original client ID and durable subscription. If `EMQX_SOURCE_SESSION_LOST` occurs, have your EMQX administrator restore the original session storage and check for gaps before resuming. Shared subscriptions, wildcards and multi-broker failover are outside the verified profile. [Native test](../../tests/emqx-source-native.py)

#### Publish to an EMQX MQTT destination

Add **EMQX (MQTT)** in Connections, enable the destination role, and save credentials with permission to publish. Use `mqtt://broker.example:1883` or `mqtts://broker.example:8883`. MQTTS defaults to the executor JVM trust store and checks the hostname. The executor administrator can import a private CA into that trust store.

Create a MySQL incremental task, select the saved EMQX destination, and enter a fixed topic such as `rivomesh/orders/changes`. In V1 YAML, set `product: EMQX`, `syncMode: INCREMENTAL_ONLY`, `messaging.topic` and `messaging.autoCreate: false`. Set up a matching MQTT subscription before starting the task. When the broker reports no matching subscription, RivoMesh preserves its journal checkpoint and retries automatically.

RivoMesh publishes non-retained JSON envelopes at QoS 1 and advances the delivery checkpoint after a successful PUBACK. PUBACK confirms acceptance by the broker. A consumer separately confirms its business processing. On replay, consumers can deduplicate using the MQTT user property `rivomesh-event-id` or the JSON `id`. Native validation covered MySQL 8.4.13, EMQX 5.8.8 and replay after broker and Worker restart. [Native fixture](../../tests/emqx-target-native.py)

Downstream applications may combine independent subscriptions with Shared groups on the same topic. Subscribe directly to receive an independent copy, or use `$share/<group>/<topic>` for workers that share deliveries. EMQX 5.8.8 with durable sessions enabled also accepts publication to an offline ordinary QoS 1 subscription. Reconnect with the same client ID before the session expires to recover the queued events, including after a broker restart on its original storage. In this configuration a Shared subscription with Session Expiry Interval 120 receives SUBACK 0x9E. Set expiry to 0 for online Shared workers. For offline backlog use an ordinary durable subscription. Cross-broker durability requires separate validation. A successful PUBACK alone proves neither of those deployment properties. [Shared subscriptions](https://docs.emqx.com/en/cloud/latest/connect_to_deployments/shared_subscription.html) · [Native tests](../../tests/emqx-target-native.py)

#### RabbitMQ named exchange

In a RabbitMQ AMQP target, set `messaging.rabbitExchange` to a precreated, durable, non-internal `topic`, `direct` or `fanout` exchange. Set its `x-rivomesh-publication-id` argument to a new lower-case UUID. Record the original marker and preserve it when recovering the original broker store. A replacement exchange needs a new marker and a planned cutover. Leave the field empty to use direct publication to a named queue through the default exchange.

Enable `messaging.rabbitReceiptStream` and supply the broker management address in `messaging.adminUrl`. RivoMesh uses the existing event channel as the routing key. A topic exchange can bind business queues with `sales.#` to receive the table, schema and transaction channels in that namespace. Each downstream business creates and manages its own durable queue and workers. Create the bindings before publication. With `autoCreate: true`, RivoMesh can bootstrap the private receipt stream. Downstream ACKs remove business deliveries while the private receipt stays readable. Keep the receipt stream protected from business consumers.

A mandatory return pauses the target if a publication has no route. A positive confirm covers the routes the broker actually applied. Review the complete business bindings before a deployment or cutover. Existing prepared offline queue introduction stays on its dedicated queue profile. [Native exchange test](../sdd/016-downstream-message-consumption/acceptance.en.md)

#### ActiveMQ Classic Virtual Topic

Set `messaging.classicVirtualTopic` on an ActiveMQ Classic target to a precreated name such as `VirtualTopic.sales`. Keep the existing broker, Jolokia and receipt queue prefix settings. Use the native Virtual Topic interceptor with the `Consumer.*.` prefix, persistent queues and transactional fan-out. Precreate each business queue before sending, such as `Consumer.Inventory.VirtualTopic.sales` and `Consumer.Reporting.VirtualTopic.sales`. Workers in one business share its queue and can use their usual acknowledgement mode.

Grant the publisher access to the topic and its private receipt queue. Grant business consumers access to their own queues. The receipt queue holds the owner marker, and OpenWire commits business publication and its receipt together in a local transaction. RivoMesh checks the topic and the presence of a matching business queue. The broker operator controls the interceptor and queue policies. A named topic without its native interceptor cannot provide the required distribution. Queue binding changes and missing history require a coordinated cutover. Leave the option empty for the existing queue profile with its EVENT selector. [Native Virtual Topic test](../sdd/016-downstream-message-consumption/acceptance.en.md)

#### Artemis multicast address

In an Artemis target, set `messaging.artemisMulticastAddress` to a precreated native MULTICAST address. Bind a persistent queue for each downstream application. Instance count, queue acknowledgements and redelivery are downstream concerns. Keep the current queue prefix for the private receipt queue. With `autoCreate: true`, RivoMesh can initialize that queue in a protected namespace. Grant downstream consumers access to their own business queues and protect the private queue from business consumers.

The Core transaction commits publication together with a digest receipt. After a restart, RivoMesh checks the original Broker, multicast address, receipt queue and confirmed record. A missing durable business route or a drop-on-overflow policy blocks publication. Use the documented synchronous journal policy and keep the destination dedicated to its intended writer. Leave the address blank to use the existing non-destructive ANYCAST queue. [Native Artemis test](../sdd/016-downstream-message-consumption/acceptance.en.md)

#### Read a RabbitMQ Stream source

Use the V1 YAML source type `RABBITMQ_STREAM` with a pre-created stream on one RabbitMQ 4.3 broker. Enable the RabbitMQ Stream plugin and ensure the advertised Stream endpoint matches the host and port configured for the Worker. This profile uses a direct Stream connection on a private network and appends raw messages to PostgreSQL. [RabbitMQ Streams and offset tracking](https://www.rabbitmq.com/docs/streams)

```yaml
formatVersion: 1
pipelineId: orders-inbox
source:
  type: RABBITMQ_STREAM
  clusterId: orders-broker
  username: intake
  password: ${RM_RABBIT_STREAM_PASSWORD}
  rabbitStream:
    host: rabbit.internal
    port: 5552
    vhost: /
    stream: orders
    consumer: orders-intake
databases: [rabbitmq]
targets:
  - id: inbox
    product: POSTGRESQL
    url: jdbc:postgresql://warehouse.internal:5432/inbox
    username: writer
    password: ${RM_INBOX_PASSWORD}
    metadataSchema: sync_meta
    syncMode: INCREMENTAL_ONLY
    mappings: {rabbitmq: inbox}
```

The first run starts at the first available message. The Worker writes each message and its offset to the journal before storing the named offset on the broker. PostgreSQL receives the message bytes, stream name, offset and broker chunk time. Preserve both the journal and original stream storage when restarting. Set retention to keep the last durable message through outages. If the broker's offset runs ahead of the journal or the retained message is missing or different, the Worker refuses to continue. Restore the original log and journal together before resuming.

The native fixture uses RabbitMQ 4.3.8, the 1.13.1 Stream client and PostgreSQL 17.12. It verifies the broker's named offset, resumption after broker and controller restart, and refusal of a replacement stream that lacks the retained message. [Native test](../../tests/rabbit-stream-source-native.py)

#### Publish to a native RabbitMQ Stream

For an incremental task with a MySQL, PostgreSQL, Oracle, SQL Server or RocketMQ source, enable the Stream plugin on RabbitMQ 4.3.8 and provision a dedicated empty stream. Use the same advertised hostname and port in the saved `rabbitmq-stream://broker.example:5552/%2F` connection. Enable the destination role and use an account with read and write access to the stream. Reading is required to verify the origin and prior confirmation.

In the task wizard, select **RabbitMQ** and **Native Stream** as the destination and enter the existing stream name. V1 YAML uses `product: RABBITMQ_STREAM`, `syncMode: INCREMENTAL_ONLY`, `messaging.stream` and `messaging.autoCreate: false`. The stream stores Rivomesh envelopes and their stable event IDs with native publication acknowledgements. Consumers can use the AMQP message ID or the `rivomesh_event_id` application property to deduplicate replay.

Keep the original broker store and the complete history from the first envelope. A missing origin, same-name replacement, advanced retention or a differing retained payload stops delivery with the previous journal receipt intact. Use a separate stream for each task and keep other publishers away from it. [RabbitMQ Streams](https://www.rabbitmq.com/docs/streams)

On MySQL 8.4.13, the native test confirmed that existing rows were excluded, inserts, updates and deletes were published with transaction envelopes, and journaled transactions were replayed after the original RabbitMQ broker and Worker restarted. [Native test](../../tests/rabbit-stream-target-native.py)

For PostgreSQL 17 or 18, configure the source publication before creating the task. The worker uses pgoutput and retains its original slot across restarts. With a prepared historical start, supply the slot, LSN, system ID and timeline together. The PostgreSQL source acknowledges WAL once the transaction is durable in the journal. Delivery to the stream has a separate receipt. If the logical slot is lost, the task stops at the saved source and destination positions. [PostgreSQL source configuration](postgresql-source.md) · [Native fixture](../../tests/rabbit-stream-target-native.py)

For SQL Server, enable CDC on the source database and selected tables, keep SQL Server Agent running and include the capture fence table required by the source adapter. A prepared historical start requires a retained commit LSN and the original database GUID. If the retained CDC window moves past the saved LSN, capture stops. Delivery already confirmed by the broker remains available in the stream. [SQL Server source setup](sqlserver.md) · [Native fixture](../../tests/rabbit-stream-target-native.py)

For Oracle, configure the CDB root and PDB connections and enable archived redo and the required supplemental logging. Stream events retain the Oracle commit SCN and XID. The Stream receives changes from the start of the incremental task. A sibling SQL target can keep its full-plus-incremental mode and process the same journal while the broker is offline. [Oracle source setup](oracle-source.md) · [Native fixture](../../tests/oracle-source-probe.py)

#### Connect to Stream over TLS

Select RabbitMQ and Native Stream, then use `rabbitmq-stream+tls://broker.example:5551/%2F` in the saved connection. Configure the broker's TLS listener and advertised TLS address. Every address must match a DNS or IP subject alternative name in the broker certificate. The executor uses its JVM trust store by default. For a local CA path, mount the CA PEM on the Controller and every eligible Worker or Agent and set `RIVOMESH_RABBIT_STREAM_CA_PEM` to the executor-local path. The path is a deployment setting. Direct source YAML uses `rabbitStream.tls: true` and an explicit TLS port. [RabbitMQ Stream TLS configuration](https://www.rabbitmq.com/docs/stream#tls-support) · [Source fixture](../../tests/rabbit-stream-source-native.py) · [Destination fixture](../../tests/rabbit-stream-target-native.py)

#### Fail over a replicated native Stream

Pre-create the dedicated stream on three brokers with three replicas. Enter the advertised endpoints for all members in the saved connection, separated by commas without spaces. Use the same vhost and transport on each address. For direct source YAML, set the first broker in `rabbitStream.host` and `rabbitStream.port`, then list the other broker URIs under `rabbitStream.additionalEndpoints`. Direct target YAML uses the comma-separated `url`. After election the Worker verifies the retained offset or publication receipt against the original stream before advancing. The local Docker fixture stops the original writer and restarts the Worker while the writer remains offline. Qualify independent storage outages in the intended multi-host environment. [RabbitMQ Stream Availability](https://www.rabbitmq.com/docs/streams#availability) · [Source fixture](../../tests/rabbit-stream-source-native.py) · [Destination fixture](../../tests/rabbit-stream-target-native.py)

#### Simulate multi-host failures in Docker

Run three RabbitMQ 4.3.8 containers with separate named volumes on a dedicated bridge network. The fixture disconnects the original partition writer from the network while its process and volume remain up. The two reachable brokers elect a writer. The source test checks database rows and partition offsets. The destination test checks incremental transactions and broker receipts. The fixture then reconnects the original broker and waits for all three partitions to recover their replicas. It abruptly stops the current writer and verifies that the quorum using the recovered broker can continue.

Run from the repository root. For the source test, set `PG_BIN` to the directory containing the PostgreSQL `initdb` and `pg_ctl` binaries.

```bash
JAR=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
python3 tests/rabbit-stream-source-native.py --cluster --super-stream --simulate-hosts \
  --artifact "$JAR" --pg-bin "$PG_BIN" --output /tmp/rivomesh-rabbit-source
python3 tests/rabbit-stream-target-native.py --cluster --super-stream --simulate-hosts \
  --artifact "$JAR"
```

The fixture uses a 12-second inter-node heartbeat window to shorten fault-injection runs. This setting belongs to the local test configuration.

This profile covers container network isolation, losing one broker at a time, separate volumes, and sequential faults. Qualify physical hosts, underlying storage outages, and sustained production traffic in the intended deployment.

#### Use a pre-created Super Stream

Create the Super Stream in the configured vhost, for example `rabbitmq-streams add_super_stream orders --partitions 3`. In the task wizard, select RabbitMQ Native Stream and enter the logical name `orders` and partition count `3` on the source or destination. Set `source.rabbitStream.superStreamPartitions` or `messaging.superStreamPartitions` in V1 YAML. The profile covers two to eight fixed partitions with RabbitMQ's default names, such as `orders-0` and `orders-1`.

- On a source, each partition starts at its earliest retained message. Restarts use each partition's own journaled offset. The PostgreSQL `stream_name` column stores the physical partition name, so offsets can coincide across partitions.
- On a destination, use a dedicated, empty Super Stream. Incremental transactions are routed by transaction ID, so BEGIN, ROW and COMMIT stay in one partition. Schema envelopes go to all partitions. Ordering is partition-local. Consumers can deduplicate replay using stable event IDs.
- Keep the original topology, partition storage and destination history. If the Worker reports `RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED` or `RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED`, ask the RabbitMQ administrator to check the vhost, partition bindings and replicas, then restore the original topology and storage. To change partition layout, switch to a new task and separate resources, and retain the old checkpoints until validation completes.

[Official Super Stream guide](https://www.rabbitmq.com/docs/streams#super-streams)

#### RabbitMQ receipt stream

Enable **RabbitMQ receipt stream** and set the **RabbitMQ management API URL** when creating a task. The YAML equivalent is `messaging.rabbitReceiptStream: true` with `messaging.adminUrl` set to the HTTP(S) origin of the RabbitMQ management plugin. The AMQP and HTTP connections must report the same RabbitMQ cluster name. Use HTTPS for a task using AMQPS.

The task account needs view access to the selected virtual host through the management API and permission to configure, publish to and read its reserved `rivomesh.receipts.*` stream in the same virtual host. With auto-create disabled, preprovision the exact reserved stream using the publication generation. Its name is `rivomesh.receipts.` plus the SHA-256 of `rivomesh:` followed by the SHA-256 of `pipelineId:subscriptionId:generation`. Configure the stream with `x-max-length-bytes=16777216` and `x-stream-max-segment-size-bytes=1048576`, and use the task's replica count as the initial membership. Keep these settings and the original stream data throughout recovery. [RabbitMQ Stream retention](https://www.rabbitmq.com/docs/4.1/streams#data-retention)

After confirmed business publication, Rivomesh retains the terminal event digest and receipt marker in the separate stream. It reads the assigned offset before acknowledging the transaction in its journal. A paused review reads the exact offset on an independent cursor without a business consumer ACK. This proves the previous publisher confirmation. Consumer business processing has its own checkpoint. If the saved offset has been removed, the review refuses and keeps the journal position.

The receipt stream is part of a new task's publication identity. Existing ordinary tasks can continue to use consumer evidence or move to a separately reviewed baseline. With three replicas, configure AMQP endpoints on the stream's replica nodes and give the management origin access to the same cluster through broker failover. An election or an unavailable local replica pauses publishing with retryable `RABBIT_RECEIPT_STREAM_UNAVAILABLE`. Publication resumes after the original receipt can be read. Reproduce with `--source POSTGRESQL --inter-node-tls --receipt-stream`. [RabbitMQ stream replicas](https://www.rabbitmq.com/docs/4.1/streams) · [Local cluster acceptance](../verification/README.md#lg-04-local-message-cluster-acceptance)

#### Review a prepared RabbitMQ origin

The standalone review checks one prepared incremental target on a single broker. It reads the candidate file and broker settings, then verifies the native start marker at offset 0 while holding the only AMQP connection allowed during preparation. RabbitMQ offline target addition requires a separate activation protocol before business publication.

Use an incremental-only RabbitMQ target with one direct AMQP endpoint, one replica, `messaging.rabbitReceiptStream: true` and the management API address. Generate a unique 64-character lowercase hexadecimal nonce. Use the stopped original task's journal generation to derive the vhost, receipt-stream name and exact marker for the installer.

```bash
java -jar rivomesh.jar review-rabbit-offline-origin candidate.yml rabbit JOURNAL_GENERATION ORIGIN_NONCE --describe
```

The broker operator creates the returned vhost with a connection limit of one, revokes the implicit AMQP grant assigned to its creator and assigns `^amq\.default$` write access only to the publisher. Other vhost accounts may read with `^$` for both configure and write. Start with the built-in authentication backend on the broker and close any prior vhost sessions before review. Use an administrator account separate from the publisher for the permission inventory. Load its credentials through `RIVOMESH_RABBIT_REVIEW_USERNAME` and `RIVOMESH_RABBIT_REVIEW_PASSWORD`. [RabbitMQ permissions](https://www.rabbitmq.com/docs/4.1/access-control) · [Management API](https://www.rabbitmq.com/docs/4.1/http-api-reference)

Create only the stream returned by `--describe`. Use `x-queue-type=stream`, one initial member, `x-max-length-bytes=16777216`, `x-stream-max-segment-size-bytes=1048576` and `x-rivomesh-offline-nonce=ORIGIN_NONCE`. Publish the returned body verbatim as one persistent message with the returned AMQP message ID. Wait for publisher confirmation and close the installer connection before review. Point the candidate AMQP URL at the returned vhost. [RabbitMQ publication confirms](https://www.rabbitmq.com/docs/4.1/confirms)

```bash
java -jar rivomesh.jar review-rabbit-offline-origin candidate.yml rabbit JOURNAL_GENERATION ORIGIN_NONCE
```

`MARKER_OBSERVED` reports the retained offset-zero marker. `RABBIT_OFFLINE_ORIGIN_HEAD_UNVERIFIED` records the remaining check. AMQP can show a later retained record but cannot prove the committed head from the first record in its last chunk. The review also refuses unexpected broker topology, additional writers or additional queues. A second AMQP connection is unavailable while the preparation limit is active. [Native fixture](../../tests/rabbit-offline-vhost-native.py)

On the broker, inspect the writer's `offset`, `committed_offset` and `first_offset` with `rabbitmq-streams stream_status --vhost VHOST RECEIPT_STREAM`. For a fresh marker all three positions are zero. Keep this broker-side result with the provisioning record. [RabbitMQ stream status command](https://www.rabbitmq.com/docs/man/rabbitmq-streams.8)

In RabbitMQ 4.1.4, a native test publishes two records in one chunk. AMQP `last` returns offsets 0 and 1. The Stream Java client's `committedChunkId()` returns 0, and the broker-local `stream_status` reports `offset=1` and `committed_offset=0`. Use all three broker counters to establish the fresh origin while holding the sole writer connection. The Stream Java client documents per-message `committedOffset()` for RabbitMQ 4.3 and later. [Native fixture](../../tests/rabbit-offline-vhost-native.py) · [StreamStats API](https://rabbitmq.github.io/rabbitmq-stream-java-client/stable/api/com/rabbitmq/stream/StreamStats.html)

The operator activation test correlates a fresh AMQP challenge with the broker's live connection inventory. While the writer holds the vhost's only connection, it collects the zero-position observation on the broker. A separate operator then raises the vhost limit to admit a read-only consumer and keeps the writer account's limit at one. The consumer receives a business message and its publish and delete requests are refused. Run the extended fixture with `--stream-classpath` pointing to RabbitMQ Stream Java client 1.13.1 and its runtime dependencies. [Native fixture](../../tests/rabbit-offline-vhost-native.py)

The publisher re-reads the exact retained offset and digest before the first send on reconnect and before a new transaction or snapshot begins. A missing or empty replacement stream pauses with `RABBIT_PRECEDING_RECEIPT_LOST` and preserves the previous acknowledgement. This profile requires budgeting for the retained receipt and the additional read. [Native checks](../verification/README.md#rabbitmq-preceding-receipt-loss)

#### Append a prepared RabbitMQ 4.3.8 target

Use this standalone command from the RabbitMQ broker host. The original task must be a stopped, drained MySQL pipeline with its PostgreSQL journal and all existing full-and-incremental targets colocated in the same PostgreSQL database. The candidate preserves the original configuration and adds one incremental-only RabbitMQ target. Use RabbitMQ 4.3.8 with a single broker, internal authentication, the management and Stream plugins, and literal loopback AMQP and management addresses. Keep broker configuration, permissions and policies fixed during the operation. The operator must control the local broker tools and keep existing workers and other administrators out of this maintenance window.

1. Set `messaging.rabbitReceiptStream: true`, `messaging.rabbitOfflineOrigin: ORIGIN_NONCE`, `messaging.autoCreate: false` and `messaging.queueType: classic` on the new target. Use one replica and the dedicated vhost returned by `review-rabbit-offline-origin ... --describe`. Install the exact persistent offset-zero marker as in the previous section. With the installation connection closed, verify the broker restarts and still reports the same marker and all three zero offsets. A broker that lost the stream after provisioning must be reconciled before applying this change.
2. In the same vhost, preprovision the mapped `namespace.__schema`, `namespace.__transactions` and table queues. Business queues must be durable, empty and use `x-queue-type=classic`, `x-overflow=reject-publish` and `x-rivomesh-offline-nonce=ORIGIN_NONCE`. RivoMesh uses `namespace.table` for simple table names and `namespace._rm_` plus the SHA-256 of the source table identity for names that require encoding. Keep the vhost free of other queues, policies and broker integrations.
3. Limit the vhost and publisher account to one connection each. Give only the publisher write access to `^amq\.default$`, set its configure permission to `^$` and give it read access to the prepared queues and receipt stream. The publisher needs the `management` tag for scoped queue metadata. Give any other vhost account `^$` for both configure and write, and close its connections. Set the separate operator's management credentials through `RIVOMESH_RABBIT_REVIEW_USERNAME` and `RIVOMESH_RABBIT_REVIEW_PASSWORD` only for the following command.

```bash
java -jar rivomesh.jar add-prepared-rabbit-target original.yml candidate.yml \
  --broker-tools /absolute/path/to/rabbitmq/sbin --confirm-offline
```

The command verifies the live publisher connection, current connection caps and ACL, and the physical stream's first, last and committed offsets again before PostgreSQL commits the new subscription and native receipt. If the result is uncertain, rerun with the same two files. `TARGET_ADDITION_ALREADY_APPLIED` confirms the journal already has the matching cursor. Once applied, start the candidate task and keep the original configuration file for reconciliation. The running task uses the ordinary publisher credentials. To allow consumers, raise the vhost limit while retaining the publisher's one-connection limit and grant consumer access only to its business queues. Publication recovers from the original cut and uses stable event IDs on retries.

This command covers the standalone, broker-host-local profile. [RabbitMQ 4.3 CLI](https://www.rabbitmq.com/docs/4.3/man/rabbitmqctl.8) · [Native fixture](../../tests/rabbit-offline-vhost-native.py)

#### Append a prepared RabbitMQ target from a Ratis console

Use the same RabbitMQ 4.3.8 preparation and PostgreSQL colocation rules. The stopped task's current Ratis executor must run on the broker host and retain its controller data directory. Set `messaging.rabbitOfflineOwnerNode` to that executor's node ID in the added target. Keep the AMQP and management endpoints on literal loopback addresses. The task remains tied to this executor because those addresses identify services on that host.

The owner's deployment environment must provide `RIVOMESH_RABBIT_OFFLINE_BROKER_TOOLS` as the absolute, operator-controlled directory containing `rabbitmqctl` and `rabbitmq-streams`. Also provide the separate management audit credentials using `RIVOMESH_RABBIT_REVIEW_USERNAME` and `RIVOMESH_RABBIT_REVIEW_PASSWORD` and configure local broker CLI authority for that controller. The configuration document contains no executable path or audit credentials. The Worker receives its ordinary publisher credentials through the existing task secret mechanism.

From any Ratis console, open the stopped task configuration, add the prepared target and validate. `TARGET_ADDITION_RABBIT_ORIGIN_VERIFIED` confirms that the owner read the original source cut and native RabbitMQ origin. Use the console's append action while the dedicated vhost is still isolated. Ratis reserves the whole virtual host, including alternate endpoints for that name. The owner rechecks the reservation, its lease and the live broker proof before PostgreSQL commits. After a retryable precommit interruption, restore the original broker and leave the command in place for retry. If PostgreSQL already committed before the owner restarted, the original owner directory can reconcile the command from the saved receipt even while the broker is offline. Start the task once the candidate configuration has appeared and the original broker volume is available.

Keep the original broker data and executor directory when recovering from an outage. [Three-service Ratis fixture](../../tests/rabbit-offline-vhost-native.py)

#### Prepare a target on three RabbitMQ 4.3.8 brokers

Use exactly three members with the internal authentication backend and the usual AMQP, Stream, HTTP management and clustering listeners. The local owner tools must be able to address each member by its native node name with `-n`. Keep the normal prepared target settings and Classic business queues. Set `x-initial-cluster-size=3` when provisioning the receipt Stream, and wait for all three members to commit the original offset-zero marker. The task's `messaging.replicas: 1` describes the business queues.

Before validation, set both `configure` and `write` to `^$` for every user in the vhost, including the future Worker publisher. Retain that publisher's scoped read permission and keep the one-connection limits. Close all existing AMQP and Stream sessions in this vhost on every broker. Stop vhost integrations and leave the topology and permissions fixed until Ratis publishes the accepted result. The controller holds a uniquely named read connection while it checks each broker's membership, permissions, live sessions and stream head. Registration waits if a member is absent or the brokers disagree on the stream leader, epoch or replicated offsets. [RabbitMQ access control](https://www.rabbitmq.com/docs/access-control) · [RabbitMQ 4.3 network partitions](https://www.rabbitmq.com/docs/4.3/partitions) · [Stream management commands](https://www.rabbitmq.com/docs/4.3/man/rabbitmq-streams.8)

After the accepted command and candidate configuration are visible, recover all original queue volumes. Restore `^amq\.default$` write access only for the Worker publisher and then start replication. Keep other accounts read-only. Stream leadership can move while a broker is down. A Classic business queue becomes usable when its owning broker and volume return. The native fixture starts three RabbitMQ brokers and three Ratis controllers on one host and checks receipt recovery and Classic queue delivery separately. [Native fixture `--ratis --rabbit-cluster`](../../tests/rabbit-offline-vhost-native.py)

### NATS JetStream

NATS uses JetStream publish ACKs and `Nats-Msg-Id`, never volatile Core NATS. Streams require File storage, Limits retention, Discard New, no age expiry, exact `namespace.*` subjects and configured replicas. The description binds pipeline/subscription/generation; incompatible existing streams are rejected rather than altered. Finite capacity rejects new publication. The publisher does not automatically delete consumer history: plan capacity, archival and consumer checkpoints. Broker fsync, replication and disk determine power-loss durability.

The three-member Use independent durable pull consumers for separate copies or share one durable consumer among workers. Interest and WorkQueue retention can remove acknowledged entries, which would remove the publisher's recovery evidence. WorkQueue also prevents overlapping consumers on the same subject. For ACK-driven removal on a business queue, source a separate WorkQueue stream from the Limits publication stream. RivoMesh binds and confirms the original stream, while ACKs on the derived stream remove only the business copies. Delivery into the derived stream follows JetStream's asynchronous sourcing. [JetStream retention](https://docs.nats.io/learn/jetstream/) · [Native qualification](../../tests/nats-cluster-run.py)

NATS 2.11.8 profile uses `tls://` for the primary and each explicit failover endpoint, `messaging.replicas: 3`, and a managed CA or a JVM trust store with the broker CA. The client verifies the endpoint name against the certificate and uses the configured entrances. The native profile verifies leader loss, refusal to confirm without a majority, and original-event-ID retry after recovery. The same three-member fixture verifies route-port mutual TLS with separate certificates from one private route CA. All trusted peers keep their routes while an untrusted fourth peer is rejected. The client port verifies the server certificate and uses a token. The fixture runs on one host. [Route TLS evidence](../verification/README.md#nats-jetstream-private-route-mutual-tls) [JetStream clustering](https://docs.nats.io/learn/topologies/jetstream-in-a-cluster) · [Evidence](../verification/README.md#nats-jetstream-tls-and-quorum)

The isolated PostgreSQL pipeline fixture verifies three replicas with file storage. SQL fan-out continues when JetStream loses quorum, and restoring an original replica preserves the stream's confirmed prefix and catches up. The Oracle pipeline fixture verifies broker restart on a single retained volume and archived SCN recovery. These fixtures observe preserved stream sequences and publisher acknowledgements. Consumer offsets are managed by the consumer. [PostgreSQL evidence](../verification/README.md#postgresql-to-native-jetstream) · [Oracle evidence](../verification/README.md#oracle-to-native-jetstream)

Rivomesh verifies the stream creation identity before and after publication. Before sending a new batch it also reads the last confirmed sequence and compares its payload digest with the stored receipt. Restrict the writer to the business subjects and the stream-specific read permissions, including `$JS.API.STREAM.INFO.<stream>` and `$JS.API.STREAM.MSG.GET.<stream>`. First-time creation needs the separate stream creation permission. `JETSTREAM_PRECEDING_RECEIPT_LOST` means the previous confirmed message could not be verified. Restore the original stream storage and check the consumer position before resuming. A missing stream or a same-name replacement requires an explicit recovery plan.

Pre-provisioned streams with `autoCreate: false` must match the same properties and binding. The binding is `rivomesh:` plus `SHA-256(pipelineId + ':' + subscriptionId + ':' + generation)`. Read generation from initialized status; prefer service creation for a new task rather than guessing it.

### Redis Streams

The first Redis profile supports a **direct standalone primary running Redis 7.2 or newer**. Use `redis://host:6379/0` or `rediss://host:6379/0`, a database number, separate ACL username/password and `messaging.stream`. Additional endpoints, Sentinel, Cluster routing and proxy failover are not implemented in this profile. `rediss` verifies the server hostname using the JVM trust configuration by default.

All logical channels share one physical stream. Each entry contains `body`, `rivomesh_event_id`, `rivomesh_channel`, optional `rivomesh_key`, and transport headers. Redis-generated entry IDs are transport positions, not event identities or MySQL order. Consumers use the same envelope staging/deduplication rules as other message targets. The reserved marker consumer group `_rivomesh_stream_marker_v1` creates an empty stream without a fake business event; it is not a consumer checkpoint.

Preparation requires AOF enabled, `maxmemory-policy=noeviction`, no TTL on either stream or ownership keys, and a writable non-cluster primary. Ownership is bound per stream in `_rivomesh_publication_owners_v1`. Existing unowned streams require an adoption plan; another binding is rejected. Previously initialized missing resources are not silently recreated. `XADD NOMKSTREAM` prevents accidental recreation after deletion while connected. Administrators must not purge/trim/expire these keys; same-name replacement or an old storage backup still requires reconciliation.

Each batch uses `XADD` followed by **WAITAOF on the same physical connection**. Both returned fsync counts must satisfy local >=1 and replicas >=`replicas-1`; a timeout alone is not confirmation. The socket factory forbids SDK socket reopening: retries construct a new authenticated client with the configured database, preventing accidental writes into database 0. Server run ID and client ID are also compared around publication to reject hidden connection replacement. AOF write failure, insufficient replicas, OOM under noeviction and disconnection preserve the receipt and retry. `replicas: 1` confirms only local AOF, without Redis failover durability. Higher counts require the corresponding live replicas with AOF; they do not provision replication or prove lossless promotion. RDB alone and volatile Pub/Sub are insufficient.

Before each new batch, the publisher uses `XRANGE` to verify the latest stored stream entry ID and its body digest. If the stream still exists but that entry is missing or differs, delivery pauses with `REDIS_PRECEDING_RECEIPT_LOST`. The journal acknowledgement and original receipt are preserved across publisher restart. Restore a consistent copy of the original stream or reconcile and rebuild the destination before resuming. Keep the latest recorded entry when archiving Redis history. The check covers that entry. It takes one extra Redis read for each batch after the first confirmation. [Native evidence](../verification/README.md#redis-streams-preceding-receipt-loss)

The publisher ACL needs connection/auth/select as applicable, INFO, CONFIG GET maxmemory-policy, CLIENT ID, EXISTS/TYPE/PTTL, HGET/HSETNX, XGROUP CREATE, XRANGE, XADD and WAITAOF, limited to the selected stream and ownership hash. Consumers need their own read/group permissions. `check` reads capabilities without creating keys. WAITAOF and fsync can affect latency; measure against the actual storage and replication topology. No automatic stream trimming is performed; capacity and consumer-safe archival remain an operator responsibility.

The direct-primary profile can use an externally managed stable entrance. Fence the unavailable primary before promoting the original AOF replica. Verify its stream entries, ownership binding and consumer group state against the retained checkpoints. Point the existing entrance at the promoted replica and restore enough AOF replicas to meet the configured `replicas` count. With `replicas: 2`, an unavailable second fsync keeps the publication receipt unchanged. An earlier local `XADD` can already be visible, so consumers deduplicate by event ID and wait for COMMIT and the expected rows. [WAITAOF](https://redis.io/docs/latest/commands/waitaof/) · [REPLICAOF](https://redis.io/docs/latest/commands/replicaof/)

Stage the raw event and its stream entry ID before `XACK`. If the consumer must preserve its acknowledgements on AOF replicas, run `WAITAOF` on the same connection after `XACK` and check both counts. Recover the failed consumer's pending entries with `XAUTOCLAIM` before processing new records. The idle threshold should account for the time a healthy consumer needs to finish processing. [Redis Streams replication](https://redis.io/docs/latest/develop/data-types/streams/) · [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)

The [Redis native fixture](../../tests/redis-promotion-run.py) uses Redis 7.4.2, Temurin 21 and source events seeded into the packaged JDBC journal. It exercises operator-driven promotion, loss and restoration of a replica fsync, immutable retry bytes, consumer acknowledgements and pending-entry recovery, and a cold restart on the promoted primary's original AOF volume. The same fixture with `--replication-tls` uses a private CA, a distinct certificate per Redis member and a publisher certificate. Set `port 0`, `tls-port 6379`, `tls-auth-clients yes` and `tls-replication yes` on each server. The Worker uses `rediss` with its JVM trust store and client key store. Both candidate primaries present a certificate for the stable endpoint. The native run verifies authenticated replication, rejects plaintext and clients without certificates, and preserves AOF receipts and consumer group state through promotion and restart. Sentinel, Redis Cluster, separate host failure domains and loss of all acknowledged stores remain separate acceptance scopes. [Redis TLS configuration](https://redis.io/docs/latest/management/security/encryption/)

A separate Redis 8.0.2 native fixture used Temurin 21, a private CA, hostname verification, a restricted ACL username and password, and DB 2. Untrusted CA, a hostname absent from the certificate and invalid credentials create no keys. An AOF cold restart preserves the original native IDs and snapshot. The publisher resumes to ACK 2. Run `python3 tests/redis-tls-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --java-home "$JAVA_HOME" --output target/redis-tls-proof` with local Redis 7.2 or newer and OpenSSL. [TLS acceptance record](../verification/baseline.json)

The six-check native run kept the publication receipt at sequence 1 until the second fsync returned, then delivered the original transaction at sequence 2. It retained 11 stream entries with 10 unique event IDs. The repeated event had identical bytes. Four earlier consumer acknowledgements stayed effective, and the recovered consumer claimed the three pending IDs. After the promoted primary restarted, its original stream IDs, group cursor and empty pending list were intact.

```sh
python3 tests/redis-promotion-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java-home "$JAVA_HOME" --output target/redis-promotion-proof
```

### Pulsar

Pulsar publishes all mapped namespaces to a **persistent topic**. Omitting the partition count keeps the existing nonpartitioned profile. Configure `url: pulsar://host:6650`, `messaging.adminUrl: http://host:8080`, `cluster`, and `topic: persistent://tenant/namespace/topic`. The tenant/namespace must already exist and belong to exactly the configured cluster; geo-replication needs a separate plan. The first profile uses one service endpoint with native broker discovery; extra `endpoints` and username/password authentication are rejected. Token authentication uses `messaging.token`. TLS requires both `pulsar+ssl://` and HTTPS admin access with hostname verification. A single-broker TLS and Token profile verifies the configured CA, hostname, credentials and history after broker restart. The transport also has a two-broker and three-bookie recovery profile. Configure a reachable service and admin endpoint for the surviving cluster, and allow the Worker to reach all broker addresses advertised by discovery.

For a local CA path, mount the PEM bundle on the Worker and on any Agent that runs Check. Use its absolute path in `messaging.tlsTrustCertsFilePath`. The transport uses that CA for both broker traffic and HTTPS administration. Broker names advertised by the service must appear in their certificate SANs. The Token needs the cluster, namespace and topic permissions required by the configured provisioning policy. [Pulsar TLS](https://pulsar.apache.org/docs/4.0.x/security-tls-transport/) · [Pulsar Token authentication](https://pulsar.apache.org/docs/4.0.x/security-token-admin/)

If the deployment uses a named advertised listener for binary traffic, enter its name under **Connections → Pulsar → Use as a destination**. The connection API stores this setting in `roles.SINK.listenerName`. The task uses the saved value when it binds to that revision. Clear the field and rebind to use the default discovery behavior. Tasks with manually configured endpoints use `messaging.listenerName`. Configure the admin URL separately. [Pulsar advertised listeners](https://pulsar.apache.org/docs/4.0.x/concepts-multiple-advertised-listeners/)

```yaml
url: pulsar+ssl://pulsar.example:6651
messaging:
  adminUrl: https://pulsar.example:8443
  cluster: pulsar-production
  topic: persistent://tenant/namespace/rivomesh-events
  token: ${RIVOMESH_PULSAR_TOKEN}
  tlsTrustCertsFilePath: /run/secrets/pulsar-ca.pem
```


For a new native partitioned topic, set `messaging.pulsarPartitions: 4` or enter the partition count in the task wizard. Use a fixed count from 2 to 30. RivoMesh provisions the topic and binds each physical partition to the same publication generation. Keep the partition layout fixed while the task is running. Changing the partition count or replacing the topic requires a controlled cutover. Prepared offline append and destination gap notices use the nonpartitioned profile.

A transaction or snapshot goes to one partition, selected by its transaction or snapshot ID, and each partition receives the schema events. Publish order is preserved within a partition. Multiple workers on a Shared subscription can process messages out of order, so stage fragments through COMMIT and deduplicate using the stable event ID. Independent subscriptions each receive their own copy. RivoMesh records the original ledger entry and content digest for each partition that has received data. Consumer ACKs advance their own subscription cursors. Recovery needs admin readback of the retained entries on the original physical partitions. [Pulsar subscriptions](https://pulsar.apache.org/docs/4.0.x/concepts-messaging/) · [Retention and expiry](https://pulsar.apache.org/docs/4.0.x/cookbooks-retention-expiry/) · [Topic administration](https://pulsar.apache.org/docs/4.0.x/admin-api-topics/)

Every active broker must disable automatic topic creation and inactive-topic deletion and enable topic-level policies. Namespace overrides must not re-enable automatic creation. The publisher reads these settings through advertised admin endpoints, requiring cluster/broker/namespace management-read permissions as well as topic operations. Native reconnect must not recreate a deleted empty topic. Restrict administrative policy changes during publication; existence/binding checks cannot detect every purge or restoration of an old backup.

Initial creation atomically binds `rivomesh.owner` to the common pipeline/subscription/generation binding and marks `rivomesh.provision=BUILDING_V1`. Only that unfinished owned topic is provisioned: infinite retention in both time and size, TTL 0, inactive deletion disabled, BookKeeper persistence, and backlog policies that reject producers rather than evict consumers' history. Applied policies are verified before marking `READY_V1` and opening a producer. Asynchronous policy propagation retries without publishing. Existing READY policy mismatches, unowned topics or another binding require a plan and are not overwritten. Pre-provisioning with `autoCreate: false` requires matching ownership, READY_V1 and all policies; missing initialized topics never get an empty replacement.

`replicas` means **minimum BookKeeper ACK copies** for this profile. Fresh topics use ensemble/write/ACK quorum all equal to this value. An existing compatible topic may use a larger ensemble/write quorum if its ACK quorum meets the configured minimum. This setting does not provision bookies, broker replicas or failure domains. Confirmations rely on BookKeeper's durable journal/replication configuration and recoverable metadata. A single-bookie test is not a production HA or power-loss guarantee. Retention is infinite, so plan capacity, archival and consumer-safe history removal.

The local quorum fixture uses Pulsar 4.0.14, two active brokers, three BookKeeper nodes and one ZooKeeper node. It checks the original topic binding and the 2/2/2 ensemble, write and ACK policy. After the serving broker exits, the publisher can reopen the existing topic through the surviving service endpoint. The message sink closes an unconfirmed publisher before retrying the same event through a fresh connection. With two bookies offline, a publication that needs two acknowledgements cannot be confirmed. After the original bookies return on their volumes, the transport reopens the existing topic and retries the same stable event ID. Consumers must deduplicate retry attempts. This profile uses an isolated plaintext network. The secure quorum profile combines broker TLS and Token with a three-node metadata quorum. Capacity and storage failure domains require separate acceptance. [Pulsar cluster configuration](https://pulsar.apache.org/docs/4.0.x/deploy-bare-metal/) · [Verification](../verification/README.md)

The secure fixture uses a private CA with a separate certificate for each broker's advertised name. Both broker entry points require HTTPS, Pulsar TLS and Token authentication. With one ZooKeeper leader removed, the two surviving nodes elect a leader. The transport then creates and confirms a new owned Topic and rechecks the original confirmed history. An additional local profile uses mutually authenticated ZooKeeper quorum and remote client links, plus BookKeeper TLS with a ledger capability role. Both brokers prove encrypted connections to all three bookies. ZooKeeper rejects clients without certificates and remote plaintext. BookKeeper rejects plaintext writes and certificates without the ledger role. The profile uses DNS and IP SANs on a single host with ZooKeeper’s non-FIPS trust manager. Production failure domains, PKI and FIPS qualification depend on the deployed cluster. [Pulsar TLS](https://pulsar.apache.org/docs/4.0.x/security-tls-transport/) · [ZooKeeper and BookKeeper](https://pulsar.apache.org/docs/4.0.x/administration-zk-bk/)

The publisher rereads the prior ledger entry and its SHA-256 before opening an initialized topic and before sending another batch. The configured Pulsar admin principal needs permission to read native messages from the original topic. A missing or different receipt pauses the subscription with `PULSAR_RECOVERY_PUBLICATION_UNCERTAIN`. A missing topic on reopen returns `MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED`. Restore the original topic and retained ledger before retrying. Budget the additional native read when sizing a deployment.

Publication sends bytes synchronously with batching/chunking disabled and bounded pending requests. Message properties carry immutable event ID, logical channel and transport headers; the Pulsar key carries the logical row/transaction key. BookKeeper-confirmed send completion precedes the journal receipt. Pulsar message IDs and broker-side deduplication are not substitutes for event-ID deduplication and transaction staging. Native Pulsar transactions are not used; the common at-least-once contract applies across producer replacement and source lease handoff.

Rivomesh pins Pulsar client 4.0.14 behind `rivomesh-pulsar-transport`. Its logging, crypto, Jackson annotations and protobuf are isolated from core dependencies. The installed Worker uses Temurin 21. Build the reactor with `./build/maven verify` so the private SDK is packaged before the application. The transport test runs with the core JAR first on the classpath and verifies both dependency sets coexist; it also verifies read-only check, ownership, send/read, broker restart, retention refusal and lost-topic protection. Full mixed-pipeline recovery acceptance is recorded separately in [validation](validation.md).

Broker startup and source catch-up are different measurements. The failure harness first verifies that SQL continues while stopped brokers report automatic retry, then waits for broker health, then measures catch-up without manual Resume. A broker whose admin service or storage is still starting cannot be treated as a ready destination. Recovery diagnostics include safe error codes such as `PULSAR_ADMIN_HTTP_503`; no row data or credentials are copied into status.

Pulsar references: [Java baseline decision](https://github.com/apache/pulsar/blob/master/pip/pip-421.md), [topics and resource management](https://pulsar.apache.org/docs/4.0.x/admin-api-topics/), [retention versus TTL](https://pulsar.apache.org/docs/4.0.x/cookbooks-retention-expiry/), [broker configuration API](https://pulsar.apache.org/docs/4.0.x/admin-api-brokers/). Server storage identity and recovery must be validated for the chosen deployment.

## Envelope and consumer rules

Version 1 includes pipeline/subscriptionId/generation/event ID, kind/namespace, table/schema version, source position and sequence. Publication IDs include subscription identity to prevent deduplication across different mappings; Change.eventId still identifies the logical source event. Values are interpreted through the schema. Numeric strings retain precision; `present: false` means absent and `present: true, value: null` means SQL NULL. JSON `null` is a JSON text value and differs from SQL NULL.

| Kind | Meaning |
|---|---|
| `SCHEMA` | Columns/types/identity/source indexes; message sinks do not execute DDL/index conversion |
| `SNAPSHOT_BEGIN`, `SNAPSHOT_ROW`, `SNAPSHOT_END` | Snapshot ID/baseline/parts/row ordinals/counts; complete only after END and deduplicated counts match |
| `BEGIN`, `ROW`, `COMMIT` | Source commit boundary/order/before/after images; COMMIT is published after all row confirmations |

Primary-key updates expose both `beforeKey` and `afterKey`: remove the old identity and insert/update the new identity. Keyless duplicate rows each have a separate rowId. Delete the specified occurrence, not all equal rows. Snapshot and CDC share these occurrence identities.

Transaction controls include global `totalChanges`, per-namespace `expectedChanges`, transactionKind and source attributes; controls preserve BARRIER changes at their original ordinals. Row ordinals cover the whole transaction projected to that destination. Consumers should durably stage and deduplicate events, await the required rows and COMMIT, verify counts/order, then atomically commit their business work and consumer checkpoint. Different queues/subjects can be consumed at different speeds: an application may observe COMMIT before all rows arrive.

COMMIT contentHash is the `Codec` SHA-256 of the normalized `SourceTransaction` projected through this destination's mappings. A consumer subscribed to every mapped namespace can reconstruct it from BEGIN's transaction ID/generation/position/kind/attributes and ordered ROW.change values. A consumer of only some namespaces cannot claim to verify the entire hash. Transport epochs are headers outside immutable bodies. Track generation/sequence to prevent late old publications from overwriting newer state; timestamps are not source order.

Neither the NATS duplicate window nor Rabbit message IDs replace durable consumer deduplication. Consumer ACKs, crashes, transaction staging capacity, missing rows and long outages require a consumer recovery protocol; this version does not ship an automatically running materialization consumer.

Kafka producer idempotence also does not cover all replay after replacing a producer instance. Broker offsets are not source sequences. Handle late old-owner publications through generation/epoch/logical sequence/event ID, not physical offset alone. Consumers selecting one namespace filter envelopes and verify that namespace's expectedChanges.

## Recovery and FAQ

**Disconnect/restart:** retryable failures preserve checkpoints, reconnect, revalidate established resources and replay unconfirmed work. Permanent permission/routing/property failures pause only that destination. Repair and select its generation-bound Resume action in the UI.

**Missing queue/stream:** `MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED` requires restoring original broker storage or a recovery plan covering consumers, missing history and a new snapshot. Creating an empty resource and pressing Resume cannot prove historical completeness. An administrator purging/replacing a same-name resource or changing broker policies cannot be detected by an existence check alone; reconcile the data.

**Cross-target atomicity:** destinations confirm independently. One may succeed while another fails. There is no cross-database/broker distributed transaction. Source history remains until lagging subscribers catch up; quota exhaustion stops capture rather than dropping their data.

**Pause/cutover:** message destinations return `UNCONFIRMED_IN_FLIGHT_PUBLICATION`. A journal epoch cannot retract a broker request already in flight. Fence/stop old producers, establish downstream catch-up barriers, reconcile and isolate business writes before cutover. Automated cutover remains in development.

**Oversized messages:** `MESSAGE_TOO_LARGE` preserves the transaction checkpoint. Align application/broker limits and consumer memory. Transparent fragmentation/external LOB storage is unimplemented. Large source transactions, catalog memory and growing receipt history still require resource work; there is no hardware-independent capacity guarantee.

**Redis confirmation does not arrive:** inspect AOF health, required replica AOF fsyncs, replication lag, disk and ACL. `REDIS_DURABILITY_NOT_CONFIRMED` or `REDIS_CONNECTION_CHANGED_DURING_CONFIRM` leaves publication unconfirmed and replayable, even if XADD already reached the server. Fix the cause without deleting stream history or weakening a running task's durability configuration. The UI's source snapshot rows are source preparation progress; per-destination snapshot confirmations are separate and still do not prove consumer completion.

**Verification:** run `SYNC_MAVEN_CACHE=/path/to/cache bash tests/messaging-run.sh`. It creates/restarts/removes only its own Compose project. See [validation](validation.md) for versions, results and remaining cluster/TLS acceptance.

Protocol references: [Kafka 3.9 Java baseline](https://kafka.apache.org/39/operations/java-version/), [producer configuration](https://kafka.apache.org/39/configuration/producer-configs/), [Rabbit Java client/Java 8 baseline](https://www.rabbitmq.com/client-libraries/java-client), [Rabbit reliability](https://www.rabbitmq.com/docs/reliability), [NATS Java client](https://github.com/nats-io/nats.java), [JetStream](https://docs.nats.io/learn/jetstream/). Protocol documentation does not substitute for this project's environment acceptance.

Redis references: [WAITAOF same-connection semantics and returned counts](https://redis.io/docs/latest/commands/waitaof/), [persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/), [Jedis](https://github.com/redis/jedis). The current client is Jedis 8.0.2 using its single-connection API.

## Site acceptance

Reproduce the production broker, replication, network, storage, Rivomesh journal and business consumer configuration in an isolated environment. Record component versions, artifact digests, topology, fault timestamps and the expected recovery endpoint. Write transactions with unique event IDs before, during and after each fault. Record the source position, Rivomesh publication cut, native broker position and consumer business checkpoint. After consumption reaches the agreed source cut, reconcile event IDs, content digests, complete transactions and approved gaps. Physical redeliveries are allowed. The consumer commits each business event once.

### Independent physical hosts

| Scenario | Pass condition |
| --- | --- |
| Power off the physical host of the active broker, including processes placed on the same machine | Eligible surviving replicas elect or promote a broker. Rivomesh reconnects through a configured endpoint and replays from its original checkpoint. Consumers resume from their original checkpoint and receive the backlog |
| Partition broker replication or limit broker reachability to only some Workers | The eligible side continues serving. A minority or fenced broker or Worker cannot advance the confirmed cut. The original task catches up after connectivity returns. Exercise election, replication, publication and consumer paths independently |
| Move a stable endpoint from the old broker to the promoted broker, including DNS, load balancing or the management API | Check DNS caches, stale TCP sessions, certificate hostnames, ACLs and configured fallback endpoints. Keep the task configuration. For profiles that require external promotion or routing, record the steps and elapsed time |
| Bring back the former primary or a fenced Worker after takeover | Election and journal fencing remain effective. The old primary rejoins in its expected passive or follower role. Consumers check event IDs, generation and sequence so late deliveries preserve current business state |
| A broker failure also affects the shared journal, control store or peer destinations | Check each destination independently. Healthy peers continue while the journal is available. If journal writes are unavailable, capture preserves the last established position and resumes when the journal recovers |

Map broker and volume placement to physical machines. Containers, VMs or Kubernetes Pods on the same underlying host share its failure. Document each broker's configured confirmation and promotion rules. Examples include Kafka ISR, RabbitMQ business queues and receipt-stream replicas, Pulsar metadata and ledger quorums, RocketMQ Controller and synchronized replicas, Redis AOF acknowledgement, and the ActiveMQ shared-store lock.

### Independent storage failure domains

| Scenario | Pass condition |
| --- | --- |
| Detach a broker volume, make it read-only, delay I/O or exhaust free space | Confirmations continue while sufficient durable replicas remain. Otherwise the last confirmed position holds, the available journal preserves the backlog and alarms fire. Recover the original store or rebuild the replica from surviving history, then drain the backlog |
| Lose one complete storage failure domain | Isolate volumes, controllers or zones according to actual shared dependencies. Verify the surviving broker replicas and Rivomesh journal, then reconcile the latest recoverable confirmed position |
| Remount the original volume during takeover | Only the authorized writer holds the volume. The former process loses write access. Compare the native queue, topic or stream identity, preceding receipt and consumer checkpoints before and after takeover |
| Restore an older backup, create an empty resource with the same name, or remove a confirmed receipt | Keep the old progress and block unverified continuation. Identify which history can be recovered from surviving replicas, a trusted backup, the source log or the Rivomesh journal. Use an approved new baseline and consumer reconciliation if required history is unavailable |
| Lose every recoverable replica or the Rivomesh journal volume | Measure the latest recoverable position, record any missing range and actual data loss, then reconcile the restored resources or new baseline. Consumers reopen at a verified checkpoint |

Named volumes can share a disk, array, CSI backend or zone. Qualify replica isolation against the actual failure domains. For the ActiveMQ shared-store profiles, exercise storage-service failover itself and verify the original lock, queue identity and receipts after recovery.

### Sustained production load

1. **Fix hardware and workload tiers.** Record host and container CPU and memory, JVM limits, disk type and capacity, fsync latency, network bandwidth and inter-host RTT. Fix replication, TLS, journal placement and retention. Use representative distributions of message sizes, transaction sizes, tables, concurrent tasks, destinations and consumer groups.
2. **Exercise steady load, peaks and offline backlog.** Run at the normal ingest rate across a representative retention, archive or compaction cycle. Apply peak traffic, large transactions and slow consumers. Keep the source writing while interrupting the broker, consumer and Worker in separate runs. Restore them after the maximum expected outage and measure catch-up while new writes continue.
3. **Measure source, broker and consumer progress separately.** Record source transactions per second, broker-confirmed messages and MiB per second, durable consumer commits per second and end-to-end P95/P99 latency. Record backlog count, bytes and oldest age, redelivery, retries, alerts, CPU, memory, GC, disk and network. Measure from fault injection to the first recovered confirmation and separately to the consumer reaching the agreed source cut.
4. **Judge results against the deployment's objectives.** Backlog must stabilize at steady load and drain inside the recovery window. Resource use must stay within the agreed budget. Under overload, verify throttling, quotas and alerts, and confirm retained data can be replayed. Any gap caused by failure, expiration or approved skipping must be locatable and reconcilable.

For a rough estimate, divide the backlog by the difference between the sustained recovery consumption rate and the continuing arrival rate. Use matching units. Catch-up at the current arrival rate is impossible when the difference is zero or negative. Repeat each hardware tier and record the observed range. The current one- and two-vCPU RabbitMQ measurements cover a fixed 400-row local backlog. [Measurement method](performance.md) · [RabbitMQ samples](../verification/README.md#rabbitmq-recovery-under-cpu-quotas)

## RocketMQ native TCP profile

The `ROCKETMQ` publisher is implemented using Java-8-compatible native client 5.5.1 with isolated dependencies. Real native-broker confirmation, client/broker restart, unsafe flush refusal and lost-topic protection passed (`target/rocketmq-transport-cached.log`); mixed snapshot/CDC, worker kill and three broker restart rounds passed (`target/messaging-rocketmq-mixed.log`, 49 executions). The earlier single-broker acceptance leaves ACL and TLS for separate verification. The default profile is a single `ASYNC_MASTER` broker group with **one local synchronous disk copy**, not a synchronous replicated or Raft guarantee. The default profile uses `replicas: 1`. Username, password and token remain reserved for an authenticated profile. Use a trusted network for this profile.

Configure `rocketmq://nameserver:9876`, optional additional NameServers in `messaging.endpoints`, `cluster`, `broker`, `topic` and `minimumRetentionHours`. The URI is a native TCP NameServer, not a 5.x gRPC Proxy. `topic` is a prefix of 1–48 characters (letter first, then letters/digits/underscore/hyphen). The physical topic is `<prefix>_<64-hex task/subscription/generation binding>`. The UI exposes that actual name once the journal generation exists. New generations receive different names; restarting the same generation reuses its name. Reserve these names exclusively for Rivomesh and prohibit external creation, deletion, expansion or writes.

### Opt in to Controller broker promotion

Set `messaging.rocketmqControllerEndpoints` to every trusted native Controller address advertised by the group and `messaging.replicas` to `2`. The target URL and additional `messaging.endpoints` continue to be NameServer addresses. In the console's RocketMQ target settings, enter the Controller addresses with ports, separated by commas. The wizard sets the minimum copy count to two. Leaving the field empty uses the original single asynchronous-master profile.

```yaml
url: rocketmq://rocketnamesrv:9876
messaging:
  cluster: BusinessCluster
  broker: broker-a
  topic: sales_events
  replicas: 2
  rocketmqControllerEndpoints:
    - rocketmq://rocketnamesrv:9877
```

Prepare one broker group with exactly three configured data replicas and independent storage. The trusted Controller must use clean election. The elected Controller and a majority of the advertised membership must report the same leader. Use the advertised host names and ports. Before publication, the current broker master address and replica ID must agree with the NameServer's active route and the live broker settings. Every active SyncStateSet member must be live, and at least two must remain. Use Controller mode with `SYNC_MASTER` on the active broker, `SYNC_FLUSH`, `allAckInSyncStateSet=true`, `minInSyncReplicas=2`, `syncFromLastFile=false` and `asyncLearner=false`. Apply the retention, forced-cleanup and automatic-topic settings below to all replicas. This profile uses the AutoSwitch CommitLog, with DLedger CommitLog disabled. [RocketMQ Controller deployment](https://rocketmq.apache.org/docs/deploymentOperations/03autofailover/)

Each physical topic includes its journal generation. An uninitialized binding can create its topic on the proven active broker. The adapter waits for the configured queue count to become visible on the safe SyncStateSet before writing the owner or events. An initialized binding always checks retained metadata and its native history. If topic configuration or a safe route is still catching up after promotion, the publisher retries and keeps the last durable confirmation. Fewer than two live synchronized copies prevent publication.

When the confirmed master or term changes, the adapter closes the old SDK connection. It sends synchronously directly to the validated active address, verifies the native message and checks the same Controller and replica view before accepting the receipt. It retains the existing topic generation and `ROCKETMQ_OFFSET_V1` coordinates. A lost or uncertain acknowledgement can still replay an event ID. A confirmed payload mismatch requires investigation before recovery. Conversion between durability profiles requires an explicit migration plan because the Controller profile has its own configuration fingerprint.

The RocketMQ 5.5.0 acceptance used a running embedded Controller and three independent Broker volumes. The production publisher retained queue offset 1 and physical offset 451 through master epoch 1 to 2, confirmed the next event at 2 / 906, and reopened from its native receipt. After the remaining follower stopped, the confirmed receipt and the broker queue tail stayed unchanged. A separate MySQL 8.4 CDC run verified that the packaged Worker reopens the original journal and snapshot after a process kill and broker promotion. With one live replica, MySQL capture continues into the journal while the publication receipt and queue remain at the preceding cut. Restoring the original follower lets the same Worker deliver the waiting GTID. Both live replicas confirm the same COMMIT bytes. A third test used three Controllers and a separate NameServer. After the Controller leader was killed, the Worker confirmed a new transaction on the existing broker route with the same writer epoch. With only the elected Controller still reachable, capture retained a new MySQL transaction in the journal and the Worker left the native receipt and both broker queues unchanged. Restarting an original Controller on its retained volume restored the majority. The same Worker delivered the waiting transaction at the previous queue tail. For a prolonged outage, check that all advertised Controller addresses are configured and restore the original Controller stores. Source capture remains subject to journal quota. If a healthy quorum reports `ROCKETMQ_CONTROLLER_TOPIC_METADATA_PENDING`, compare the exact generation-bound topic configuration across its live replicas. When both original copies are missing, restore the original stores and confirm the retained receipt. A replacement requires a reviewed rebuild and consumer cutover. The fixture deletes the topic on both live brokers and verifies that Worker restart preserves the prior receipt while capture continues. Host or disk loss, DLedger CommitLog, TLS and ACL have separate acceptance requirements. Keep NameServer, Controller and broker traffic on the trusted network. [Native fixture and reproduction](../../tests/rocketmq/controller-promotion.md)

### Topic and retention settings

Preparation reads broker configuration and by default creates one read/write queue on the selected broker group. The broker must have `flushDiskType=SYNC_FLUSH`, `transientStorePoolEnable=false`, `autoCreateTopicEnable=false`, `cleanFileForciblyEnable=false`, and `fileReservedTime >= minimumRetentionHours` (default 87600 hours). The default mode rejects replicated groups. The optional Controller profile requires the live checks above. Deploy these durability settings at broker startup; do not change storage mode live. The client sends persistent synchronous messages with waitStoreMsgOK and accepts only `SEND_OK`; disk/slave timeout statuses do not advance the journal checkpoint. Retries can duplicate events with the same stable ID.

Queue offset 0 contains an ownership manifest identified by user property `rivomesh_publication_manifest`. Consumers must filter this manifest before decoding JSON envelopes. Subsequent messages use the common event envelope and `rivomesh_event_id`, `rivomesh_channel`, `rivomesh_key` properties. By default all logical tables/control channels share queue 0. Consumers deduplicate and verify SNAPSHOT_END, COMMIT and row counts. A native pull fixture replayed three identical events after the local business transaction committed and before its group offset advanced. A new client read the saved offset, ignored the existing event IDs with matching digests, applied the next GTID and then advanced the group offset. Business commits and publisher receipts are tracked separately.

The manifest permits a crash between topic creation and publication to finish on restart. A nonempty topic with another manifest, missing initialized topic, changed queue/policy, or expired offset 0 blocks with a recovery error. Each publication batch rechecks broker settings, topic shape and manifest. No automatic empty-history replacement is permitted. Retention is **finite**: plan downstream archival and a verified rebuild before its horizon; large retention values are not infinite storage. Storage loss, manual cleanup, quota and retention expiry require a recovery plan. Monitor broker disk capacity; do not lower retention to clear pressure silently.

Run `bash tests/rocketmq-transport-run.sh` for the actual release-JAR/broker test. The test uses isolated native broker 5.5.0, no host ports, startup data-volume ownership initialization and removes only its Compose project. The default anonymous single-node test does not validate ACL, TLS, power loss, controller/DLedger, replica failover or sustained throughput. Protocol references: [server configuration](https://rocketmq.apache.org/docs/4.x/parameterConfiguration/02server/) and [native client source](https://repo.maven.apache.org/maven2/org/apache/rocketmq/rocketmq-client/5.5.1/rocketmq-client-5.5.1-sources.jar).

A matching manifest alone does not prove retained confirmed history. RocketMQ now also persists and verifies a native confirmation receipt as described below. Other message transports still need their own rollback-detection profiles; do not infer that this protects every broker product.

RocketMQ broker-native promotion is verified. The original default profile refused Controller mode. The optional profile uses the requirements above. [Native evidence](../verification/README.md#rocketmq-broker-controller-promotion-and-topic-metadata)

### RocketMQ native confirmation receipts

After a successful publication batch, the journal saves a generation-bound native receipt before schema/snapshot/transaction receipts advance. New table `publication_transport` contains one small row per subscription; this additive table is created when opening existing journals. Its update is lease-fenced and compares the previously read receipt, so a stale worker cannot replace a newer receipt. Confirmation loss or an uncertain metadata commit still replays stable IDs.

Set `messaging.rocketmqQueues` to 2–24 on a new standalone or Controller target. Each queue starts with its own manifest. Schema reaches all queues. Transaction ID keeps BEGIN, ROW and COMMIT together, and snapshot ID keeps one snapshot together. Order is local to each queue. Separate groups read independently and workers in a group can divide queues. Deduplicate by event ID across retries and schema copies. Consumer offsets are independent of publication receipts.

`ROCKETMQ_QUEUES_V1` records the manifest position, queue and CommitLog offsets and content digest per queue. Resume checks every queue. Only a complete batch advances the checkpoint. For a layout change, drain at a transaction boundary, save consumer offsets and the publication checkpoint, and initialize a separate target generation. Keep the old topic through reconciliation. With Controller replication, the publisher verifies each queue’s manifest and saved receipt on the synchronized replicas and rechecks the active route before advancing. Offline append and gap notices require the single-queue profile.

`ROCKETMQ_OFFSET_V1` binds the physical topic, queue offset, CommitLog byte offset and a SHA-256 digest of the stable event ID plus message body. On reconnect and before each publication batch, native `viewMessage` reads the CommitLog record and verifies that receipt. This avoids treating asynchronous ConsumeQueue indexing lag as lost confirmed data. Missing, replaced or changed confirmed records block that destination with `ROCKETMQ_CONFIRMED_HISTORY_*_REBUILD_REQUIRED`, before further publication or resource creation. Normal restart resumes against the saved receipt. An existing publication without its required native receipt blocks with `PUBLICATION_TRANSPORT_UPGRADE_REQUIRES_PLAN`; a new binary does not invent an unsafe baseline for an older task.

`target/rocketmq-native-progress-restore.log` passed the actual release-JAR test: stop broker, copy its nonempty volume after the first confirmation, restart and confirm another event, restore the older volume, verify the first event remains while the second is missing, and reject continuation with the saved later receipt. It also rejects a changed content digest and accepts a matching receipt through client restart. `target/messaging-native-progress.log` additionally passed 53 executions: the actual release JAR, six message products plus PostgreSQL, worker kill and three all-broker stop/start rounds with native receipt recovery.

These checks protect the saved confirmed record; they are not an arbitrary-history checksum or consumer business checkpoint. Keep the ownership/retention/storage requirements, consumer count/order verification and archival plan. Do not delete the transport receipt or force a lower offset to bypass failure. A validated recovery/rebuild plan is required when confirmed history has been lost. Receipt rows and other metadata require physical storage headroom beyond the logical event quota.

## Artemis Core retained-queue profile

### Read an Artemis CORE queue

In the web console, enable the **Source** capability on an ActiveMQ Artemis
connection and configure the direct CORE endpoint, Broker name and source
login. Test the connection, select its saved revision in a task, and enter the
queue and optional message-size limit. Export keeps the role reference and
queue settings together.

Use V1 YAML with `source.type: ACTIVEMQ_ARTEMIS`, `databases: [artemis]` and one or more PostgreSQL targets in `INCREMENTAL_ONLY` mode. Configure `source.artemis.url` as `artemis://host:61616`, set `source.artemis.queue` to a pre-created queue, and supply `source.username` and `source.password` through the protected configuration. Map `artemis` to a schema in each target. The destination contains an append-only `messages` table with the source, queue identity, native message ID and bytes.

Provision a durable, destructive, exclusive ANYCAST queue with a single consumer and an address matching its name. Use synchronous broker persistence, unlimited delivery attempts and no expiration or automatic deletion. A single ordered producer should publish durable CORE Bytes messages at normal priority. The source checks the broker node and native queue ID. It commits the broker acknowledgement after the journal records the message and refuses a new physical queue or a lower native message ID. Retain the original broker and journal data directories for recovery. This profile uses a direct connection on a private network. Qualify TLS and alternate HA setup separately.

The native fixture uses Artemis 2.57.0, CORE client 2.19.1 and PostgreSQL 17.12. It verifies transactional acknowledgement with PostgreSQL offline, delivery after the original broker and controller restart, and refusal of a recreated queue without changing the delivered rows. [Native test](../../tests/artemis-ingress-native.py)

`ACTIVEMQ_ARTEMIS` is a separate product from ActiveMQ Classic. Configure `artemis://host:61616`, username/password, explicit database mappings and `messaging.stream` as a 1–48-character queue prefix (letter first, then letters/digits/underscore/hyphen). `messaging.broker` optionally checks the broker name. The first profile accepts one entrance, `replicas: 1` and no token/extra endpoints. The physical queue is `<prefix>.<64-hex pipeline/subscription/generation binding>`; the UI exposes it after generation initialization.

The client speaks Core protocol through isolated `rivomesh-artemis-transport`. Rivomesh pins Core client 2.19.1 with private Netty 4.1.130 and separate logging and JSON libraries. The archived profile used broker 2.57.0, which has its own runtime. Current Workers use Temurin 21. This is a tested compatibility profile, not a claim that every older client/broker/security configuration is supported.

The broker must enable persistence, transactional and nontransactional journal sync; preparation reads these runtime attributes. Keep `journal-datasync=true` in the broker configuration: the management attributes used here do **not** independently expose/verify that setting. The supplied [broker fixture](../../tests/artemis-broker.xml) sets it explicitly and uses NIO. Physical storage durability and power-loss acceptance remain separate requirements. A synchronous Core transaction commit precedes publication receipts; lost confirmations still permit stable-ID duplicates.

Use a dedicated address-settings match such as `rivomesh.#` for that prefix. Disable auto-create queues/addresses and all auto-delete variants for business resources; the service explicitly creates its first reserved queue. Disable expiry (`no-expiry=true`, or all expiry delays -1), last-value/ring/purge behavior and delivery discard (`max-delivery-attempts=-1`). PAGE/BLOCK/FAIL address policies are accepted; DROP is rejected. A persistent non-destructive ANYCAST queue with exactly one queue bound to its address is required. Existing incompatible resources are refused. Do not change `journal-datasync` or these policies underneath a running task.

Management travels over the same authenticated Core connection, not a separate HTTP admin URL. It uses a temporary non-durable `activemq.management.<uuid>` reply queue. Grant the needed management, temporary-queue create/delete, send/consume/browse rights and allow cleanup for this internal prefix. Check creates no business objects; its temporary control channel closes afterward. Do not apply the business no-create policy to this reply prefix. The example fixture separates these address settings; merge the relevant settings into an existing deployment rather than replacing its entire broker configuration blindly.

Queue offset/record ordering is internal to Artemis. A retained ownership message carries `rivomesh_publication_manifest`; consumers filter that property **before** decoding subsequent bytes as the common JSON envelope. Published properties carry `rivomesh_event_id`, `rivomesh_channel`, `rivomesh_key` and the common headers. Normal consumer ACK does not delete messages from this non-destructive queue. After reconnect consumers may receive older events again and must use durable deduplication/business checkpoints. Native Core byte consumption is tested; AMQP/JMS consumer variants still need their own interoperability acceptance.

The service binds the broker's persistent node ID and queue ID in the journal after preparation. Missing initialized queues, changed incarnations, wrong ownership or unsafe queue shape block before publication receipts advance. Preparation can finish an interrupted empty reserved queue; initialized resources are not replaced. The identity is rechecked around publication. After each confirmed batch, the journal also saves `ARTEMIS_RECORD_V1` with physical queue, native message ID, event ID and a length-prefixed event/body SHA-256. Before resuming or sending another batch, a filtered Core browser checks that exact persistent record and content. Missing/changed history blocks even when a restored older nonempty backup retains the same node/queue IDs. This checks the last saved confirmation, not every earlier record or downstream business checkpoint. Existing publications without a native receipt require an explicit migration/rebuild plan; never clear metadata to continue. An empty initialized replacement is rejected without writing a new ownership message.

**Why does ACK retain history?** This profile intentionally keeps the publication log. Plan disk capacity, consumer archival and an explicit rebuild/retention workflow; normal consumer ACK does not reclaim this queue. **Can I use an ordinary destructive queue?** No; it fails profile validation. **Can I point this at ActiveMQ Classic?** No; Classic has a distinct protocol/profile and is not implemented by this adapter. **Why did Check fail with permissions?** In addition to data access, Core management needs its temporary reply-channel grants. The response does not expose credentials or message contents.

`target/artemis-transport-volume-fixed.log` passed Java 8 client/current-broker publication, exact bytes/key/channel, non-destructive consumer ACK, broker/client restart with stable identities, unsafe queue refusal and missing initialized queue protection. Its first failed log concerned isolated data-volume permissions, not protocol acceptance. `target/artemis-wiring-unit.log` passed 44 core executions; `target/ui-artemis-fixed.log` passed 17 DOM cases after fixing a product-switch credential visibility bug. Earlier seven-message-product runs failed (timeouts); the later focused case passed as separately recorded below. Cluster, paging-pressure, TLS, power-loss and broader version/security acceptance remain pending. [Management API](https://artemis.apache.org/components/artemis/documentation/latest/management.html), [persistence](https://artemis.apache.org/components/artemis/documentation/latest/persistence), [address settings](https://artemis.apache.org/components/artemis/documentation/latest/address-settings.html).

`target/artemis-native-progress-final.log` passed against the actual release JAR: snapshot the stopped isolated broker volume after one confirmed record, publish a later record, restore the older nonempty volume, prove node/queue IDs are unchanged, and reject the later receipt. Matching receipts resume; altered digests, malformed receipts and empty replacement queues are rejected. The empty replacement remains empty. `target/ui-artemis-native-progress.log` passed 17 DOM cases. Seven-product mixed recovery is being rerun separately after a previous run recorded source/HTTP timeouts during host sleep. These results do not prove cluster, TLS, paging pressure or power-loss behavior.

### Shared-store primary and backup

Configure one stable TCP entry for the active member of the same shared-store pair. Share the bindings, message journal, paging and large-message directories. Route new connections only to the active Core broker. The publisher still uses one `artemis://` endpoint and the retained queue identity. [Artemis shared-store HA](https://artemis.apache.org/components/artemis/documentation/latest/ha)

The Artemis 2.57.0 fixture uses two processes, one shared journal on the fixture host and a stable loopback entry. The standby activated after primary SIGKILL. The publisher kept the previous confirmation while the entry was isolated. After rerouting, it verified the native receipt, broker and queue identity and confirmed the same pending event. Ordinary consumer ACK left both events in the retained queue. Validate storage failure domains, broker TLS, automatic failback and capacity in the deployment. The promoted backup preserves the last confirmation after deleting its initialized queue and refuses to recreate it. [Native failover](../verification/README.md#artemis-shared-store-primary-and-backup) · [Native queue loss](../verification/README.md#artemis-promoted-backup-queue-loss)

## Admin retry diagnostics and focused recovery reruns

`PULSAR_ADMIN_TIMEOUT` means a client-side admin timeout; `PULSAR_ADMIN_CONNECT_RETRY` means a failed connection. The SDK can wrap either in an exception whose default status is 500, without receiving an HTTP 500 response. Check broker access logs before diagnosing a server error. `PULSAR_ADMIN_REQUEST_FAILED` preserves an ambiguous generic SDK failure without inventing an HTTP response. Actual HTTP response failures retain their status codes. Credential-provider/TLS rejections are permanent configuration faults; this classification does not constitute TLS interoperability acceptance.

Snapshot preparation now emits deduplicated retry diagnostics with exception classes and stack locations, excluding exception messages, credentials, SQL and rows. A transient network fault retains RUNNING and the existing error generation; no manual resume should be needed. Inspect host/VM load, heap/direct memory, broker readiness, network and configured request timeouts rather than assuming a hardware-independent startup/catch-up deadline.

After a full build, a focused fault rerun can reuse the accepted release and compiled tests:

```bash
RIVOMESH_TEST_PREBUILT=1 bash tests/messaging-run.sh
```

The checker verifies the packaged runtime, the compiled inputs, and the pinned JUnit console checksum. This option runs one pipeline case. The default invocation builds and runs the wider suite. Failed runs retain full Pulsar logs and bounded logs for other brokers under `target/broker-tests/<project>/`. Cleanup affects only that test project. `RIVOMESH_TEST_JAVA_OPTIONS` optionally adds diagnostics such as `-Xlog:gc` to the isolated test and Worker on Temurin 21.

Archived focused acceptance `target/messaging-pulsar-gc-diagnostics.log`: **one real pipeline case passed, zero failed/skipped**, on the actual Java 8 release JAR (256 MiB worker heap). PostgreSQL plus Kafka/RabbitMQ/NATS/Redis/Pulsar/RocketMQ/Artemis complete snapshot/CDC, worker kill and three all-message-broker stop/start rounds; SQL continues during broker outage, retry diagnostics persist and clear automatically after catch-up. Finally deleting Artemis's initialized queue pauses only that target while all other subscriptions catch up. Native receipts restore through restart. This took about 590 seconds on the busy shared host, with Java 8 GC diagnostics enabled; no heap/deadline increase was used. It is one focused case, not a fresh pass of the entire 54-execution Maven suite, nor a general capacity/recovery-time promise.

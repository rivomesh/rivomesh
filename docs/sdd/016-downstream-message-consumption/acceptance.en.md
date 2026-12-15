# RM-SDD-016 · Acceptance

| Acceptance | Criteria | State |
|---|---|---|
| AC-MC-01 | Independent applications can each consume a publication from one destination and share work within a group, subscription or queue according to broker semantics. A task can still publish to multiple destinations. | DONE |
| AC-MC-02 | A precreated exchange routes to two durable business queues via native bindings. Workers share queue deliveries and recovery verifies an independent receipt after business ACKs. An unroutable publication leaves the checkpoint intact and a same-name exchange with a different owner pauses the target. | DONE |
| AC-MC-03 | One Virtual Topic publishes to multiple durable business queues that consume without a RivoMesh selector. Business publication and its private receipt share a broker transaction. | DONE |
| AC-MC-04 | Verify durable subscription queues and consumer takeover while business ACKs leave independent publication receipts and ownership evidence intact. | DONE |
| AC-MC-05 | Kafka, RocketMQ and Pulsar preserve receipts for affected native partitions or queues. Verify replay, transaction or business key routing, and topology cutover. | DONE |
| AC-MC-06 | Verify independent groups and worker sharing with JetStream and Redis Streams. Distinguish online EMQX acceptance from recoverable offline delivery. | DONE |


## Local Docker acceptance

- **MC-02** · RabbitMQ 4.3.8. Two durable business queues receive a copy each and two workers share one queue. Business ACKs leave the private receipt readable. Replaying after a simulated confirmation interruption preserves event IDs. A mandatory return leaves progress intact. A new exchange owner invalidates the old proof. Direct queue publishing also passes. [Test](../../../tests/rabbit-exchange-native.py)
- **MC-03** · ActiveMQ Classic 5.19.12. Two Virtual Topic queues receive a copy each without the EVENT selector. Reopening verifies receipts after business ACKs. Denying the receipt write rolls back the transaction in both business queues. The existing single-queue shared KahaDB takeover test also passes. [Test](../../../tests/classic-virtual-topic-native.py) · [Single-queue takeover](../../../tests/classic-shared-store-run.py)
- **MC-04** · Artemis 2.57.0. Two multicast queues receive a copy each and two workers share one queue. Business ACKs drain the queues while the private digest remains readable. Removing all business queues blocks publication and preserves the receipt. [Test](../../../tests/artemis-multicast-native.py)
- **MC-06** · NATS 2.11.8 LimitsPolicy and Redis 7.4.2 Streams support independent groups and shared work within a group. ACKs preserve stream history and other group state. See below for the EMQX offline and alternate JetStream retention checks. [JetStream test](../../../tests/nats-cluster-run.py) · [Redis test](../../../tests/redis-promotion-run.py)

Existing targets retain their own configuration and recovery paths. The new named destinations are opt-in. Switching an active target requires reviewing its saved position, original broker resources and target configuration. These local fixtures performed no live migration.

RabbitMQ, Classic Virtual Topic and Artemis used the Temurin 21.0.13.1 candidate with SHA-256 `c994ac833d13c409142a8a1d5b4937732dd59b1318cf58d5768ecc9d439af704`. Redis, JetStream and the Classic single-queue takeover used the earlier candidate `ca5b920614b616ac8d7eca7122e82ec81cbb25fe6441a3f7d4d7aa67cb724764`.


## Kafka partitioned publication and Pulsar Shared acceptance

- **MC-05** · Kafka 4.1.2 with two precreated partitions. The packaged publisher and JDBC journal verify schema distribution, transaction and snapshot routing, independent groups, sharing and member takeover. Replaying an accepted batch at the original cut preserves event IDs and bytes. Deleting a confirmed record, expanding the topic and replacing its UUID all prevent checkpoint advancement. [Kafka native test](../../../tests/kafka-partitions-native.py)
- **MC-01** · Pulsar 4.0.14 with the existing nonpartitioned topic. Independent subscriptions each receive all publications. Two workers share one Shared subscription and business ACKs preserve publisher recovery. [Pulsar native test](../../../tests/pulsar-shared-groups-native.py)

Both tests used Temurin 21 candidate `8152e1fbece6f9187b8b627f275419359ecd5175bf2ca704fc176104265f9611`. Local acceptance covered delivery semantics on two partitions and verified that the 32-partition cut fits the journal and reopens correctly.

The existing single-partition control-notice path passed its three-broker native regression. A lost commit response recovered its original receipt, and a same-name replacement rejected replay while the publication checkpoints stayed unchanged. [Regression fixture](../../../tests/kafka-notice-writer-run.py)


## Pulsar native partitions

- **MC-05** · Pulsar 4.0.14 with two native partitions. Both independent subscriptions receive each schema and transaction event, and two members of one Shared subscription divide a single copy. Transactions publish in order on their selected partition. After both subscriptions ACK, reopening at the saved cut verifies the original entries on both partitions. Replaying after a confirmation interruption preserves event IDs and bytes. A changed physical ownership marker, corrupt receipt digest, expanded layout and same-name replacement each block recovery before the checkpoint can advance. The 30-partition receipt fits the journal limit in a serialization test. [Pulsar native test](../../../tests/pulsar-shared-groups-native.py)

The Temurin 21 candidate had SHA-256 `2005b7ea200ddfc11675f6fc3d8ffb5b0776bc17ebffcf057c82a7b94682fb4a`. The 58 selected Java tests, 432 console tests and artifact check passed. The same candidate passed the existing nonpartitioned Shared scenario.


## EMQX online groups and offline durable sessions

- **MC-01 / MC-06** · MySQL 8.4.13 to EMQX 5.8.8. One ordinary subscription and a separate Shared group each receive all events. Two members of a second Shared group divide those same deliveries. With a single offline ordinary durable subscription, the packaged task receives PUBACK and advances its delivery checkpoint. After the broker restarts with its data intact, the original client ID resumes the session and receives the events. The no-match case preserves the journal checkpoint. The raw MQTT test observes reason code 0 for the offline durable session and tests redelivery of an unacknowledged packet. With durable sessions enabled, Shared receives SUBACK 0x9E at session expiry 120 and QoS 1 at expiry 0. This profile cannot guarantee offline Shared delivery. Cross-broker durability remains unqualified. [Pipeline fixture](../../../tests/emqx-target-native.py) · [Native MQTT fixture](../../../tests/emqx-mqtt-qualification.py)


## JetStream retention and separate work queues

- **MC-06** · NATS 2.11.8 with three TLS peers. Interest retained the original entry until both independent consumers ACKed. WorkQueue rejected the second overlapping durable group and deleted the entry after ACK. Both policies are unsuitable as the direct publication stream because recovery reads the original entry. A native WorkQueue sourced from the Limits stream independently removed its ACKed copies while all original publication entries remained readable. The same candidate also passed the existing Limits consumer groups, leader takeover, quorum loss and restoration, and original-stream protection checks. [JetStream fixture](../../../tests/nats-cluster-run.py)

- **MC-01 / MC-05** · RocketMQ single broker, two queues. Native pull clients with explicit assignment split queues in one group. Another group read both. A replacement client recovered both group offsets. Reopening the publisher at the old cut replayed stable IDs and bytes. Corrupting the second receipt blocked recovery. Two LitePull members also split the queues automatically. After one exited, the survivor took over and read the next publication from the transferred queue. A queue-count mismatch blocked recovery. [Native test](../../../tests/rocketmq-transport-in-container.sh)

- **MC-05** · Kafka 4.1.2, 32 partitions. The packaged publisher routed an update and deletion by the same key. End offsets included schema and both transaction boundaries on every partition and a private marker on partition zero. The full checkpoint reopened successfully. Shared routing tests cover snapshots, deletes and missing keys.

- **MC-04** · IBM MQ Developer 9.4.5.1, local Docker. Two durable topic subscriptions each delivered the same persistent messages. Two shared input handles on separate clients split work. After one backed out and disconnected the survivor received the uncommitted message. Both business queues drained independently of the publisher receipt. Disabling puts on the receipt queue rolled back both deliveries. Removing all subscriptions prevented further receipts. Clearing the private test queue blocked resume. [Native test](../../../tests/ibm-mq-pipeline-native.py)

- **MC-01 / MC-04** · [MySQL → IBM MQ](../../../tests/ibm-mq-pipeline-native.py) on local Docker with IBM MQ Developer 9.4.5.1. One task delivered concurrently to a local queue and a topic. Both durable subscriptions received byte-identical events and one COMMIT each before and after restarting the queue manager on its original volume. Capture continued during the outage. Recreating the local queue blocked the affected destination. Run with an authorized Developer license, the external IBM client and JDK 21. The topic run covered TCP. It did not exercise TLS or multiple queue managers.

## Replicated failover on local Docker

- **MC-05** · [Kafka](../../../tests/kafka-partitions-native.py) `--replicated-tls`. Three KRaft nodes, two partitions, three replicas each and minimum ISR two. Clients trust a private CA. After killing the leader of partition 0, resume the original cut, publish schema to both partitions and reopen to verify the new cut.
- **MC-05** · [Pulsar](../../../tests/pulsar-quorum-run.py) `--secure-metadata-quorum`. With TLS and token authentication, both partitions retain their receipts and accept further writes after owner loss and BookKeeper recovery. A separate nonpartitioned check blocks confirmation with one bookie.
- **MC-05** · [RocketMQ](../../../tests/rocketmq-controller-promotion.py) `--product --memory-stores`. With three Controller-managed replicas, both queue offsets advance from 1 to 2 across promotion. Publication stops with one synchronized replica.

These single-host tests do not qualify physical host loss, encryption of all internal links or production capacity.

# RM-SDD-016 v1.0 · Downstream message consumption

RivoMesh owns publication, routing and recovery. Consumers own their groups, subscriptions, queues, offsets and acknowledgements. Producer confirmation, recoverable publication evidence and consumer acknowledgement represent separate state.

## MC-01 · Downstream-owned consumption

Independent applications can each consume a publication from one destination and share work within a group, subscription or queue according to broker semantics. A task can still publish to multiple destinations.

## MC-02 · RabbitMQ named exchange

A precreated exchange routes to two durable business queues via native bindings. Workers share queue deliveries and recovery verifies an independent receipt after business ACKs. An unroutable publication leaves the checkpoint intact and a same-name exchange with a different owner pauses the target.

## MC-03 · Classic Virtual Topic

One Virtual Topic publishes to multiple durable business queues that consume without a RivoMesh selector. Business publication and its private receipt share a broker transaction.

## MC-04 · Artemis and IBM MQ publish/subscribe

Verify durable subscription queues and consumer takeover while business ACKs leave independent publication receipts and ownership evidence intact.

## MC-05 · Partitioning and ordering

Kafka, RocketMQ and Pulsar preserve receipts for affected native partitions or queues. Verify replay, transaction or business key routing, and topology cutover.

Transaction routing keeps BEGIN, ROW and COMMIT on one partition. Business-key routing preserves partition order for the same key. Transactions with multiple keys can cross partitions and need downstream assembly by transaction ID, sequence and expected row count. There is no global order across partitions or destinations. Changing partition layout requires a cutover point. Replays at the same destination preserve the event IDs.

## MC-06 · Retention and offline delivery

Verify independent groups and worker sharing with JetStream and Redis Streams. Distinguish online EMQX acceptance from recoverable offline delivery.

JetStream LimitsPolicy supports both consumption patterns. WorkQueuePolicy supplies one shared unit of work per subject and rejects overlapping consumers. Define independent progress conditions for EMQX online acceptance and recoverable offline delivery.

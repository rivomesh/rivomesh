# Multi-database, multi-target pipelines

[中文运行手册](../zh-CN/pipeline.md)

The CLI and console use task YAML with `formatVersion: 1`. Set the connector type with `source.type`, which defaults to `MYSQL`.

## Web wizard and recovery

After signing in, create a task:

1. Choose the saved source connection and enter the synchronization scope and replication server ID.
2. Map each database explicitly. Add target instances with distinct IDs and their mappings. Select local or external transactional journals and quota. The plan masks every password, including JDBC URL passwords. Saving leaves the task stopped; check before starting.
3. Inspect snapshot/backlog and each subscriber's ACK. “Resume this target” uses its own error generation; global “Resume after repair” uses the pipeline generation. They are distinct operations.
4. Local stop only stops this worker. Shared pause blocks standby claims and attempts target-local fence confirmation. Unreachable targets remain unconfirmed, not falsely declared settled. Global resume does not clear independent target SQL pauses.

Web local journals use the controller's private `journals/<pipelineId>` directory. New YAML omits `journal.path`; imports selecting an existing CLI journal path are rejected until a journal/target migration plan is prepared. Do not delete old state to bypass this check. External journals can be imported directly. Controller restart retains task/pause intent and the same managed journal/checkpoints.

The console offers local accounts and credential rotation, scoped task grants, configuration history and security audit. For each connector, consult its qualified profiles before starting reconciliation, repairing a failed transaction or changing a route. Browser checks cover bilingual layouts, keyboard operation and environment-specific configuration controls. [Managed validation](managed-validation.md) · [Repair](managed-repair.md) · [Failed transactions](failed-transactions.md)

## Configure and start

Use [pipeline-v1.yml](../../config/pipeline-v1.yml). List databases within one logical MySQL topology in `databases`. Each target explicitly maps source databases to destination schemas/databases with `mappings`. Targets may subscribe to different subsets; every source database needs at least one target. Transactional products include `GAUSS`, `POSTGRESQL`, and `MYSQL`, plus first experimental [KINGBASE](kingbase.md), [DM](dm.md) and [OCEANBASE](oceanbase.md) profiles within their documented acceptance boundaries; `KAFKA`/`RABBITMQ`/`NATS_JETSTREAM`/`REDIS_STREAMS`/`PULSAR` use the [messaging protocol](messaging.md) and map to message namespaces. Each target owns a delivery thread so stalled I/O cannot block others. MySQL journal/targets must be separate physical instances from the source: `server_uuid` checks reject feedback loops even through address aliases.

```bash
export RIVOMESH_NODE_ID=node-a
export MYSQL_PASSWORD='source-password'
export POSTGRES_PASSWORD='target-password'
export GAUSS_PASSWORD='target-password'
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar check config/pipeline-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar run config/pipeline-v1.yml
```

`check` reads source objects and target connections without initializing state or creating tables. It does not establish all DDL/snapshot privileges. Running creates metadata and missing business tables. Existing tables must match, be empty, and have no foreign keys/triggers. Nonempty targets require a migration plan and are blocked without clearing data.

The synchronizer exclusively writes subscribed business tables. Sources require GTID, ROW/FULL, replica-update logging, no transaction compression/partial JSON images, and no anonymous/tagged GTIDs. Snapshots additionally need permission for short `FLUSH TABLES WITH READ LOCK`: establish the InnoDB read view, verify schema, record GTIDs and open the cursor before releasing the lock. Reading a large table retains its MVCC view and metadata lock; monitor source undo history and waiting DDL.

### Receipt storage and business indexes

For database sinks, `targets[].metadataSchema` selects the target-side receipt namespace. MySQL uses a management database on the same target instance. PostgreSQL uses a schema in the database selected by the target connection. A database administrator can create the namespace and grant the privileges required to create, read and update receipt objects. Transactional sinks commit business changes and receipts together, then read the receipts to determine whether replay is needed after restart. See the [product profiles](compatibility.md) for grants and exceptions.

`targets[].uniquePolicy` defaults to `DOWNGRADE_BUSINESS`. The sink can convert secondary business unique indexes to ordinary indexes supported by the target. For example, it can turn `UNIQUE(email)` into an ordinary index on `email`. The primary key and replication identity remain enforced. To keep business uniqueness, check whether the product profile supports `PRESERVE` and inspect existing tables. Before takeover, verify the data and restore the constraints required by application writers. [Gauss database index policy](gaussdb-index-policy.md)

Choose the index policy for each database target in the wizard. ClickHouse, Doris, Hive and GBase 8a use their own materialization index profiles. Run **Check connections and objects** and open **Index conversion preview** in the task history to see which JDBC indexes are preserved, converted or require a manual plan. The preview uses the discovered source catalog and caps results for large checks. Actual DDL also depends on the destination release, distribution and permissions.

| Other option | Default and entry point |
| --- | --- |
| `source.expectedVersion` | Optional in the wizard. The source profile controls admission when omitted. |
| `source.postgresql.failoverSlot` | Off by default. Enable it in the wizard and provision synchronized logical slots for failover. |
| `targets[].metadataSchema` | The wizard requests a receipt namespace. MySQL uses a management database, and messages hide the field. GBase 8s uses the mapped database under its single-database profile. |
| `journal.mode` and `journal.maxBytes` | The wizard defaults to embedded H2 and a 1 GiB logical quota. An external database is optional. |
| `journal.replicateLocalJournal` | Off by default. Import YAML for transactional tasks on a configured Ratis data group. |
| Analytical indexes | ClickHouse defaults to `NONE` and Doris to `INVERTED`. The Hive wizard requires acknowledging omitted unsupported secondary indexes. |

### Consolidate sharded tables in an analytical sink

Create one task per shard and map them to separate databases or schemas on the same analytical instance. For example, write two order shards to `shard_east.orders` and `shard_west.orders`. Use a separate query or view for reports. The following query can serve as the view definition. Use the target dialect's identifier syntax.

```sql
SELECT 'east' AS source_shard, order_id, amount
FROM shard_east.orders
UNION ALL
SELECT 'west' AS source_shard, order_id, amount
FROM shard_west.orders;
```

The two shards can contain the same `order_id`. Use `(source_shard, order_id)` when you need a record identity, and project each shard's columns into compatible types. The query preserves rows from both shards. For reports that require a common point, confirm that each sink finished its snapshot and use its visible progress to establish the comparison range.

Task registration rejects overlapping business target namespaces. For a physical aggregate, assign one analytical job to write the table and process updates, deletes and replays using the shard identity. Each synchronization task manages its own shard receipts.

## Snapshot, CDC and recovery

The UI separates source snapshot preparation from destination delivery. `TARGET_SNAPSHOT` remains active until every subscription has confirmed the current source manifests. “Source snapshot rows” counts source artifacts; each target has its own confirmed-table count. A message confirmation is still not consumer completion. Each completed target table is acknowledged immediately, allowing its source parts to be reclaimed once all targets confirm that table.

Source commits and capture positions are journaled atomically. Each table has an independent snapshot baseline and checksummed parts. Completed artifacts are reusable; an incomplete source snapshot restarts the whole table because a lost MVCC read view cannot resume. Target part checkpoints resume committed parts without duplicates.

Keyless tables preserve every duplicate occurrence using `_rivomesh_row_id`; source columns conflicting with this name are rejected. Complete before images match one occurrence. Identity mutations and normalized events commit once in source order, and every target reuses that result. Slow replay never mutates identities again. JSON comparison ignores object order/numeric scale while preserving SQL NULL versus JSON null.

Stored generated values come from the log. Whitelisted deterministic virtual expressions use versioned expressions and historical logged inputs, never current source rows. Destination columns are ordinary materialized columns. Evaluation pins the snapshot SQL mode and UTC. Unlisted functions, missing base images, or historical schema mismatches stop progress. This does not promise arbitrary client-session SQL-mode query semantics. Plan native generated columns and application writes before takeover.

Each transactional target commits data and its checkpoint together under an epoch fence. Targets acknowledge independently; one paused target does not stop others. An uncertain commit is resolved by checking the destination transaction ID/content hash before acknowledging the journal. Multiple targets are not one distributed atomic transaction. Table snapshots can have different baselines; cross-table takeover requires a common catch-up point. The MySQL and transactional SQL profiles that support a shared cut have dedicated validation and repair controls. Check the target’s supported recovery actions before approving changes. [Reconciliation workflow](reconciliation-workflow.md) · [Managed validation](managed-validation.md) · [Repair](managed-repair.md)

Retention follows the slowest subscriber, including paused ones. Snapshot parts are reclaimed only after every target confirms completion; manifests, baselines and keyless identities remain. Losing target metadata after artifact reclamation requires a rebuild plan. `maxBytes` covers logical event, normalized event, snapshot and identity payloads, including unconsumed normalization workspace reservations. Database indexes, WAL, metadata and free pages need additional capacity; reclamation does not immediately shrink physical files. Large-catalog pagination, physical headroom alerts, receipt compaction and oversized-transaction staging remain unfinished. Logical quotas are not total disk quotas.

An open [transaction gap](transaction-skip.md) or a prepared skip pins the exact raw and normalized transaction in the journal. Other fully acknowledged transactions can still be reclaimed. A verified gap releases its pin after the common-cut receipt is checked. If the pinned evidence fills the journal, capture waits without advancing the source position and the Worker records `JOURNAL_BACKPRESSURE`. If capture needs more space to reach a fresh common cut, increase logical capacity before verifying the gap. Verification of an existing valid paused cut does not add event payload to the journal. Keep the original evidence and journal together during recovery.

Raw capture reserves its normalization copy, keyless row IDs and potential identity additions. Normalization consumes that reservation atomically, preventing raw backlog from using the space needed to drain itself. When a slow destination exhausts available capacity, capture waits without advancing unpersisted GTIDs; deliveries, GC and lease heartbeats continue. Recovering consumers free space and capture resumes automatically. Local backpressure does not trigger the source-idle watchdog. Close/pause cancels the blocked receiver before waiting for the dump connection to finish.

If one transaction and workspace exceed the entire quota, `TRANSACTION_EXCEEDS_JOURNAL_QUOTA` preserves the old position. Insufficient snapshot/identity workspace, or old unreserved history that cannot be normalized after upgrade, raises `JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN`. Source snapshots are currently all built before delivery; streaming reclamation across a large table, partial snapshot rebasing and oversized-transaction staging are unfinished. Expand capacity or use an explicit plan; never delete journal parts to make room. Quota is excluded from semantic identity: stop affected workers, change/reload configuration, then resume with the current global error generation. UI configuration editing remains pending.

Use `source.type: MYSQL` in task configuration and the Web wizard. Identify the logical source cluster with `source.clusterId` and select its databases with `databases`. Set `source.expectedVersion: "8.2.0"` to require a patch version or `"8.2"` to accept that major and minor release. Preflight checks the candidate server version. Leaving the field empty enables detection.

### Select a mode for each destination

**Business table initialization.** Unsharded PostgreSQL and MySQL destinations offer **Use existing structure**, or `businessStructurePolicy: USE_EXISTING`. Choose synchronization mode separately. Connection checks reject missing or incompatible tables. The Worker preserves business tables and indexes and maintains its receipt and ownership tables. Initial snapshots use empty business tables. Use the documented adoption procedure for nonempty tables. Changes-only mode requires a matching baseline.

Choose the mode independently for each destination in the task wizard. The wizard selects snapshot and changes for databases and analytical destinations and changes only for messaging. A V1 YAML file that omits `syncMode` keeps the snapshot-and-changes behavior, preserving existing definitions and checkpoints.

| `targets[].syncMode` | Behavior |
| --- | --- |
| `SNAPSHOT_AND_INCREMENTAL` | Deliver the snapshot chunks, then consume changes from the durable checkpoint. |
| `SNAPSHOT_ONLY` | Mark the destination complete after its snapshot chunks are confirmed. It no longer participates in change delivery or CDC retention. If every destination is snapshot-only, the Worker exits after completion and recognizes the finished task on restart. |
| `INCREMENTAL_ONLY` | A messaging destination publishes schema events and freezes a source transaction boundary the first time it is prepared. It publishes only transactions after that boundary. The internal source snapshot still establishes table baselines and keyless identities. Its rows stay in the journal. MySQL and PostgreSQL sources can verify preloaded PostgreSQL tables. A MySQL source can also verify preloaded MySQL 8.4 tables before applying changes. |

This example takes a full copy in PostgreSQL and sends changes after the recorded boundary to Redis Streams.

```yaml
targets:
  - id: end-of-day
    product: POSTGRESQL
    syncMode: SNAPSHOT_ONLY
    url: jdbc:postgresql://warehouse:5432/reporting
    username: writer
    password: ${RM_POSTGRES_PASSWORD}
    mappings: {sales: daily_copy}
  - id: sales-events
    product: REDIS_STREAMS
    syncMode: INCREMENTAL_ONLY
    url: redis://redis:6379/2
    mappings: {sales: sales_events}
    messaging: {stream: SALES_EVENTS}
```

The initial boundary is tied to the source identity, journal generation and subscription. The console shows it alongside any positions processed before the boundary. Restarting the Worker or broker reuses the recorded start. Earlier transactions can still reach other destinations. For this destination they advance only the journal cursor. Changes-only delivery to additional database and analytical destinations remains open.

A started task binds its mode to the journal identity. Use a new task or a controlled migration to change modes. The replicated local journal, split-store writer handoff, and Kafka first-send evidence profiles currently require snapshot and changes.

For a stopped MySQL flow managed directly through the CLI, with an external PostgreSQL journal and existing PostgreSQL targets using the same database and login, `java -jar rivomesh.jar add-target original.yml candidate.yml --confirm-offline` can append one changes-only Redis Streams target. Keep the existing source, journal and targets unchanged in the candidate YAML. The command requires confirmed snapshots, no active writer and no pending capture or delivery. It atomically binds the new target to the durable capture cut and preserves existing receipts. Repeating the command returns the original cut. Provision the Redis endpoint and credentials, then restart with the candidate file. The new target creates the Redis stream on delivery and publishes schema events and transactions captured after that cut. The verified profile uses PostgreSQL 17.12 and Redis 8.0.2. [Integration fixture](../../tests/roles/TargetAdditionNative.java)

The same command can append one standard Kafka `INCREMENTAL_ONLY` target at the same durable cut. Configure a dedicated topic and `messaging.autoCreate: true`, disable automatic topic creation on the broker, and grant the Worker the required topic creation and publication permissions. The offline command changes only PostgreSQL state. The Worker creates the dedicated topic on startup, then publishes the schema events and post-cut transactions in order with at-least-once message delivery. Physical topic, publication-attempt retention, first-send history and recovery-notice profiles require different admission. PostgreSQL 17.12 and a Kafka 3.9.0 KRaft broker passed the native fixture. [Integration fixture](../../tests/roles/TargetAdditionNative.java)

In a Ratis authority configured with `cluster.ratis.fixedKafkaRoutes: true`, **Configuration & history → Preview changes** reviews one new changes-only Kafka destination with a pre-created physical Topic. Keep the original task settings and declare `messaging.physicalTopic`, `autoCreate: false`, hostname-verified TLS and SCRAM. Set `messaging.kafkaAppend: true` and enable `kafkaPhysicalOwnershipEvidence` on the owner to apply an approved draft. Retain the first partition record, `PUBLICATION_START`, and the latest confirmed record. Give the task exclusive producer access. [Kafka physical Topic fields](messaging.md#bind-new-kafka-business-routes-to-physical-topics) · [Native fixture](../../tests/kafka-ratis-target-addition.py)

The owner checks the external PostgreSQL journal cut, Kafka’s native cluster and Topic identities, and the earliest and latest offsets of partition 0. A new dedicated Topic must have both offsets at zero. The review also checks permanent and in-progress physical claims through the Ratis majority. A renamed address for the same broker does not create a new claim scope. Use an account with sufficient catalog access and keep external producer permissions in a separately reviewed policy. The result is a time-bound observation for planning. Keep using the offline CLI profile above for supported name-addressed appends.

The command also supports a standard ActiveMQ Artemis changes-only target. Use a dedicated queue and `messaging.autoCreate: true` so the Worker records the queue identity before first publication. A missing registered queue blocks delivery and preserves its acknowledgement cut for recovery review. PostgreSQL 17.12 and Artemis 2.57.0 verified reconnection before first send, continuation at the recorded cut and refusal after queue loss. [Native fixture](../../tests/roles/TargetAdditionNative.java)

The standalone offline command can append a changes-only Pulsar 4.0.14 destination. Use authenticated administration and binary endpoints for the same direct broker and enable automatic creation of a persistent, single-replica non-partitioned topic. The publisher verifies the registered physical topic and native ledger receipt. A used or replaced topic or lost receipt blocks delivery. A forced broker and BookKeeper restart delivered all seven post-cut events. [Native fixture](../../tests/roles/TargetAdditionNative.java)

The standalone offline procedure also supports one RocketMQ 5.5.0 destination. Use a single broker, `SYNC_FLUSH`, one queue and a native NameServer address. Disable broker-side topic auto-creation and set `messaging.autoCreate: true` so the Worker can register the dedicated topic. Retain the offset-zero ownership record and subsequent CommitLog records. Old publication history, a recreated topic or a lost receipt blocks the new destination. A broker restart on the original volume advanced acknowledgements from 1 to 3. A three-node Ratis deployment supports the same append through the task console. The owner recovers the pending configuration and original cut after a restart following the journal commit. The RocketMQ Controller profile requires separate append qualification. [Native fixture](../../tests/rocketmq-target-addition.py)

For an ActiveMQ Classic changes-only target, use authenticated OpenWire and the Jolokia endpoint for the same KahaDB broker. Enable automatic creation. The Worker creates a dedicated event and receipt queue pair bound to the task, destination and journal generation. Existing publication history requires a separate migration plan. If either registered queue is lost or replaced, keep the task stopped and recover the original broker storage before continuing. PostgreSQL 17.12 and Classic 5.19.12 verified offline addition and delivery of a backlog after broker restart. [Native fixture](../../tests/roles/TargetAdditionNative.java)

The command can also append a standard NATS JetStream changes-only target. Configure a dedicated stream and `messaging.autoCreate: true`. The initial binding requires a stream with no publication history. Subsequent writes verify the original stream identity and last confirmed native message. A missing or replaced stream or a lost receipt stops publication and preserves its position. PostgreSQL 17.12 and standalone JetStream 2.11.8 verified publisher reconnect and these refusal cases. [Native fixture](../../tests/roles/TargetAdditionNative.java)

For the colocated PostgreSQL profile above, run `java -jar rivomesh.jar review-add-target original.yml candidate.yml` first. The report contains `READY`, `BLOCKED` or `ALREADY_APPLIED`, a stable reason, an action and the starting sequence when available. Review uses a read-only PostgreSQL snapshot. Applying the change rechecks task admission. The publisher checks broker identity on first delivery.

The standalone console can submit a candidate for the same profile in **Configuration & history**. Keep the original settings in the advanced configuration and append one supported changes-only target. Drain the old destinations, stop the task and use **Preview changes**. Check the starting sequence and select **Apply destination addition**. Review the operation receipt in the task details. A restart after an interrupted configuration publication reconciles the saved PostgreSQL cut and continues publication. The task stays stopped until you check the configuration and start it.

A Ratis cluster can review the same profile through any console. The owner checks the journal within a bounded request and returns the observed cut. For the colocated MySQL → PostgreSQL profile above, review the candidate, select **Apply destination addition** and confirm that the task is offline. Check the command receipt from any entry. The owner reserves destination and journal resources, verifies the durable source cut, and publishes the candidate configuration and receipt. If the owner restarts after the database commit, the same command reconciles the saved cut. The task stays stopped until you start it.

- Redis Streams, ActiveMQ Classic, ActiveMQ Artemis Core and the single-broker RocketMQ profile above can automatically provision their subscription resources.
- NATS JetStream uses one direct broker and one replica with `messaging.autoCreate: true`. Use the `_rmjs_` prefix for the stream and every first subject token, with at most eight mapped namespaces. Ratis checks these reservations across broker aliases, and broker-side overlap blocks review or apply. Ordinary names continue to use standalone offline addition. [Native fixture](../../tests/jetstream-ratis-target-addition.py)
- For Pulsar, use `messaging.pulsarDedicatedTopic: true`, `autoCreate: true` and `replicas: 1`. Enter a persistent topic with a tenant, namespace and descriptive label. The Worker derives the actual name from the task, subscription and generation, then shows it on the destination card. Use the administration and binary endpoints of the same direct broker. Disable namespace auto-creation, geo-replication and inactive-topic deletion. Ordinary names continue to use standalone offline addition. [Native fixture](../../tests/pulsar-ratis-target-addition.py)

#### Redis Streams tasks with an embedded H2 journal

A standalone MySQL task can retain its `LOCAL` H2 file and one to four existing snapshot-and-changes Redis Streams destinations, then append one changes-only Stream offline. Run the current Worker once to install the required origin records. Wait for the old destinations to finish the snapshot and acknowledge the backlog, including at least one transaction, then stop the task. The approval binds the original file, cut and receipts to the new Stream. Keep the same private directory and file identity.

Use **Configuration & history**, or run `review-add-target` followed by `add-target … --confirm-offline`. Provision a dedicated unused Redis name. Give the task account the permissions to claim it atomically and verify durable writes, including WATCH/MULTI and WAITAOF. A stop before H2 commit rolls back the addition. A console interruption after H2 commit recovers the same request. If the Worker stops after Redis writes the first `PUBLICATION_START`, restart verifies the exact content at `1-0` on the original AOF and saves the original receipt before proceeding from the cut. [Native fixture](../../tests/local-redis-target-addition.py)

Three-node acceptance with ActiveMQ Classic 5.19.12 covered concurrent requests on the same task, separate task queues on broker aliases with a shared prefix, owner restart after the PostgreSQL commit, and backlog delivery after a KahaDB restart. [Native clustered fixture](../../tests/roles/TargetAdditionNative.java)

Ratis review can flag a configured JetStream stream or subject namespace overlap. It checks up to 16 applied task configurations, including stopped tasks and aliases of the same broker. A review with no visible conflict leaves isolation unconfirmed. Check the actual broker streams and subject ranges through the offline procedure.

### Start at a prepared Oracle SCN

The native fixture verified Oracle 26ai Free 23.26.4.0.0 to Redis Streams 7.4.2. Use a single Oracle primary, the online LogMiner dictionary and changes-only messaging destinations. Every selected source table needs a primary key. At the intended cut, run **Check** on a configuration that leaves the start blank. Copy **Prepared SCN start position** from the result. The CLI `check <task YAML>` reports `oracleStartCut.scn` and `oracleStartCut.preparedCut`. The check reads the current SCN and active transactions and records the source identity, PDB, archive floor and schema.

Create a task with the same source and tables. Paste the complete value into **Specify an Oracle start position** or set `source.oracle.startCut` in YAML. Set each destination to `syncMode: INCREMENTAL_ONLY`. To use a later SCN in the same retained window, also set **Later SCN** in the wizard or provide `source.oracle.startScn` as a quoted decimal. It must be at or after the prepared SCN. Keep archived redo from the recorded floor and let the archive close past the cut before the first start. Delivery begins with whole transactions whose commit SCN is greater than the cut, including changes made before the cut by those transactions. Subsequent Worker restarts use the task's durable journal and destination receipts.

Wait for the archive to close if Check reports `ORACLE_HISTORICAL_START_NOT_ARCHIVED`. A missing archive raises `ORACLE_ARCHIVE_LOG_GAP`. Review source identity or schema changes before preparing another cut. The digest checks that the copied value is intact. The profile requires stable table definitions during replay and an SCN prepared in advance by Rivomesh. [Oracle LogMiner start and commit SCNs](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/V-LOGMNR_CONTENTS.html)

### Start at a dedicated PostgreSQL slot's confirmed LSN

Open **Specify a PostgreSQL start position** in the creation wizard. This profile is for incremental-only messaging destinations. PostgreSQL 17.12 to Redis Streams was verified with native databases. Provision a dedicated persistent `pgoutput` logical slot, read `pg_replication_slots.confirmed_flush_lsn`, and record the system identifier and timeline from a replication connection using `IDENTIFY_SYSTEM`. Keep the publication scope and table definitions stable throughout the retained replay window. [PostgreSQL replication protocol](https://www.postgresql.org/docs/17/protocol-replication.html)

Add these fields under `source.postgresql` in V1 YAML and replace the sample values with those from the source.

```yaml
startLsn: "0/16B6E40"
startSlot: "orders_history"
startSystemId: "7651417602809248499"
startTimeline: "1"
```

On first start, the configured LSN must match the slot's confirmed position. A missing or advanced slot, a different source identity, or an incompatible historical row layout stops delivery. Restarts reuse the existing task journal and dedicated slot, preserving the subscription's original start. [Replication slot state](https://www.postgresql.org/docs/17/view-pg-replication-slots.html)

### Replay retained MySQL GTIDs to message targets

Create a new task and enter **Historical MySQL GTID** on the source step, or set the optional top-level `mysqlStartGtidSet` in the V1 YAML.

```yaml
mysqlStartGtidSet: '08b4aaf0-1577-438e-81a2-fdb025556223:1-120'
source:
  expectedVersion: '8.4'
```

Use a recorded `@@GLOBAL.gtid_executed` value from a MySQL 8.4 writer. The set covers the transactions the destination has already processed. Standalone capture uses one untagged, contiguous UUID range starting at 1. With single-primary Group Replication, choose **MySQL topology → Single-primary Group Replication** and enter directly reachable members and task credentials, or set `source.topology: GROUP_REPLICATION` and `source.nodes` in YAML. Use the consumer's complete untagged GTID set. The current primary's retained logs must prove that set as an exact prefix of complete transactions.

Every synchronized table needs a primary key and every destination must be a message target using `INCREMENTAL_ONLY`. Give the replay's subscribers separate topics or streams when the regular task is still active. The Worker publishes the schema followed by the transactions after the specified set and their transaction boundaries.

The Worker verifies the selected writer, log retention and the schema window before the first publication. It reads native binlogs through the discovery position, with a 60-second budget for that scan. Coordinate a quiet window for initial catalog discovery and prevent unlogged DDL and GTID resets. Native tests covered successive primary writers within one group and preserved the group identity and acknowledged GTID set after an election. Individual members can log concurrent transactions in different physical orders. Concurrent multi-primary writes, cross-group migration and replay across DDL require separate profiles. The following initial-run diagnoses include a recovery action.

| Diagnostic | Action |
| --- | --- |
| `SOURCE_LOG_GAP` | Find the missing binlogs on the original writer or establish a new consumer baseline and create a fresh task. |
| `MYSQL_HISTORICAL_DDL_REQUIRES_COMPATIBLE_WINDOW` | Establish a consumer baseline after the DDL or replay through an independently validated schema-aware archive. |
| `MYSQL_HISTORICAL_PROOF_TIMEOUT` | Choose a later reviewed origin with a smaller retained window. |
| `MYSQL_HISTORICAL_CATALOG_WINDOW_CHANGED` | Let the Worker retry or schedule initialization for a quieter period. |
| `MYSQL_HISTORICAL_PRIMARY_KEY_REQUIRED` | Use this profile with databases in which every synchronized table has a primary key. |
| `MYSQL_HISTORICAL_POSITION_NOT_ON_WRITER` | Match the recorded GTID and server UUID with the original writer and verify that the writer has reached it. |
| `MYSQL_HISTORICAL_GTID_ORDER_UNVERIFIED` | Check the preserved log sequence and obtain a new independently confirmed consumer position if the original sequence cannot be verified. |
| `MYSQL_HISTORICAL_GTID_CUT_NOT_PREFIX` | Compare the full consumer GTID set with the current primary's log and use a verifiable transaction cut. |
| `MYSQL_HISTORICAL_GROUP_BOUNDARY_UNVERIFIED` | Recover the retained log that proves the cut, or establish a new consumer baseline. |
| `MYSQL_HISTORICAL_GROUP_CHANGED` | Check the configured members and reconnect them to the original group. |

Once initialized, use the original journal on Worker restart. Capture continues from its durable checkpoint and retains the original GTID as the subscription start. Changing the configured GTID needs a new task. [MySQL GTID auto-positioning](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-auto-positioning.html)

### Verify an existing baseline before changes-only delivery

For either a MySQL or PostgreSQL source writing to PostgreSQL, choose **Changes only** for the destination or set `syncMode: INCREMENTAL_ONLY` in its V1 YAML entry. Provision and load the business tables beforehand with compatible columns and primary keys. Table routes can point to existing tables with different names or schemas. This profile requires ordinary permanent PostgreSQL tables, explicit primary keys and the `DOWNGRADE_BUSINESS` policy. Extra unique constraints, generated columns, triggers or foreign keys require a separate plan.

The first run stages the source snapshots in the task journal. The Worker locks the destination against writes and compares counts, primary keys and values in batches. It acknowledges all participating tables together before applying changes. Rivomesh is the only writer during synchronization. The check writes receipt and ownership metadata and preserves the existing business rows. Verification is bounded to ten minutes and reads up to 4 MiB per target row. The journal quota governs retention of staged data and later transactions. Embedded H2 resumes from the original persistent volume. External journals resume from the original journal database.

If a table is missing or differs, that destination pauses and its siblings can continue. Restore each target table to the original snapshot saved by the task, then resume the destination. The Worker reuses the saved snapshots and receipts after a restart. Snapshot payloads are reclaimed after all destinations that need them acknowledge their baselines.

A MySQL source can also use a separate MySQL 8.4 destination. Pre-create the databases and ordinary InnoDB tables with a single signed `BIGINT` primary key, compatible column order and compatible types. Ordinary indexes are supported. Existing partitions, extra unique constraints, foreign keys, check constraints, triggers, generated columns and automatic update columns need a separate plan. Grant direct global `SELECT` and `TRIGGER` so the verification account can inspect dependencies, and grant write access to the business tables and managed receipts. The first verification locks the full primary-key range and commits ownership and baseline receipts together. Schedule an application write outage and check the journal quota before activating the task. [MySQL InnoDB range locking](https://dev.mysql.com/doc/refman/8.4/en/innodb-next-key-locking.html)

A MySQL source can also write changes only to a preloaded SQL Server destination. Create compatible rowstore tables with explicit primary keys and use `DOWNGRADE_BUSINESS`. Composite primary keys are supported. Grant the target account database-level `VIEW DEFINITION` so it can inspect policies and dependencies, in addition to its normal destination permissions. Arrange a write outage during baseline comparison. The table locks remain active until ownership and receipts commit. Tables with triggers, foreign keys, extra unique indexes, check constraints, security policies, computed columns, identity columns or an indexed-view dependency require a separate review. [SQL Server table locks](https://learn.microsoft.com/en-us/sql/t-sql/queries/hints-transact-sql-table?view=sql-server-ver17)

Changes-only delivery was verified from MySQL 8.4.13 to openGauss 7.0.0-RC3 (f08516a2). Choose the `GAUSS` target and **Changes only**. Create and load permanent, unpartitioned row-store tables with explicit primary keys. Use the destination account's table ownership or grant the privileges needed to hold a table lock, manage receipts, and write rows. Verification refuses tables with row-level security, inheritance, triggers, foreign keys, extra unique indexes, check constraints, and column defaults or generated columns. Plan a write outage while the initial checks hold the destination lock. The preflight verifies the openGauss engine before task initialization. [openGauss table lock modes](https://docs.opengauss.org/en/docs/7.0.0/sql_reference/lock.html)

Changes-only delivery was verified from MySQL 8.4.13 to KingbaseES V009R001C001B0025 in PG mode. Use the same ordinary, permanent tables and explicit keys as for PostgreSQL. Keep the schema and baseline contents fixed until the initial check commits the receipts.

MySQL 8.4.13 to GBase 8c V6 S1.3.0B19 in PG mode passed changes-only verification. Select **Changes only** and provision ordinary logged row-store tables with primary keys. Use the same table eligibility checks as for openGauss. The Worker attempts the target table lock immediately. If an application transaction holds a conflicting lock, drain the application writes and resume the destination.

GBase 8s V8.8 AEE 3.6.3 changes-only uses one logged SQLI database. Preload ordinary keyed tables and compatible metadata. RAW tables, LBAC, foreign keys, triggers, extra uniqueness and defaults need a separate plan. The Worker uses an exclusive native table lock to compare the snapshot and receipts, including for empty tables. Preserve the original journal and destination storage for restart. [Native acceptance](../sdd/004-task-operations-and-routing/acceptance.en.md)

A single Dameng 8.1.4.80 instance also supports preloaded-table adoption. Pre-provision the business, receipt and ownership objects and authorize a scoped job account to verify the schema and data. [Dameng adoption guide](dm.md#adopt-existing-tables-for-changes-only-delivery)

### Rename and route individual tables

Native table-routing tests cover PostgreSQL, MySQL, SQL Server 2025, ClickHouse 25.8.33.6, Doris 4.1.3, Hive 4.0.1, OceanBase CE 4.3.5.6 in MySQL mode, GBase 8a 9.5.3.28 FREE, Dameng 8.1.4.80, Oracle 26ai Free 23.26.4.0.0, openGauss 7.0.0-RC3, KingbaseES V009R001C001B0025, and GBase 8c V6 S1.3.0B19 in PG mode. Commercial distributed GaussDB requires separate qualification. In the task wizard, open **Table routing** for the destination. Each rule names the source namespace and table and the destination namespace and table. Match the spelling from the source catalog. A PostgreSQL, SQL Server, Oracle, openGauss or KingbaseES destination namespace is a schema in the connected database. Pre-create and grant access to routed Oracle schemas. A MySQL, OceanBase, ClickHouse, Doris, Hive or GBase 8a destination namespace is a database.

`mappings` defines the source namespaces a destination reads and their defaults. An explicit rule overrides the default for that table. Enable **Sync only the listed tables** to write only those tables. To use several PostgreSQL databases, configure a destination connection for each database and select its tables. Each connection commits and acknowledges independently. Recovery uses the checkpoint for that connection.

```yaml
targets:
  - id: archive
    product: POSTGRESQL
    url: jdbc:postgresql://warehouse:5432/history
    username: writer
    password: ${RM_ARCHIVE_PASSWORD}
    mappings: {sales: sales_copy}
    explicitTablesOnly: true
    tableRoutes:
      - sourceDatabase: sales
        sourceTable: orders
        targetNamespace: history
        targetTable: completed_orders
```

GBase 8s V8.8 AEE 3.6.3 supports renaming individual tables within the connected logged database. The wizard uses the mapped database. Set `targetNamespace` to that database and use the same name in `metadataSchema` in YAML.

Save the task, run **Check connections & objects**, and open the routing preview in its operation result. The check rejects missing source tables, destination collisions, and reserved management objects. Snapshot and CDC delivery share the same routes. Routes are part of the task identity, so use a new task or a controlled migration to change a started task. Existing-table adoption and the existing foreign-key profile are outside the routed profile.

### Change an existing PostgreSQL task’s route in a maintenance window

After all destinations catch up, stop the task. In **Configuration & history**, change one table route, preview the edit, and select **Switch target table route**. Standalone and Ratis consoles record the candidate before applying the database transaction. Ratis reserves the destination namespace against competing tasks. On restart after a database commit, the console verifies the receipts and publishes the saved configuration. The task stays stopped until you start it after checking the result. This operation covers one ordinary table and the colocated journal. A different target database, a different journal store or an existing shard rule requires a separately qualified migration and a verified common checkpoint.

The CLI changes one ordinary table route for one destination. A task can have several PostgreSQL destinations. All destinations must use snapshot and CDC, with the same PostgreSQL JDBC URL and role as the journal. Wait for every subscription to catch up, stop the Worker, and copy the original YAML. Change the destination schema or table name for one route, then run the candidate connection and object check before applying it.

```sh
java -jar "$app" migrate-postgres-route original.yml candidate.yml --confirm-offline
java -jar "$app" status candidate.yml
```

One database transaction commits the table move, ownership changes, the journal fingerprint and every subscription fingerprint. The table OID, dependent views, original snapshot and CDC receipt are preserved. If a destination object conflicts, PostgreSQL rolls back the move. Retry the same pair of configurations after a lost reply. After verifying the returned sequence, start the Worker with the candidate YAML. For a deliberate rollback, drain and stop that Worker, then run the same command with the files reversed.

A native PostgreSQL hash parent or a batch of its leaves can move to other schemas within the same database. List the leaf schemas in remainder order with `shardSchemas` in both configurations. For a parent move, retain all leaf locations. For a leaf move, keep the parent and table name, and update the selected leaf schemas. The batch moves in one transaction. Keep the shard key, partition count, native leaf identities and journal. MySQL 8.4.13 → PostgreSQL 17.12 and three-node Ratis verification preserved relation OIDs, partition bounds, dependent views, snapshots and receipts through an index conflict and an owner crash.

The parent can also be renamed within its current schema. The derived leaves `new_parent_p<remainder>` are renamed in their respective schemas. PostgreSQL 17.12 passed standalone and three-node Ratis verification of index and constraint identities, rollback during the last leaf rename, and original-position resume after owner restart. Use a separate migration plan for a changed shard key or a partition count change outside the profile below. [PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/17/sql-altertable.html)

### Resize an existing PostgreSQL hash table between 2 and 32 partitions

This offline cutover covers one explicitly routed table in a MySQL → PostgreSQL 17 task with one snapshot-and-CDC subscription. The target and JDBC journal share the same writable database and account. Keep the existing hash key, parent name and parent schema. The replacement partitions can use other schemas in that database. The target account must own any newly introduced schema and its standard ownership table. Rivomesh creates a missing schema and ownership table in the cutover transaction. Use dedicated schemas outside the PostgreSQL system, target metadata and journal schemas. PostgreSQL needs `fsync` and `full_page_writes`. The cutover commits with `synchronous_commit=on`.

1. Let the task catch up. Stop it and wait for the Worker to exit. Drain all application transactions on the target and pause application reads, writes and schema changes until the cutover finishes. A PostgreSQL transaction with a snapshot taken before the replacement can miss rows routed into the new leaves. The database locks the parent and old partitions exclusively while redistributing rows. If another session holds a conflicting lock, end that session's work before retrying.
2. In **Configuration & history**, change `shardCount` to a different integer between `2` and `32`, inclusive. To distribute the replacements across schemas, set one `shardSchemas` entry per remainder, starting at zero. Omit the list to put every replacement leaf in the parent schema. Preview the draft and select **Switch target table route**. For CLI operation, use `migrate-postgres-route original.yml candidate.yml --confirm-offline`.
3. Verify the result in the operation history and start the task. The parent OID, snapshot and journal checkpoint are retained. Every replacement partition receives a new OID. The receipt binds both sets of leaf OIDs to the cut. PostgreSQL releases retired partition names in the same transaction and keeps their schemas. In Ratis, the original owner reconciles any interrupted operation. Publication releases schemas used only by the previous layout. Check the published result before reusing those schemas or restarting the task.

The copy is limited to 100,000 rows, 64 columns, 256 MiB across the leaf relations and their indexes, 128 MiB of canonical rows and 256 KiB per row. The database phase has a 30-second connection deadline. PostgreSQL statements used during the copy and replay review are capped at 25 seconds and keep any lower timeout set by the operator. The profile accepts bounded scalar columns. Views that reference leaves directly, publications, user-defined leaf settings, extra dependencies, foreign keys and enabled database event triggers require a separate plan. Confirm the current stopped cut before making another change, including a return to the previous count. [Native Worker fixture](../../tests/postgres-hash-shards.py)

On an Apple M1 Pro host with 10 CPU cores and 16 GiB of RAM, the fixture resized 100,000 rows from two to four leaves. It verified about 82 MiB of canonical data and 95 MiB of resulting PostgreSQL storage. The standalone CLI completed in 4.2 seconds, including JVM startup. MySQL 8.4.13 ran in Docker and PostgreSQL 17.12 ran on the host. Use comparable data and network latency to measure your own maintenance window.

### Change the hash key on a dedicated PostgreSQL 17 target

This standalone CLI operation covers one stopped MySQL task, one PostgreSQL database shared by the destination and journal, and one explicitly mapped table with two hash leaves in its schema. Keep the table, leaf names, schema, count and compound primary key. Both the old and new hash columns must be `BIGINT` and belong to that key. The table can use `BIGINT`, `BOOLEAN`, `DATE`, bounded `VARCHAR` and fixed-precision `NUMERIC` columns. The copy is limited to 10,000 rows, 64 columns, 64 MiB of relation storage, 16 MiB of canonical data and 256 KiB per row. The parent, leaves and primary indexes receive new OIDs. Extra indexes, defaults, generated columns, delegated table access, views, foreign keys, publications and active event triggers require another migration plan.

Use an exclusive, non-superuser database owner for the Rivomesh journal and destination. Stop the Worker, disconnect application pools, and prevent privileged logins, background application jobs and standby reads for the maintenance window. Use a standalone PostgreSQL primary with no streaming standby. The target database can have the default database privileges or the default privileges with `CONNECT` removed from `PUBLIC`. As a database administrator, create `_rivomesh_rekey` in the same instance's `postgres` database with the Rivomesh role as its owner. Grant that role `EXECUTE` on `pg_catalog.pg_control_system()` in both databases. Keep the maintenance schema and the exported plan available until the operation is confirmed.

Change only the hash key in the candidate file. Use a stable operation ID. The maintenance URL points directly to the `postgres` database and uses the credentials already configured for the target and journal.

```bash
rivomesh review-postgres-hash-key original.yml candidate.yml \
  --maintenance-url 'jdbc:postgresql://db.example:5432/postgres' \
  --operation rekey-orders-01 --export-plan rekey-orders-01.json
rivomesh apply-postgres-hash-key original.yml candidate.yml \
  --maintenance-url 'jdbc:postgresql://db.example:5432/postgres' \
  --plan rekey-orders-01.json --expect-plan-sha256 '<review-sha256>' \
  --confirm-offline-exclusive-database
```

For a later operation on the same database, include `--previous-operation` with the last completed operation ID when reviewing. If interrupted, rerun the same apply command with the same plan. `--abort` restores access if the original cut can be proved. A committed replacement is verified and reported as applied. The database stays closed to applications while the result is uncertain. Start the Worker with the candidate file after the operation reports `POSTGRES_REKEY_APPLIED`. [Native Worker fixture](../../tests/postgres-hash-shards.py) · [PostgreSQL connection controls](https://www.postgresql.org/docs/17/sql-alterdatabase.html)

#### Review and apply the change from Ratis

The console uses the same two-leaf profile and dedicated database permissions. Set the same explicit PostgreSQL role and password environment reference on the journal and destination. Reference the MySQL password through the environment as well. In `workerSecretReferences`, allow those exact task-scoped references on every executor eligible to recover the operation, then supply the values to those executors. Each eligible executor needs a lease more than 6,000 ms longer than its heartbeat interval. The direct JDBC endpoint uses `sslmode=verify-full`. Literal loopback is also allowed with `sslmode=disable` for local testing. Rivomesh derives the maintenance connection to `postgres` from the same endpoint. [Task secret references](shared-access.md)

From any Ratis entry, open **Configuration & history** for the stopped task. Select **Change PostgreSQL partition key** and enter the new column, the PostgreSQL owner role and the password variable name. For a subsequent change, enter the last completed operation ID as well. Review the original cut and row count. Confirm the maintenance window and submit. Use the task operation history to follow that request. If the first executor exits after the PostgreSQL commit, an eligible replacement can recover the stored approval and verify the native receipt before restoring access. Start the task after the operation succeeds. [Three-node native fixture](../../tests/postgres-hash-shards.py)

### Expand a large hash table in stages on a dedicated PostgreSQL 17 target

This standalone CLI profile handles one explicitly mapped table above the one-shot copy budget. Stop and drain a MySQL → PostgreSQL task with one destination and the journal in the same dedicated database. Change only `shardCount` from `2` to `4`. Keep the same parent, schema and single signed `BIGINT` primary key. Place all leaves in the parent's schema. The profile allows at most 320,000 rows, eight columns, 1 GiB of leaf and index storage and 512 MiB of canonical data. A range holds at most 4,096 rows and 8 MiB, with a 256 KiB limit per row.

Use the same dedicated database permissions and exclusive maintenance window as the hash-key change above. The journal and target use the same non-superuser owner. Rivomesh derives the maintenance connection to `postgres` on the same instance from the target JDBC address. Keep the Worker and automatic restarts stopped, disconnect application pools and retain the source binlogs needed at the original cut. Reserve storage for temporary leaves and WAL.

```sh
java -jar rivomesh-app.jar review-postgres-staged-reshape original.yml candidate.yml \
  --operation expand-orders-01 --export-plan expand-orders-01.json
java -jar rivomesh-app.jar apply-postgres-staged-reshape original.yml candidate.yml \
  --plan expand-orders-01.json --expect-plan-sha256 '<review-sha256>' \
  --confirm-offline-exclusive-database
```

For a later operation on the same database, pass the last completed operation ID as `--previous-operation` during review. After interruption, rerun with the same plan and digest. Each range and its receipt commit together. Missing receipts, changed staged data or a changed cut halt the operation with application admission closed. Verify backups or original objects before recovery. Use `--abort` to withdraw an unpublished operation whose cut and staged state still verify. Recovery of a published cut verifies the approval and new layout before reopening the database. Start the Worker with the candidate when the result is `POSTGRES_STAGED_RESHAPE_APPLIED`. The real fixture covers 200,257 rows, two immediate PostgreSQL restarts, refusal of missing or changed staged evidence and continuation on the original snapshot. [Native fixture](../../tests/postgres-hash-shards.py)

### Exchange two existing buckets across independent PostgreSQL systems

The standalone command exchanges the `shardBucket` assignments of an existing MySQL → PostgreSQL 17 task. Both targets must use snapshot and CDC with one explicit route to the same source table. Keep `shardCount` at 2 and use the table's single signed integer primary key. The existing external PostgreSQL journal stays on one of the original target databases. In the candidate configuration, exchange the assignments for remainders 0 and 1 and keep the source, destinations, subscription IDs and relation names.

Connect directly to two independent PostgreSQL systems. The operator account must own the business table and be able to execute `pg_control_system()` on each system. Enable `fsync`, `full_page_writes` and prepared transactions. Both tables must have the same schema and constraints. The scan limit is 10,000 rows and 16 MiB of canonical row data combined, with at most 256 KiB per row. Publications, triggers, foreign keys and tables over these limits require a separate migration.

Let both destinations catch up, then stop the original Worker. Suspend application reads, writes and schema changes on both systems and drain their transactions before review. PostgreSQL confirms the two commits in order. Restore application access to both destinations after the operation completes.

```sh
java -jar rivomesh-app.jar review-postgres-bucket-exchange original.yml candidate.yml
mkdir -m 700 ./bucket-exchange-state
java -jar rivomesh-app.jar apply-postgres-bucket-exchange original.yml candidate.yml \
  --review-sha256 "$REVIEW_SHA256" --operation "$OPERATION_UUID" \
  --state-directory ./bucket-exchange-state --confirm-offline-exclusive-readers-writers
```

Set `REVIEW_SHA256` to the returned `reviewSha256` and generate a fresh canonical lowercase UUID v4 for the operation. Retain the private state directory. After an interruption, rerun the apply command with the same arguments and state directory. Recovery finishes a durable commit decision and rejects an abort. If execution stopped before deciding to commit, recovery rolls back any prepared participants. Use `--abort` to explicitly request rollback before the commit decision. After rollback, review the cut again and use a new operation ID for the next attempt.

Start the Worker with the candidate configuration when the result is `BUCKET_EXCHANGE_APPLIED` or `BUCKET_EXCHANGE_ALREADY_APPLIED`. It resumes from the original snapshot and position. This profile uses the standalone command line. Ratis control and changes to the number of buckets have separate qualification requirements. [Native test](../../tests/postgres-bucket-exchange-native.py)

### Expand from two to four buckets on the original PostgreSQL systems

The standalone CLI can expand an existing MySQL → PostgreSQL 17 bucket task from two to four database catalogs. Keep the original subscriptions, addresses and business tables for buckets 0 and 1 and retain the PostgreSQL journal on its original target. Create a database for bucket 2 on the system holding bucket 0 and one for bucket 3 on the system holding bucket 1. Use distinct names for all four databases.

Precreate one empty business table in each new catalog. Use the same source table and single signed integer primary key, with identical columns, constraints and indexes to its original counterpart. Keep snapshot and CDC enabled for every target. Set `shardCount` to 4 on all four routes, copy the corresponding original target definitions and set the new IDs, addresses, credentials and bucket assignments. Rivomesh creates the target management schema and business ownership table in each new catalog.

Use the durability settings described for the bucket exchange. Reserve at least two prepared transaction slots on each PostgreSQL system. The profile accepts up to 10,000 rows and 16 MiB of canonical data across the four catalogs, with a 256 KiB row limit. Pause application reads, writes and DDL across all four catalogs, drain their transactions and stop the Worker.

```sh
java -jar rivomesh-app.jar review-postgres-bucket-expansion original.yml candidate.yml
mkdir -m 700 ./bucket-expansion-state
java -jar rivomesh-app.jar apply-postgres-bucket-expansion original.yml candidate.yml \
  --review-sha256 "$REVIEW_SHA256" --operation "$OPERATION_UUID" \
  --state-directory ./bucket-expansion-state --confirm-offline-exclusive-readers-writers
```

The review gives the expected row count for each bucket, the original position and `reviewSha256`. Retain the digest, canonical lowercase operation UUID v4 and private state directory. After an interruption, rerun the same command. A durable commit decision resumes verification of the new business tables, ownership and native receipts before updating the original journal. Recovery before that decision rolls back the prepared work. Use `--abort` to explicitly request rollback before commit. Start the candidate Worker after `BUCKET_EXPANSION_APPLIED` or `BUCKET_EXPANSION_ALREADY_APPLIED`. It resumes from the original snapshot and position. Other bucket counts and changes to the set of systems have separate qualification. [Four-catalog native fixture](../../tests/postgres-bucket-exchange-native.py)

#### Submit four-database expansion from Ratis

An administrator can open **Configuration & history** for the stopped task from any Ratis entry. Prepare four destinations in **Advanced configuration**. Preserve the original destination order, subscription IDs and saved credential references. Append the two new destinations with their own connection and credentials. Select **Review PostgreSQL expansion to four databases**, check the original position and row count, confirm that application access and DDL are suspended in all four catalogs, and submit.

Follow the same expansion request in operation history. If the original executor exits during commit, an eligible executor with the task credentials and lease can recover the approved configuration and commit records from Ratis. It checks the business tables and native receipts before publication. Start the task after all four destinations have been published. [Four-catalog native fixture](../../tests/postgres-bucket-exchange-native.py)

### Review a move between PostgreSQL databases

For a stopped and drained single-table MySQL → PostgreSQL task, pre-copy the table to the candidate PostgreSQL database and review the cut in both configurations. The reviewed profile uses an external journal in the original destination database and an ordinary table with a primary key. Keep the original source, journal and subscription ID.

As an administrator, open **Configuration & history** in the standalone console or from any Ratis entry. Enter the new PostgreSQL address, table schema, table name and management schema, and change the target credentials when required. Select **Review a move to another PostgreSQL database**. The console shows the verification node, time, journal sequence, row count and review digest. Keep the task stopped and use the result to review the migration preparations. To export evidence or use a terminal, run the command below.

After review, select **Export route review plan** to download the plan JSON. Retain the displayed plan file digest with the file. The standalone CLI can reverify the same plan and current database state. Use the command below to export on the server when working from a terminal.

When a cutover is already recorded, the task owner displays native reservations, prepared transaction hints and commit witnesses for both databases. A Ratis entry can show that the candidate committed while the original remains fenced. Recover a standalone console operation with its original data directory. Recover a CLI operation with its original plan and standalone decision directory. Ratis recovery uses the consensus records described below. [Recovery review fixture](../../tests/postgres-cross-database-route-recovery.py)

```sh
java -jar "$app" review-postgres-cross-database-route original.yml candidate.yml
```

The command compares system and database identities, table structure, original receipts, snapshot and full row digests in primary-key order. It rechecks them in fresh read-only snapshots. Different contents with the same row count, URL aliases of the same database, a registered candidate and a moved cut are refused. Use the result to review the pre-copied table before applying a supported cutover. [Two-database fixture](../../tests/postgres-cross-database-route.py)

Each scan is limited to 10,000 rows and 16 MiB of canonical row data, with a maximum of 256 KiB per row. The whole review has a 20-second budget. A larger table needs a separate verification profile.

Export the review to a new private file when a second operator or process will recheck it. Keep the emitted `documentSha256` with the review record. Verification checks that digest, both configuration fingerprints and a fresh reading of the original cut and candidate rows.

```sh
java -jar "$app" review-postgres-cross-database-route original.yml candidate.yml --export-plan plan.json
java -jar "$app" review-postgres-cross-database-route original.yml candidate.yml \
  --verify-plan plan.json --expect-plan-sha256 "$document_sha256"
```

### Apply a two-database route change from the console

The console can apply a verified move between two databases in one PostgreSQL 17 system or between two independent PostgreSQL 17 systems. Use the stopped single-table MySQL → PostgreSQL profile above. Keep the journal in the original database, pre-copy the table, leave the candidate's dedicated management schema absent, and retain the normalized transaction at a nonzero cut. Both participants must be writable and use `fsync`, `full_page_writes`, WAL above `minimal`, and sufficient prepared-transaction capacity. The Ratis task needs a registered owner and a lease duration greater than its heartbeat interval plus six seconds. [PostgreSQL resource settings](https://www.postgresql.org/docs/17/runtime-config-resource.html#GUC-MAX-PREPARED-TRANSACTIONS)

1. Stop the task and wait for its Worker to exit. In **Configuration & history**, edit the destination and select **Review a move to another PostgreSQL database**.
2. When **Apply cross-database cutover** is available, confirm that both databases are protected from other writers until the cutover finishes. Submit the reviewed configuration. A change to the configuration, revision or approver's authorization requires a new review.
3. Follow the request in the task operation history. After `CROSS_DATABASE_ROUTE_APPLIED`, check the new configuration and start the task from its original position.

On interruption, keep both databases protected and follow the same request in the operation history. Ratis retains encrypted configurations, the decision and prepared-transaction identities. An eligible execution node can resume the request after the original lease expires. Both resource claims remain active. The recipient must run the same release and have access to both databases and the environment variables or credentials used by the configuration. Keep a Ratis quorum available and leave the task stopped until recovery finishes. Takeover restores the two approved configurations. Restore other historical versions from a backup of the original node. Standalone requests and already-pending legacy requests with local decisions use `postgres-route-cutovers` in the original data directory. [Three-node recovery fixture](../../tests/postgres-cross-database-route.py)

If PostgreSQL never completes a recorded prepare attempt and the commit decision is still open, the controller verifies the native transactions and receipts before rolling back. After `CROSS_DATABASE_ROUTE_ABORTED`, start with the original configuration or review a new cutover.

### Apply a standalone cross-database route change

Use the same reviewed MySQL → PostgreSQL profile with one explicitly routed table. Keep the journal on the original database. The candidate business table must be pre-copied and match the saved review, and its dedicated management schema must be absent. For sequence greater than zero, the journal must retain the normalized transaction needed to verify the target receipt. Confirm that the MySQL source still retains the binlog needed to restart at the saved cut.

Schedule exclusive maintenance for the task. Stop its controllers and Workers and keep the two destinations free of external writers and other administration throughout execution and recovery. Use writable PostgreSQL 17 participants with prepared-transaction capacity and durable storage. Standbys intended for database failover need at least the primary’s `max_prepared_transactions` value. Provision roles that can lock the scoped tables and create required metadata and migration receipts. [PostgreSQL prepared transactions](https://www.postgresql.org/docs/17/sql-prepare-transaction.html) · [PostgreSQL capacity setting](https://www.postgresql.org/docs/17/runtime-config-resource.html#GUC-MAX-PREPARED-TRANSACTIONS)

Keep an operator-owned directory on persistent local POSIX storage, with mode `0700` and trusted parent directories. Keep the original and candidate configuration, exported plan, full document digest, and original decision directory available for every retry. The coordinator reserves the original task journal and the candidate database in its dedicated `_rivomesh_cutover` schema before preparing either transaction.

```sh
java -jar "$app" apply-postgres-cross-database-route original.yml candidate.yml \
  --plan plan.json --expect-plan-sha256 "$document_sha256" \
  --state-directory "$cutover_state" --confirm-offline-exclusive-writers
```

Repeat the same command after process or connection interruption. A durable commit decision first settles the candidate and verifies its table, ownership, snapshot and transaction receipts. It then switches the original journal fingerprint and fences the original destination. After `CROSS_DATABASE_ROUTE_APPLIED`, use the candidate configuration to check and start the task at the original cut. Before a commit decision, repeat the command with `--abort` to verify and restore the original cut. After `CROSS_DATABASE_ROUTE_ABORTED`, use the original configuration to resume.

A missing or changed decision file, unverifiable participant or changed candidate leaves the task unresolved. Keep both databases and the original state directory intact and resolve the recorded operation before allowing writers to start. Restoring an older state directory or resolving individual prepared transactions outside the coordinator can invalidate its recovery evidence.

Actual Workers with MySQL 8.4.13 and two PostgreSQL 17.12 instances retained the original GTID and snapshot and resumed backlog after candidate restart. Ordinary journal collection can remove the normalized content needed for write cutover. If the review cannot verify the projected receipt, establish a new verifiable cut. [Live Worker fixture](../../tests/postgres-cross-database-route-mysql-native.py)

### Shard rows across PostgreSQL tables, schemas, and databases

For a MySQL source and PostgreSQL 17 or newer, expand **Row sharding** in the table route. Choose a non-null signed integer column in the source primary key and 2–32 shards. Use a new destination with snapshot and CDC, or snapshot only. Keep the default business uniqueness policy. The connection preview lists the physical routes.

For one database, leave **Database bucket** blank. PostgreSQL applies its native hash partitioning. The parent in this rule is `curated.orders`, with physical partitions `curated.orders_p0` and `archive.orders_p1`. Omit `shardSchemas` to place every partition in the parent's schema.

```yaml
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: curated
    targetTable: orders
    shardKey: id
    shardCount: 2
    shardSchemas: [curated, archive]
```

A key change can move a row between schemas in the same destination transaction. Failure in either partition rolls back the whole transaction and leaves the receipt unchanged. Rivomesh records the parent and partition identities and pauses delivery if the layout changes. [PostgreSQL declarative partitioning](https://www.postgresql.org/docs/17/ddl-partitioning.html)

For separate databases, add one PostgreSQL target per bucket. Use different database names and the same source table, `shardKey` and `shardCount` on every target. Set `shardBucket: 0` on the first and `shardBucket: 1` on the second for a two-way split. Leave `shardSchemas` absent. Rivomesh assigns rows using the nonnegative remainder of the signed key divided by `shardCount`. Every bucket must be assigned exactly once. For example, with two buckets, `-3` and `3` go to bucket 1.

Each database has its own transaction and receipt. During a key change across databases, a reader may temporarily see the row on both sides or on neither side. If a destination pauses, repair the destination error and resume it to retry the original transaction. Snapshot progress measures source rows processed by each subscription. Each destination stores only its assigned rows.

For an existing task, the maintenance profiles above cover same-database partition changes, the offline exchange of two existing buckets and expansion from two to four on the original PostgreSQL systems. A database catalog can host one remainder, including when its schemas differ. Other bucket counts, destination adoption, reviewed DDL on a sharded table and manual correction for database buckets require separate migration workflows.


## Journal choices

The Ratis control group stores node and task configuration, ownership and commands. A separate task journal stores snapshots and change events. Both standalone and multi-node control deployments can use the default embedded H2 journal and resume from the original execution volume. To recover from a replica after volume loss, provision a separate Ratis data group for the transactional task and import a configuration with `journal.mode: LOCAL` and `journal.replicateLocalJournal: true`. Sites can also choose an external database. [Built-in journal replication](../sdd/003-ratis-control/plan.en.md)

`LOCAL` uses embedded H2 2.2.224. `path` is a private directory, relative to the configuration file; it contains sensitive rows and receives mode 0700. Automatic server mode binds to loopback by default so the Worker and CLI can share the same local journal without depending on the host’s external name resolution. It is not a cross-host database service. Preserve the whole directory/volume; do not copy a live `.mv.db` alone. Use `EXTERNAL` for cross-host takeover; shared-filesystem H2 has not been accepted as a cluster journal.

`JOURNAL_NAMESPACE_MIGRATION_REQUIRED` indicates that this task already has a journal in another namespace in the local H2 file, or that the requested default external namespace would bypass an existing journal for this task. Startup stops before creating a new journal. Specify the original namespace to resume at the saved position. For a planned migration, stop the Worker, back up the volume and verify the generation, capture position and target receipts on an isolated copy.

`EXTERNAL` supports PostgreSQL, openGauss or a separate MySQL instance. Workers share journal instance/namespace/pipelineId and target configuration, with distinct nodeIds. Database-clock leases and epochs fence ownership. MySQL storage must use InnoDB and retain acknowledged commits across restart. External HA systems promote/fence database nodes; Rivomesh does not promote them. Worker-crash recovery, MySQL 8.4 async promotion and MGR election during snapshot passed; other versions/soak matrices still need acceptance.

New V1 tasks default to `sync_log` for both local and external journals and `sync_meta` for target metadata. The effective target metadata namespace is part of the task fingerprint. Before upgrading a pre-release task whose fields were implicit, save the actual existing `journal.namespace` and `targets[].metadataSchema` in its configuration. Use the existing journal account for the check so it can see its old objects. A target namespace change causes a fingerprint mismatch on the existing journal and requires a planned migration. Engines with their own schema requirements still need the appropriate explicit namespace.

New physical materialization tables in ClickHouse, Doris, and Hive use `rm_data_`. Existing tasks resolve their materialization tables from stored schema records. When resuming interrupted table creation, Rivomesh checks the ownership and definition of existing objects. A collision between old and new names stops the subscription. [ClickHouse](clickhouse.md) · [Doris](doris.md) · [Hive](hive.md)

### Migrate a standalone local journal's namespace and object names

New local H2 tables, indexes, and named constraints use `rm_`. An old layout reports `JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED` on startup. The command renames objects in the copy and checks their catalog bindings. For an object-name-only migration, keep the original namespace and specify a new journal path.

New wizard tasks and the V1 examples use `sync_log` for the local journal namespace. The same default applies to local V1 task files that omit `journal.namespace`. For an older file with an implicit namespace and existing H2 data, specify the actual old namespace in the original maintenance copy before migrating. A standalone CLI task can move an existing namespace to a new path while retaining the source generation, capture position, and subscriber receipts.

Stop the original Worker. Copy the original V1 YAML to `candidate.yml` and change `journal.namespace` and `journal.path`. The destination directory must be absent and its parent must exist. If the stopped Worker still has an unexpired lease, retry after the lease expires. Use a filesystem with hard links so the command can publish the verified copy from a staging directory on the same filesystem.

```sh
java -jar "$app" migrate-local-journal original.yml candidate.yml
java -jar "$app" status candidate.yml
```

The command uses H2 backup and schema rename on the copy. It checks the task identity, capture position, generation, and subscriber receipts before publishing the file. The reported `acknowledgments` come from the local journal. Check each target's own durable receipt before cutover. The original file remains available for rollback before cutover. After the candidate delivers more data, use its current checkpoint. [H2 BACKUP and ALTER SCHEMA](https://h2database.com/html/commands.html)

A standalone console detects legacy namespaces and object names. Stop the task and select **Migrate and keep the original file** in its details. Rivomesh verifies a new image using the existing task identity and the configured namespace, retains `before-rename-<request-id>.mv.db` beside the journal, and switches the active file atomically. The task stays stopped. Verify destination acknowledgments before starting it. The retained file can be used for an offline restore after checking whether the active journal and destination receipts have advanced.

Cluster-managed tasks, Ratis data archives, and shared external journals have separate offline workflows.

### Migrate external PostgreSQL and openGauss journal objects

New PostgreSQL and openGauss journals use the `rm_` prefix. A legacy journal in the configured schema causes startup and status to report `JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED`. The migration retains the database, schema, task configuration, generation, and positions.

In a standalone console, administrators can migrate a stopped task with a dedicated external PostgreSQL or openGauss journal schema. Disable automatic restarts for every Worker that can open the journal and back up the journal and destination receipts. In the task details, select **Journal backed up, apply migration**. The task stays stopped. The operation history shows `checkpointSha256` and each subscription acknowledgment. Compare them with the durable destination receipts before starting the task. Use the offline command below for shared schemas and cluster-managed tasks. Commercial distributed GaussDB requires qualification against its actual coordinator and data-node topology.

Stop every Worker that can open the journal. Suspend its automatic restart across all execution nodes and take a backup. Use the existing V1 task configuration and an account that owns the journal objects. The database locks the tables and renames the tables, indexes and constraints together. Dependent views keep their object bindings. The migration refuses an active lease, a conflicting name or a changed checkpoint. [PostgreSQL table locks](https://www.postgresql.org/docs/17/sql-lock.html) · [PostgreSQL object rename](https://www.postgresql.org/docs/17/sql-altertable.html) · [openGauss object rename](https://docs.opengauss.org/en/docs/latest/sql_reference/alter_table.html)

```sh
java -jar "$app" migrate-postgres-journal task.yml --confirm-offline
java -jar "$app" status task.yml
```

Keep the command's `checkpointSha256` and compare the original acknowledgments with each destination's native receipt before starting the updated Worker. To return to the original layout before any new activity, keep the task stopped and pass that receipt to the same migration tool. A changed checkpoint blocks rollback. Start the binary that matches the resulting layout.

```sh
java -jar "$app" migrate-postgres-journal task.yml --confirm-offline --rollback "$checkpoint_sha256"
```

For a schema with multiple tasks, add `--shared-schema` after `--confirm-offline` for both migration and rollback. The command verifies all task and subscriber checkpoints under the same table locks, and returns the affected task count. Verify each task's destination receipts before resuming. The native profiles use PostgreSQL 17.12 and openGauss 7.0.0-RC3. Commercial distributed GaussDB, target-side receipt tables and analytical materialization objects have separate migration requirements.

The journal bootstrap and original-position restart were also exercised on Huawei GaussDB Developer Edition Kernel 507.0.T1 in B compatibility mode. With the GaussDB driver, Rivomesh looks up the journal schema in the catalog before creating it. Use an existing schema owned by the journal account or grant that account schema creation in its isolated database. [Developer Edition fixture](../../tests/local-journal-migration.py)

For a distributed GaussDB rehearsal, compare table identity, distribution method, distribution columns and placement in `PGXC_CLASS` before migration, after rollback and after reapplying. Check the exact server version against Huawei's reference. Include a lock conflict and a failure after the first rename while the transaction is open. Verify visibility through a second coordinator, dependency and index definitions, the original source position, and every target receipt. Journal primary keys and uniqueness constraints must retain their enforcement. Huawei documents different index rules for hash-distributed tables whose keys omit the distribution column. Use an isolated database to rehearse the DDL and retain the catalog evidence. [GaussDB distributed catalog](https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-1023.html) · [GaussDB distributed ALTER TABLE](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0509.html)

### Migrate external MySQL journal objects

New external MySQL journals use the `rm_` prefix. MySQL 8.0.13 and later can rename the objects offline in a dedicated InnoDB journal database. This minimum version applies to journal migration. See the [compatibility matrix](compatibility.md) for source versions. Stop every task using the journal, suspend automatic restart, and back up the journal and target receipts. Have an administrator inspect dependent views and table-level grants. Migration refuses dependent views visible to its account. [MySQL rename privileges and locking](https://dev.mysql.com/doc/refman/8.4/en/rename-table.html) · [View dependency visibility](https://dev.mysql.com/doc/refman/8.4/en/information-schema-view-table-usage-table.html)

```sh
java -jar "$app" migrate-mysql-journal task.yml --confirm-offline
java -jar "$app" status task.yml
```

Administrators can use the standalone console for a stopped task with a dedicated external MySQL journal database. After backing up, choose **Journal backed up, apply migration** in the task details. If the tables have been renamed and the index still has its legacy name, the same action completes the migration. The task stays stopped. Verify the receipts before restarting it. For clustered tasks and shared journals, use the offline command.

MySQL renames all journal tables together under a single set of locks. The index rename commits separately. A cut between the two causes startup to report `JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED`. Keep the workers stopped and run the same migration command again. Compare the generation, capture position, subscriber acknowledgments and native target receipts before starting the tasks. Retain the emitted `checkpointSha256`. Further progress invalidates that rollback receipt.

```sh
java -jar "$app" migrate-mysql-journal task.yml --confirm-offline --rollback "$checkpoint_sha256"
```

If multiple tasks share the journal database, add `--shared-schema` after `--confirm-offline` to both commands. The result reports the number of affected tasks in `affectedTasks`. Check every target receipt before restarting the tasks.

### Migrate PostgreSQL target receipts

New PostgreSQL targets use `rm_sink_` tables. Startup reports `POSTGRES_TARGET_MIGRATION_REQUIRED` when legacy `rm3_sink_` tables exist. Use the original V1 task configuration to migrate the PostgreSQL management schema. Stop every task using the schema and suspend automatic restart. Wait for the journal leases to be released or expire before backing up the receipts and journals. Complete any required journal migration first.

If the target has taken write authority, complete failback using the original version first. Receipt migration refuses a schema with a writer witness function or a handoff that still assigns write authority to the target.

```sh
java -jar "$app" migrate-postgres-target task.yml pg --confirm-offline
```

Replace `pg` with the target ID. The command locks the journal row and PostgreSQL tables. It verifies the task fingerprint, journal generation, acknowledgment, and write ownership. It renames receipt, skip, compensation, adoption and related index and constraint objects in one transaction. Keep the emitted `checkpointSha256` before you start the task. To roll back, keep the task stopped and pass the original receipt.

```sh
java -jar "$app" migrate-postgres-target task.yml pg --confirm-offline --rollback "$checkpoint_sha256"
```

If multiple subscriptions share one schema, add one `--peer` for each additional subscription with its task file and target ID. Use the same task file again when it contains more than one subscription using the schema. The first target connection needs permission to rename the shared receipts and read and lock every affected ownership table. The command checks that the roster covers every receipt, that every connection points to the same PostgreSQL database, and that each journal and target acknowledgment agree. It renames the shared objects in one transaction and reports `affectedSubscriptions`. [PostgreSQL database-scoped advisory locks](https://www.postgresql.org/docs/17/view-pg-locks.html)

```sh
java -jar "$app" migrate-postgres-target orders.yml pg --confirm-offline --peer invoices.yml invoice_copy
java -jar "$app" migrate-postgres-target orders.yml pg --confirm-offline --peer invoices.yml invoice_copy --rollback "$checkpoint_sha256"
```

Use the same roster for rollback. Changes to any participating task state or receipt invalidate the old rollback receipt. Business-schema ownership records are included in receipt migration verification. [PostgreSQL rename and locking](https://www.postgresql.org/docs/17/sql-altertable.html)

### Migrate PostgreSQL business-schema ownership

New PostgreSQL targets record write ownership in `_rivomesh_owner`. Startup reports `POSTGRES_OWNERSHIP_MIGRATION_REQUIRED` when a business schema has a legacy ownership table. Stop all tasks mapped to the schema and wait for their leases to be released or expire. Back up ownership, target receipts, and task journals. Complete any required target receipt migration first.

The third positional parameter is the business schema. Use `--peer` to supply every other affected target and its task configuration, including targets with different receipt schemas. The primary connection must be able to lock the ownership table and receipts and perform the rename. The command verifies the generation attached to every ownership record and renames the table and related indexes and constraints in one PostgreSQL transaction.

```sh
java -jar "$app" migrate-postgres-ownership orders.yml pg shared_business --confirm-offline --peer invoices.yml invoice_copy
```

Keep the emitted `checkpointSha256`. To roll back, use the same subscription roster and append `--rollback "$checkpoint_sha256"`. Rollback requires unchanged task journals, receipts, and ownership records. When reversing both migrations, roll back ownership first and receipts second. Start the tasks once the migration is complete.

### Migrate openGauss and KingbaseES target receipts and ownership

New openGauss, KingbaseES PG-mode and GBase 8c PG-mode targets use `rm_sink_` receipt tables and the `_rivomesh_owner` ownership table. Before upgrading an existing task, stop all Workers that use the management and business schemas, suspend automatic restart, and back up the journal and target receipts. Keep the existing V1 configuration, target ID and mappings.

The **Check connections & objects** operation reports legacy receipts first. If the receipts have been migrated and business ownership still uses the old layout, the check reports the remaining ownership migration. It reads the catalog and preserves the existing objects.

Migrate the management receipts first. Then migrate ownership for each business schema the destination uses. Substitute your target ID and an actual business schema for `gauss` and `routed_archive`. Include every affected subscription with `--peer` when the destination shares the objects.

```sh
java -jar "$app" migrate-postgres-target task.yml gauss --confirm-offline
java -jar "$app" migrate-postgres-ownership task.yml gauss routed_archive --confirm-offline
```

Keep the two `checkpointSha256` values. To roll back, keep the tasks stopped and roll back business ownership first, followed by the management receipts. Use the value returned by each command and the same subscription list. An active lease, enabled row-level security or a conflicting name prevents migration. If an attempted upgrade left the destination paused, resume it after both migrations and verify the original journal generation and receipt position. Commercial distributed GaussDB target receipt migration requires separate qualification. [openGauss table locks](https://docs.opengauss.org/en/docs/7.0.0/sql_reference/lock.html) · [openGauss table renaming](https://docs.opengauss.org/en/docs/latest/sql_reference/alter_table.html)

The native KingbaseES fixture used V009R001C001B0025 in PG mode with UTF-8. Use the same two commands with the KingbaseES subscription ID. [KingbaseES object renaming](https://help.kingbase.com.cn/v9/development/sql-plsql/sql-quick/SQL_Statements_1.html)

GBase 8c qualification used V6 S1.3.0B19 in PG mode with UTF-8. Use the same commands with the GBase 8c subscription ID. The migration accepts the normal writer role and fails immediately on relation lock conflicts. Use each command’s own proof for rollback. [GBase 8c native acceptance](../sdd/004-task-operations-and-routing/acceptance.en.md)

### Migrate MySQL target receipts and ownership

New MySQL targets use `rm_sink_` receipt tables and `_rivomesh_owner` ownership tables. Migration requires an InnoDB target on MySQL 8.0.13 or later. Stop affected tasks and suspend automatic restart. Once the leases end, back up the journals, receipts, and ownership. Use a target role with lock and rename permissions. Visible dependent views and conflicting names block migration. [MySQL atomic DDL](https://dev.mysql.com/doc/refman/8.4/en/atomic-ddl.html) · [MySQL rename and permissions](https://dev.mysql.com/doc/refman/8.4/en/rename-table.html)

```sh
java -jar "$app" migrate-mysql-target task.yml mysql --confirm-offline
java -jar "$app" migrate-mysql-target task.yml mysql --confirm-offline --rollback "$checkpoint_sha256"
```

When subscriptions share a receipt database or a business ownership table across receipt databases, add one `--peer task-file target-id` for each additional subscription. The command verifies the roster against the actual receipt and ownership rows, confirms that journals and target acknowledgments agree, and checks that all targets are on the same server. One rename switches the receipt and ownership tables in their respective databases. Keep the emitted `checkpointSha256` and use the same subscription roster for rollback. Progress in any participating journal or receipt invalidates the old proof. [MySQL server-scoped named locks](https://dev.mysql.com/doc/refman/8.4/en/locking-functions.html)

### Migrate SQL Server target receipts and ownership

New SQL Server targets use `rm_sink_` receipt tables and `_rivomesh_owner` ownership tables. An existing layout produces `SQLSERVER_TARGET_MIGRATION_REQUIRED`. Stop every affected Worker, suspend automatic restarts, and wait for the leases to end. Back up the target database and related journals before the cutover. Use an account with catalog visibility and rename permissions. Check dynamic SQL and any external references to the old names. The migration blocks visible dependent modules, foreign keys, triggers, and name collisions. The tables and keys are renamed within one SQL Server transaction. [SQL Server object rename and privileges](https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-rename-transact-sql?view=sql-server-ver17)

```sh
java -jar "$app" migrate-sqlserver-target task.yml sql --confirm-offline
java -jar "$app" migrate-sqlserver-target orders.yml sql --confirm-offline --peer invoices.yml sql
java -jar "$app" migrate-sqlserver-target orders.yml sql --confirm-offline --peer invoices.yml sql --rollback "$checkpoint_sha256"
```

List one `--peer task-file target-id` for each additional subscription sharing a receipt schema or ownership table. Every connection must reach the same SQL Server database. The command checks the roster, generation, and acknowledgment against the journal and target data. Keep the emitted `checkpointSha256`. Run rollback with the same roster, while all tasks remain stopped and their cuts are unchanged. [SQL Server database-scoped application locks](https://learn.microsoft.com/en-us/sql/t-sql/functions/applock-test-transact-sql?view=sql-server-ver17)

### Migrate Oracle target receipts and ownership

New Oracle targets use `rm_sink_` receipts and `_rivomesh_owner` ownership tables. If a legacy name is present, Check and Worker startup report `ORACLE_TARGET_MIGRATION_REQUIRED`. Stop all affected Workers, suspend automatic restarts, and back up the target and task journals once their leases expire. Use the original task configurations. The target account needs read, lock, and alter access to the tables, plus `SELECT` on `SYS.DBA_OBJECTS`, `SYS.DBA_DEPENDENCIES`, and `SYS.DBA_SYNONYMS` to detect collisions and references. Freeze changes to the target control tables during the operation and check any external or dynamic SQL references to the legacy names. [Oracle table alterations](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/ALTER-TABLE.html) · [Oracle table locks](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/LOCK-TABLE.html)

```sh
java -cp "$app:$oracle_driver" io.github.rivomesh.Main migrate-oracle-target task.yml ora --confirm-offline
java -cp "$app:$oracle_driver" io.github.rivomesh.Main migrate-oracle-target task.yml ora --confirm-offline --rollback "$checkpoint_sha256"
```

Add `--peer task-file target-id` once per additional subscription sharing the management schema. All participants must use the same primary PDB and management schema. Ownership tables can span routed business schemas. If an ownership table also contains subscriptions from another management schema, the command refuses the move. Oracle commits each rename individually. Keep the same task configurations and Workers stopped while rerunning an interrupted command. The job table changes last during migration and first during rollback. Keep the returned `checkpointSha256` for rollback and use it before the journal or target receipts advance. [Oracle `RENAME` behavior](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/RENAME.html)

### MySQL 8.2.0 source regression

Run `tests/matrix.sh 8.2.0` for the standalone, GTID async and single-primary group replication suites. The tests use Docker Compose, the `mysql:8.2.0` source image and reports under `target/mysql-matrix/8.2.0/`. The source uses GTID, ROW binlog and FULL row images. In the async suite, the fixture promotes a caught-up replica and Rivomesh validates the required history before resuming from the original position.

### MySQL 8.4 binlog profile

MySQL 8.4 uses untagged GTIDs, ROW binlogs and FULL row images. Preflight refuses anonymous-capable mode, tagged history, partial JSON and transaction compression. Capture stops before the failing transaction if it sees partial JSON or a compressed event. Review the retained logs and available source history before resuming or building a new baseline.

Use `tests/mysql84-profile-run.sh` to reproduce the admission and live refusal checks. The fixture writes a tagged test transaction in its disposable database and cleans up afterward.

[MySQL GTID format](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-concepts.html) · [Binary log options](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html)

### Automatic continuation after MySQL 8.4 primary failure

Set `source.topology: ASYNC` and supply the primary and replica as candidate `source.nodes` within one GTID replication topology. The external database HA service fences the failed primary and promotes a caught-up replica. Rivomesh verifies the promoted source's available GTID history and reconnects from the saved position. If the replica is still read-only or replication has an I/O error, investigate the topology while retaining the journal and target checkpoints.

The Java 21 native profile used MySQL 8.4.13 asynchronous GTID replication, an external PostgreSQL journal, two management entries and PostgreSQL and MySQL destinations. After the old primary was killed, both entries showed the capture interruption and the two target checkpoints held. External promotion returned a writable source. Rivomesh delivered the new primary's GTID to both destinations with the original configuration revision, journal generation and snapshot IDs. Reproduce with `python3 tests/global-control-pipeline.py --separate-execution --mysql-async-failover --source-expected-version 8.4.13 --artifact <release jar> --output target/mysql-async-proof`. [Verification archive](../verification/README.md)

A separate Temurin 21 test runs the same packaged JAR with MySQL 5.7.44, 8.0.46, 8.2.0 and 8.4.13, each with a PostgreSQL 17.12 destination and journal. It terminates the original Worker, induces a real replica SQL-thread error 1032, verifies that the unhealthy replica is refused, restores replication and shuts down the original primary. After external promotion it verifies the original snapshot ID and new target rows. Purging an uncaptured binlog range keeps the prior journal checkpoint and pauses capture. To reproduce after building the release JAR and test classes, run `RIVOMESH_TEST_PREBUILT=1 SYNC_PIPELINE_HA_POSTGRES_ONLY=1 SYNC_MYSQL_IMAGE=mysql:8.2.0 bash tests/pipeline-ha.sh`. For 5.7 add `SYNC_MYSQL57=1 SYNC_MYSQL57_IMAGE=mysql:5.7`.

### MySQL 8.4 single-primary Group Replication recovery

Set `source.topology: GROUP_REPLICATION` and list the members of one single-primary group in `source.nodes`. MySQL elects the writable member. Rivomesh checks that the candidate is online and writable and retains the required GTID history. Protect a restarted former primary with MySQL super-read-only until it rejoins. Group Replication requires a primary key or equivalent unique key on replicated tables. [Single-primary mode](https://dev.mysql.com/doc/refman/8.4/en/group-replication-single-primary-mode.html) · [Group Replication requirements](https://dev.mysql.com/doc/refman/8.4/en/group-replication-requirements.html)

The Java 21 native test uses MySQL 8.4.13, an external PostgreSQL journal and a PostgreSQL 17.12 destination. It kills the primary, records a different server UUID and verifies that the same Worker delivers both subsequent transactions. The journal generation, two snapshot IDs and full destination rows agree. The former primary restarts read-only with a missing group GTID. MySQL refuses writes. The released JDBC driver reaches the old member at the unchanged endpoint and verifies its UUID and read-only flags before source preflight returns `SOURCE_NO_PRIMARY`. After it catches up as a secondary, capture continues on the elected primary.

Reproduce with a Java 21 JDK, Docker Compose and local `mysql:8.4` and `postgres:17` images.

```bash
python3 tests/mysql-group-failover-native.py --artifact rivomesh.jar \
  --java "$JAVA_HOME/bin/java" --output target/mysql-group-failover-proof
```

A second Temurin 21 profile runs the same release JAR on MySQL 5.7.44, 8.0.46, 8.2.0 and 8.4.13. It shuts down the original primary while a snapshot is still being built. After MySQL elects a replacement, Rivomesh rebuilds the unfinished snapshot and both SQL destinations receive the pre-election update and subsequent insert, delete and update. Both journal ACKs reach the captured sequence. Reproduce with the prebuilt JAR and compiled tests using `RIVOMESH_TEST_PREBUILT=1 SYNC_PIPELINE_GROUP_SQL_TARGETS=1 SYNC_MYSQL_IMAGE=mysql:8.2.0 bash tests/pipeline-group-replication.sh`. For MySQL 5.7 add `SYNC_MYSQL57=1 SYNC_MYSQL57_IMAGE=mysql:5.7`. [Version-specific evidence](../verification/baseline.json)

### Verified TLS for MySQL capture and delivery

Configure `source.sslMode: VERIFY_IDENTITY` for the binlog channel and include `sslMode=VERIFY_IDENTITY` in `source.jdbcOptions` for discovery and snapshots. Each MySQL target has its own JDBC URL and TLS options. Install the CA roots in the execution JDK trust store available to the Agent and its Worker JVMs. Use the certificate's DNS names in the source candidates and target URLs. The verified binlog modes negotiate through the JDK and can connect to a TLS 1.3-only MySQL endpoint. [Connector/J TLS properties](https://dev.mysql.com/doc/connector-j/en/connector-j-connp-props-security.html)

On MySQL 8.4.13, the real binlog and target JDBC sessions reported TLS 1.3. Preflight rejected a wrong source DNS name. After process termination the Worker reused the original GTID and snapshot, and the targets matched exactly. Reproduce with `python3 tests/mysql-tls-run.py --java-home <Temurin 21 directory> --artifact <release jar> --output target/mysql-tls-proof`. [Verification archive](../verification/README.md)

## Standalone writer transfer with a PostgreSQL journal

For a new standalone MySQL pipeline, set `journal.mode: EXTERNAL`, `journal.product: POSTGRESQL` and `journal.writerAssignment` to a fresh UUID. Use up to eight PostgreSQL/MySQL targets and 256 source tables. Keep the journal, target metadata and source logs accessible on both Workers, and reserve an independent private directory for any report files you generate separately.

```bash
java -jar rivomesh.jar init-writer original.yml
java -jar rivomesh.jar run original.yml
```

`init-writer` creates the initial placement of a new pipeline. An enrolled Worker opens the existing journal on restart. A missing journal or placement requires restoring the original state. The command rejects enrollment on a previously created ordinary journal. Earlier application builds refuse the enrolled journal format.

Wait for the original snapshot and every target acknowledgment to catch up. Stop the original Worker cleanly, or wait for its database-clock lease to expire after a failure. Use `status original.yml` to obtain `generation`, `epoch` and `writerPlacement.assignment`. Create a private candidate configuration with the same pipeline and destination settings, a different `nodeId` if changing hosts, and a fresh `journal.writerAssignment`. Ensure the candidate can read the original source logs and native target metadata.

```bash
java -jar rivomesh.jar transfer-writer candidate.yml "$previous_assignment" "$journal_generation" "$expected_epoch"
java -jar rivomesh.jar run candidate.yml
```

The command verifies GTID history, the original snapshot IDs and target receipts before changing the placement. A live lease, incomplete snapshot, lagging/paused targets, or an unresolved skip intent blocks transfer. If confirmation is lost, repeat the exact original command to recover its durable receipt. A successful transfer keeps the capture position and target acknowledgments. The candidate claims a newer lease. The former configuration cannot claim or renew a lease, and a retired assignment UUID cannot be reused. Use a new UUID for any later transfer, including a move back to the original host. A paused or incomplete job must recover on its currently assigned Worker first.

The cluster console manages Agent assignments separately. This CLI workflow covers the standalone Worker, the existing shared journal and transactional targets. It leaves report files and Agent ownership in their original locations.

## Troubleshooting and FAQ

- **SQL errors:** only that subscriber pauses with an error generation. Repair privileges/schema/data, then resume the original transaction using the current generation from `status`. Resume never skips data or edits GTIDs.
- **Connection loss/deadlocks:** transient errors retry; local destination fencing blocks stale owners. Source reconnect validates candidate GTIDs and snapshot dependencies. Missing logs/multiple writers block or wait without rewinding progress.
- **Journal quota:** CDC backlog uses the backpressure/recovery path above; snapshots or indivisible oversized commits need capacity/error-generation plans. Budget snapshot/identity copies, normalization reservation and the backlog window. Backpressure cannot reconstruct permanently lost storage or source binlogs purged before they were read.
- **Live DDL:** currently blocks safely, including potentially unrelated-database SQL that could reference selected objects. Historical DDL evolution and explicit skip plans are unfinished.
- **UNIQUE(email):** `DOWNGRADE_BUSINESS` creates an ordinary secondary index. Source constraints, exclusive sync writes and transactional/idempotent checkpoints jointly preserve source uniqueness. Validate and restore constraints before application writes. Primary, identity and internal keys are never downgraded.
- **GSI:** business GSI model entries can become ordinary indexes, losing global routing/uniqueness. Identity GSIs require a distribution plan. Existing GSIs/unique constraints are never blindly dropped. Commercial distributed GaussDB is not hardware-validated.
- **Expression/prefix/descending/special indexes:** require a separate plan; the target pauses instead of silently omitting them. Unsupported indexes block before creating a missing table.
- **Types:** common integers/unsigned, decimal/floating point, text/binary, YEAR, DATE/DATETIME/TIMESTAMP and JSON are covered. RivoMesh implements signed microsecond MySQL TIME durations with matching JDBC snapshot and TIME/TIME2 row-event text. Relational targets use INTERVAL/MySQL TIME(6); analytical/event targets retain duration text. See the [Kingbase guide](kingbase.md) and [DM guide](dm.md) for first native acceptance scope. BIT, ENUM/SET, spatial/zero dates, non-InnoDB and other objects need extension/testing.

```bash
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar status config/pipeline-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar resume config/pipeline-v1.yml gauss 1
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar pause config/pipeline-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar resume-pipeline config/pipeline-v1.yml 1
```

Replace `1` with the relevant subscriber or pipeline error generation. Stale requests are rejected. Permanent source errors persist as ERROR and block standby claims; pause reports each fence confirmation. Use the console’s target-specific recovery actions from the task details. The target’s capability profile defines available validation, repair and skip procedures. [Failed transactions](failed-transactions.md)

### LOCAL connection lifetime and controller memory

The controller retains a stable connection to each opened LOCAL journal, including paused/stopped tasks, until configuration replacement or controller shutdown. On restart it opens existing files; inspecting a never-started task does not create its journal. Same-host CLI/certificate/repair operations therefore share a stable H2 automatic-server endpoint.

Each opened journal has a 4 MiB page-cache setting plus schema/index metadata and connection-thread overhead. Worker heaps, control-store connections and IAM/audit state consume additional memory. Docker/Linux/Helm controller defaults now use a 512 MiB maximum heap; Helm exposes `controllerHeapMiB`. Size by initialized LOCAL journal count, schema volume and measured heap use; `maxTasks` limits task count. External transactional journals are available for larger installations.

Optional protocol5 adds administrator evidence creation,raw/normalized pages and typed image review. See [review operations](failure-review.md) for activation/upgrade and deployment profiles. Default legacy profiles do not upgrade automatically;manual skip,compensation and gaps remain open.

## openGauss source and recovery

The first native source profile is openGauss 7.0.0-RC3 in PG compatibility mode with UTF-8 on a single writable primary. It uses the bundled Gauss JDBC driver, an explicit publication, and a durable `pgoutput` slot. RivoMesh records the system identifier, timeline, database scope, slot and confirmed LSN. Use the same database and original slot on restart.

1. Set `wal_level=logical`, enable `enable_subscription` and allow replication connections for the dedicated capture account in `pg_hba.conf`. Verify the server restart requirements for these settings.
2. Grant the capture account `REPLICATION`, schema usage and SELECT on the published tables. Create an explicit publication for the selected tables. Run `ALTER TABLE sales.orders REPLICA IDENTITY FULL` on each participating table. Include INSERT, UPDATE, DELETE and TRUNCATE in the publication so an unreviewed truncate can stop capture.
3. In Connections, save the openGauss endpoint and enable the source role. In the task wizard choose that connection, the database, the publication and the matching schemas or tables. Keep the slot prefix dedicated to this task. For YAML use `source.type: OPENGAUSS` and `source.postgresql.url`, `publication` and `slotPrefix`.
4. Check the pipeline before starting. Partitioned tables, generated columns, historical start, automatic primary promotion and automatic DDL replay still require separate profiles. Use a different database for an openGauss destination or external journal.

In Connections → Check source readiness, review primary status, PG compatibility, UTF8 encoding, WAL level and logical subscriptions individually. Failed checks show who should act, verification SQL and example changes. Database operations should schedule a restart after changing `wal_level` or `enable_subscription`. If the existing business database uses another compatibility mode, the DBA should plan the migration before the connection administrator updates the saved connection. Choose Run checks again after applying the changes. Verify selected-table access, publication and actual capture in the synchronization task.

An exported snapshot slot provides the table snapshot cut. RivoMesh removes its auxiliary slot after importing the cut. It sends replication feedback only after persisting the complete transaction. If the original slot is absent or the required WAL is unavailable, keep the original journal and target receipts and restore the source or plan a new baseline.

Run the native fixture with `python3 tests/opengauss-source-native.py --artifact /path/to/rivomesh.jar --output target/opengauss-source-native`. It checks exported snapshots, precise numeric values, keyless duplicates, a primary-key change, same-store restart and missing-slot refusal. Add `--fanout` to exercise PostgreSQL, MySQL and openGauss together.

[openGauss logical decoding](https://docs.opengauss.org/en/docs/latest/database_om_guide/logical_decoding_overview.html) · [CREATE PUBLICATION](https://docs.opengauss.org/en/docs/latest/sql_reference/create_publication.html)

## Experimental centralized GaussDB change capture

Use the `CENTRALIZED_SQL_LSN_EXPERIMENTAL` profile through V1 YAML on an isolated commercial centralized test database. It models the Huawei 10.x SQL LSN interface for `mppdb_decoding`. The implementation passes simulated JDBC recovery tests. Keep it in controlled validation until commercial native acceptance. Connection readiness reports login, database scope and source capture support separately for distributed GaussDB.

- Connect to the writable centralized node using a PG-compatible UTF8 database, logical WAL and a dedicated replication account. Set `source.expectedVersion` to the Kernel version in the server banner. Use `source.type: GAUSSDB`, `source.topology: SINGLE`, `source.postgresql.url`, and `source.gaussdbCdc.profile: CENTRALIZED_SQL_LSN_EXPERIMENTAL`.
- Have the DBA provision a dedicated test slot, for example `SELECT * FROM pg_create_logical_replication_slot('rm_orders', 'mppdb_decoding', 0);`. Set `source.gaussdbCdc.slot` and `source.gaussdbCdc.startLsn` to that slot and its original start. Use messaging destinations with `syncMode: INCREMENTAL_ONLY`. Keep the original journal, task configuration and slot for restart.
- Select regular row-store tables explicitly with `sourceTables`. Each table needs a primary key, `REPLICA IDENTITY FULL` and non-null columns. This profile accepts SMALLINT, INTEGER, BIGINT, BOOLEAN, VARCHAR and TEXT. Freeze source DDL during validation, including TRUNCATE. Capture stops with its journal intact when it encounters unsupported records, missing before images or a slot ahead of its durable checkpoint.
- The initial check reads catalog and slot state. Capture persists the complete transaction and position before advancing the slot and verifying confirmation. A reconnect replays unconfirmed transactions without writing an already durable commit again. A change in instance identity, database, slot, kernel build or timeline requires review of source retention and the recovery baseline.

[Huawei centralized logical replication functions](https://support.huaweicloud.com/intl/en-us/centralized-ref-v10-gaussdb/gaussdb-38-0076.html) · [GaussDB compatibility modes](https://support.huaweicloud.com/intl/en-us/centralized-devg-v10-gaussdb/gaussdb-42-0050.html)

### Centralized GaussDB in B compatibility mode to PostgreSQL

`CENTRALIZED_B_SQL_LSN_EXPERIMENTAL` targets the centralized `505.2.1.SPC0800` B/UTF8 primary. Native decoding and acknowledgement on commercial GaussDB still require qualification. Use a dedicated task and journal for independent table ownership and checkpoints.

- Use a dedicated `mppdb_decoding` LSN slot, its original `startLsn` and explicit `sourceTables`. Prepare ordinary row-store test tables with primary keys and `REPLICA IDENTITY FULL`. Baseline checks require visibility of all rows.
- Pre-create empty matching PostgreSQL tables. Set `syncMode: INCREMENTAL_ONLY` and `businessStructurePolicy: USE_EXISTING`. Create the slot with the dedicated source test tables empty and pause writes to them until the task validates the empty source and target and commits baseline receipts. Then test inserts, updates, deletes and Worker restart. Existing data needs a separately verified cutover.
- The B profile adds `TINYINT`, JSON/JSONB, timestamps and nullable columns to the existing integer, boolean and text types. Updates and deletes require complete old images. Recover with the original journal, target receipts and slot. Slot acknowledgement advances only after the transaction is durable.
- The following V1 YAML fragment shows the profile-specific fields.

```yaml
source:
  type: GAUSSDB
  topology: SINGLE
  expectedVersion: 505.2.1.SPC0800
  gaussdbCdc:
    profile: CENTRALIZED_B_SQL_LSN_EXPERIMENTAL
    slot: rm_gauss_test
    startLsn: "0/12345678"
sourceTables:
  test_schema: [events]
targets:
  - id: postgres
    product: POSTGRESQL
    syncMode: INCREMENTAL_ONLY
    businessStructurePolicy: USE_EXISTING
    mappings:
      test_schema: replica_schema
```

For SQL-based LSN slots, set task-level timeouts in the creation wizard or in Configuration and history. The YAML fields are `source.gaussdbCdc.captureQueryTimeoutSeconds` and `captureSocketTimeoutSeconds`, defaulting to 15 and 30 seconds. The slot query timeout covers log reads and position acknowledgments. Set the JDBC read timeout above the slot query timeout. Stop an existing task before saving these settings, then restart it at its original checkpoint. Distributed CN CSN streaming uses a separate replication connection.

### Centralized snapshot followed by incremental capture

Choose the centralized B snapshot and incremental mode in the wizard, or use the preceding profile with `SNAPSHOT_AND_INCREMENTAL` on all PostgreSQL destinations. Pause writes to selected tables before creating a fresh dedicated slot. Start with an empty destination or let the task create its tables. The Worker checks the original slot LSN, flushed WAL and the absence of changes to selected tables before and after the initial read. It acknowledges changes only after all snapshots and their starting boundary are durable. Resume source writes after this boundary has been established. Existing snapshot task adoption requires a separate migration.

### Distributed GaussDB coordinator CSN (experimental)

Use the saved CN connection and choose Changes only or Snapshot and changes. This profile requires kernel 505.2.1.SPC0800, GTM-lite, logical WAL, and UTF8. The same host serves metadata and snapshots on the configured SQL port and streams from the replication port, which defaults to the SQL port plus one.

For connections listing multiple addresses, CN incremental capture uses the first address for both SQL and replication.

The DBA prepares a dedicated `mppdb_decoding` CSN slot with output order 1 on the CN in the source database. The wizard lists idle candidates even when the CN reports a null `confirmed_csn`. It fills the decimal CSN when every primary DN has an idle slot of the same name and reports the same nonzero initial position. The task account needs replication access and permission to run the fixed read-only checks through the CN for the primary DN slots.

Use `source.gaussdbCdc.profile: DISTRIBUTED_CN_CSN_EXPERIMENTAL`, `slot`, a quoted decimal `startCsn`, and an optional `replicationPort`. PostgreSQL targets use `INCREMENTAL_ONLY` and `USE_EXISTING` for changes only or `SNAPSHOT_AND_INCREMENTAL` for both. Selected tables require a primary key, full row visibility, and `REPLICA IDENTITY FULL`. Pause writes to selected tables until a changes-only task has checked its empty source and destination baselines.

A full task reads all tables in one coordinator snapshot and captures changes from its visibility boundary. The worker persists complete transactions before acknowledging them. Restarts check the CN identity and each primary DN slot. Coordinator failover, topology or schema changes, and other kernel versions require separate qualification.

[Huawei distributed logical decoding](https://support.huaweicloud.com/intl/en-us/fg-gaussdb-dist-v8/gaussdb-18-0032.html) · [Huawei streaming replication example](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v3-gaussdb/gaussdb-12-0068.html)

### Investigate coordinator decoding

Tenant administrators can refresh the distributed decoding sample in diagnostics for running or failed tasks. Compare each primary DN’s confirmed CSN, restart LSN and decoded WAL time against earlier samples from that same DN. Compare slice queues and connection counts separately. A zero delivery backlog only describes transactions already captured. Check the same primary keys on both sides.

Refresh the same panel twice. If the sent and confirmed CSNs stay unchanged, the panel identifies primary DNs active in both samples whose decoded WAL time advanced. This indicates scan progress only.

Tenant recovery first displays the local CN checkpoint summary. Use the separate live check to verify retention and schema drift. DDL review runs in the background and shows elapsed time. Closing the dialog never approves a plan.

Manual schema review can carry verified startup CSN and keyless risk approvals at sequence zero. The plan binds their digest and requires completed, acknowledged snapshots, matching schema versions, full delivery acknowledgments and original transaction proof. Nullable additions, character widening, column defaults and comments qualify. Runtime exclusions still block replay. Review does not backfill historical business rows.

For GaussDB to PostgreSQL, manual review supports adding a nullable `nvarchar2(n)` column, commenting on it and creating a non-unique partial B-tree index on the same table in that order. The new column must be the first key. Only equality to zero on an integer or decimal column is supported. Review the name, ordered keys and filter column. Failed verification rolls back the column, comment and index together. Different CN stream transaction IDs still require a repeatable next transaction boundary. Automatic approval is disabled for this combination.

Manual review also covers a paired change on two subscribed tables. The first adds a non-null int2 column with default 0 and a comment. The second already has an integer column with the same name. Both add checks restricting non-null values to 0 or 1, and the second updates its column comment. Destination receipts must catch up first. The table receiving the new column requires a single integer primary key. Review and apply hash every key in order in batches of 4,096. Apply checks every backfilled value against zero before commit. Conflicting constraints or invalid values roll back the transaction. Restart reuses a partial index only after verifying the registered schema version, hash and native index definition.

Manual review also supports an ordered column drop, another column rename, table comment and renamed column comment on one table. Verify backups and dependencies before approval. The dropped values are lost. For manual review of this batch, different CN XIDs require two additional unacknowledged reads. The same review covers one commented nullable JSONB column or a batch of nullable varchar and int4 additions with one comment per column. A single ALTER TABLE may contain several ADD COLUMN clauses. Review the destination tables, column names, types, widths and CSN before applying the reviewed DDL. Each stream must reproduce its own XID and payload, the row stream must be empty at the cut and both next BEGIN frames must carry the same higher CSN. This evidence covers the selected interval and does not establish XID equivalence. Approval binds the evidence digest. Execution checks it again. Missing or changed evidence blocks execution. Automatic replay excludes this batch. When XIDs differ, the four-pass check can allow automatic progress only for transactions consisting entirely of table and column comments outside the subscription. It records the original DDL digest and checkpoint without modifying the target schema. Ambiguous scope, subscribed objects and other operations block this path.

For a recorded CN DDL, reconnect from the common confirmed CSN of all primary DNs when it lies between the task start (inclusive) and the durable DDL boundary (exclusive). Intermediate commits must be empty and are neither delivered nor acknowledged. Unexpected changes, a missing boundary or a digest mismatch stop capture with `GAUSSDB_DDL_BOUNDARY_CHANGED`. Resume after repair without applying the same DDL again.

`GAUSSDB_DDL_SOURCE_EXCLUSION` indicates a historical capture exclusion for a subscription. Even when delivery is current, review exclusion receipts, affected objects and source and target data before planning a new baseline. Preserve the original checkpoint and receipts.

CN capture and DDL review use `skip-empty-xacts=false`. During normal capture, only empty transactions with matching COMMITs can be coalesced. Measure from the first empty commit. The deadline is 10 seconds below 256 empty commits and 1 second at or above 256. Flush at 1024 commits regardless of elapsed time. Journal only the latest complete commit outside an open transaction. A subsequent data commit can cover preceding empty transactions. Source acknowledgement follows durable journal storage. Subscription sequences include these checkpoints. After DDL approval, empty commits can advance the checkpoint again once the approved digest matches, or the stream starts beyond the approved CSN with all primary slots confirmed at that CSN.

When resuming a CN stream beyond its initial checkpoint, an idle CN and a complete set of verified primary positions allow the worker to process durable journal entries under the task lock while DN slots remain busy. Recheck every five seconds for up to 15 minutes per attempt. Open replication only after all primaries are idle and source identity is revalidated. If confirmations stop advancing, check other clients before intervening. Do not drop the slot.

For `NESTED_BEGIN`, capture can reopen once per affected interval from the durable boundary if both BEGIN CSNs advance, the interrupted transaction has no row or DDL frames and no approved DDL needs replay. Recheck every primary slot and reproduce the buffered empty commits, the interrupted transaction as a complete empty commit and the next BEGIN in order. Deliver and acknowledge nothing during verification. A new interval may be checked only after the transaction at the following BEGIN is durable. Sample primary DN reader positions each minute. A mismatch, connection failure, ten minutes without a new per-DN reader high or 45 minutes total stops capture with the original evidence.

Each CN DDL review pass samples primary DN `reader_lsn` values about once a minute. A new high on a previously sampled DN resets the 180-second idle timer. First observations, heartbeats, regressions and missing statistics cannot extend the wait. Manual passes are limited to 15 minutes and automatic passes to 45 minutes. Reader positions only indicate scan activity and never authorize merging or acknowledging transactions. Timeout evidence records elapsed seconds and the number of samples that showed progress.

Each CN stream sets `logical-receiver-num` to the primary DN count, capped at 20. Set `RIVOMESH_GAUSSDB_PARALLEL_DECODE_NUM` to 2–20 (default 2, development trial 4). Check CPU headroom on each DN before increasing it. Refresh diagnostics to compare read rates and WAL distance changes on the same DN. Decreasing distance indicates catch-up and includes unrelated WAL. Rates are omitted across reconnects and reader regressions.

Use a dedicated new slot and fresh target baseline for a new snapshot plus CDC task. After the snapshot, test inserts, updates and deletes on isolated subscribed keys and check the target again after a restart. Before cutover, quiesce writes, compare matching primary keys and soft-delete flags, and review all exclusions. Zero pending deliveries or advancing DN times alone cannot prove convergence.

For `GAUSSDB_CDC_CSN_ORDER_INVALID`, inspect `failureContexts[].gaussCnOrder` in the download. A second BEGIN before COMMIT produces `NESTED_BEGIN`. A duplicate or decreasing sequence produces `REPEATED_CSN` or `REGRESSED_CSN`. Keep the original slot and checkpoint. Heartbeats and virtual transactions do not authorize skipping a transaction.

### Direct distributed GaussDB data node (experimental)

Bind one task to one writable DN. Use the direct JDBC endpoint and `source.gaussdbCdc.profile: DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL`, with the DN `nodeName`, its exclusive `slot` and its original `startLsn`. Select source tables explicitly and use separate messaging resources in `INCREMENTAL_ONLY` mode for each DN. Recovery verifies the DN name, database, slot, build, timeline and local LSN. Local LSNs from different DNs cannot be compared. This profile emits each DN's local transactions. Cross-DN transaction merging and global ordering require separate qualification. Native decoding and recovery on commercial DNs are still pending qualification.

[Huawei distributed logical decoding](https://support.huaweicloud.com/intl/en-us/fg-gaussdb-dist-v8/gaussdb-18-0032.html) · [Huawei distributed logical replication functions](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0391.html)

## External Oracle and openGauss journals

Choose an external journal product and a saved connection with the destination role. Use `journal.mode: EXTERNAL`, `journal.product: ORACLE` or `OPENGAUSS`, and a dedicated `journal.namespace`. The control plane keeps its own Ratis state.

- **Oracle.** Provision a dedicated AL32UTF8 PDB account with CREATE SESSION, CREATE TABLE and a suitable tablespace quota. The namespace is that account's uppercase schema. Use a service for a specific PDB. TCP also accepts SID and comma-separated service addresses. TCPS verifies the DNS identity using the JVM trust configuration. The tested journal profile uses Oracle Free 23.26.4.0.0.
- **openGauss.** Use a journal account allowed to create objects in the dedicated schema and edit its tables. The tested journal profile uses openGauss 7.0.0-RC3. Use an explicit `OPENGAUSS` product. The older `GAUSS` YAML value remains readable for installed tasks.

Keep the original journal schema, source retention and target receipts at compatible points when restoring. For an Oracle or openGauss source, keep any same-product external journal in a different database or PDB. The read-only preflight checks the connection and profile. Exercise quota, permissions and recovery with a real task in the intended environment.

The Huawei distributed GaussDB profile exposes connection identity and catalog inspection. The PostgreSQL distribution model checks hash-key and receipt behavior. Native distributed source, target and journal startup require confirmation on a commercial CN/DN cluster.

[Oracle JDBC URLs](https://docs.oracle.com/en/database/oracle/oracle-database/26/jjdbc/data-sources-and-URLs.html) · [GaussDB distributed logical decoding](https://support.huaweicloud.com/eu/fg-gaussdb-dist-v8/gaussdb-18-0033.html)

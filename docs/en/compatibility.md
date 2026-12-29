# Connector, runtime and API profiles

[中文](../zh-CN/compatibility.md)

Choose a profile by source version and topology, target product and mode, then Java runtime. Each row records the scope with native evidence or identifies work still pending. Check the exact candidate hash in the [verification baseline](../verification/README.md) and [machine-readable manifests](../verification/baseline.json) before selecting a build for acceptance.

Choose source and destination versions separately. The tables list exact native test points. The version checks enforced at startup are listed separately. Qualify other patches, compatibility modes and topologies on the deployment combination.

- [Source versions](#sources-and-coordinates)
- [Relational and analytical destinations](#target-evidence-on-temurin-21)
- [Messaging destination versions](#messaging-destination-versions)
- [Models and pending native profiles](#native-qualification-for-pending-profiles)

### Capability status

The console and `GET /api/capabilities` report a status for each connector and role. The version and recovery columns record the tested scope.

| Label | Meaning |
|---|---|
| `VERIFIED` | The stated profile is accepted. For the eight messaging destinations, the status covers the local multi-container topology. |
| `AVAILABLE` | Enabled with the native evidence listed below. The MySQL source and MySQL and PostgreSQL destinations use this label. |
| `PARTIALLY_VERIFIED` | Listed versions and scenarios have evidence. Further modes or production topologies require qualification. |
| `EXPERIMENTAL` | Implemented with bounded native profiles. Check the listed mode, data shapes and recovery scope at the site. |
| `PLANNED` | The synchronization capability for this role is pending. Connection and SQL workspace can have separate status. |

## Production qualification

Rivomesh is in first-release development. Native evidence identifies the candidate package, engine versions, compatibility modes and exercised faults. Qualify the actual package SHA-256, topology, data types, permissions, backups and recovery objectives at the deployment site.

| Scope | Current qualification baseline | Remaining production qualification |
|---|---|---|
| PostgreSQL source | Start a production rehearsal with 17.12 or 18.7. Both verify native pgoutput, promotion with synchronized slots, original-position recovery and refusal after required WAL loss. The 17.12 baseline contains 18 native destination profiles. | Reproduce promotion, retention, reconciliation and recovery time with the chosen target and workload. Use the exact 18.7 records for its target combinations. |
| Oracle source | Oracle Free 26ai single-PDB Flashback snapshots and archived LogMiner CDC preserve the original SCN after instance interruption. | A cooperating application can maintain a transactional image journal for complete LOB and native OSON images. Direct LogMiner image capture, RAC and Data Guard promotion need separate qualification. |
| Domestic transactional targets | openGauss, Dameng, Kingbase, GBase 8c, GBase 8s and OceanBase MySQL-mode tenants have version-specific native records. | Qualify commercial GaussDB CN/DN, OceanBase Oracle mode and GBase 8s HA on the selected installation. Review engine-specific indexes, constraints, retry, skip and compensation. |
| Analytical targets | The SDD production profiles are accepted for ClickHouse 25.8.33.6, Doris 4.1.3 and Hive 4.0.1. Native evidence covers writes, receipts, restart, stale backup refusal and selected replica failure and TLS scenarios. | Verify cross-host faults, permissions, TLS, capacity and visibility on the deployed artifact and topology. Hive Metastore member failover and operator-driven NameNode and PostgreSQL catalog promotion passed in the single-host fixtures. |
| Message targets | Eight message products have verified at-least-once profiles. The native RabbitMQ Stream target has a separate single-broker qualification. | Qualify acknowledgement, backlog, original message retention, consumer deduplication and failure domains. Consumers use stable event IDs and business commit receipts. |

[Native verification](../verification/README.md) · [SDD acceptance](../sdd/001-control-recovery-compatibility/acceptance.en.md)

## Sources and coordinates

| Configuration | Catalog status | Native scope | Configuration and recovery |
|---|---|---|---|
| `MYSQL` 5.7.44 | `AVAILABLE` | Temurin 21 standalone and three-member single-primary Group Replication to MySQL and PostgreSQL. Async GTID promotion and missing binlog refusal passed with a PostgreSQL target. | [Pipeline configuration](pipeline.md), [missing-log recovery](capture-recovery.md) |
| `MYSQL` 8.0.46 | `AVAILABLE` | Temurin 21 standalone and three-member single-primary Group Replication to both SQL targets. Async GTID promotion passed with a PostgreSQL target. | [Pipeline configuration](pipeline.md), [recovery runbook](reconciliation-workflow.md) |
| `MYSQL` 8.2.0 | `AVAILABLE` | Temurin 21 standalone and three-member single-primary Group Replication to both SQL targets. Async GTID promotion passed with a PostgreSQL target. | [Version-specific test commands](pipeline.md#mysql-820-source-regression) |
| `MYSQL` 8.4.13 | `AVAILABLE` | Temurin 21 standalone, async GTID promotion and three-member single-primary Group Replication to both SQL targets. Native tests cover binlog admission, the former primary returning read-only, and historical GTID replay to Redis across elections. | [8.4 binlog profile](pipeline.md#mysql-84-binlog-profile) |
| `POSTGRESQL` 17.12 | `VERIFIED` | Accepted Temurin 21 profile. Synchronized-slot promotion resumes automatically and an earlier timeline is refused. The bounded PostgreSQL and MySQL profile compares both targets at one WAL cut and resumes the original slot. | [Source guide](postgresql-source.md), [task example](../../config/postgresql-source-v1.yml) |
| `POSTGRESQL` 18.7 | `VERIFIED` | Temurin 21. Published stored generated columns materialize as ordinary columns on PostgreSQL 17.12. Native slot promotion, former timeline refusal and required WAL loss preserve the original cut. | [Source guide and publication](postgresql-source.md) |
| `KAFKA` 3.9.2 | `VERIFIED` | Two partitions on Temurin 21. Raw Kafka forwarding preserves keys, bytes, null values and ordered headers. PostgreSQL 17.12 append resumes from durable offsets. Verified journal-before-commit, worker kill, original broker restart and destination outages. | [Native acceptance](../../tests/kafka-ingress-run.py) |
| `REDIS_STREAMS` 7.4.2 | `VERIFIED` | One persistent stream and a dedicated consumer group append to PostgreSQL. Validated XACK after the journal, pending-entry replay, original AOF restart and takeover. Qualify TLS in the intended deployment. | [Message source scope](../../docs/sdd/007-data-workspace-and-message-sources/spec.en.md) |
| `PULSAR` 4.0.14 | `VERIFIED` | Persistent non-partitioned topic and exclusive subscription into PostgreSQL 17.12. Verified individual acknowledgement after journaling, replay by native MessageId, original Broker/BookKeeper restart, worker takeover and changed-topic refusal. | [Pulsar source guide](pulsar-source.md) |
| `RABBITMQ_QUEUE` 4.1.4 | `VERIFIED` | Dedicated durable quorum queue to PostgreSQL 17.12. Verified persistent Message ID, manual acknowledgement after journaling, native requeue, duplicate receipt reuse, original queue-store restart and independent worker takeover. A changed queue instance is refused. | [RabbitMQ Queue source](rabbitmq-queue-source.md), [native fixture](../../tests/rabbit-queue-ingress-run.py) |
| `RABBITMQ_STREAM` 4.3.8 | `VERIFIED` | A pre-created Stream or fixed-partition Super Stream appends raw messages to PostgreSQL 17.12. Local tests cover independent offsets, TLS, restart, three-broker failover and refusal of a missing or replaced partition. | [RabbitMQ Stream source](messaging.md#read-a-rabbitmq-stream-source) |
| `EMQX` 5.8.8 | `VERIFIED` | MQTT 5 QoS 1 durable sessions from one broker to PostgreSQL 17.12, with TLS, journal-first PUBACK, deduplication and original-session recovery. | [Configuration](messaging.md#land-an-emqx-mqtt-durable-session-in-postgresql) |
| `IBM_MQ` 9.4.5.1 | `VERIFIED` | Persistent local queue to PostgreSQL 17.12 via TCP or TLS, with journal-first MQCMIT, original-volume restart and replacement queue refusal. | [Configuration](messaging.md#capture-from-and-publish-to-ibm-mq) |
| `ROCKETMQ` 5.5.0 | `VERIFIED` | Standalone synchronous-flush Broker, one queue and a dedicated Pull group to PostgreSQL 17.12 and Kafka 3.9.2. Verified ACL 2.0 over Remoting TCP, offset acknowledgement after durable journaling, retained CommitLog replay, rejects ahead offsets, and original-store Broker and Worker recovery. | [RocketMQ source](rocketmq-source.md), [native fixture](../../tests/rocketmq-ingress-run.py) |
| `ACTIVEMQ_CLASSIC` 5.19.12 | `VERIFIED` | Dedicated KahaDB queue and sequenced OpenWire publisher append to PostgreSQL 17.12. Verified journal-first acknowledgement during destination outage, broker and controller restart, and refusal of a replaced queue using the same marker text. | [Classic source profile](classic.md#read-a-classic-openwire-queue) |
| `ACTIVEMQ_ARTEMIS` 2.57.0 | `VERIFIED` | One durable exclusive CORE queue appends to PostgreSQL 17.12. Verified journal-first transactional acknowledgement during destination outage, broker and controller restart, and refusal of same-name replacement. | [Artemis source profile](messaging.md#read-an-artemis-core-queue) |
| `NATS_JETSTREAM` 2.11.8 | `VERIFIED` | File-backed Limits stream and durable pull verified with simultaneous PostgreSQL 17.12 landing and Kafka 3.9.2 forwarding. The incremental-only Kafka subscription publishes Rivomesh V1 event envelopes with stable IDs for deduplication after retries. Verified journal-before-AckSync, redelivery, retained-history refusal, restart of both brokers on their original volumes and takeover by a new Worker. | [NATS source guide](nats-jetstream-source.md), [native relay fixture](../../tests/nats-ingress-run.py) |
| `OPENGAUSS` 7.0.0-RC3 | `AVAILABLE` | PG/UTF8 single-primary exported snapshots and pgoutput, with original-slot recovery. | [Configuration](pipeline.md#opengauss-source-and-recovery) |
| `GAUSSDB` 507.0.T1 | `AVAILABLE` | Standalone B-mode snapshot source on build abb74b87. Developer Edition disables WAL capture. | [V1 sample](../../config/gaussdb-source-v1.yml) |
| `GAUSSDB` centralized and distributed | `AVAILABLE` | Experimental CDC via centralized logical slots, distributed CN CSNs or direct DN capture. Centralized B and CN support snapshot followed by changes. Check the topology, version and target. | [Capture configuration](pipeline.md) |
| `DM` 8.1.4.80 | `AVAILABLE` | Native UTF-8. JDBC per-table snapshots and restart are qualified. Set every destination to Snapshot only. | [Dameng source configuration](dm.md) |
| `KINGBASE` V009R001C001B0025 | `AVAILABLE` | KingbaseES PG/UTF-8. JDBC per-table snapshots and restart are qualified. Set every destination to Snapshot only. | [KingbaseES source configuration](kingbase.md) |
| `OSCAR` | `PLANNED` | The native JDBC connection, catalog and SQL workspace are available using the vendor driver. Snapshot, change capture, destination delivery and external journal profiles await native qualification. | [Connection scope](connector-roadmap.md#connection-and-recovery-qualification) |
| `IBM_DB2` LUW 11.5 | `PARTIALLY_VERIFIED` | Repeatable-read snapshots to a separate Db2 database. Worker restart verified against the original external Db2 journal. Native CDC is pending. | [Connection scope](connector-roadmap.md#connection-and-recovery-qualification) |
| `ORACLE` 19c 19.3.0.0.0 | `AVAILABLE` | The single-PDB profile covers Flashback, archived LogMiner and replay from the original SCN after process termination. | [Single-PDB evidence](../verification/first-release-connectors.json) |
| `ORACLE` 21c XE 21.3.0.0.0 | `AVAILABLE` | The single-PDB profile covers Flashback, archived LogMiner and replay from the original SCN after process termination. | [Single-PDB evidence](../verification/first-release-connectors.json) |
| `ORACLE` 26ai Free 23.26.4.0.0 | `AVAILABLE` | Temurin 21 with a separately supplied Oracle JDBC driver. Native single-PDB Flashback and archived CDC to PostgreSQL, MySQL, OceanBase MySQL mode, openGauss A mode, Kingbase, Dameng, GBase 8c, ClickHouse, Doris, Hive, Kafka, NATS JetStream, RabbitMQ, ActiveMQ Classic, Artemis, Pulsar, RocketMQ and Redis Streams. RAC and source promotion remain pending. | [Probe privileges and recovery](oracle-source.md), [V1 example](../../config/oracle-source-v1.yml) |
| `SQLSERVER` 2017 / 2019 / 2022 / 2025 | `VERIFIED` | Microsoft JDBC 13.2.1 and local Docker cover CDC snapshot fencing, multi-table transactions, keyless duplicates, original LSN recovery and refusal of expired CDC positions. Always On has separate qualification. | [Patch versions, configuration and limits](sqlserver.md) |

**Version settings and admission**

- The MySQL source uses Connector/J 8.4.0 for JDBC and the binlog client 0.30.3 for CDC. Source discovery accepts versions starting at 5.7. Use `source.expectedVersion: "8.4.13"` to pin a patch, or `"8.4"` to pin the series. Qualify unlisted versions with their GTID configuration, ROW/FULL binlog settings, features and failover topology.
- The PostgreSQL source uses pgJDBC 42.7.14. Source admission is limited to major versions 17 and 18. Use `source.expectedVersion: "17.12"` to pin a patch. The 17.12 source has 18 native destination combinations. The 18.7 generated-column and promotion evidence uses a PostgreSQL 17.12 target.
- The Oracle source accepts the `"19"`, `"21"` and `"23.26"` series or an exact version such as `"23.26.4.0.0"`. The single-PDB archived capture profile passed on 19c 19.3.0.0.0, 21c XE 21.3.0.0.0 and 26ai Free. RAC and Data Guard require qualification on their own topologies.
- Source and destination qualification are independent. MySQL 5.7.44 has source evidence, while the native MySQL target patch is 8.4.13. PostgreSQL 18.7 has source evidence, while the native PostgreSQL target patch is 17.12. After the connection check, validate original-checkpoint recovery, types and indexes for the target.

MySQL uses the logical source cluster ID and untagged GTID sets. PostgreSQL uses the logical source ID plus system ID, timeline, slot and LSN. The Oracle probe uses DBID, resetlogs SCN, PDB GUID and SCN. `SourcePosition.formatVersion` is currently 1 and is interpreted by `sourceType`. Compare coordinates within the original authority and protocol. The [multi-database sample](../../config/pipeline-v1.yml) uses `formatVersion: 1`, `source.clusterId`, `databases` and an explicit `mappings` object per target. Use independent configurations for separate MySQL clusters.

## Targets and consistency

| Target identifiers | Scope and delivery contract | Manual |
|---|---|---|
| `MYSQL`, `POSTGRESQL` | MySQL 8.4 and PostgreSQL 17.12 native transactional targets with business writes and checkpoint in one commit. | [Relational pipeline](pipeline.md) |
| `OPENGAUSS` | The native engine check selects the existing openGauss writer. openGauss 7.0.0-RC3 profiles cover Oracle to A mode and PostgreSQL to A, PG, C and B modes. B mode uses a dedicated Dolphin writer. | [Gauss index policy and takeover](gaussdb-index-policy.md) |
| `GAUSSDB` | Standalone B, build 507.0.T1 abb74b87: MySQL snapshot and incremental destination, durable external journal. Commercial distributed coordinators support catalog inspection. | [Gauss index and topology profiles](gaussdb-index-policy.md) |
| `GAUSS` | Legacy identifier for existing tasks. It preserves the engine-specific storage and receipt names. Huawei Developer Edition 507.0.T1 B mode verifies standalone recovery, native UB-tree indexes and two simulated CN endpoints. | [Gauss index policy and takeover](gaussdb-index-policy.md) |
| `DM`, `KINGBASE`, `GBASE_8C` | The first archived native transactional profiles used Java 8. Consult each guide for the exact server mode, driver, field conversions and recovery checks. | [DM](dm.md), [Kingbase](kingbase.md), [GBase 8c](gbase8c.md) |
| `GBASE_8S` | Bounded local profile with native acceptance. | [First writer profile](#gbase-8s-first-writer-profile) |
| `SQLSERVER` | `VERIFIED` for the first-release local Docker CDC source and JDBC destination profiles on 2017, 2019, 2022 and 2025. See the SQL Server guide for platform and topology coverage. | [SQL Server source and destination](sqlserver.md) |
| `ORACLE` destination | `AVAILABLE`. 26ai Free 23.26.4.0.0 passed MySQL-to-Oracle snapshot, CDC, restart and same-transaction rollback/retry. Native 19c and 21c profiles pending. | [Oracle destination](oracle-target.md) |
| `GBASE_8A` | `PARTIALLY_VERIFIED`. 9.5.3.28.12 FREE passed distribution-key moves, commit-gated visibility and original-journal recovery on two MPP data nodes. | [GBase 8a](gbase8a.md) |
| `OCEANBASE` | CE 4.3.5.6 MySQL mode passes native transactions, snapshot, CDC and restart from MySQL, PostgreSQL and Oracle on Temurin 21. The MySQL source profile also covers isolated SQL recovery. Oracle mode and clusters remain pending. | [OceanBase](oceanbase.md) |
| `CLICKHOUSE`, `DORIS`, `HIVE` | Accepted production profiles with versioned materialization and receipts. Visibility, replay and on-site qualification are defined per engine. | [ClickHouse](clickhouse.md), [Doris](doris.md), [Hive](hive.md) |
| `KAFKA`, `PULSAR`, `RABBITMQ`, `ROCKETMQ`, `ACTIVEMQ_CLASSIC`, `ACTIVEMQ_ARTEMIS`, `REDIS_STREAMS`, `NATS_JETSTREAM` | Bounded broker profiles with confirmed at-least-once publishing. Deduplicate stable event IDs and track consumer completion separately. | [Messaging](messaging.md), [ActiveMQ Classic](classic.md) |
| `RABBITMQ_STREAM` | `VERIFIED`. Native RabbitMQ 4.3.8 publication to a dedicated pre-created Stream or fixed-partition Super Stream. The incremental target profile accepts MySQL, PostgreSQL, Oracle, SQL Server and RocketMQ sources. | [Native RabbitMQ Stream destination](messaging.md#publish-to-a-native-rabbitmq-stream) |
| `EMQX` | `VERIFIED`. MySQL incremental publishes to one MQTT topic and checkpoints on QoS 1 PUBACK. | [EMQX setup](messaging.md#publish-to-an-emqx-mqtt-destination) |
| `IBM_MQ` | `VERIFIED`. MySQL incremental events reach a dedicated persistent local queue and checkpoint after MQCMIT. | [Configuration](messaging.md#capture-from-and-publish-to-ibm-mq) |

The task wizard reads `GET /api/capabilities` for source availability and limits destinations to the selected engine’s supported products. PostgreSQL and Oracle source forms preserve their separate version, source identity, namespaces and credentials. For each planned or experimental deployment, check the product manual's topology, authorization, retention and backup scope.

### Adapter verification and native combinations

MySQL, PostgreSQL and Oracle deliver the same typed table, snapshot and committed-transaction model to the journal. The journal preserves the source coordinate and assigns stable identities to keyless row occurrences before dispatch. SQL, analytical and messaging targets consume the shared model and maintain their own commit or delivery receipts.

When extending an adapter, use shared event and projection tests for common behavior. A new source needs real-engine evidence for native snapshot, change decoding, restart and failover, plus end-to-end delivery to representative targets. A new target needs real-engine evidence for storage, type and key semantics, commit receipts and retry, using common events and a representative source. Add a native source-to-target case when a projection, physical constraint or recovery rule depends on both ends. Examples include source decimal precision that exceeds the target limit and a target collation that can merge distinct source keys. The verification ledger records the exact combinations that ran. [Verification ledger](../verification/README.md)

## Release runtime

**Eclipse Temurin 21 LTS is the sole supported build and runtime.** The release uses Java 21 class files. Controller, Agent and Worker processes use Temurin 21 on Linux, Docker and Kubernetes. Record the actual JVM version, architecture and artifact SHA in each native run. Use the matching Temurin 21 fixture to verify a new source, destination, journal or recovery profile. [Reproduction commands](performance.md)

Each compatibility result applies to its original artifact and tested environment. The release build and runtime use Temurin 21. [Verification records](../verification/baseline.json)


### Operator-supplied JDBC on Java 21

The five checked driver artifacts have entry-point class major 52 and a base-class bytecode ceiling of 52. The JVM specification associates major 52 with Java 8. This records their bytecode floor. Rivomesh deploys on Temurin 21 and verifies actual service loading and explicit URL routing there. Run the connection check on the same Controller, Agent or Worker classpath that will use the driver. [JVM class file versions](https://docs.oracle.com/javase/specs/jvms/se21/html/jvms-4.html#jvms-4.1) · [External driver packaging](release-inventory.md#candidate-with-external-vendor-jdbc-drivers)

| Diagnostic | What to check |
|---|---|
| `JDBC_DRIVER_UNAVAILABLE` | The required JAR, read access, matching driver class and constructor accessibility. |
| `JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED` | Replace the incompatible driver or dependency with a build that runs on Temurin 21. |
| `JDBC_DRIVER_LINKAGE_INVALID` | Use the matching driver dependency set. Check for a missing transitive class or conflicting copies on the classpath. |

Verified transport profiles include external Connector/J 8.4.0 for MySQL 8.4 TLS 1.3 and pgJDBC 42.7.14 for PostgreSQL 17.12 TLS with hostname and CA validation. Both retain the original CDC checkpoint across restart. Kingbase 9.0.1 has separate authentication, precision and native receipt recovery evidence. Use the product guides for the tested server and client security settings. [MySQL TLS](pipeline.md) · [PostgreSQL TLS](postgresql-source.md) · [Kingbase JDBC](kingbase.md)

### Target evidence on Temurin 21

The profile records identify the exact database or broker, the bundled client or externally admitted driver and the verified recovery operations. Scope and test artifacts follow the linked product guide and evidence ledger.

| Target | Catalog status | Server and client | Native acceptance |
|---|---|---|---|
| `MYSQL` | `AVAILABLE` | 8.4.13 · Connector/J 8.4.0 | Native transactions, snapshot and CDC, JSON, keyless tables, GTID continuation and SQL repair |
| `POSTGRESQL` | `AVAILABLE` | 17.12 · pgJDBC 42.7.14 | Native transactions, JSONB, keyless tables, TLS verification and SQL repair |
| `OPENGAUSS` | `AVAILABLE` | openGauss 7.0.0-RC3 A/B/C/PG · gsjdbc4 1.1 | Existing writer verified on native engines. Unit tests exercise the explicit identifier, engine admission, and legacy fingerprint and receipt layout. |
| `GAUSSDB` | `AVAILABLE` | Huawei GaussDB Developer 507.0.T1 build abb74b87 · standalone B | MySQL 8.4 snapshots and CDC, with atomic receipts and external journal recovery after a database or Worker restart. |
| `GAUSSDB` | `PLANNED` | Commercial distributed coordinator | Commercial CN/DN catalog validation, global indexes and destination writes require a real distributed instance. |
| `GAUSS` | `PARTIALLY_VERIFIED` | Huawei GaussDB Developer Edition 507.0.T1 B · gsjdbc4 1.1 | One instance with two routes, native UB-tree and original-store recovery. |
| `DM` | `PARTIALLY_VERIFIED` | 8.1.4.80 UTF-8 · 8.1.3.140 | External JDBC, JSON text, wide numerics, keyless tables, target and Worker restarts and isolated repair |
| `KINGBASE` | `PARTIALLY_VERIFIED` | V009R001C001B0025 PG/UTF8 · 9.0.1 | External JDBC authentication, native JSON, exact numerics, original receipts and target restart |
| `IBM_DB2` | `PARTIALLY_VERIFIED` | Db2 LUW 11.5 · JCC 4.33.31 | Db2 source snapshots, MySQL snapshots and CDC to Db2, external journal and Worker restart |
| `GBASE_8C` | `EXPERIMENTAL` | V6_S1.3.0B19 PG/UTF8 · 3.0.0B02 | Native MySQL snapshot/CDC, JSON, keyless rows, exact values, restart and isolated SQL repair |
| `OCEANBASE` | `EXPERIMENTAL` | CE 4.3.5.6 MySQL · Connector/J 8.4.0 | Native MySQL snapshot/CDC, preloaded-table adoption on one observer, JSON, keyless rows, exact values, restart and isolated SQL repair |
| `CLICKHOUSE` | `PARTIALLY_VERIFIED` | 25.8.33.6 · HTTP / RowBinary | Native materialization receipts, original-volume restart, older-backup refusal, new standalone Atomic changes-only views, and three data replicas plus three Keeper members |
| `GBASE_8S` | `EXPERIMENTAL` | V8.8 AEE 3.6.3 · SQLI JDBC 3.6.3.32 | MySQL 8.4 to one logged UTF-8 database. Ordinary indexes, snapshots, CDC, original-store restart and retry. |
| `DORIS` | `PARTIALLY_VERIFIED` | 4.1.3 · Connector/J 8.4.0 / Stream Load | Native writes and receipts, checkpoint recovery and exact previous-batch verification |
| `HIVE` | `PARTIALLY_VERIFIED` | 4.0.1 · Hive JDBC 4.0.1 | External PostgreSQL Metastore, ACID ORC, snapshot and CDC, Worker checkpoint restart, native receipts and older-backup refusal |
| `ORACLE` | `AVAILABLE` | Oracle 26ai Free 23.26.4.0.0 · Oracle JDBC 23.26.4.0.0 | One writable AL32UTF8 PDB. Tested MySQL snapshot, CDC, preloaded tables in a 23-series PDB, keyless rows and retry after SQL rollback. Oracle 19c and 21c destination profiles await native tests. [Destination profile](oracle-target.md) |
| `ORACLE` ADB Free ATP | `PARTIALLY_VERIFIED` | 26.9.4.1-26ai · Oracle 23.26.3.3.0 · ARM64 · Oracle JDBC 23.26.4.0.0 | Mutual TLS, schema-scoped writes, atomic row and receipt rollback and separate-JVM recovery at the original receipt. [ADB Free profile](oracle-source.md#autonomous-ai-database-free-qualification) |
| `SQLSERVER` | `VERIFIED` | 2017 14.0.3570.2, 2019 15.0.4510.2, 2022 16.0.4325.4 and 2025 17.0.5065.9 · Microsoft JDBC 13.2.1 | Local Docker linux/amd64 tests covered DDL, atomic receipts, offline destination recovery and SQL retry. The ARM64 host used emulation. [Version profiles](sqlserver.md) |
| `GBASE_8A` | `PARTIALLY_VERIFIED` | FREE 9.5.3.28.12 · JDBC 9.5.0.7-build1 | The native two-coordinator, two-data-node profile covers commit views, distribution key changes and checkpoint restart. PostgreSQL model evidence has its own scope. [Native and model results](gbase8a.md) |

Single-PDB source tests for Oracle 19c, 21c XE and 26ai use an external Oracle JDBC driver. The [connector evidence](../verification/first-release-connectors.json) records the driver hash and archive recovery results. Commercial distributed GaussDB multi-CN/DN and actual GSI behavior still require a commercial instance. The Huawei Developer Edition results and PostgreSQL distribution-key model have separate records. [Gauss profiles](gaussdb-index-policy.md)

The same ADB Free ATP image advertises `MYATP` PDB services. Archived source CDC preflight rejects that profile’s root identity and logging conditions. Oracle Free, 19c and 21c retain their independent source evidence.

### Messaging destination versions

Each `VERIFIED` label covers the matching local multi-container profile. The test ledger lists the broker version, storage topology, receipt and consumer behavior.

| Target | Catalog status | Server and client | Native acceptance |
|---|---|---|---|
| `KAFKA` | `VERIFIED` | 3.9.2 / 4.1.2 · Kafka clients 3.9.2 / 4.1.2 | 3.9.2 covers KRaft election and native ACK. 4.1.2 verifies TLS, transactional gap notices and fixed Topic append through three Ratis members. |
| `PULSAR` | `VERIFIED` | 4.0.14 · Pulsar SDK 4.0.14 | Private CA/JWT, multi-broker and BookKeeper recovery, original ledger and entry receipts, and dedicated topic append through three Ratis members |
| `RABBITMQ` | `VERIFIED` | 4.1.4 · AMQP client 5.36.0 | Quorum leader recovery, original PostgreSQL WAL and Oracle SCN recovery, missing-queue refusal, and optional native receipt stream after consumer ACK |
| `RABBITMQ_STREAM` | `VERIFIED` | 4.3.8 · Stream client 1.13.1 | MySQL 8.4.13, PostgreSQL 17.12/18.7, Oracle 26ai Free 23.26 and SQL Server 2022/2025 CDC, RocketMQ relay, native publish acknowledgements, same-store recovery and refusal of a same-name replacement. The MySQL profile also verifies TLS, three-broker writer failover and routing and recovery on three Super Stream partitions |
| `EMQX` | `VERIFIED` | 5.8.8 · MQTT 5 / Paho 1.2.5 | MySQL 8.4.13 incremental, QoS 1, saved connections, TLS hostname validation, no-subscription guard and replay after broker and Worker restart. |
| `IBM_MQ` | `VERIFIED` | 9.4.5.1 · IBM MQ Java client 9.4.4.0 | MySQL 8.4.13 incremental via TCP and TLS, dedicated local queue, persistent commit, original-volume recovery and replacement refusal. |
| `ROCKETMQ` | `VERIFIED` | 5.5.0 · RocketMQ client 5.5.1 | Local SYNC_FLUSH, native commit-log receipts, standalone and three-node Ratis offline addition and the separate Controller replica-promotion profile |
| `ACTIVEMQ_CLASSIC` | `VERIFIED` | 5.19.12 · OpenWire client 5.16.8 | KahaDB shared-store failover and exact native preceding receipts |
| `ACTIVEMQ_ARTEMIS` | `VERIFIED` | 2.57.0 · Core client 2.19.1 | Primary/backup shared store and exact native receipts on a non-destructive queue |
| `REDIS_STREAMS` | `VERIFIED` | 7.4.2 / 8.0.2 · Jedis 8.0.2 | 7.4.2 covers the multi-container AOF and promotion profile. 8.0.2 has a separate standalone AOF and restart profile. |
| `NATS_JETSTREAM` | `VERIFIED` | 2.11.8 · jnats 2.26.4 | Client TLS, route mutual TLS, three-replica quorum, native sequence receipts and reserved stream append through three Ratis members |

Commercial distributed GaussDB and OceanBase Oracle tenants require their own native profiles. GBase 8s has a local writer profile and needs separate HA qualification. Additional storage, security and production-cluster combinations are tracked by the SDD product requirements. [Evidence ledger](../verification/baseline.json) · [Acceptance profiles](../sdd/001-control-recovery-compatibility/acceptance.en.md)

GBase 8a, 8s and 8c use separate servers and drivers. The bounded 8a FREE record includes the vendor media and JDBC checksums. The 8s JDBC driver is available through Maven Central and a community image can run local acceptance. [GBase 8a FREE](https://www.gbase.cn/activity/97) · [GBase 8s JDBC](https://central.sonatype.com/artifact/com.gbasedbt/jdbc)

### Domestic transactional recovery by mode

Use the paused subscription's current error generation to retry the original transaction after correcting the SQL failure. In the qualified profiles below, ordinary secondary indexes and eligible business UNIQUE or simple GSI definitions can use ordinary indexes. Primary, row identity and receipt keys retain uniqueness. The approved transaction-skip, compensation and manual row correction controls currently admit `MYSQL` and `POSTGRESQL`. An OceanBase MySQL-mode tenant selects the `OCEANBASE` adapter and follows its original-transaction recovery path. [Controlled skip](transaction-skip.md) · [Manual correction](manual-correction.md)

| Target mode | Index and distribution boundary | Recovery evidence |
|---|---|---|
| openGauss A | Verify ordinary indexes and the business and receipt primary keys in the native catalog. Use the separate A-mode profile for Oracle values. | Target restart at the original endpoint, original snapshots and native receipt. [Gauss profile](gaussdb-index-policy.md) |
| openGauss B / C / PG | PostgreSQL fixtures retain primary keys and approved secondary index definitions. B mode uses a UTF-8 database and dedicated writer role. | Worker restarts recover the original logical slot and snapshots. B mode refuses an unreviewed UNIQUE at the previous receipt. [Gauss profiles](gaussdb-index-policy.md) |
| Dameng mode 0 UTF-8 | Verify the case and blank-padding parameters before creating mapped tables. CLOB/BLOB indexes require a reviewed plan. | Original transaction retry after an isolated SQL failure and reconnect after restart. [Dameng profile](dm.md) |
| Kingbase PG/UTF8 | The local profile admits the declared ordinary index plan. Distributed layouts require a separate catalog and key review. | Stable native receipts and target restart. [Kingbase profile](kingbase.md) |
| GBase 8c PG/UTF8 | Native evidence covers a single instance. Distributed constraints and their distribution keys require their own qualification. | The MySQL fixture covers independent SQL repair. The MySQL, PostgreSQL and Oracle fixtures cover original-snapshot recovery. [GBase 8c profile](gbase8c.md) |
| GBase 8s V8.8 SQLI | One logged UTF-8 database for business and receipts. Preserve numeric identity; downgrade eligible business indexes under the declared policy. | GBase engine and Worker restart, plus original-transaction retry. [GBase 8s profile](#gbase-8s-first-writer-profile) |
| OceanBase MySQL tenant | Check actual tenant mode and strong reads on each physical connection. Keep the business identity keys in the managed table. | Original-transaction SQL repair in the MySQL fixture and original-slot or SCN restart for PostgreSQL and Oracle. [OceanBase profile](oceanbase.md) |

#### Native qualification for pending profiles

Use the actual product and external JDBC driver in a dedicated test tenant, database or schema. Record the engine version, compatibility mode, topology, driver digest and Temurin 21 version. For a transaction-capable driver, first verify that the chosen business and receipt tables commit and roll back together.

| Target profile | Native qualification |
| --- | --- |
| Commercial distributed GaussDB | Verify business and receipt distribution, primary keys and physical GSI catalog on the actual CN/DN topology and compatibility and GTM modes. Exercise a lost CN, a failed DN and restart from the original receipt after an uncertain commit. The developer edition and the PostgreSQL model have their own records. [Huawei GSI syntax](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0250.html) · [Gauss qualification](gaussdb-index-policy.md) |
| OceanBase Oracle tenant | Use an Oracle-compatible Enterprise or Standalone tenant. Verify the JDBC mode and strong reads, schema and user mappings, DDL commit boundaries, NUMBER precision, empty string and SQL NULL, RAW and receipt transactions. The current MySQL writer admits MySQL mode. [OceanBase deployment documentation](https://docs.oceanbase.com/obd/deploy-oceanbase-cluster) · [Oracle-mode commit](https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000004476146) |
| GBase 8a | Record the actual version, table storage type and distribution key. Use the matching 8a installer and JDBC driver. For an MPP profile, test durable analytical receipts, distribution-key changes, visible batches and coordinator failover. Admission to a transactional profile would require native proof of joint business/receipt commit and rollback. [GBase 8a documentation](https://www.gbase.cn/product/gbase-8a) · [8a downloads](https://www.gbase.cn/download/gbase-8a) |
| GBase 8s | Record the actual version, database log mode and replication or shared-store topology. Verify JDBC isolation, business and receipt primary keys, exact rollback and takeover. Use the 8s installer and its matching client JDBC driver. [GBase 8s downloads](https://www.gbase.cn/download/gbase-8s-1?category=INSTALL_PACKAGE) · [8s JDBC guide](https://cdn.gbase.cn/products/27/duljCAzDVSy_SLTpy7j1l/GBase%208s%20V8.8%20JDBC%20Driver%20%E7%A8%8B%E5%BA%8F%E5%91%98%E6%8C%87%E5%8D%97.pdf) |

Pre-create two empty tables in a dedicated temporary schema. Use the product-specific transactional table type, distribution and logging options under qualification, and grant the fixture account SELECT, INSERT and DELETE.

```sql
CREATE TABLE rm3_probe_rows (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
CREATE TABLE rm3_probe_receipts (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
```

Supply `RIVOMESH_TEST_JDBC_URL`, `RIVOMESH_TEST_JDBC_USER` and `RIVOMESH_TEST_JDBC_PASSWORD` through the environment. Set `RIVOMESH_TEST_JDBC_DRIVER` if the driver requires explicit loading. With Temurin 21, run the transaction probe.

```sh
java --class-path "$DRIVER_JAR" tests/roles/JdbcAtomicReceiptAcceptance.java
```

The probe uses a second JDBC connection to verify isolation before commit, joint commit, explicit rollback, rollback after a receipt primary-key violation, and a fresh readback. Then exercise the actual writer through snapshot, insert/update/delete, outage backlog, fault injection and original-cut recovery. Save business row digests, snapshot IDs, native receipts and positions before and after each fault. Verify commit outcome after a lost connection in a separate native failover run.

#### Local images and documented models

| Profile | Local execution and boundary |
| --- | --- |
| Commercial distributed GaussDB | Huawei Developer Edition exercises native JDBC, ordinary indexes and endpoint recovery. The PostgreSQL hash partition model checks distribution and global lookup. Actual CN/DN and GSI catalog acceptance uses the commercial profile. [Gauss profiles](gaussdb-index-policy.md) |
| OceanBase Oracle mode | The vendor publishes a Standalone trial installer. The Community image covers MySQL mode. The Oracle Free model checks decimal NUMBER, RAW, empty strings and NULL, receipt-conflict rollback and DDL commits. [Standalone trial](https://www.oceanbase.com/docs/common-oceanbase-database-standalone-1000000003577351) · [SQL model](oceanbase.md#oracle-mode-sql-model) |
| GBase 8a | The vendor publishes 9.5.3 FREE installers. PostgreSQL models the restriction on direct updates of distribution columns and verifies an atomic delete, insert and receipt. A duplicate receipt rolls back the move in the model. The 8a writer implements its own commit markers and confirmation protocol. The Docker model and the vendor MPP engine both passed original-journal replay. [8a FREE](https://www.gbase.cn/activity/97) · [Distribution keys](https://www.gbase.cn/news/3570) · [SQL model](../../tests/fixtures/gbase8a-distribution-model.sql) |
| GBase 8s | The ARM64 community image from `liaosnet` with external `com.gbasedbt:jdbc:3.6.3.32` verifies logged row locking, joint business and receipt commit, rollback and restart on the original store. The integrated writer covers MySQL 8.4 snapshots, CDC, outage and exact retry on the original store. [Community image](https://hub.docker.com/r/liaosnet/gbase8s) · [JDBC](https://central.sonatype.com/artifact/com.gbasedbt/jdbc/3.6.3.32) · [Fixture](../../tests/gbase8s-native-contract.py) |

Acquire the image digest in the GBase 8s fixture and provide the external driver and a fresh output directory. The fixture uses an internal Docker network and removes its resources.

```sh
python3 tests/gbase8s-native-contract.py --jdbc-driver "$GBASE8S_JDBC_JAR" \
  --output target/gbase8s-native-contract
```

#### GBase 8s first writer profile

Use GBase V8.8 AEE 3.6.3 and `com.gbasedbt:jdbc:3.6.3.32` on Java 21. Provision a dedicated UTF-8 database with `CREATE DATABASE rivosync WITH LOG`. The SQLI URL, the one mapped database and `metadataSchema` all name `rivosync`. Rivomesh creates row-lock business and control tables within it. Grant the writer the required catalog access and table creation and DML privileges. Keep the LOCAL journal and target database together at a consistent cut. In the console, select GBase 8s after choosing MySQL and enter the target database once. [Example configuration](../../config/gbase8s-v1.yml)

The writer maps numbers and booleans natively, with decimal precision up to 32 and UTF-8 strings up to 63 source characters. Numeric keys and keyless duplicate occurrences are supported. Generated values of supported types are copied as ordinary columns. A business UNIQUE can become an ordinary index under `DOWNGRADE_BUSINESS`. Give the synchronization task exclusive write access while that policy is in force and restore the business constraints before takeover. Empty strings, text identity keys, unsupported types such as JSON and LOB, and dependencies such as external triggers and foreign keys require a separate plan. Empty string and SQL NULL remain distinct at the source. The writer pauses before any empty string can be stored as NULL.

New tasks create `rm_sink_job`, `rm_sink_table` and `_rivomesh_owner`. An existing task verifies its identity and resumes from its original `rm3_sink_*` receipts. Retain the journal, business rows and complete receipts together. Multi-table rename can leave an intermediate layout. If the two naming layouts are mixed, keep the task stopped and verify the original objects before resuming. [Native fixture](../../tests/gbase8s-target-layout-native.py)

The worker reconnects after GBase 8s returns online, including the temporary quiescent mode. For a SQL constraint error, inspect the failed transaction, correct the cause and use the original error generation to resume. Transaction skip, managed compensation, existing nonempty targets, automatic source DDL and vendor HA require separate qualification.

```sh
python3 tests/gbase8s-pipeline.py --artifact "$RIVOMESH_JAR" \
  --jdbc-driver "$GBASE8S_JDBC_JAR" --mysql-driver "$MYSQL_JDBC_JAR" \
  --output target/gbase8s-native-pipeline
```

Add `--routed` to the acceptance command to verify table renaming in the connected logged database, engine and Worker restarts, and transaction replay.

[External JDBC startup](release-inventory.md#candidate-with-external-vendor-jdbc-drivers) · [GBase 8s operating modes](https://www.gbase.cn/en/news/4073)

## Management requests

Use Bearer credentials for CLI or an HttpOnly browser session. Browser writes supply the configured Origin and `X-CSRF-Token`. VIEWER reads task-scoped status, OPERATOR can issue routine commands within its grants, and ADMIN can configure, inspect sensitive row evidence and authorize data repair. [Browser sessions](browser-sessions.md) · [Grants](task-authorization.md)

| Endpoint family | Request and result |
|---|---|
| `/api/session`, `/api/session/logout`, `/api/nodes`, `/api/tasks` | Identity and scope, node/owner observation and task pagination. Global creation includes `ownerNodeId`. [Console API](console-and-deployment.md) |
| `/api/tasks/{id}/configuration` and `/api/tasks/{id}/actions` | Mutations bind to the current `expectedRevision` and original `X-Request-ID`. Local create returns 201 and local configuration update returns 200. Global mutations and action admission return 202. Follow the persisted operation receipt. [Configuration](configuration-editor.md) · [Command lifecycle](execution-lifecycle.md) |
| `/api/tasks/{id}/capture-recovery`, `/api/tasks/{id}/capture-exclusions`, `/api/tasks/{id}/failure-evidence` | Read the retained source failure generation and the authorized target evidence. [Source review](capture-recovery.md) · [Transaction evidence](failure-review.md) |
| `/api/tasks/{id}/recovery-plans`, `/api/tasks/{id}/gaps`, `/api/tasks/{id}/gap-verifications`, `/api/tasks/{id}/corrections`, `/api/tasks/{id}/validations` | Inspect evidence and immutable plan references, then submit the matching action and generation. [Skip](transaction-skip.md) · [Verification](gap-verification.md) · [Correction](manual-correction.md) · [Managed repair](managed-repair.md) |
| `/api/accounts`, `/api/audit` | ADMIN account directory and authorized audit reads. [Accounts](account-management.md) · [Audit](security-audit.md) |

For example:

```sh
curl --fail-with-body -X POST "$RIVOMESH_ORIGIN/api/tasks/orders/actions" \
  -H "Authorization: Bearer $RIVOMESH_TOKEN" \
  -H "X-Request-ID: orders-stop-001" -H 'Content-Type: application/json' \
  -d '{"action":"STOP","expectedRevision":"replace-with-current-revision"}'
```

Use the revision from `GET /api/tasks/orders`. A repeated request ID reuses the same committed command identity with matching content. Retry uncertain delivery under that ID and reconcile its receipt. Plan IDs, hashes, report IDs, command receipts and pipeline/subscription error generations remain tied to the reviewed source, target and configuration. The [recovery runbook](reconciliation-workflow.md) shows payloads and completion conditions.

A 400 response indicates invalid input, 401 missing or invalid credentials, 403 missing permission or rejected browser authority, and 404 an absent or inaccessible task. A 409 response requires inspecting the returned conflict code and refreshing the revision or generation. A 503 response indicates unavailable shared authority or audit persistence. Resume with the same request ID only if retrying the same action and payload. [Global control](global-control.md)

## Upgrade boundaries

Record the artifact hash, profile, active configuration version and last confirmed checkpoint before changing JDKs, drivers or deployment settings. Quiesce operations and review destination receipts, journal retention and every persistent store before restoring or changing a topology. Follow the [first-release baseline](first-release.md), [deployment guide](console-and-deployment.md) and [cutover runbook](reconciliation-workflow.md). Update both language versions and their configuration or API example when a field or profile changes.

# Implementation tasks

RM-SDD-004 · v0.1 · [Plan](plan.en.md) · [Acceptance](acceptance.en.md)

- [x] T-UX-01 · First-release terminology and manuals · P0 · DONE
- [x] T-UX-02 · Version-neutral persisted object names · P0 · DONE · UX-01
- [x] T-UX-03 · Source and sink compatibility matrix · P0 · DONE
- [x] T-UX-04 · Local development, deployment and logging · P0 · DONE
- [x] T-UX-05 · Synchronization events and task and sink status · P0 · DONE
- [x] T-UX-06 · Transaction skip and repair guidance · P0 · DONE · UX-05
- [x] T-UX-07 · Receipt namespaces and advanced options · P0 · DONE · UX-03
- [x] T-UX-08 · Console and long dialog interactions · P0 · DONE
- [x] T-UX-09 · Task configuration export · P0 · DONE · UX-01
- [x] T-UX-10 · Task editing, archival, restoration and deletion · P0 · DONE · UX-05
- [x] T-UX-11 · Per-sink synchronization mode and start position · P1 · DONE · UX-02, UX-05, UX-10
- [x] T-UX-12 · Read-only source and sink schema browser · P1 · DONE · UX-03
- [x] T-UX-13 · Data flow visualization driven by progress · P1 · DONE · UX-05, UX-08
- [x] T-UX-14 · Table routes and cross-database mappings · P2 · DONE · UX-12
- [x] T-UX-15 · Row-based table and database sharding · P2 · DONE
- [x] T-UX-16 · Analytical shard consolidation guide · P2 · DONE

T-UX-02 checkpoints

- [x] Public bilingual guides and test fixture names use current V1 terminology.
- [x] Offline local H2 namespace copy and native checkpoint recovery
- [x] Version-neutral local H2 tables, indexes, and constraints with isolated migration
- [x] The omitted local V1 journal namespace defaults to `sync_log`, with native legacy-layout migration and backup restore
- [x] Version-neutral V1 external journal and target namespace defaults with existing checkpoint protection
- [x] Native rename, rollback and checkpoint recovery for single-task and shared PostgreSQL and openGauss journals
- [x] External MySQL journal creation, standalone and shared migration, interruption recovery, rollback and native resume
- [x] PostgreSQL single-subscription receipt tables, indexes, and constraints with retained write ownership and original position
- [x] Shared PostgreSQL target receipt migration, rollback, and native resume for multiple tasks and for multiple subscriptions of one task
- [x] PostgreSQL ownership table rename, shared ownership across receipt schemas, rollback, and original-position resume
- [x] Version-neutral PostgreSQL writer witness and receipt migration guard during target write authority
- [x] Atomic receipt and ownership rename, rollback, and native resume for a dedicated MySQL target
- [x] Atomic rename, rollback, and native resume for shared MySQL receipts and ownership across receipt databases
- [x] Dedicated SQL Server receipt, ownership and primary key rename and original-position resume
- [x] Transactional rename, rollback, and native resume for shared SQL Server receipts and ownership across receipt schemas
- [x] Fresh journal and original-position restart on GaussDB Developer Edition in B compatibility mode
- [x] Shared journal rehearsal with a modeled legacy layout, rollback, and original-position resume on GaussDB Developer Edition
- [x] Standalone ClickHouse Atomic receipt table rename, rollback, and original-position resume
- [x] Doris receipt table rename, rollback, tablet identity, and original-position resume
- [x] Fresh ClickHouse Atomic, Keeper, Doris and Hive jobs use version-neutral data names. Existing jobs retain their original views and checkpoints
- [x] ClickHouse Keeper receipt rename, rollback, offline replica guard, and original-checkpoint resume
- [x] Hive 4.0.1 ACID receipt rename, rollback, and original-checkpoint resume
- [x] Huawei documentation model for distributed GaussDB journal migration. Combine the native Developer Edition B evidence with shared journal, distribution key, retained receipt, rollback and recovery checks. Commercial CN/DN writes and migration have separate site qualification.
- [x] openGauss 7.0.0-RC3 receipt and ownership migration, rollback, fresh initialization and original-position recovery
- [x] KingbaseES V009R001C001B0025 in PG mode, with receipt and ownership migration, rollback, fresh initialization and original-position recovery
- [x] GBase 8c V6 S1.3.0B19 in PG mode migrated receipts and ownership written by a previous Worker. Verified rollback and continuation.
- [x] Native Oracle receipt and ownership migration within one management schema passed.
- [x] Qualify version-neutral receipts and ownership for the remaining supported transactional profiles. Verify creation and retained receipts on OceanBase MySQL mode, GBase 8s, Dameng and standalone GAUSS compatibility profiles.
- [x] GBase 8s 8.8 creates version-neutral receipts and ownership for new flows. Verify snapshot retention, checkpoint resume, duplicate replay and identity-matched legacy receipts natively. Refuse a partially renamed layout.
- [x] Review receipts, ownership and snapshots on native Dameng 8.1.4.80. Verify resume from the original receipt and rollback boundaries for both DDL commit settings.
- [x] Observe all four native Dameng rename stages from the original-cut plan. Verify the two interrupted layouts, default review refusal, and stale plans after receipt advancement.
- [x] Dameng 8.1.4.80 recovers layout evidence after interruption of three rename processes and after database restart. The legacy Worker resumes from the original receipt once the fixture restores the original layout.
- [x] Refuse legacy Dameng initialization when the Worker or preflight observes renamed receipts or ownership. Native checks cover owned schemas, shared legacy receipts and visibility under a delegated cross-schema account.
- [x] Migrate standalone Dameng 8.1.4.80 offline with a local H2 journal. Verify the maintenance hold, previous writer fencing, interruption at every phase, engine restart and actual Worker continuity from sequence 1 to 2.
- [x] Provision version-neutral Dameng 8.1.4.80 receipts and ownership in owned schemas. Resume from sequence 1 to 2 after database restart, reject mixed and missing layouts after delivery, and reopen matching legacy receipts.
- [x] Rebuild existing materializations into version-neutral, isolated namespaces on native ClickHouse Atomic, Doris and Hive. Retain the original view, objects and receipt, check the source GTID and business rows, and resume the rebuilt task from its own receipt.
- [x] Verify legacy layout review on native ClickHouse 25.8.33.6 Atomic, including receipt migration, stable view and table UUIDs, name conflicts and original-checkpoint resume.
- [x] Seal the exact ClickHouse single-table recovery intent offline. Verify unmatching digests, changed original layouts and existing output files are rejected. Persist the local H2 maintenance hold across process restarts and block new claims and resume.
- [x] Generate the draft from native ClickHouse 25.8.33.6 objects and verify the shadow view UUID, original receipt and seven stage observations. Exercise delayed authenticated HTTP and pending background work in the drain check.
- [x] Console preflight detects legacy receipts and ownership while retaining native openGauss and KingbaseES objects
- [x] Standalone console migration for stopped tasks with a dedicated PostgreSQL journal, including controller restart and original-position recovery.
- [x] Standalone console migration of a dedicated MySQL journal, including the full legacy layout, a legacy index after the tables were renamed, and original-position recovery.
- [x] Standalone console migration of legacy local H2 namespaces and objects, retaining the original file and verifying exclusive locking, interruption, retry, and original-position recovery.
- [x] A standalone console uses the object owner in openGauss 7.0.0-RC3 to migrate a dedicated journal and resume at its original position.
- [x] Journal migration from a Ratis console. The native PostgreSQL case verified remote submission, owner restart, and resumption at the original checkpoint.

T-UX-11 checkpoints

- [x] Snapshot-only and snapshot-plus-CDC are selectable per target. Verify that a completed snapshot leaves the streaming sibling free to resume from its original receipt.
- [x] Messaging CDC-only mode, wizard defaults, and the durable initial transaction boundary
- [x] MySQL to PostgreSQL CDC-only verification of existing targets. Native tests cover missing tables, equal counts with different values, a snapshot-and-CDC sibling, repair of the original baseline and restart.
- [x] PostgreSQL CDC-only delivery with an embedded H2 journal. Recreating the Worker with the original volume retains snapshot IDs and existing row versions.
- [x] PostgreSQL 17.12 to PostgreSQL 17.12 CDC-only baseline verification with original pgoutput slot and snapshot ID recovery after restart.
- [x] MySQL 8.4.13 → MySQL 8.4.13 preloaded InnoDB baseline with cross-database routing, same-count mismatch, all-table ownership rollback, concurrent insert protection, sibling progress and original-position restart.
- [x] MySQL 8.4.13 → SQL Server 2025 17.0.5065.9 changes only with composite keys, missing tables, incompatible constraints, equal-count mismatches, concurrent write exclusion, sibling progress and restart from the original checkpoint.
- [x] MySQL 8.4.13 → KingbaseES V009R001C001B0025 PG mode changes only with row-level security refusal, composite primary keys, sibling isolation and restart from the original checkpoint.
- [x] MySQL 8.4.13 → openGauss 7.0.0-RC3 changes only with engine preflight, row-level security refusal, composite primary keys, equal-count mismatch isolation and restart from the original checkpoint.
- [x] MySQL 8.4.13 → GBase 8c V6 S1.3.0B19 PG mode changes only. The normal writer verified row-level security refusal, equal-count mismatches, sibling progress, composite keys and original-checkpoint restart.
- [x] MySQL 8.4.13 → ClickHouse 25.8.33.6 Atomic new changes-only view. A restart kept the native receipt, and a PostgreSQL snapshot-and-changes sibling progressed independently.
- [x] Existing-table baseline on a directly connected OceanBase CE 4.3.5.6 MySQL tenant. Native locks exclude concurrent writes. Equal-count content mismatch rolls back all table ownership. A separate Worker JVM resumes the original checkpoint through sequence 2.
- [x] MySQL 8.4.13 to Oracle 26ai Free 23.26.4.0.0 existing-table changes-only. Verify grants, native lock contention, row policy, cross-schema FK, trigger and equal-count data mismatch. The full-load sibling advances independently, and Worker restart retains the original cut through sequence 2.
- [x] ClickHouse 25.8.33.6 verifies preloaded rows from a native read-only Backup table and exposes a new Atomic view. Verify mismatch, duplicate keys, occupied output and same-name replacement refusal, as well as restart after a native receipt, primary-key change and deletion.
- [x] ClickHouse 25.8.33.6 stages one writable Atomic MergeTree table into a separate read-only native Backup seed. Verify a limited operator, lost backup response, physical replacement refusal and original-table writes remaining separate. The Worker publishes a new view from the original MySQL cut.
- [x] Preserve the original ClickHouse 25.8.33.6 business read name through a native Atomic exchange. Verify both UUIDs, retention of the old table, server restart, the original Rivomesh receipt and reversal. [Native fixture](../../../tests/clickhouse-existing-baseline-native.py)
- [x] Single-FE/BE Doris 4.1.3 detached Parquet baseline under an ordinary writer. Verify exact native row comparison, hidden partial copy, changed seed refusal, durable visibility before H2 acknowledgment, original-cut replay without the file, and same-name native partition replacement refusal.
- [x] Single-coordinator/node GBase 8a 9.5.3.28.12 detached export baseline. Verify read-only file and exact cut, partial-copy and lost-ACK recovery, native ownership on restart, same-definition history ID replacement, and the original writable table remaining independent.
- [x] Retain the original business read name on Doris 4.1.3 and GBase 8a 9.5.3 using verified read-only baselines. Doris verifies restart between DDL statements, the existing reader grant and subsequent CDC. GBase 8a verifies archive table identity, original data and rollback. [Doris fixture](../../../tests/doris-parquet-baseline-native.py) · [GBase 8a fixture](../../../tests/gbase8a-export-baseline-native.py)
- [x] GBase 8s V8.8 AEE 3.6.3 changes-only in one logged database. Verify normal-writer locks against empty-table inserts, equal-count mismatch, RAW and LBAC refusal, and continuation on original storage through sequence 2.
- [x] MySQL 8.4.13 to a single Dameng 8.1.4.80 instance with preloaded tables. Verify catalog grants, cross-schema foreign keys, equal-count JSON mismatches and lock contention. Original schema snapshots and generation advance to receipt 2.
- [x] Start changes-only delivery for existing writable analytical data through a protected baseline. Native acceptance covers ClickHouse Backup, Doris Parquet, the Hive HDFS snapshot and the GBase 8a read-only export. Verify the original cut, physical seed and exact rows before publication.
- [x] Complete the distributed GaussDB baseline rehearsal from Huawei documentation. The assembled artifact passed write exclusion across endpoints, pre- and post-commit interruption, receipt reconciliation and restart to acknowledgment 2 on PostgreSQL 17.12. Commercial CN/DN write qualification belongs to deployment acceptance. [Model fixture](../../../tests/gauss/distributed-baseline-model.py) · [Deployment acceptance](../../en/gaussdb-index-policy.md#rehearse-adoption-and-recovery-of-existing-business-tables)
- [x] Exercise a frozen ACID-table export on Hive 4.0.1 and HDFS 3.3.6. Restart retained the original snapshot. Same-name recreation kept files and blocks but changed the snapshot ID. The following checkpoint covers the real Worker and source cut. [Native fixture](../../../tests/hive/hdfs-acid-seed-native.py)
- [x] Adopt a frozen export for CDC on MySQL 8.4.13 → Hive 4.0.1 and HDFS 3.4.2. Verify NameNode identity, snapshot ID, row contents and original cut, hidden partial copying, native visibility recovery, key moves and continuation to acknowledgment 2 after withdrawing the export. [Native Worker fixture](../../../tests/hive/hdfs-worker-seed-native.sh)
- [x] MySQL 8.4.13 single-primary Group Replication failover with the PostgreSQL CDC-only profile and the original baseline receipts.
- [x] Historical GTID replay from one MySQL 8.4.13 writer to messaging, including retention, refusal across DDL, transaction boundaries, restart during partial catalog initialization and restart after delivery.
- [x] SQL Server 2025 CDC replays complete transactions to Redis Streams from a commit LSN bound to its database GUID. Verified Worker restart, wrong database identity, an ahead-of-capture LSN, and retention cleanup.
- [x] Explicit LSN from a dedicated pgoutput slot on PostgreSQL 17.12. Verify system and timeline identity, retained position, DDL mismatch refusal, ordinary incremental delivery, and restart.
- [x] A prepared and later selected Oracle 26ai Free 23.26.4.0.0 SCN to Redis Streams 7.4.2. Verified complete transactions across the cut, identity, schema, missing archive refusal and restart from the original checkpoint.
- [x] Explicit historical GTID cut from a three-node MySQL 8.4.13 single-primary group with successive primary writers. Worker restart and another election keep the original cut. Non-prefix GTIDs, DDL and retention gaps are refused.
- [x] Append a changes-only Redis Streams target offline. Verify the stopped-task, backlog, receipt and retention boundaries with a colocated PostgreSQL journal and existing PostgreSQL targets.
- [x] Append a standard changes-only Kafka target in the same PostgreSQL profile. Verify the dedicated topic, ordered post-cut delivery and restart on Kafka 3.9.0.
- [x] Append an Artemis 2.57.0 changes-only target offline with a colocated PostgreSQL journal. Native checks cover the cut, publisher reconnect, and refusal after queue or receipt loss.
- [x] Append a changes-only ActiveMQ Classic 5.19.12 target offline. Verify recovery after a KahaDB restart, resuming partial setup, and refusal after same-name replacement or receipt loss.
- [x] Append a single-replica persistent non-partitioned Pulsar 4.0.14 subscription on standalone. Verify native receipts, broker and BookKeeper restart, replacement refusal and refusal of existing history.
- [x] Append a changes-only RocketMQ 5.5.0 single-queue, synchronous-flush destination on standalone. Verify the first native ownership record, broker restart on its existing volume, and refusal for replacement, prior history or receipt loss.
- [x] Append a JetStream 2.11.8 changes-only target offline. Verify the original cut, publisher reconnect, refusal after same-name replacement, prior stream history and receipt loss.
- [x] T-UX-11 · Preview offline destination addition using a read-only PostgreSQL snapshot. Verify a drained task, active Worker refusal, stale review and sanitized input errors.
- [x] Apply a new changes-only destination from the standalone console. Verify recovery after database commit, request replay and existing receipt continuity.
- [x] Apply a changes-only Redis Streams destination offline through three Ratis nodes. Verify the original receipt, a crash after database commit and competing resource refusal. Native Kafka alias testing retains read-only review.
- [x] Apply a RocketMQ 5.5.0 single-broker destination offline through three Ratis nodes. Verify access refusal, competing command refusal, physical topic isolation across aliases, owner restart and broker restart.
- [x] Apply a changes-only Artemis Core destination offline through three Ratis nodes. Verify broker process restart, original-receipt recovery, and isolation between jobs using aliased addresses and the same queue prefix.
- [x] Apply an ActiveMQ Classic 5.19.12 destination through three Ratis nodes. Verify competing signed commands for one task, queue isolation for separate tasks using broker aliases and a common prefix, owner recovery after database commit and KahaDB backlog recovery.
- [x] Review a fixed Kafka 4.1.2 Topic through three Ratis nodes. Verify the original journal cut, physical identity, occupied topics, previously used partitions, same-name recreation and refusal to apply.
- [x] Apply an opt-in fixed physical Kafka 4.1.2 Topic over three Ratis nodes. Verify the offset-zero native origin, broker restart and refusal after native receipt deletion. Acknowledgements advance from cut 1 through 3.
- [x] Review JetStream stream names and subject overlap through three Ratis nodes. Verify stopped tasks, broker address aliases, absent streams, unconfirmed isolation and apply refusal.
- [x] Show the observed Pulsar cut through three Ratis nodes. Withhold owner apply approval when broker aliases leave physical Topic ownership unconfirmed.
- [x] Append a dedicated Pulsar 4.0.14 topic through three Ratis nodes. Verify broker aliases, the exclusive producer, owner recovery after the journal commit, restart on the original broker storage and refusal after native receipt loss.
- [x] Append a reserved-name NATS JetStream 2.11.8 target through three Ratis nodes. Verify stream and subject claims for stopped, staged and settled tasks, native collision rechecks, owner recovery and broker restart.
- [x] Review a new destination through any Ratis entry. Verify original cut, lock timeout, scoped access and unchanged metadata.
- [x] Standalone embedded H2 journal appends a new changes-only Redis Stream to an existing Redis task. CLI and console verify rollback before H2 commit, publication recovery after H2 commit, refusal of an occupied destination and continuation at the original cut. Broker restart after its first marker and before H2 persistence restores the same single marker.
- [x] Review a prepared origin on RabbitMQ 4.1.4. Native tests verify AMQP and management pairing, exclusive vhost drain, offset zero and recovery on the original broker storage. A missing or incorrect origin marker or observed extra history is refused. [Native fixture](../../../tests/rabbit-offline-vhost-native.py)
- [x] Append a dedicated vhost on a single RabbitMQ 4.3.8 broker offline. The broker-host CLI verifies the native stream tail and sole connection and atomically records the origin with the PostgreSQL journal cut. Native tests verify commit rollback, restart on original broker storage and the prior target checkpoint. [Native fixture](../../../tests/rabbit-offline-vhost-native.py)
- [x] Append a prepared single-broker RabbitMQ 4.3.8 dedicated vhost from a three-node Ratis entry. Verify approvals across entries, whole-vhost ownership, native publisher proof, precommit retry and owner recovery after commit with original-cut continuation. [Native fixture](../../../tests/rabbit-offline-vhost-native.py)
- [x] Offline addition on three RabbitMQ 4.3.8 brokers and three Ratis members. Verify the exclusive maintenance hold at every peer, receipt leader election at the original cut, retry after replica recovery, and seven suffix events after reopening the Classic queues on their original volumes. [Native fixture](../../../tests/rabbit-offline-vhost-native.py)

In-place changes to an ordinary writable physical table require separate verification of writer exclusion and atomic receipts. The supported analytical profiles preserve the original data through a verified backup or export. Read-name handoff follows each product maintenance procedure.

T-UX-12 checkpoints

- [x] Native browsing in MySQL, PostgreSQL, SQL Server, Oracle and openGauss
- [x] Native catalogs and analytical table structures in ClickHouse, Doris and Hive
- [x] Native pagination, tables, views, constraints and indexes in Kingbase, Dameng and OceanBase MySQL mode
- [x] Native GBase 8a view and columns, native GBase 8c and 8s catalogs, and the GaussDB Developer Edition distributed index model

T-UX-14 checkpoints

- [x] Per-destination console editing, renamed tables and namespaces, an explicit table allowlist, and a preview that rejects collisions.
- [x] MySQL 8.4.13 to two PostgreSQL 17.12 databases and multiple MySQL 8.4.13 business databases, with snapshots, mixed CDC transactions, and original-position restart.
- [x] Reviewed DDL on renamed PostgreSQL tables, with transactional rollback, historical types and indexes, paired backup restore, and original-snapshot restart.
- [x] SQL Server 2025 table renames, cross-schema mapping, snapshots and original-position restart.
- [x] openGauss 7.0.0-RC3 table routes retain the primary key and apply the configured ordinary business index policy.
- [x] A PostgreSQL constraint error isolates the affected destination. Repair replays the same transaction to that table.
- [x] KingbaseES V009R001C001B0025 in PG mode, with table renaming, cross-schema routing, snapshot and CDC.
- [x] ClickHouse 25.8.33.6 routed view names in multiple databases, explicit table selection, snapshot, cross-database updates and receipt recovery after Worker restart.
- [x] Confirm the ClickHouse 25.8.33.6 Atomic backing table, view and SCHEMA transition boundaries and original receipt continuation in a separate process.
- [x] Inspect actual interrupted ClickHouse Atomic layouts from a saved one-table intent, including pending mutation and original-position continuation.
- [x] Doris 4.1.3 retains renamed views and fallback tables in separate databases across snapshot, CDC, destination outage and Worker restart.
- [x] Hive 4.0.1 verifies renamed views and fallback mappings across databases, initial snapshot, CDC, HiveServer2 outage and Worker restart.
- [x] OceanBase CE 4.3.5.6 MySQL tenant verified renamed tables and fallback mappings across databases, snapshot and CDC. The PostgreSQL sibling kept committing during the outage.
- [x] OceanBase CE 4.3.5.6 process restart through OBD with catch-up, original Worker receipts, constraint repair and missing-table isolation.
- [x] GBase 8a 9.5.3.28 FREE with cross-database rename, fallback routing, live MySQL snapshot and CDC, lost-confirmation replay and Worker restart.
- [x] GBase 8s V8.8 AEE 3.6.3 renames within one logged database, rejects cross-database routes, and recovers from engine restart, Worker restart and a transaction constraint error.
- [x] GBase 8c V6 S1.3.0B19 in PG mode with cross-schema renaming, snapshot, CDC, outage catch-up, Worker restart and constraint repair.
- [x] Dameng 8.1.4.80 native-mode cross-schema routing with snapshot, CDC, outage catch-up, Worker restart, constraint repair and missing-table isolation.
- [x] Oracle 26ai Free 23.26.4.0.0 cross-schema renaming with snapshot, CDC, keyless rows, Worker restart and constraint repair.
- [x] Read-only Huawei distributed catalog model on PostgreSQL 17.12 verifies explicit and fallback routes, an explicit-only table list, collisions and distributed index review.
- [x] Huawei GaussDB Developer Edition 507.0.T1 B mode verifies cross-schema rename and fallback routing. Snapshot and CDC advance receipt 0 to 1. After destination and Worker restart, the original relations, indexes, snapshots and generation advance to 2. Commercial CN/DN writes have separate deployment admission.
- [x] Controlled route cutover for one PostgreSQL target with a journal in the same database. Native tests verify active lease refusal, rollback on index collision, stable relation OID and original receipts.
- [x] Move one ordinary table with multiple PostgreSQL destinations sharing the journal database. Verify stale sibling receipt refusal, rollback and continuation of both original receipts.
- [x] Standalone console cutover for a normal table route sharing one PostgreSQL database. Controller restart recovers when the database commits before the configuration is published.
- [x] Ratis console cutover for a colocated PostgreSQL table route with unchanged namespace claims.
- [x] Cross-schema cutover within one database reserves the destination namespace in Ratis. Verify collision refusal, release after rollback, owner restart, and original-position recovery.
- [x] PostgreSQL cutover preview rejects drafts with no physical move, physical moves across multiple destinations, or changes to the source table selection.
- [x] T-UX-14 · Explain cross-store, shard, scope and active Worker blockers when reviewing a route change.
- [x] Move a PostgreSQL 17.12 native hash parent to another schema, retaining leaves and receipts. Verify a layout created by the previous artifact, rollback and controller interruption recovery.
- [x] Move a single leaf or a batch of leaves of one PostgreSQL 17.12 hash parent within the database. Verify complete rollback after a later leaf conflicts, original-position resume, and reservation recovery in three-node Ratis.
- [x] Rename a PostgreSQL 17.12 hash parent and its derived leaf relations in their existing schemas. Verify native relation and index identity, rollback, owner restart and original-checkpoint resume standalone and on three Ratis members.
- [x] Compare the original destination, receipts and pre-copied table in two PostgreSQL 17.12 databases. Exercise address aliases, unequal data with equal row counts, registered candidates and a moved cut.
- [x] Export an immutable private cross-database review and recheck it from a new JVM. Verify the external hash, configuration identity and exact retained data and cut.
- [x] Two independent PostgreSQL 17.12 instances on one host verify prepared writer fences, rollback after preparing both sides, a second target crash after target commit, and continuation on the new target from the original receipt.
- [x] Run cross-database PostgreSQL review from the standalone console and a Ratis voting-only entry. Verify saved credential references, the exact revision and the report from the task owner on native PostgreSQL.
- [x] Export the cross-database review plan and document digest in standalone and Ratis. Reverify the downloaded bytes against the original cut through a separate CLI process.
- [x] Review native recovery evidence through a three-node Ratis voting-only entry. Verify candidate committed with original fenced, missing witness, and a foreign reservation.
- [x] Apply a standalone offline write cutover between two PostgreSQL 17 databases. Verify durable reservations, missing decision protection, abort and continuation after failure, stale admin rejection and original-position delivery to the new target.
- [x] Exercise an actual MySQL 8.4.13 Worker and two PostgreSQL 17.12 databases through offline cutover. Verify the retained nonzero cut, candidate restart after commit, preservation of the snapshot and CDC from sequence 2 to 4.
- [x] Submit an offline cutover between two databases in one PostgreSQL 17.12 system through a voting-only entry in three-node Ratis. Kill the owner after prepare, retain both resource claims and refuse a competing task. Restart the owner with the same data directory, replay the command and continue on the candidate from the original checkpoint.
- [x] Run a cutover across two independent PostgreSQL 17.12 systems through three Ratis nodes. Remove the original executor's data directory after original preparation and after candidate commit in separate runs. Another executor restores the same request from consensus, keeps both claims and resumes from the original checkpoint. [Native fixture](../../../tests/postgres-cross-database-route.py)
- [x] Recover a recorded but incomplete prepare in Ratis. Kill the owner after the candidate transaction ID is durable. A recipient confirms the candidate never prepared, rolls back the original prepared transaction, and resumes the original target from acknowledgment 1 to 2. [Native fixture](../../../tests/postgres-cross-database-route.py)
- [x] Recover an accepted command before native intent. The old executor registers under the same node ID with a fresh directory. Another executor takes the same approval and completes the move across independent PostgreSQL systems. [Native fixture](../../../tests/postgres-cross-database-route.py)
- [x] Split two existing hash leaves into four in one PostgreSQL 17.12 schema with colocated storage and MySQL 8.4.11. Standalone and three-node Ratis acceptance cover dependency refusal, write exclusion, rollback, layout receipts, owner restart and continuation by the native Worker.
- [x] Expand or reduce between 2, 4 and 8 same-schema leaves. Reuse the original receipt format, verify all six transitions, release retired names atomically and recover through native PostgreSQL and Ratis owner restarts.
- [x] Redistribute between 2, 4 and 8 leaves in different schemas in the same database. Native verification covers growth and reduction, schema ownership, rollback, CDC continuation and atomic release of old-only schemas on Ratis recovery publication.
- [x] Resize an existing same-key hash table within the configured range of 2–32 leaves. Configuration tests cover the full range. Native acceptance exercises 3→32→3 with 32 distinct schemas, receipt replay, Ratis recovery and continuation from the original checkpoint.
- [x] Resize a same-key layout with 100,000 rows. Native MySQL 8.4.13 → PostgreSQL 17.12 verifies about 82 MiB of canonical data, refusal at 100,001 rows, rollback on a late failure and original-position continuation in standalone and three-node Ratis.
- [x] Replace the partition key in a dedicated PostgreSQL 17 target through the standalone CLI. Native verification covers reader drain, approved plans, failure recovery before and after commit, old and new identities, and continuation from the original checkpoint.
- [x] Orchestrate dedicated PostgreSQL 17 hash key replacement through the console API and Ratis. Native verification covers the retained approval, original executor loss, recipient recovery, connection restoration and continuation from the original checkpoint.
- [x] Review a key change in the console, confirm maintenance and retry the same request. Verify configuration ownership, invalidate stale approvals after an edit and retain the request on a lost response.
- [x] Verify the assembled artifact recovers a committed key change on another Ratis executor after the original executor directory becomes unavailable and PostgreSQL restarts immediately. The real Worker retains the original snapshot and continues to acknowledgment 2.
- [x] Exchange two existing buckets across independent PostgreSQL 17 systems through the standalone CLI. The packaged Worker uses real MySQL GTIDs and verifies cross-database commit and interrupted rollback and resumes from the original snapshot and position through acknowledgment 3.
- [x] Expand from two to four database catalogs on the original PostgreSQL 17 systems through the standalone CLI. Native checks cover approval, candidate and receipt identities, rollback of all participants, partial commit recovery and real Worker continuation from the original snapshot to acknowledgment 3.
- [x] Verify managed four-catalog approval, takeover and atomic Ratis publication through the native API. Another executor recovers after the original directory is destroyed, competing claims are refused, and the published Worker starts at the retained position.
- [x] Verify console review, maintenance confirmation and retries for four-catalog expansion. The same assembled artifact passed native three-node Ratis takeover, unavailable executor state and original-cut continuation. [Native fixture](../../../tests/postgres-bucket-expansion-ratis.py)
- [x] Prove staged copying beyond the one-shot limit. Native PostgreSQL 17.12 copied 200,257 rows, resumed committed ranges, refused changed data and preserved the parent identity and synthetic cut through rollback and publication. [Native staged fixture](../../../tests/postgres-hash-reshape-feasibility.py)
- [x] Resume a staged same-schema two-to-four resize on a dedicated PostgreSQL 17 target using the standalone CLI and unchanged single signed BIGINT key. The real MySQL fixture used 200,257 rows and verified copy and publication restarts, refusal of missing or changed evidence and continuation to acknowledgment 2. [Native Worker fixture](../../../tests/postgres-hash-shards.py)

T-UX-15 checkpoints

- [x] PostgreSQL native hash partitions across tables and schemas. Native checks cover atomic rollback of key moves, retry, snapshot reuse and layout guards.
- [x] Remainder-based sharding across two PostgreSQL databases. Verify negative keys, partial commits, receipt replay, incomplete assignments, name conflicts and rejection of keyless tables.
- [x] Console configuration and preflight, embedded H2 and external PostgreSQL journals.
- [x] Table routing for new tasks verified. Cutover of existing tables remains tracked under UX-14.

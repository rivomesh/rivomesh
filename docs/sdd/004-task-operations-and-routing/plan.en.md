# Implementation plan

RM-SDD-004 · v0.1 · [Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

## First delivery: configuration, documentation and console

1. Inventory current console copy, examples and persisted identities. Fix terminology, then map owners, references, backup and recovery for each `rivomesh_v3` and `rm3_*` object before naming changes. Keep the existing Ratis stability candidate and volumes available for its validation and use an isolated environment for the naming checks.
2. Align compatibility, deployment and logging guides. Document product-specific options and privileges. Keep target-side receipt namespaces.
3. Standardize the console layout and status model. Show desired and worker state, phase, receipt checkpoint, observation time, gaps and the blocking reason. Reuse task-authorized diagnostics.
4. Connect skip and repair guidance to the existing APIs. Add portable configuration export, then enforce revision, ownership and audit guarantees for archival, restoration and deletion. Verify standalone and Ratis entry points.

## Second delivery: sink modes and observability

1. Persist each subscription mode and starting position. Resolve that position at first activation and check retention, transaction boundaries and historical schemas. Complete snapshot-only subscriptions after the last chunk acknowledgment.
2. Validate target addition, restart, source failover and target recovery. Track each historical target's retention needs.
3. Browse bounded metadata through configured connections on an authorized execution node. Verify pagination, observation time, timeouts, minimum grants and cache invalidation.
4. Drive flow animation with observed capture, journal and sink positions. Verify the different acknowledgment contracts for messaging, transaction and analytical sinks.

### Synchronization modes and recovery boundaries

- Record each sink's mode and verified start boundary when it first activates. Bind it to the journal generation, source identity and complete committed transaction. Explicit historical starts require the complete transaction history and matching schema versions. Verification failure leaves the subscription inactive.
- CDC-only sinks skip delivery of snapshot business rows. Source snapshots can still be needed to establish identities for keyless tables. Verify the existing structure and required baseline of database sinks before CDC. Message sinks continue to publish the schema events needed by consumers.
- Snapshot-only sinks durably complete after the sink acknowledges all snapshot parts. Completed sinks release their history pin for other subscribers. Snapshot-plus-CDC sinks continue from their persisted baseline.
- Added sinks hold independent retention boundaries, offsets and errors. On restart, compare their durable receipts to the original stream generation and reuse the recorded start boundary. An active sink's mode or start position requires a controlled change or a new subscription.

### Preflight for historical positions

| Source | Position to preflight | Rejection to verify |
| --- | --- | --- |
| MySQL | A GTID set tied to the source cluster, or a binlog file and transaction boundary tied to the same server UUID | Purged logs, insufficient GTID coverage, or a former primary's file position after failover |
| PostgreSQL | A commit LSN tied to the system ID, timeline, and logical replication slot | An unrelated timeline, a position older than the slot can replay, or missing historical schemas |
| Oracle | A commit SCN tied to the database and PDB incarnations and the available LogMiner archive window | An archive or dictionary gap, or an incompatible incarnation |
| SQL Server | A CDC commit LSN tied to the source database and capture instances | A requested point below the minimum LSN of any managed capture instance |

The Worker records a transactional boundary when a sink first starts from the current position. Console timestamps are for display. Preflight checks complete transactions and historical schemas in the available range. It reports the retention boundary and leaves the subscription stopped when it cannot establish a valid start.

## Third delivery: routing and shard consolidation

1. Implement table renames, schema routes and connection mappings. Use the same persisted route in snapshots and CDC. Verify writer ownership, DDL, historical schemas and existing receipts.
2. Add deterministic row sharding. Verify key changes across shards, retries, intermediate states after failure and limits on keyless tables. Separate connections acknowledge using their own receipts.
3. Publish the shard consolidation guide independently. Built-in physical consolidation remains a possible follow-up.

### Route and shard state

Routing acceptance directly verifies the snapshot, CDC delivery, target receipts and restart, with UX-12 structure browsing for the source and target objects. Writable analytical adoption, commercial distributed GaussDB and multi-broker RabbitMQ addition retain their own admission checks under UX-11.

- Resolve the source table identity to its target connection, database, schema and table before snapshot or CDC delivery. Explicit table routes take priority over the database mapping. The preview uses the same resolver to validate identifiers and detect multiple source tables resolving to one target.
- Bind the route to the task revision, journal generation and source table identity. Historical events retain their schema versions. A controlled route change records the cutover position. Snapshot rows, CDC and replayable DDL use the same recorded route.
- Compute row routes from normalized shard keys. When an update moves a row, route the before and after images separately and durably track the delete and insert. Destinations in one database transaction commit together. Independent connections advance their own receipts. After restart, those receipts identify the work that still needs delivery.
- Validate retained data, null and composite shard keys, keyless row identity and target ownership before activation. Preserve the source event and blockage reason when replay cannot proceed safely.

Update bilingual [acceptance](acceptance.en.md) and task lists together. Mark a task complete after its dependencies and reproducible checks pass.

### Move an existing table between PostgreSQL databases

Start with one ordinary table in one stopped and drained MySQL-to-PostgreSQL subscription. Keep the journal in the original target database. Pre-copy the table into the candidate database. Compare bounded primary-key ordered row digests, columns and constraints, physical database identities and the original native receipt. Bind both configurations to the same journal generation, GTID, snapshot and capture and acknowledgment sequence. Existing node handoff retains the destination identity. The new destination needs receipt import and separate writer ownership verification.

Persist the maintenance hold and fence the old writer in the original journal database. Commit the imported receipt and writer ownership together in the candidate database. Publish the candidate revision after verifying both commits. After a timeout, keep the flow stopped and reconcile the same request against both databases. Return to the old database only after confirming the candidate did not advance and revoking its write ownership. After advancement, a reverse cutover requires a new reviewed checkpoint. Verify wrong database identity, different contents with the same row count, stale writers, occupied candidate objects and interruption around each durable commit.

Ratis commits the encrypted approved configurations and decision through a quorum. It records each participant identity before PostgreSQL prepares that participant and retains both destination claims. After the original lease expires, an eligible executor checks the configuration and local credentials, then receives the same request through a single consensus operation. The recipient reconciles the original decision with the native transactions and receipts before publishing the candidate revision and releasing the old claim.

### Change the partition count of an existing PostgreSQL hash table

Qualify a stopped and drained MySQL → PostgreSQL 17 task with one subscription, one owned hash parent, and a journal colocated with the target. Change the number of leaves in the same database to a different integer from 2 to 32. Specify each new leaf schema in remainder order. The connection account owns the newly introduced schemas and their ownership tables. Keep the hash key, parent OID, source table, subscription, snapshot and checkpoint. The original leaf OIDs retire. New leaves inherit the parent's supported indexes and constraints. Drain application transactions and pause reads and writes for the maintenance window. The successful Ratis publication releases any old-only business schema held by the same request. Budget rows, relation bytes, available temporary space, WAL and exclusive lock time before admitting a copy. [PostgreSQL partition bounds](https://www.postgresql.org/docs/17/sql-createtable.html)

1. Reuse the stopped maintenance command, pinned Ratis owner, resource reservation and locked journal cut from `PostgresRouteCutover`. Lock the parent and named leaves with `ACCESS EXCLUSIVE NOWAIT`, verify each native OID and the original `PostgresHashShards.Layout`, then recheck target ownership and destination collisions. [PostgreSQL explicit locking](https://www.postgresql.org/docs/17/explicit-locking.html)
2. Refuse external leaf dependencies before mutating objects. Check publications, direct leaf views and foreign keys, leaf-only indexes or constraints, grants and special storage settings. `DROP RESTRICT` protects some dependency classes and can silently remove explicit publication membership. Verify permitted parent dependencies by OID. Detach and rename the old leaves, create the four new leaves, copy through the parent, compare exact rows, and drop the old leaves in one transaction. [PostgreSQL dependency tracking](https://www.postgresql.org/docs/17/ddl-depend.html)
3. Bind both layouts, parent and leaf OIDs, ownership, both fingerprints, snapshot and subscription cut to the request using the same receipt format as the initial two-to-four profile. Verify the prior receipt against the current native layout before replacing it. Update the layout receipt, destination and journal fingerprints in the same transaction that releases retired table-name claims. An ambiguous reply must prove the committed receipt and current layout before Ratis releases reservations and publishes the candidate. The existing `relocateReceipt` path requires identical relation IDs and applies to moves and renames.
4. Run the native Worker and Ratis failure matrix before opening the feature. Cover stale approval, mismatched ownership or dependencies, a concurrent writer, rollback before commit, owner loss after commit, missing or replaced leaves, and snapshot and CDC continuation from the original cut. The native SQL feasibility fixture verifies engine locking and transactional replacement using synthetic cut and layout records. [Feasibility fixture](../../../tests/postgres-hash-reshape-feasibility.py)

### Change the partition key of an existing PostgreSQL hash table

Start with a stopped, drained task in a dedicated PostgreSQL 17 database. Require a composite primary key containing both partition keys. Preserve the logical relation names and record the new physical identities. Refuse external dependencies on the parent and leaves, including views, foreign keys, publications, and delegated grants. Lock the original parent and all leaves, copy into the candidate parent with the new partition key, compare complete rows, and commit the swap and receipt together. Bind the operation, configurations, original source cut and snapshot, and old and new physical identities. After an uncertain commit, require the original layout and receipt before retry. Require the new layout and exact operation receipt before publishing the candidate. [PostgreSQL partitioning limits](https://www.postgresql.org/docs/17/ddl-partitioning.html) · [Native feasibility fixture](../../../tests/postgres-hash-key-replacement-feasibility.py)

Both parent replacement and same-parent leaf copies need a window that drains existing read transactions. A transaction that pinned a `REPEATABLE READ` snapshot on an unrelated table can see zero copied rows after the swap while new transactions see the complete data. The operation pins the system, database and owner identity, records the approval in `postgres`, revokes public connection access and closes admission. It waits for starting clients and registered sessions to drain to one retained executor. After a process or database restart, it uses the same approval, exclusive login and exact native receipt before restoring access. Keep privileged logins, standby reads and background application jobs offline. The first profile covers two leaves in one schema, a composite primary key and bounded data. Ratis retains the approval and task credential references. When the original executor is unavailable, it can transfer the request to an eligible executor with the granted credentials and an unused task ID. [PostgreSQL MVCC caveats](https://www.postgresql.org/docs/17/mvcc-caveats.html) · [Database connection admission](https://www.postgresql.org/docs/17/sql-alterdatabase.html)

## Persisted object naming scope

| Existing identifier | Used by | Required checks |
| --- | --- | --- |
| `rivomesh_v3` | Default JDBC journal and receipt namespaces, analytical databases, YAML and wizard | Treat journal and receipt namespaces independently. Check case folding, privileges and database naming rules. |
| `rm3_job`, `rm3_log`, `rm3_snapshot*` and related names | Embedded and external JDBC journals | Check the source position, epoch, snapshot chunks, acknowledgments, gaps, pending recovery and writer ownership. |
| `rm3_sink_*`, `_rivomesh_owner_v3` | JDBC receipts and business namespace ownership | Stop the old writer, verify the original checkpoint and keep the new candidate from creating empty receipts beside the original ones. |
| `rm3_ch_*`, `rm3_doris_*`, `rm3_hive_*` | Analytical materialization and physical objects | Check business views, original acknowledgments and data visibility. Compare materialized history again after recovery. |

New deployments create objects with version-neutral names. Preserving existing development state requires an isolated check of offline backup, renaming and checkpoint recovery. Rebuild only from fixtures approved for recreation. Test the new candidate with old objects present and new objects missing to prevent empty-state initialization over existing business data. Verify internal journal formats through their own state transitions.

The target `metadataSchema` is part of the task fingerprint. Record the management namespace each old deployment actually uses in the offline migration plan and handle namespace and physical table renames separately. Check local journals, transactional SQL receipts, analytical read views and the archive manifest in the Ratis data group. Compare task fingerprints, journal generations, capture positions, every destination acknowledgment and any unfinished recovery plans before committing the cutover.

For SQL targets, verify task receipts, target schema versions, skipped transaction and compensation records, and write ownership in the business schemas. For targets that support takeover, include existing table adoption, unique constraint restoration, and writer handoff records. Process objects that multiple tasks share in one maintenance window. Exercise name conflicts, connection loss between DDL operations, and a target receipt that advances after migration. For analytical targets, also verify read views, physical-table visibility, and per-shard acknowledgments.

Scope ownership table renames by business schema. An ownership table can contain subscriptions from several receipt schemas. Enumerate all affected subscriptions from its records, verify each journal generation and target receipt, then lock the ownership table. Test ownership shared across receipt schemas, an omitted subscription, and a conflicting object name.

### Execute a migration from the console

The task detail shows migration preflight from the actual layout and connector capabilities. It lists each affected task when receipts or ownership tables are shared. Reuse the task revision, administrator authorization, request receipt and audit trail. Submit only after the affected Workers have stopped and the execution node can reach their original journals and targets. In a cluster the task owner holds the writer fence and blocks rescheduling while the operation is open.

Record the operation receipt after verifying the original identity and checkpoints. If the connection drops, retain the same request ID and expose a verification state. Recheck the native layout through the same entry point. Rollback checks the original offline receipt against the current checkpoints. After success, the console shows the original offsets and the control to resume delivery.

## Task archival, restoration and deletion

- Archive a stopped task after its Worker exits and pending operations finish. Record the actor and expected revision and retain the configuration, journal, receipts and destination ownership. Archival disables manual and automatic startup.
- Restoration keeps the task identity and returns the task to the stopped state. The next start checks connections, journal identity and fencing. Show the archive time, actor and configuration version.
- Deleting an archived task requires an administrator to confirm its ID. Commit a lifecycle record that protects the ID from reuse and unintended attachment to its old journal. Cleanup of business tables, topics and external journals follows a separate operation.
- Verify revision conflicts, request retries, permission changes, restarts, offline owners and checkpoint recovery through standalone and multiple Ratis entry points. Other tasks continue to see a conflict until destination ownership is released successfully.

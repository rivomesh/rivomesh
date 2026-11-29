# ClickHouse versioned materialization

中文：[ClickHouse 手册](../zh-CN/clickhouse.md).

RivoMesh supports a direct ClickHouse HTTP/HTTPS destination alongside transactional
databases and message destinations. The accepted initial server is ClickHouse
25.8.33.6, using Atomic databases, local MergeTree receipts and
ReplacingMergeTree data. The business names are query views using `FINAL` and
filtering tombstones. This profile serves analytical queries; transactional
business takeover requires its own database/application compatibility assessment.

## Configure and start

Use [the complete example](../../config/clickhouse-v1.yml). Set `product:
CLICKHOUSE`, a direct `http://host:8123` or `https://host:8443` endpoint, separate
username/password, an exclusive metadata database and explicit source-database
to target-database mappings. Authentication material is never placed in the URL.
The endpoint accepts no credentials, query parameters or non-root path. Use the
normal multi-target wizard or YAML import; credentials are masked in previews.

```bash
export RIVOMESH_NODE_ID=worker-1
export MYSQL_PASSWORD='source password'
export CLICKHOUSE_PASSWORD='target password'
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar check config/clickhouse-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar run config/clickhouse-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar status config/clickhouse-v1.yml
```

`check` reads source/catalog capabilities and checks ClickHouse UInt128,
canonical-query formatting and required MergeTree settings. It creates no target
database/table. `run` requires database/table/view creation, INSERT and SELECT
permissions, including access to the relevant system catalog. Existing
non-Atomic databases and foreign business objects are rejected. A missing
initialized object is not silently recreated at an old checkpoint.

One deployment can configure several target instances and independently mapped
databases. The default Atomic profile uses a fixed direct server endpoint. The
Keeper profile below uses one replicated shard and a stable HTTP entry.
Distributed tables, Shared engines and ClickHouse Cloud require separate
acceptance.

### New changes-only views

With a MySQL source and a single ClickHouse Atomic server, select **Changes only** in the task wizard or use `syncMode: INCREMENTAL_ONLY` with `clickhouse.autoCreate: true`. Map the destination to a new relation name. The Worker still reads a source snapshot to choose the cut and track keyless rows. The new view starts empty at that durable cut. Rows inserted or updated after the cut appear, and deleted rows are hidden. Full-copy destinations in the same task still run their own initial snapshots. Worker restart resumes from the original cut and ClickHouse receipt. Keeper changes-only delivery needs separate qualification. [Native fixture](../../tests/local-journal-migration.py)

### Establish an existing-data baseline from a read-only backup table

Single-server ClickHouse 25.8.33.6 can certify a table mounted read-only using `ENGINE=Backup` and a local File backup. Preserve the original backup and `system.backup_log`, and grant the Worker reads on the seed and its catalog evidence. In the wizard, select **Changes only**, enable **Use a prepared read-only backup table**, and enter its database and table. In Table routing, select exactly one source table and enter a new Atomic view name. The matching YAML configuration follows.

```yaml
syncMode: INCREMENTAL_ONLY
explicitTablesOnly: true
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: analytics
    targetTable: orders_live
clickhouse:
  autoCreate: true
  secondaryIndexes: NONE
  backupBaseline:
    database: sales_seed
    table: orders
```

This profile supports one non-null signed Int64 primary key and Int64/String fields, with up to eight columns, 4,096 rows and 1 MiB of comparison data. The Worker compares each original snapshot row and the native backup identity before publishing the view. Point readers at the new view. Seed rows stay read-only, and a managed table stores changes and deletion markers. Retain the original files and identity for restart. Direct takeover of an ordinary writable business table requires a separate migration. [Native fixture](../../tests/clickhouse-existing-baseline-native.py)

### Stage a seed from an existing writable table

On ClickHouse 25.8.33.6, a separate operator can capture one ordinary
MergeTree table in an Atomic database and mount just that table as a read-only
seed. Use the `backupBaseline` configuration above with an unused seed
database and a new view name. Keep the writable original in place and direct
readers to the new view once the Worker has certified the seed against the
original MySQL snapshot. Writes to the old ClickHouse table after the capture
remain on that table. The new view follows MySQL at the selected source cut.
[ClickHouse native Backup database](https://clickhouse.com/docs/reference/engines/database-engines/backup)

Set `RIVOMESH_CLICKHOUSE_OPERATOR_USER` and
`RIVOMESH_CLICKHOUSE_OPERATOR_PASSWORD` through the local secret mechanism.
Use a separate ClickHouse operator account with `BACKUP` and `SHOW TABLES`
on the original relation, `SHOW TABLES` on the new output database,
`CREATE DATABASE` and `SHOW TABLES` on the seed database, SELECT on
`system.tables`, `system.databases`, `system.backups` and
`system.backup_log`, and global `FILE` and `CREATE TEMPORARY TABLE`.
Keep these operator privileges away from the Worker. Use a private,
durable operator directory for the plan and its adjacent receipt.

```bash
java -jar rivomesh-app.jar plan-clickhouse-backup-baseline flow.yml clickhouse existing orders seed-plan.json
java -jar rivomesh-app.jar prepare-clickhouse-backup-baseline flow.yml clickhouse seed-plan.json --expect-plan-sha256 APPROVED_DIGEST
```

Review the printed table UUID, server UUID, output, seed database and
`planSha256` before the second command. Prepare writes one native local File
backup using the planned operation ID, verifies the captured table UUID and
definition, seals the file manifest in `seed-plan.json.seed.json`, then mounts
the seed. Keep the two local files, the native backup and the backup log.
If the command reports `BACKUP_LOG_PENDING`, wait for ClickHouse to flush its
backup log and rerun the same approved plan. A mismatched or missing retained
receipt requires operator review before any recreation. Configure the native
backup path and quota for the disposable copy. The preparation checks the
original at up to 4,096 rows and 16 MiB of stored parts before submission.
The final Worker check enforces the 1 MiB data comparison limit. Concurrent
writes can increase the size of the selected native backup beyond the initial
size check. [Backup operation status](https://clickhouse.com/docs/concepts/features/backup-restore/overview) · [Native fixture](../../tests/clickhouse-existing-baseline-native.py)

### Keep the existing read name after a frozen-export migration

An operator can keep the former business name for reads when that name and a new alias are in the same Atomic database. Keep the Rivomesh-managed view under its own name. Confirm the new view caught up to the agreed source position, drain the old table's writers and review reader grants and dependencies. Create a separate ordinary view over the managed view, and then exchange it with the old table.

```sql
CREATE VIEW existing.orders_previous AS SELECT id, note FROM synchronized.orders;
EXCHANGE TABLES existing.orders AND existing.orders_previous;
```

`existing.orders` now reads the Rivomesh view and `existing.orders_previous` retains the original table. Record both native UUIDs in `system.tables` before the exchange. If the response is lost, check which UUID is under each name before retrying. Once the UUIDs are exchanged, repeating the statement would switch them back. The 25.8.33.6 native fixture confirmed the two UUIDs after an immediate server stop and restart and verified the original Rivomesh receipt without changing its managed relation. [ClickHouse Atomic database engine](https://clickhouse.com/docs/engines/database-engines/atomic) · [Native fixture](../../tests/clickhouse-existing-baseline-native.py)

### Single-active replacement on the same store

The native fixture stops the original server before starting a replacement on the same ClickHouse data volume and stable HTTP entry. PostgreSQL delivery continues during the gap. ClickHouse keeps its last acknowledgement, then resumes and verifies the original metadata UUID and prior batch receipts. Keep the replacement isolated until the operator or storage system fences the old writer, and verify that the preserved volume and endpoint belong to the same target. This profile covers a server replacement with retained local storage. A separate Keeper profile uses independent replica volumes. [Native verification](../verification/README.md#clickhouse-replacement-on-original-storage)

### Keeper-backed single-shard replication

Select **Keeper data replicas** in the create-task wizard or set
`clickhouse.keeperReplicas: 3` on the destination. The accepted topology uses
ClickHouse 25.8.33.6 with three data servers and a separate three-member Keeper
ensemble. Use stable data-server names, a common server `shard` macro and a
different server `replica` macro on each member. Keep the standard table path
`/clickhouse/tables/{uuid}/{shard}` and the default `{replica}` name.

Before running Rivomesh, create the metadata database and every mapped database
on each data server with the Replicated database engine. Use a distinct,
deployment-owned Keeper path for each database and the same replica membership
for all databases. For example, run this on each member with that member's name
in the third argument. Repeat for the mapped databases and their own paths.

```sql
CREATE DATABASE sync_meta
ENGINE = Replicated('/company/cdc/sync_meta', 'main', 'replica-a');
```

Point the destination at a stable HTTP entry that routes to a single healthy,
caught-up data replica. On failure the deployment can switch the entry to
another replica of the same shard. The writer needs to read `system.clusters`
and `system.replicas` and to resolve the local ClickHouse macros. Run **Check** to
verify membership before starting. Rivomesh creates replicated receipt and
physical data tables plus the business views. Changing the profile of an
initialized task requires a reviewed migration.

The writer requests a majority for both data and receipt inserts and uses
sequential consistency for native reads. It retains the last confirmed
journal receipt while the data replicas or Keeper lack a majority. For
business queries through a replacement replica, use
`SETTINGS select_sequential_consistency=1` to reject stale native parts.
Analytical visibility remains per batch and table. The Docker acceptance uses
one host with independent volumes for all six processes. Physical host loss,
production TLS and capacity need environment-specific qualification.
[Replicated databases](https://clickhouse.com/docs/reference/engines/database-engines/replicated) · [Native acceptance](../verification/README.md#clickhouse-keeper-and-data-majority-recovery)

## Route source tables to ClickHouse databases

Choose **Table routing** on the ClickHouse destination in the task wizard. Enter the source table, destination database and view name. The optional `explicitTablesOnly` setting limits the destination to listed source tables. The public view uses the configured name, while the journal and versioned materialization retain the source table identity and original receipts after a Worker restart.

Use the routing preview before starting the task. The metadata database continues to hold the materialized data and receipts. For a Keeper-backed profile, provision each routed database using the expected replicated database layout. To move an existing started task to another route, use a new task or a reviewed migration.

## Data and indexes

| Source representation | Initial ClickHouse storage |
|---|---|
| Boolean | UInt8, retaining NULL where allowed |
| Signed / unsigned integers | Int64 / UInt64 |
| Decimal | Decimal with source precision/scale, up to 76 digits |
| Float32 / Float64 | Native binary floating point; nonfinite values rejected |
| Text / JSON | String; JSON number text remains lossless |
| Binary / geometry | Raw String bytes, decoded from the internal base64 wire value |
| Date / time / datetime / timestamp | Lossless String, including values outside native temporal ranges |
| SQL NULL | Nullable flag; distinct from JSON literal `null` |
| Generated columns | Source/normalizer-computed values, stored as ordinary columns |

Temporal text avoids truncating MySQL's wide calendar range and TIME durations.
Use explicit analytical conversion expressions where appropriate. Original
schema details remain in the owned metadata. MySQL collation, default-expression
and generated-expression execution semantics are not installed in ClickHouse.

Logical identity keys feed stable row identities; source sequence and row ordinal
select the latest version. Identical keyless occurrences retain separate
identities, and a delete removes one occurrence. PK moves delete the old identity
and insert the new one. Query business views to obtain the logical current rows;
underlying physical parts can contain earlier versions and replay duplicates.

`uniquePolicy: DOWNGRADE_BUSINESS` is required. Business UNIQUE constraints are
not enforced in ClickHouse. Source PK/identity selection is retained through the
versioned view. All target writes during synchronization belong to the
synchronization service, as agreed for constraint downgrades.

### Secondary index conversion

The new-task wizard and example explicitly set
`clickhouse.secondaryIndexes: DATA_SKIPPING`. For backward compatibility, omitted
options retain the earlier NONE data-only profile.
`check` returns `clickhouseIndexPlans`, with each source index, action, reason and
physical index names. The accepted table schema record persists that plan.

| Source secondary index | Physical access structure |
|---|---|
| BTREE, business UNIQUE, simple column GSI/GLOBAL/GLOBAL_BTREE | One non-unique skipping index per indexed column |
| Numeric/boolean/decimal column | `minmax`, granularity 1 |
| Text/binary/temporal-text column | `bloom_filter(0.01)`, granularity 1 |
| Composite or descending index | Split into per-column structures; source ordering is not reproduced |
| Repeated column across indexes | One shared physical index |
| Expression, prefix, FULLTEXT/SPATIAL or unsupported column type | `REQUIRES_PLAN`; automatic table creation stops |
| Source primary/identity key | Retained by stable row identity; never weakened into optional acceleration |

These structures do not enforce uniqueness, provide a B-tree point lookup,
reproduce MySQL collation/order, or retain GSI routing/global uniqueness. They
accelerate matching analytical predicates where data distribution permits; a
planner may choose not to use them. Temporal String indexes accelerate equality,
not native calendar-range operations. Bloom false positives add reads, not rows.
See the [official skipping-index guide](https://github.com/ClickHouse/clickhouse-docs/blob/main/docs/guides/best-practices/skipping-indexes.md).

Generated views explicitly enable `use_skip_indexes_if_final=1` and
`use_skip_indexes_if_final_exact_mode=1`. Exact mode expands candidate ranges to
include newer versions before FINAL; disabling it can resurrect stale matches.
The [accepted server's settings source](https://github.com/ClickHouse/ClickHouse/blob/v25.8.33.6-lts/src/Core/Settings.cpp)
describes that requirement. Do not edit the owned view or query physical history
as if it were the current business table. New table creation checks the complete
canonical definition, including indexes, before persisting schema confirmation.
Index/view alterations after confirmation pause this target.

**Earlier data-only ClickHouse tasks:** omitted options or explicit
`clickhouse.secondaryIndexes: NONE` retain the original configuration fingerprint
and existing layout. This is an
explicit index omission, recorded as `OMIT_BY_CONFIGURATION`, not a completed
conversion. Changing from NONE to DATA_SKIPPING changes the fingerprint; it does
not run ALTER against initialized data. Use a separately planned new generation
and snapshot/rebuild. Do not erase journal metadata to bypass this guard. The UI
wizard uses DATA_SKIPPING for new tasks; importing YAML supports either mode.
Omitted fields in earlier task files do not trigger an automatic layout migration.

## Confirmation and recovery

Rows use native RowBinary, bounded requests and synchronous inserts. Each batch
groups rows by table; writes precede a durable native receipt, which precedes
the fenced application-journal checkpoint. Receipt/data tables request
`fsync_after_insert=1`, `fsync_part_directory=1` and
`min_rows_to_fsync_after_merge=1`. Actual power-loss and storage-controller
behavior still require hardware testing.

HTTP 200 alone cannot confirm a ClickHouse query. The client checks exception
headers, complete JSON/count/shape and an empty command response; it rejects
trailing error bodies and redirects. The HTTP client does not automatically
repeat a request after losing its response. The sink replays through stable
versions and receipt checks, without claiming SQL transaction atomicity.

`VERSIONED_MATERIALIZATION` means rows and tables within one source transaction
may become visible in separate batches. Full-copy rows can also be visible
before snapshot completion. Monitor the durable target checkpoint and snapshot
acknowledgements when deciding whether a dataset has caught up.

Each target has independent checkpoints and error generations. Network failures
retry automatically; permanent SQL/schema/ownership failures pause that target
and retain its original events. Other targets continue until shared journal
capacity/backpressure requires intervention. After correcting a retryable plan
or permission issue, use the console's generation-bound target resume. Resume
retries the original data and never skips it.

Shared pause reports `UNCONFIRMED_IN_FLIGHT_MATERIALIZATION`: it fences the
application journal but cannot retract an HTTP write already running on the
server. A business cutover must establish quiescence and reconciliation first.
Do not infer a transactional target's exact local SQL fence here.

### Review a failed transaction's preceding receipt

Pause the whole pipeline when ClickHouse is already paused on a complete incremental apply failure. Use its subscription error generation in the read-only review command.

```bash
java -jar rivomesh.jar review-clickhouse-recovery config.yml clickhouse 1
```

`PRECEDING_RECEIPT_VERIFIED` confirms that the current native receipt table contains the saved last COMMIT receipt of the acknowledged preceding transaction. The review checks the original table identity, receipt hash, ClickHouse publication checkpoint and retained failed-head hashes. It reports acknowledgment and failed sequence, then rechecks the journal cut after native I/O. The result covers the preceding receipt. Whether the failed transaction partially materialized remains a separate recovery question.

If saved transport progress refers to a different or later batch, the command reports `CLICKHOUSE_RECOVERY_PUBLICATION_UNCERTAIN`. Missing or changed native receipts require restoring consistent history or planning a new baseline. Keep all original state and use **Resume this target** after correcting a recoverable fault. ClickHouse transaction skip and before-image compensation are unavailable. [Recovery modes](failed-transactions.md)

## Migrate the receipt table in an Atomic database

New standalone Atomic tasks use `rm_ch_` receipt tables. If a task reports `CLICKHOUSE_RECEIPT_MIGRATION_REQUIRED`, stop its Worker and suspend automatic restart. Back up the metadata database and task journal. Review maintenance queries and custom views that refer to the original receipt table name. Use the original V1 configuration.

```sh
java -jar "$app" migrate-clickhouse-receipts task.yml clickhouse --confirm-offline
java -jar "$app" migrate-clickhouse-receipts task.yml clickhouse --confirm-offline --rollback "$checkpoint_sha256"
```

The command checks the Worker lease, acknowledged journal sequence, original table UUID, and the confirmed native receipt, then renames the subscription's receipt table. Keep the returned `checkpointSha256`. Rollback requires the same recorded cut. Start a binary that matches the resulting layout. After a timeout, retry during the same maintenance window to verify the current layout. If both names exist, inspect their ownership before proceeding. Existing physical materialization table names remain recorded in the management table. [ClickHouse Atomic database](https://clickhouse.com/docs/reference/engines/database-engines/atomic) · [ClickHouse RENAME](https://clickhouse.com/docs/reference/statements/rename)

With the standalone Atomic task still stopped and the receipt root in the current layout, run `java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline`. The read-only review binds the native receipt, view definition and table UUIDs at the durable journal cut. It lists up to 24 registered objects as `CURRENT`, `VIEW_AND_METADATA_PLAN_REQUIRED` or `NAME_COLLISION`. Keep the `CLICKHOUSE_ATOMIC_DATA_LAYOUT_V1` report and compare `planSha256` when inspecting the same cut later. A change means the checkpoint, catalog object or registration state needs another review. Keep the original data-table name while the migration plan is reviewed.

For a recorded interrupted transition, use `review-clickhouse-data-layout task.yml clickhouse --confirm-offline --recovery-intent intent.json`. The file comes from the original one-table cut and pins reviewed object UUIDs, definition digests and SCHEMA hashes. The command identifies the original layout, backing rename, staging view, exchange, pending mutation, updated metadata and removal of the staging view. Keep the original configuration and plan as you verify the current stage. The command performs a read-only inspection.

Generate a one-table draft while the objects are in `ORIGINAL`. Inspect it with `--recovery-intent draft.json` and record its `intentSha256`. The output directory must support durable writes and hard links within the same directory. Use a new output name.

```sh
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --draft-recovery-intent > draft.json
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --seal-recovery-intent draft.json sealed.json --expect-intent-sha256 "$intent_sha256"
```

The command rechecks the original checkpoint and layout before creating the file. Archive `sealed.json` with the original configuration. Use `--recovery-intent sealed.json` to identify the current stage. The saved file retains the reviewed intent and digest. Review changes to the physical materialization objects separately.

One standalone Atomic destination using an unreplicated local H2 journal can hold the exact sealed cut for maintenance. Reserve it after the Worker releases the lease and both capture and delivery are caught up. The `MAINTENANCE` state survives process restart and blocks new claims and resume. To release it, present the same digest and verify the original catalog and receipt again.

```sh
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --reserve-recovery-maintenance sealed.json --expect-intent-sha256 "$intent_sha256"
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --release-recovery-maintenance sealed.json --expect-intent-sha256 "$intent_sha256"
```

The pinned standalone ClickHouse 25.8.33.6 direct HTTP profile also supports a read-only drain check. Use a dedicated publisher whose login the database administrator disabled with `HOST NONE`, and a separate observer with read access to the recovery objects, effective users and row policies, processes, mutations and metrics. Supply the observer through `RIVOMESH_CLICKHOUSE_OBSERVER_USER` and `RIVOMESH_CLICKHOUSE_OBSERVER_PASSWORD`. Keep the entry exclusive during the check, including custom listeners, proxies and other privileged writers.

```sh
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --observe-recovery-quiescence sealed.json --confirm-exclusive-standalone
```

An authenticated request can still finish after new logins are disabled. The check samples transport connections and pending asynchronous inserts and mutations twice. `OBSERVED_CLEAR` describes those samples. The sealed cut remains reserved. The physical DDL and its recovery require their own verified procedure. [ClickHouse connection metrics](https://clickhouse.com/docs/reference/system-tables/metrics#httpconnection)

For a Keeper-backed Replicated database, the receipt migration command `migrate-clickhouse-receipts` checks that every configured data replica is active and has reached the same database DDL position and metadata digest. The profile requires a literal Keeper database path and read access to the corresponding `system.zookeeper` paths. Pause unrelated DDL in that database during the window. If a replica leaves during the rename, wait for it to return and replay the DDL before retrying the command. Verify the final acknowledgment before restarting the Worker. [ClickHouse Replicated database](https://clickhouse.com/docs/reference/engines/database-engines/replicated) · [Keeper catalog](https://clickhouse.com/docs/reference/system-tables/zookeeper)

If startup already paused the target, query `status task.yml` for its `errorGeneration` and use `resume task.yml clickhouse <errorGeneration>` after migration. Then start the Worker and verify the next target acknowledgment.

## Operational FAQ

**Why are both metadata and physical data tables present?** The service owns
generation/fingerprint comments, stable object UUIDs, schema records and native
batch receipts. Keep them with the data. They are part of recovery, not disposable
temporary tables. Their retention/compaction and large-catalog capacity work
remain explicit platform backlog.

**Can consumers read only the business view?** The view uses invoker security.
Grant the consumer SELECT on that view and its specific underlying physical data
table, without INSERT/ALTER/DROP. `SHOW CREATE TABLE target_database.table`
identifies the physical dependency. Queries should use the business view's
version/tombstone selection. Credentials, grants and user management remain the
database administrator's responsibility.

**The target restored an older nonempty backup. Can it resume?** Startup checks
the saved native receipt and schema/object identities. Missing or changed
confirmed history raises a rebuild-required error, even if old UUIDs remain.
Retain the journal and investigate the backup boundary. Reconciliation/rebuild
planning is required; deleting receipt rows or creating empty replacement views
does not repair a checkpoint. Arbitrary earlier-row corruption is not proven
absent by checking the latest receipt.

**What if journal storage disappears?** LOCAL requires its original persistent
directory; shared/multi-host operation requires an EXTERNAL transactional
journal. Target rows alone cannot reconstruct keyless identities, capture
positions and all receipts. Restore coordinated metadata or plan a full rebuild;
independent metadata rollback is not an automatic recovery contract.

**Why does a decimal string omit trailing zeros?** ClickHouse formatting can
omit them. Verify the numeric value and declared precision/scale; the native
acceptance checks both, including Decimal(65,30).

**Can I edit schemas, clear tombstones or write target rows?** Synchronization
assumes exclusive service writes. Schema/UUID changes are checked; arbitrary
external DML can invalidate materialization. Preserve tombstones and receipt
history. Live source DDL, nonempty foreign-target adoption, automatic repair and
business takeover remain separate planned workflows.

## Recorded acceptance

`target/clickhouse-native-protocol-decimal.log`: real server typed boundaries,
binary/JSON/NULL, UInt128 version replay, restart identity/history and deletion.
`target/clickhouse-materializer-release.log`: actual release JAR, read-only check,
automatic tables/views, PK move, keyless multiplicity/delete, duplicate replay,
client/server restart and refusal after restoring an older nonempty target.

`target/clickhouse-pipeline-first.log`: 24 executions passed, including a real
MySQL 8.4 → ClickHouse + PostgreSQL release-JAR pipeline with LOCAL H2 journal, JSON/unsigned/decimal/
binary/generated columns, target outage with SQL continuing, automatic catch-up,
worker kill/restart, and missing-view isolation. `target/ui-clickhouse-first.log`:
18 DOM cases passed. These do not establish replicated/cluster/TLS/power-loss,
large-catalog and soak acceptance.

Temurin 21 passed the ClickHouse 25.8.33.6 materializer against a real server with a LOCAL H2 journal. After restarting from its original volume, it confirmed sequence 3. Restoring an older nonempty volume removed a later visible row. The adapter refused to write with `CLICKHOUSE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED` and kept the journal-backed checkpoint at sequence 3. The test also covered NONE reopen, BTREE/GSI-derived skipping indexes, FINAL, keyless rows and duplicate replay. Run `bash tests/clickhouse-materializer-run.sh` with the packaged JAR. [Exact acceptance](../verification/baseline.json)

Historical compatibility acceptance: `target/clickhouse-index-compat-unit.log`58PASS/0fail/error/skip and `target/ui-clickhouse-index-compat.log`19PASS. `target/clickhouse-index-native-compat.log` actual-release Java8 native acceptance passed explicit NONE create/reopen without indexes plus indexed FINAL/replay/restart/old-volume rollback protection. Omitted config options retain NONE and the old fingerprint; new wizard/example explicitly opt into DATA_SKIPPING. Archived artifact 144098892 bytes, SHA25695dbdbb462929ed1a262072e80d1db885696fa53007d5315c38c4d951c193212. Earlier28-pipeline acceptance predates this default-only compatibility adjustment. All own test resources cleaned.

### Worker-to-replica HTTPS

Use an `https://` target URL and a stable hostname that appears on every candidate data replica certificate. For a private CA, install its trust root in the Java 21 runtime used by the Controller and the Worker. A Docker or Kubernetes mount can provide a read-only Java trust store at the runtime's `lib/security/jssecacerts` path. Preserve the trusted roots needed by the other adapters in that runtime.

The native ClickHouse 25.8.33.6 profile checks trusted HTTPS, refuses an untrusted CA or mismatched hostname, and tests failover while the entrance is still pointed at the stopped replica. Interrupted network handshakes retry from the verified receipt. Certificate validation failures pause delivery. Recovery of Keeper and data majority on the original volumes preserves receipts and the source checkpoint. The same local profile also runs the three Keeper client listeners, three Keeper Raft listeners and three replica part-transfer listeners over TLS. An independent client checks the CA and DNS name on all nine endpoints and verifies that the replaced clear-text Keeper and part listeners are closed. ClickHouse 25.8.33.6 uses a pinned private CA for its internal client. Its Keeper client connects using a resolved address, so the fixture uses the independent probe for DNS name validation. Separate-host acceptance is still pending. [Fixture and evidence](../verification/README.md#clickhouse-keeper-https-and-failover-retry)

Reproduce the internal and external TLS checks with the [native Keeper and part-transfer fixture](../verification/README.md#clickhouse-keeper-and-part-transfer-tls). [ClickHouse TLS configuration](https://clickhouse.com/docs/concepts/features/security/tls/configuring-tls) · [Pinned Keeper client](https://github.com/ClickHouse/ClickHouse/blob/v25.8.33.6-lts/src/Common/ZooKeeper/ZooKeeperImpl.cpp).

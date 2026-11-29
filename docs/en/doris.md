# Doris target, recovery and FAQ

中文：[Doris](../zh-CN/doris.md). Example: [doris-v1.yml](../../config/doris-v1.yml).

## Route tables to Doris databases

Use **Table routing** to choose the database and public view name for a source table. Unlisted tables use their configured database mapping, unless **Sync only the listed tables** is selected. The metadata database retains versioned rows and receipts. A restarted Worker reuses the original route and native receipt. Check the routing preview before starting. [Task configuration](pipeline.md)

## Current scope

Native MySQL-protocol DDL/metadata and HTTP Stream Load are implemented. Independent native recovery and the actual MySQL+PostgreSQL mixed failure pipeline passed; see [archived evidence](../verification/README.md). The first environment uses official `apache/doris:all-in-one-4.1.3` ARM64, internally reporting `doris-4.1.3-rc02-7126cf65d96`. This is not acceptance of every Doris release, cluster or production capacity.

Doris is an analytical materializer, separate from transactional relational sinks. It is neither a generic transactional MySQL Sink nor an external Journal. The tested source profiles cover MySQL, PostgreSQL and Oracle. Each profile uses explicit namespace mappings and can fan out to other targets.

## Layout and visibility

Each source table owns a private Unique Key/Merge-on-Write physical table in `metadataSchema`. A source-named view in the mapped business database projects the original column order, hides internal fields and excludes retained tombstones. Internal names derive from pipeline/subscription/generation/table identity and fit the 64-character limit; full ownership hashes remain checked.

The internal key represents source PK/identity or normalized keyless occurrence identity, not business UNIQUE(email). Identical keyless values retain distinct occurrences. Sequence/row ordinal fit a LARGEINT version; older writes cannot replace newer state. Deletions retain a current-version tombstone instead of relying on native soft-delete cleanup. Query business views; never mutate private tables or remove tombstones.

A Stream Load has native visibility within its table batch, but source transactions can span multiple table/row batches: **cross-table source transaction visibility is not atomic**. Incomplete snapshots/backlogs are not cutover barriers. Only the sync service writes; this analytical layout is not an equivalent OLTP write takeover.

## Use a verified Parquet baseline for changes only

The qualified profile uses one FE and one BE on the exact native build
`doris-4.1.3-rc02-7126cf65d96` from the Doris 4.1.3 test image. Use a MySQL
source, one explicit unsharded table route and a new Doris view. The existing
writable Doris table stays in place. The Worker compares its Parquet export to
the retained MySQL snapshot at the selected cut and copies the validated rows
once into a separate managed table. Readers see those rows together only after
the managed data pass a second comparison and Doris records the visibility
receipt. Later writes to the old Doris table stay there.

An operator exports the selected columns to one consolidated Parquet file.
Put it in a dedicated read-only mount on the configured BE and set that
directory as its `user_files_secure_path`. Use a separate writable directory
for the export operation. Keep only data from the same access domain in the
secure path. In the tested build, an authenticated account can use
`LOCAL()` directly in that path. For the Worker, grant
`SELECT_PRIV`, `LOAD_PRIV`, `CREATE_PRIV` and `SHOW_VIEW_PRIV` only on
the dedicated metadata and output databases. The Worker uses native partition
identity and the default system catalog read privileges. It needs no
access to the original table.

In the task wizard, select **Changes only** for Doris. Enter the Parquet file name and BE ID and choose one explicit table route. To configure the same profile through YAML, use the following destination options.

```yaml
syncMode: INCREMENTAL_ONLY
explicitTablesOnly: true
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: analytics_new
    targetTable: orders_live
doris:
  replicas: 1
  buckets: 1
  autoCreate: true
  secondaryIndexes: NONE
  parquetBaseline:
    file: retained.parquet
    backendId: 10002
```

Retain the exact read-only file at the configured backend while the initial
copy is pending. The Worker can resume a partially copied baseline after
restart and rejects changed file contents or a different cut. Once the
copy is visible, recovery uses the managed Doris table, native receipts and
original journal. At that point the operator can remove the seed file.
The supported comparison covers up to 4,096 rows, 1 MiB of canonical data,
eight Int64 or String columns, and one non-null Int64 primary key.
Multi-BE layouts and in-place takeover of a writable Doris table continue
to require their own qualification. [Doris native export](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/data-modification/load-and-export/OUTFILE/) · [Native fixture](../../tests/doris-parquet-baseline-native.py)

### Keep the original read name on Doris 4.1.3

An existing OLAP table can become a read-only entry point for a separate, fully verified Parquet baseline and its subsequent CDC. Use the same limits and exact Doris build as the baseline above. The RivoMesh target stays on its dedicated managed view throughout. This procedure covers standalone consumers that use explicit columns to read the original name. Plan dependent views, jobs, grants and write clients separately before scheduling it.

1. Choose a maintenance window and prevent other clients from reading or changing the original table or either cutover name until verification completes. Stop source changes at the agreed cut and wait for both datasets to reach it. Ensure pending independent writes, DDL and loads have finished. Compare the two datasets and record the matched cut, the original table's tablet IDs, the unused archive name and the full expected view definition in the change record.
2. Use a database operator who can rename the original table, create the forwarding view and select its managed source. With the original OLAP table and a vacant archive name, run the rename. With the original tablet IDs at the archive name and the original name vacant, create the view. Replace the example names and projection with the recorded values.

   ```sql
   SHOW TABLETS FROM warehouse.orders;
   ALTER TABLE warehouse.orders RENAME orders_retained;
   CREATE VIEW warehouse.orders AS SELECT id, note FROM synchronized.orders;
   SHOW CREATE VIEW warehouse.orders;
   ```

3. After an interrupted SQL session, inspect both names in `information_schema.tables`, the archived tablet IDs and any stored view definition. If the original table still has its recorded tablets and the archive name is vacant, resume at rename. If the archive has those tablets and the original name is vacant, resume at view creation. If the archive and the exact forwarding view already exist, verify the result before reopening access. Any other combination requires reconciliation while access stays paused. Keep the archived table and use the original RivoMesh checkpoint.
4. Verify the unchanged cut through the original name using the actual business reader. Confirm that grants give the reader access only to its intended objects, including checking archive access. Reopen queries, resume source changes and verify a subsequent CDC change through the original name.

The rename and view creation are separate commits with a read gap. Doris 4.1.3 restricts atomic table replacement to two OLAP tables. Use the maintenance controls above and keep business writes off the query name after cutover. [Doris table rename](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-RENAME/) · [Doris view creation](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/view/CREATE-VIEW/) · [Doris atomic table replacement](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-REPLACE/)

With the packaged app and the cached `apache/doris:all-in-one-4.1.3` image, run the focused acceptance fixture. It starts an isolated Doris instance, uses a prepared source journal, restarts Doris between the DDL steps and verifies two CDC deliveries through the original query name. [Native fixture](../../tests/doris-parquet-baseline-native.py)

```sh
python3 tests/doris-parquet-baseline-native.py --read-name-cutover \
  --artifact "$app" --javac "$JAVA_HOME/bin/javac" --java "$JAVA_HOME/bin/java" \
  --output target/doris-read-name/manifest.json
```

## Types and indexes

| Source normalized type | Doris storage |
|---|---|
| BOOLEAN / INT64 | BOOLEAN / BIGINT |
| UINT64 | LARGEINT, still checked against the source unsigned-64 range |
| DECIMAL | DECIMAL(P,S), configured range 1–76; decimal256 session enabled; MySQL 65-digit values tested |
| FLOAT32 / FLOAT64 | FLOAT / DOUBLE; nonfinite input rejected |
| STRING / JSON / DATE / TIME / DATETIME / TIMESTAMP | Lossless STRING text, not native JSONB/temporal semantics |
| BYTES / GEOMETRY | Base64 STRING, recoverable to original bytes |

Within the source adapter’s supported expression set, generated columns copy evaluated source values; target expressions are not recreated. NULL differs from missing fields and full images are required. `num_as_string=true` prevents intermediate JSON double conversion; source JSON travels inside a string, preserving its internal numbers.

Default `secondaryIndexes: INVERTED` converts plain BTREE/business UNIQUE/generic GSI metadata to nonunique per-column inverted indexes; composites can split. Business uniqueness, source ordering/collation, composite-prefix and global routing semantics are not preserved. Internal row identity is never downgraded. Expression/prefix/fulltext/spatial and unsupported types require a plan; `NONE` explicitly omits secondary indexes. `dorisIndexPlans` in check results records decisions/differences. Changing an initialized index/bucket/replica profile requires migration.

## Connections and permissions

`url` is the FE MySQL-protocol entry, usually 9030. `doris.loadUrl` is an HTTP origin, optionally a direct BE, usually 8040. FE 307/308 redirects require exact configured `redirectOrigins` (scheme/host/port), identical paths, no URL credentials/query, and no HTTPS downgrade. Every entry must belong to the same cluster; receipt checks do not replace correct network configuration.

Use separate username/password fields and environment references. Initial metadata identity checks use SHOW FRONTENDS/SHOW TABLETS, requiring a dedicated Doris ADMIN account; a least-privilege alternative is unfinished. Console roles are separate. Business readers should access views only. SQL/HTTP TLS still requires acceptance.

Default three replicas requires enough BEs. One-BE tests must explicitly select `replicas: 1`; the service never silently lowers redundancy. Replicas range 1–5; buckets default 4, range 1–64. Compose resource limits describe fixtures, not throughput standards.

The Web wizard exposes SQL/HTTP origins, redirect allowlist, replicas, buckets and index policy. Check before starting. Check reads source definitions and probes SQL features/HTTP health; it creates no tables and does not establish LOAD/DDL privileges.

SQL enforces finite connect/socket timeouts and disables Connector/J cancellation timers to avoid their disconnect-cleanup null pointer. Arbitrary programming errors are not reclassified as networking. HTTP has independent connect/read/request/response bounds and never silently retries an ambiguous PUT internally.

## Confirmation and failures

Loads require strict mode, zero filtering and exact input-row confirmation. Publish Timeout/running labels do not advance checkpoints. Each attempt uses a new load label: versioned rows/permanent destination receipts provide idempotency, not cancelled/expired labels. Success/finished labels still require native row key/version/tombstone/value verification; metadata content is also read back.

After confirming data, the service persists a target batch receipt, then Journal transport progress, then the subscription checkpoint. Ambiguous responses/crashes can replay. Destinations acknowledge independently: relational targets can progress through a Doris outage until journal quota imposes backpressure.

Restart checks native tablet identity, ownership, DDL, views and latest confirmed receipt. Initialized missing objects are not recreated empty at an old checkpoint. Restoring a coherent older nonempty FE+BE backup while keeping a newer journal is refused when the newest receipt is absent. Restore the right target or plan a rebuild. Coordinate data, metadata and journal backups; arbitrary per-table/incoherent rollback or external tampering requires reconciliation and is not comprehensively detected.

Pause reports `UNCONFIRMED_IN_FLIGHT_MATERIALIZATION`; already submitted requests cannot be retracted. Relational targets may report FENCED. This is not a Doris business cutover barrier. Deterministic data/schema/permission faults pause that subscription; after repair resume its error generation without skipping the original transaction.

## Migrate the Doris receipt table

New subscriptions use `rm_doris_` receipt tables. If a subscription reports `DORIS_RECEIPT_MIGRATION_REQUIRED`, stop the task and suspend automatic restart. Back up the task journal and the Doris metadata database. Review any existing queries or views that refer to the receipt table name. Run the migration with the original V1 configuration and a database account with rename privileges.

```sh
java -jar "$app" migrate-doris-receipts task.yml doris --confirm-offline
java -jar "$app" migrate-doris-receipts task.yml doris --confirm-offline --rollback "$checkpoint_sha256"
```

Migration checks the Worker lease, journal checkpoint, native receipt, and tablet identities before renaming the receipt table. Keep the `checkpointSha256`. A changed cut or table identity invalidates rollback. A retry after timeout rechecks the layout in the same maintenance window. If the subscription was paused, resume it with its current `errorGeneration` after migrating. Physical materialization tables have separate migration requirements. [Apache Doris table rename](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-RENAME/)

## FAQ

**Where are business UNIQUE/GSI constraints?** They become nonunique acceleration. Source enforcement and exclusive synchronization preserve caught-up data; external writes are unsupported. Doris internal UNIQUE KEY protects row identity, not business uniqueness.

**Why views and private tables?** They hide occurrence IDs, versions and tombstones while preserving public column order. Do not replace views with unrelated tables or treat private storage as identical source DDL.

**SQL connects but loading fails?** HTTP health does not test LOAD privilege, and SQL/HTTP are separate entries. Verify same-cluster origins, accounts, privileges and explicit FE redirect destinations.

**Does one SQL fault stop all targets?** Deterministic faults pause their target. Repair and use independent UI resume or `resume config.yml subscriptionId expectedErrorGeneration`; do not edit GTIDs/checkpoints.

**Can readers keep an existing nonempty table's name?** Yes, for the maintenance-window procedure above after a matching detached Parquet baseline. The original writable table is retained under its archive name and ongoing changes are read through the new forwarding view.

**Does retained space clean itself?** Source journals reclaim by independent ACK. Target receipts/tombstones/indexes are outside logical journal quota and need storage monitoring. Receipt compaction/retention, soak and hardware capacity reports remain unfinished.

## Primary references and limits

Design references: [Stream Load](https://doris.apache.org/docs/4.x/data-operate/import/import-way/stream-load-manual/), [Unique Key concurrency](https://doris.apache.org/docs/4.x/data-operate/update/unique-update-concurrent-control/), [JSON precision](https://doris.apache.org/docs/4.x/data-operate/import/file-format/json/), [tablet identity/privileges](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/data-and-status-management/SHOW-TABLET/), [official fixture image](https://doris.apache.org/community/developer-guide/all-in-one-image/). Product documentation is not project acceptance; see [validation](validation.md). Complete clusters/compute-storage separation, combined FE/BE faults, TLS, huge catalogs/transactions, adoption/repair/migration and capacity matrices remain pending.

## SQL modes and text validation

Catalog, receipt and row-verification values use binary server-prepared MySQL parameters. The adapter forces `useServerPrepStmts=true` and `emulateUnsupportedPstmts=false`; an unsupported protocol fails instead of silently reverting to literal interpolation. DDL comments contain safe internal identifiers only. Actual Doris4.1.3/Java8 EMPTY and `NO_BACKSLASH_ESCAPES` profiles passed quoted/backslash names, Unicode/emoji text, snapshot, CDC and session reconstruction. Malformed UTF-16 fails deterministically with `DORIS_TEXT_ENCODING_INVALID`, rather than retrying invalid text indefinitely; see [additional evidence](../verification/README.md).

Sources: [Doris prepared statements](https://doris.apache.org/docs/4.x/key-features/prepared-statement/), [string literals](https://doris.apache.org/docs/3.x/sql-manual/basic-element/literal/string-literal/).

After the binding change, current release9a087 also passed an actual MySQL8.4.13→PostgreSQL17.12+Doris4.1.3 pipeline with outage catch-up, worker kill, SQL repair/retry and missing-view isolation. The native mode/old-backup case used11667063; all14Doris adapter classes match9a byte-for-byte. See [additional evidence](../verification/README.md) for artifact and scope distinctions.

## Java 21 outage and receipt verification

The ARM64 fixture uses MySQL 8.4.13, PostgreSQL 17.12 and the single-container Doris 4.1.3 image. During the Doris outage, PostgreSQL advances while Doris retains its acknowledgement and exact receipt. The original receipt and its successors remain readable on the same Doris metadata tablets after the target and Worker restart. After a PostgreSQL constraint violation, replay to that subscription leaves the Doris receipt unchanged. The fixture also verifies that a lost Doris view pauses that subscription and marks its pause fence as unconfirmed.

Run `RIVOMESH_TEST_PREBUILT=1 bash tests/doris-pipeline-run.sh` after building the Java 21 release JAR and test classes. The fixture uses disposable databases and the same Doris volumes across its stop and start. Its single FE and BE cover connector behavior, with multi-node failover outside this profile. [Apache Doris all-in-one test image](https://doris.apache.org/community/developer-guide/all-in-one-image/) · [Verification record](../verification/README.md)

### Three BE replicas

The Doris 4.1.3 fixture has one FE, three BE processes with separate persistent data volumes and `doris.replicas: 3`. Two surviving BEs can acknowledge new batches. One surviving BE retains the last published receipt and Doris pauses with `DORIS_LOAD_REJECTED`. PostgreSQL delivery continues. After an original BE rejoins, resume the Doris subscription in the console or pass its current error generation to the documented `resume` command. The pending WAL transaction catches up from the old receipt without skipping data. On full recovery, all three original copies of each tablet reach the same version.

Keep each BE's storage and registered address together. The fixture uses a fixed writer BE and tests failure of the other BEs. A further native check kills the single FE, confirms that the SQL sibling progresses, and starts a new FE container on the original metadata volume and address. The same Worker verifies the prior receipts and catches up automatically. A separate three-FE, three-BE fixture verifies native FE election and load coordinator replacement. The fixture switches its stable SQL entry to the elected FE and its stable Stream Load entry to an available BE. Rivomesh reconnects and recovers the retained transaction from its original receipt. The external route is part of deployment configuration. Production TLS, cross-host storage and capacity need deployment verification. [FE and load routing evidence](../verification/README.md#doris-fe-election-and-load-coordinator-replacement) [FE replacement evidence](../verification/README.md#doris-fe-replacement-on-original-metadata) [Doris majority writes](https://doris.apache.org/docs/4.x/data-operate/import/load-best-practices/load-high-availability/) · [Native verification](../verification/README.md#doris-three-backend-majority-and-original-replica-recovery)

### Stream Load HTTPS entry

Doris 4.1.3 accepts the tested Stream Load requests through a TLS-terminating Apache APISIX 3.19.0 entry. Set `doris.loadUrl` to that HTTPS origin and install the issuing CA in the Controller and Worker trust stores. The native fixture verifies CA and hostname refusal before creating destination tables, successful HTTPS loads during snapshot and CDC, and the original WAL slot and snapshots after a Worker restart. The tested connection covers Worker to gateway. The gateway-to-BE link uses a private HTTP route, and the FE SQL and cluster-internal links require their own TLS validation. [Native fixture](../verification/README.md#doris-stream-load-through-a-tls-gateway).

# Gauss index conversion, correctness, and application takeover

Updated: 2026-11-14. 中文：[Gauss 索引策略](../zh-CN/gaussdb-index-policy.md). See [requirements and decisions](requirements-and-decisions.md) for scope and open questions.

Rivomesh creates ordinary secondary indexes and can downgrade business UNIQUE to an ordinary index. `IndexPolicy` produces explicit actions and `JdbcSink` executes supported indexes on new tables. Expressions/prefixes/descending/special methods and existing UNIQUE/GSI require separate plans, never blind DROP. Business GSI model entries may become ordinary indexes; identity GSIs are not downgraded. Commercial distributed GaussDB still needs hardware acceptance. See the [manual](pipeline.md).

## Accepted synchronization policy

MySQL is authoritative. Only the synchronization service writes to targets during synchronization; applications may read them. Validate data and restore required constraints before application writes take over. For newly created Gauss business tables:

| Source object / target requirement | Synchronization policy |
|---|---|
| MySQL PRIMARY KEY | Preserve stable row identity and uniqueness; never downgrade to an ordinary index |
| Business secondary UNIQUE(email) or composite UNIQUE | Create a nonunique ordinary index with corresponding columns/order; preserve compatible column definitions and NOT NULL |
| Ordinary secondary index | Create an ordinary index supported by the target |
| GSI contemplated for secondary uniqueness or query acceleration | Use an ordinary secondary index, without global routing/uniqueness guarantees |
| Unique structure required for PK, row identity, or internal correctness | Excluded from relaxation; choose compatible distribution/constraints or fail preflight |
| Metadata transaction deduplication, owner/lease, and checkpoint uniqueness | Preserve; business-index relaxation does not apply |
| Existing target UNIQUE, GSI, FK dependencies, etc. | Inspect dependencies and produce a difference/migration plan; do not automatically DROP or weaken |

An ordinary index cannot replace a PK. Replacing a global UNIQUE with `UNIQUE(email, distribution_key)` is not equivalent: it allows duplicate email across distribution keys and still enforces a constraint that may be unnecessary during synchronization.

This topic covers openGauss/distributed GaussDB. Other adapters may also relax incompatible business secondary UNIQUE constraints under declared policies. Preserve PK/candidate identity and internal correctness; analytical Unique Key/materialization identity is not an optional secondary constraint. See [platform design](platform-design.md).

## Review the index plan before starting

Use `product: OPENGAUSS` for a new openGauss destination. Use `product: GAUSSDB` for Huawei GaussDB. The JDBC profile admits writes on the verified standalone B-mode build 507.0.T1 abb74b87 and reads the commercial distributed catalog. An existing `GAUSS` definition verifies the actual engine and the original receipt before resuming. In the qualified standalone compatibility profile, new tasks use `rm_sink_job`, `rm_sink_table` and `_rivomesh_owner`. Retain the original business and management schemas and journal for an existing task. For a rebuild, give the new task a separate namespace and reconcile the source cut. Commercial distributed GaussDB writes and journal migration require qualification on the actual topology.

In the console, run **Check connections & objects**, then expand **Check results and operation details** for that operation. The CLI `check` command returns the same `gaussIndexReview` section. It reads MySQL and PostgreSQL source index metadata for mapped Gauss targets. Oracle source discovery reports `SOURCE_INDEX_METADATA_UNAVAILABLE` for secondary indexes.

| Action | Expected outcome |
|---|---|
| `CREATE` | The sink plans an ordinary index with the indicated columns and uniqueness. |
| `DOWNGRADE_UNIQUE` | The sink plans a nonunique ordinary index for a business UNIQUE. Restore any required constraint before application writes. |
| `REPLACE_GSI` | The sink plans a nonunique ordinary index for a modeled business GSI. Global routing and uniqueness are lost. MySQL discovery does not report native Gauss GSI definitions. |
| `REQUIRES_PLAN` | Resolve the reported index requirement before starting. `GLOBAL_IDENTITY_REQUIRES_DISTRIBUTION_PLAN` calls for a distribution plan that preserves row identity. Expressions, prefixes, descending columns and other unsupported definitions have a separate reason. |

The counts cover all discovered index decisions across Gauss mappings, so the same source object may count once per target. `distributionPlanRequired` is part of `requiresPlan`. Ordinary primary keys are created separately and excluded from this review. Details place blockers first and allow up to 24 entries and 8 KiB of compact UTF-8 JSON for each of the blocker and planned groups. `omittedEntries` counts details outside this limit. Details contain identifiers, actions, reasons and planned index properties. Source expressions, SQL and connection credentials are excluded.

A successful connection check can still report `REQUIRES_PLAN`. The live writer recalculates the same policy at startup and stops before business DDL for a blocked index. This check does not execute DDL, inspect existing target indexes or confirm distribution capabilities. Validate openGauss catalog and writer behavior separately. For commercial distributed GaussDB, perform the multi-CN/DN acceptance below on the exact build, compatibility mode, GTM mode and JDBC driver you will deploy.

### Reproduce the openGauss catalog check

The disposable fixture compares the `check` plan to the physical openGauss indexes, including names, column order and uniqueness. It checks that `UNIQUE(email)` becomes an ordinary index on the target while MySQL enforces the original constraint. It verifies the composite business primary key, the native receipt keys and recovery from the same target data and journal. Use the sync Worker as the only writer of the selected target tables until the required constraints have been restored. [openGauss PG_INDEX](https://docs.opengauss.org/en/docs/latest/database_reference/pg_index.html)

The native run used MySQL 8.4.13, openGauss 7.0.0-RC3 build `f08516a2` in compatibility mode A on ARM64, and Temurin 21 with bundled Gauss JDBC. The target restart and Worker restart retained the original snapshot, receipt and all five index OIDs. The next source transaction advanced the native checkpoint by one. The separate prefix-index case returned `REQUIRES_PLAN` and the writer stopped before creating the mapped schema.

```bash
python3 tests/opengauss-index-native.py --artifact /path/to/rivomesh.jar \
  --gauss-image opengauss/opengauss-server:latest --gauss-version 7.0.0-RC3 \
  --output target/opengauss-index-native
```

The fixture uses local Docker images and records their IDs, the database versions and the bundled JDBC driver. Commercial distributed GaussDB and physical GSI require separate acceptance.

An additional PostgreSQL 17.12 source fixture uses openGauss 7.0.0-RC3 with `DBCOMPATIBILITY 'PG'`. It verifies ordinary secondary indexes, business UNIQUE downgrade and retained primary keys. The original slot and snapshots survive Worker SIGKILL. The pending empty-string update stays non-NULL. [Native verification](../verification/README.md#postgresql-to-opengauss-pg-compatibility-mode)

Native openGauss 7.0.0-RC3 checks in PG and A modes verify the projected column privileges and distinguish business writes, snapshot load and receipt row locks. Row security and other compatibility modes require their own qualification. [Native fixture](../../tests/gauss/permission-review-native.py)

The same source fixture passes mode C with bounded nonempty values, two mapped schemas, ordinary indexes and the original logical slot after restart. [Native verification](../verification/README.md#postgresql-to-opengauss-c-compatibility-mode)

The PostgreSQL 17.12 fixture also passes with openGauss 7.0.0-RC3 B mode in a UTF-8 database. It verifies exact JSONB integers, binary and decimal values, native index column order, primary keys and original-slot restart. Adding an unreviewed target UNIQUE stops the B-mode subscription at the original receipt while the PostgreSQL sibling continues. [Native verification](../verification/README.md#postgresql-to-opengauss-b-compatibility-mode)

For B mode, configure a dedicated writer role. Read its effective `dolphin.sql_mode` settings, keep the existing values and append `ansi_quotes,pipes_as_concat`. Set `dolphin.b_compatibility_mode` to `off` for that role and reconnect. The fixture uses this combination for quoted identifiers and existing expression semantics. Apply changes only to the dedicated role. [Dolphin session settings](https://docs.opengauss.org/en/docs/latest/extension_reference/dolphin_guc_parameters.html)

## What UNIQUE(email) means

Example source definition:

```sql
-- MySQL
CREATE TABLE customer (
    id BIGINT NOT NULL,
    email VARCHAR(64),
    PRIMARY KEY (id),
    UNIQUE KEY uk_customer_email (email)
);
```

Logical target example, not current generated output or a universal version-independent script:

```sql
-- Select actual types/lengths, distribution and index methods per target.
CREATE TABLE app.customer (
    id BIGINT NOT NULL,
    email VARCHAR(256),
    PRIMARY KEY (id)
);
CREATE INDEX ix_customer_email ON app.customer (email);
-- Distributed GaussDB also needs a compatible distribution plan, e.g. HASH(id).
-- Length follows the project's current UTF-8 byte expansion policy;
-- actual target versions still require validation.
```

Omitting target UNIQUE does not itself create duplicates. Final correctness depends on complete replication. At the same fully applied source transaction boundary, each source PK should correspond to the same target row if:

1. Every source transaction is logged and captured completely, with FULL row images, correct ordering, and correct routing.
2. PK mapping is one-to-one; target PK comparisons do not merge distinct source keys.
3. Snapshot/CDC handoff has no gaps, and durable GTID/checkpoints plus idempotent application handle redelivery.
4. Business changes and apply checkpoints commit atomically; retries never skip failed transactions; stale owners are fenced.
5. No external writes, trigger side effects, lossy conversions, or accidental merging of source tables occur.

Under these conditions, the source enforces email uniqueness and the target reproduces its rows. **The target ordinary index no longer enforces email uniqueness.** Retry idempotency relies on PKs and transaction checkpoints, not the email index. Removing UNIQUE is not a recovery mechanism.

Preserve multiple NULLs allowed by the source; `GROUP BY email HAVING COUNT(*) > 1` alone is not a valid constraint check. Case, collation, trailing spaces, empty-string/NULL behavior, and type conversion can change equality semantics. Source uniqueness does not guarantee that a future target UNIQUE constraint will build successfully.

## Temporary duplicates during snapshot

The current snapshot uses online chunks followed by log replay, not one database-wide point-in-time snapshot. For example, the scanner reads `id=1,email=a`; a source transaction changes it to b and inserts `id=2,email=a`; the scanner then reads id=2. Before catch-up, the target may contain two distinct PKs with email=a even though every committed source state was valid.

Temporary secondary-key duplicates are not duplicate PK rows and must not cause data to be discarded. Complete ordered replay must restore the source state at the declared boundary. Snapshot/early catch-up output is not promised to be consistent; consumers requiring consistency wait for an agreed barrier and read protocol.

Ordinary secondary indexes permit these intermediate states, which fits the current scan method. Preserving selected target UNIQUE constraints in a future design would require revisiting snapshot/replay semantics and constraint timing, not merely adding UNIQUE to generated DDL.

## Can GSI become an ordinary index?

Yes, an ordinary index can be selected during **new-table index planning** to retain a basic access path on corresponding columns. This is a replacement with changed capabilities, not a lossless native conversion. MySQL has no Gauss GSI; keyword substitution in source DDL cannot implement it.

Huawei documents GSI distribution independent of the base table. Its example contrasts an ordinary index visiting all DNs with GSI routing a qualifying lookup to one DN. This design therefore accepts possible extra cross-node query work and promises no equivalent performance. Verify exact version capabilities. [CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-0546.html), [official query-plan example](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-1729.html).

Design consequences:

- Ordinary indexes provide neither cross-DN global uniqueness nor GSI's separate distribution/covering design; changing an index does not redistribute its base table.
- Retaining indexed columns does not preserve query plans, covering behavior, or JOIN performance. Validate representative queries with `EXPLAIN`.
- A global structure required to enforce PK identity cannot be relaxed. Prefer distribution compatible with the PK. Stop before table creation when correctness cannot be preserved.
- An explicitly global primary index or a GSI on the exact primary or candidate identity columns requires a distribution plan, even when the columns are reordered. A business GSI with additional columns can still become an ordinary index. A plain UNIQUE on exactly the declared identity columns retains uniqueness.
- Existing GSI may support constraints or other dependencies. Migration must inspect ownership, dependencies, validity, and rollback paths before removal.

Partition GLOBAL/LOCAL indexes describe partition coverage and must not be confused with distributed GSI. openGauss partition-index syntax is not evidence of GaussDB GSI capability. [openGauss index documentation](https://docs.opengauss.org/zh/docs/latest/database_administration_guide/creating_and_managing_indexes.html).

Huawei documents GSI restrictions separately for each release and compatibility mode. The distributed 8.x SQL reference limits GSI creation to GTM-lite and restricts updates to the GSI distribution key. The distributed 10.x M-mode guide documents its own UPDATE and MERGE restrictions. Record the actual server release, compatibility mode and GTM mode before choosing an index plan. [Distributed 8.x CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0546.html) · [Distributed 10.x M-mode CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/en-us/distributed-m-comp-devg-v10-gaussdb/gaussdb-21-0062.html)

## Distributed business and metadata tables

Relaxing business secondary constraints does not remove restrictions involving PKs, distribution/partition columns, or types. Distribution planning must be deterministic, explainable, and overridable, with an explicit write strategy for PK/distribution-key changes.

Metadata requires its own design: deduplication keys, task IDs, stream ordering, and lease operations must satisfy distributed constraints, while business changes and local target checkpoints remain atomic. Do not delete `UNIQUE(job_id, transaction_key)` to avoid GSI, or infer source ordering from independent CN-generated IDs. The current metadata layout has not been validated on commercial distributed GaussDB and is not a deployment template for it.

## Planning and resumable execution

Implementation requires these steps, not merely removing a UNIQUE keyword:

1. Discover source index metadata: PK/secondary classification, column order, prefix lengths, expressions, sort direction, visibility, and method. Persist a versioned conversion manifest.
2. Generate executable DDL and capability differences for the target product/version/mode, distribution/partitioning, and types. Deduplicate equivalent target indexes; use stable digests when shortening names.
3. Create columns and PKs before snapshot; persist definitions, policy, and fingerprints. Correct row identity comes first.
4. Prefer ordinary business secondary-index creation after initial catch-up, with bounded concurrency. CDC progress and index readiness are separate: streaming does not imply every index is READY.
5. Persist planned/started/succeeded/failed states and definition digests per target/table/index. After restart, inspect catalog definitions and validity before proceeding. Adapter-specific recovery must cover nontransactional DDL and invalid indexes left by online builds.
6. A matching name with a different definition is not success. Retain diagnostics and retry the object without resetting snapshot cursors or skipping business transactions. Pause a target if DDL failure compromises safe writes; a missing acceleration-only index may instead leave CDC running with a failed index phase.

Report prefix, expression, FULLTEXT, SPATIAL, invisible, oversized, and unsupported-collation indexes individually. Initially automate only ordinary column-based B-tree-like indexes; explicitly list other objects as unsupported/manual work rather than claiming complete index synchronization. Do not silently expand a prefix index to the full column, which may exceed limits or change plans.

## Application takeover

This is a planned operating procedure, not an existing automated command. Validate each target independently; simultaneous takeover of every target is unnecessary:

1. Freeze relevant source business writes and DDL; record a final source GTID barrier and eliminate dual-write entry points.
2. Wait for the target to apply through that barrier with no failed transactions, missing logs, or unfinished snapshot. Use proven target application progress, not shared capture GTID alone.
3. At the same frozen boundary, compare row counts, PK sets, chunk digests/required row values, and semantics for restored constraints. Retain original UNIQUE definitions in the conversion manifest.
4. Validate duplicates, NULLs, lengths, and dependencies using actual target equality rules; build required UNIQUE/FK constraints. If distributed constraints need GSI or redistribution, plan and validate that separately. Ordinary indexes during synchronization do not justify omitting constraints permanently after takeover.
5. Once all required constraints are valid and checks pass, stop or fence synchronization writes to that target, then permit application writes. Failure blocks takeover; repair and retry without deleting conflicting rows to force success.

After application writes begin, the original one-way sync service cannot safely overwrite that target without coordination. Failback or bidirectional replication requires a separate design; GTID retention does not provide it. Other mirror targets may retain their own subscriptions, but after business moves to the new database the original MySQL source does not automatically receive those new writes.

## FAQ

**Will retries insert extra rows after downgrading UNIQUE?** For keyed tables, primary keys and transaction checkpoints govern replay. For a keyless table, Rivomesh tracks counts of equal source rows and assigns a stable internal row identity to each occurrence. The openGauss 7.0.0-RC3 fixture preserves duplicate JSON rows, updates one occurrence and replays a pending delete after Worker restart.

**Are repeated email values always errors?** No. Distinguish NULLs, comparison differences, and pre-catch-up mixed scan states. Judge against source definitions at a declared boundary; do not automatically delete rows.

**Are ordinary indexes always faster than GSI?** No. They may reduce write maintenance but increase the DNs visited by queries. Measure actual workloads.

**Will existing target UNIQUE indexes change automatically?** No. Current code does not do this; the design first produces an object/dependency migration plan. Constraint-owned indexes are not standalone objects to DROP blindly.

**Does an interrupted index build restart the snapshot?** The design retains data checkpoints and resumes index work after catalog inspection. Implementation and fault validation remain pending.

**Is constraint restoration guaranteed to succeed?** No. Actual validation and constraint creation gate takeover. Incompatible distribution/constraints or inconsistent data must block it.

## Local simulation based on Huawei's documentation

Use an isolated GaussDB Developer Edition installation for native SQL and the actual Rivomesh JDBC driver. The developer edition is standalone. Its two local TCP relays model two configured CN addresses and share one backend. The endpoint test uses the deployed driver's ordered host list. Repeat with the exact driver and `autoBalance` settings on a distributed instance when that environment is available. [Huawei Developer Edition](https://www.huaweicloud.com/intl/zh-cn/product/gaussdb/download.html) · [Huawei distributed JDBC parameters](https://support.huaweicloud.com/intl/en-us/distributed-devg-v10-gaussdb/gaussdb-12-0086.html)

To run the native fixture, use a locally available developer image configured for a disposable database. The entrypoint reads a fresh password file at `/run/secrets/db-password`, stores data at `/data`, and makes the local `omm` account and `/opt/gauss/bin/gsql` available. The fixture creates its own writer and B-mode database. It publishes only loopback ports and removes its named volume at completion. Obtain the developer binaries separately under Huawei's terms. [Huawei Developer Edition terms](https://www.huaweicloud.com/intl/zh-cn/declaration/gaussdb-developer.html)

```sh
python3 tests/opengauss-index-native.py --artifact ./rivomesh.jar \
  --gauss-image "$GAUSS_DEVELOPER_IMAGE" --huawei-developer \
  --output target/gauss-simulation/native
```

Huawei GaussDB Developer Edition 507.0.T1 in mode B passes twelve native checks. It creates schemas and recognizes local UB-tree indexes. Target restart and loss of one of two TCP endpoints preserve the original cut. The modeled business GSI creates an ordinary native index. Both modeled identity GSIs stop before business DDL. [Verification record](../verification/README.md#huawei-developer-edition-native-recovery-and-modeled-gsi)

The developer edition then passed 13 native checks, including joint commit and rollback of business rows and receipts through separate JDBC connections. The distribution model also verifies a committed and rolled-back email change with the original composite key. The ordinary index accepts an unmanaged duplicate email in a transaction that the fixture rolls back. [Additional verification](../verification/README.md#gaussdb-native-receipt-atomicity-and-distribution-model-updates)

Run the distribution model on a disposable PostgreSQL container. It models a base table distributed by tenant, an ordinary index on email and an independently distributed email lookup. The lookup table only exists in the fixture. Rivomesh does not create a lookup table in deployed targets.

```sh
python3 tests/gauss-distribution-model.py --output target/gauss-simulation/distribution.json
```

The local PostgreSQL 17.12 run placed 34 rows across two hash partitions and preserved the composite primary key. A unique index on email without the distribution column failed with `0A000`. The ordinary email index was valid and nonunique. Probing it visited both partitions. A tenant-key lookup and an independently partitioned email lookup each visited one. The JSON report includes the native query plans and the rows returned. Commercial DN routing, global index maintenance, CN catalog discovery, GTM, and clustered storage recovery require a distributed instance. [Huawei distributed table design](https://support.huaweicloud.com/bestpractice-gaussdb/gaussdb-22-0158.html) · [Huawei GSI execution plans](https://support.huaweicloud.com/intl/zh-cn/distributed-tngg-v10-gaussdb/gaussdb-24-0125.html)


### Review an existing distributed destination

With the Huawei JDBC driver available, run the read-only review for an explicit `GAUSSDB` destination in a MySQL or PostgreSQL task.

```sh
java -cp "$app" io.github.rivomesh.GaussDistributionReview task.yml gaussdb
```

The tool verifies the Huawei coordinator identity and inspects the installed tables resolved by the task's routing rules. It reports HASH distribution columns, coverage by the source row identity, planned index downgrades, observed ordinary and global indexes, index validity and updates that would assign distribution columns. The PostgreSQL 17.12 model used a simulated Huawei catalog and real partition plans. It visited two partitions for an email lookup and one for a tenant lookup. The real openGauss negative check refused the distributed profile before connecting to the source. Write admission remains `GAUSSDB_TARGET_WRITE_UNQUALIFIED`. Native GSI maintenance and recovery require the installed commercial CN/DN topology. [Repeatable model](../../tests/gauss/distributed-catalog-model.py) · [Huawei distribution catalog](https://support.huaweicloud.com/eu/distributed-devg-v3-gaussdb/gaussdb-12-0886.html) · [Huawei index catalog](https://support.huaweicloud.com/eu/distributed-devg-v8-gaussdb/gaussdb-12-0944.html)

Open **Distributed GaussDB destination catalog** in the flow’s **Synchronization mapping preview** or **Check**. The report distinguishes an unavailable coordinator, an engine mismatch and an inaccessible catalog. For visible tables it shows installed distribution columns and index status, schema creation grants and effective writes for the projected columns. The management schema has a separate result. Receipt qualification remains pending on a distributed deployment. The CLI’s `check` command prints the same report and exits nonzero while the write gate is active. Checks leave source logs and target objects intact.

The local PostgreSQL 17.12 model exercises effective column grants, row policies, catalog access denial and actual partition plans. An immediate model process restart rolls back both the uncommitted row and its receipt. Retry commits both. openGauss has separate native acceptance. Production distributed GaussDB writes require transaction, global index and recovery qualification on the installed CN/DN topology. [Huawei privilege query functions](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-2653.html)

### Rehearse adoption and recovery of existing business tables

Run the fixture with PostgreSQL 17.12 and JDK 21. Set `pg_bin` to the directory containing `postgres`, `initdb`, and `pg_ctl`. The fixture uses two loopback endpoints, one PostgreSQL server, and two real hash partitions sharing one WAL to model coordinator addresses and row placement. It removes the temporary server data and credentials. The JSON report includes the artifact digest, the two TCP failure points, the original snapshot IDs, and the acknowledgment after restarting. [Repeatable fixture](../../tests/gauss/distributed-baseline-model.py)

```sh
python3 tests/gauss/distributed-baseline-model.py \
  --artifact "$app" --pg-bin "$pg_bin" --psql "$psql" --java "$JAVA_HOME/bin/java" \
  --output target/gauss-simulation/existing-baseline.json
```

The business table models `PRIMARY KEY (tenant_id, order_id) DISTRIBUTE BY HASH (tenant_id)`. Job and snapshot receipts use `pipeline_id`, and ownership uses `table_name`. Each key is part of its table's primary key. Use `READ COMMITTED` and acquire locks on the control and selected business tables in a fixed order before comparing the source snapshot. `LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE NOWAIT` fails on contention and needs the documented table-level `UPDATE` and/or `DELETE` privilege. The distributed reference describes `SERIALIZABLE` as equivalent to `REPEATABLE READ`. [CREATE TABLE syntax](https://support.huaweicloud.com/eu/distributed-devg-v8-gaussdb/gaussdb-12-0567.html) · [Lock syntax and permissions](https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-0353.html) · [Transaction isolation](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0806.html)

The rehearsal covers an insert into an empty table, direct writes to a child partition, equal-count content mismatch rolling back every ownership and snapshot receipt, and rejection of a read-only recovery endpoint. The relay drops one `COMMIT` request and a separate server acknowledgment after commit. Reacquire the locks and verify the partition layout on reconnect. An exact prior receipt permits retry. An exact new receipt permits acknowledgment. Missing partitions, missing receipt rows or relations, ownership by another task, and transaction digest changes require operator review. After restarting the crashed PostgreSQL process, the original snapshot IDs, partition layout, and receipt digest persist at acknowledgment 2.

For commercial acceptance, repeat the scenarios on at least two actual CNs and two actual DNs using the deployed driver. Record the build, compatibility mode, GTM mode, relevant settings, cross-CN lock enforcement, atomicity of business and receipt writes during DN failover, and the original cut after node recovery. For GTM-Free, check `enable_twophase_commit` and verify the documented cleanup and wait timeouts for the deployed build. Use ordinary transactions and exact receipts for outcome resolution. Customer-issued `PREPARE TRANSACTION` does not provide application-managed global transactions on distributed GaussDB. Huawei's developer package provides a standalone service. Production writes remain blocked by `GAUSSDB_TARGET_WRITE_UNQUALIFIED`. [Cluster transactions](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0806.html) · [Transaction monitoring](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0813.html) · [PREPARE TRANSACTION limits](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0362.html) · [Developer Edition terms](https://www.huaweicloud.com/declaration/gaussdb-developer.html)

## Acceptance checklist

- Single/composite UNIQUE becomes nonunique with traceable ordering, nullability, and conversion manifests; PK/internal uniqueness remains intact.
- Temporary email duplicates during online scans converge to the frozen source boundary; updates, deletes, PK changes, and transaction redelivery preserve rows.
- Validate independently lagging targets; index failure on one target must not corrupt another target's state.
- Test process death around index DDL, connection loss, uncertain responses, definition conflicts, invalid indexes, and stale owners.
- Use real multi-CN/DN GaussDB to validate distribution compatibility, global row identity, transaction ordering, and ordinary-index plans; validate openGauss separately.
- Before takeover, validate collations, empty strings/NULLs, target uniqueness, and the frozen barrier. Deliberate conflicts must block switching without discarding data.

For commercial acceptance, record the distributed GaussDB build, compatibility mode, GTM mode, CN/DN topology and JDBC driver. In a disposable database, run the real sink against a plain business `UNIQUE(email)`, a modeled business GSI, a GSI on reordered composite identity columns and an explicitly global primary index. Use JDBC catalog metadata to verify that both business plans create nonunique ordinary indexes with the planned names and column order. Verify that both identity GSI cases stop before table creation. Capture `EXPLAIN` for representative lookups on the declared distribution. Then disconnect and replay, and check primary-key enforcement and the sink checkpoint together. [GaussDB CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-0546.html) · [GaussDB GSI query-plan example](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-1729.html)

The [verification record](../verification/README.md#local-gaussdb-distribution-model) lists the local evidence. Use the commercial checklist for production qualification.


Doris business UNIQUE/GSI conversion uses nonunique inverted indexes; its internal UNIQUE KEY protects source row identity only. This is not GaussDB B-tree equivalence and does not preserve business uniqueness, collation or global routing. See the [Doris handbook](doris.md).

The wizard previews index conversions against the effective table route. For a PostgreSQL source, select **Capture PostgreSQL secondary indexes for target review**. Distributed GaussDB plans use the source catalog. Qualify distribution keys, global indexes and receipts on the destination.

## GaussDB character types in PostgreSQL

| GaussDB declaration | PostgreSQL declaration | GaussDB default length unit | PostgreSQL length unit |
|---|---|---|---|
| `VARCHAR(n)` | `VARCHAR(n)` | Bytes | Characters |
| `VARCHAR2(n)` | `VARCHAR(n)` | Bytes, as an alias of `VARCHAR` | Characters |
| `NVARCHAR2(n)` | `VARCHAR(n)` | Characters | Characters |
| `CLOB` | `TEXT` | Large text | No declared length |

The PostgreSQL catalog view and snapshot-created tables preserve `n`. For byte-limited GaussDB columns, the catalog displays the difference in length semantics. A source `VARCHAR(8)` holds two three-byte Han characters in UTF-8, while the destination `VARCHAR(8)` can hold eight. GaussDB accepts explicit units in supported compatibility modes. Rivomesh uses the declaration reported by the catalog. [Huawei character types](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0008.html) · [Huawei migration mapping](https://support.huaweicloud.com/productdesc-drs/drs_01_0365.html) · [PostgreSQL character types](https://www.postgresql.org/docs/17/datatype-character.html)

# DM destination and FAQ

中文：[达梦](../zh-CN/dm.md). Example: [dm-v1.yml](../../config/dm-v1.yml).

## Scope and instance requirements

`product: DM` is wired into The task configuration, CLI, bilingual wizard, independent transactional destinations and type plans. Availability remains **EXPERIMENTAL**. The first DM8.1.4.80 ARM64/vendor Java8 JDBC8.1.3.140 native transaction and actual MySQL8.4.13+PostgreSQL17.12 snapshot/CDC/outage/catchup/worker-kill/separate-SQL-repair/missing-table isolation profile passed; see [evidence](../verification/README.md). Empty-layout guards, text-key case/trailing spaces and four-byte Unicode also passed. PostgreSQL-protocol results do not prove DM support.

Use `dm.jdbc.driver.DmDriver`, `jdbc:dm://host:5236`, and pinned Maven Central `com.dameng:DmJdbcDriver18:8.1.3.140`. The vendor POM declares Apache-2.0; full distribution license/NOTICE review remains pending. Database installation packages/licenses are not distributed with Rivomesh.

The first profile requires COMPATIBLE_MODE=0, UNICODE_FLAG=1(UTF8), CASE_SENSITIVE=1, BLANK_PAD_MODE=1, NORMAL/PRIMARY and OPEN instance state, and IMMEDIATE/BATCH,WAIT COMMIT_WRITE. Each physical connection verifies vendor/version, instance role and these conditions, sets session UTC and checks empty strings remain distinct from NULL. It never changes global parameters or promotes a replica. WAIT is local log-flush durability, not a substitute for storage, replication or fencing policy.

Encoding/blank-padding are initialization choices. They protect quoted identifiers, VARCHAR primary keys and trailing-space identities from merging. Other mode/parameter combinations need separate adaptation. Have the DBA assess existing instances and migration/provisioning; do not disguise them as PostgreSQL or reset checkpoints to bypass checks.

## Configuration and operation

Provision the instance and account first. The destination needs mapped-schema/table/index creation, business/checkpoint read/write and directory/instance/parameter read permissions. Apply least privilege in production rather than copying fixture SYSDBA. A successful connection check does not prove every DDL/DML privilege.

Each MySQL database maps explicitly to a DM schema; PostgreSQL, messaging and other targets may run independently in the same pipeline. Source GTID/ROW/FULL requirements are in the [handbook](pipeline.md). Use `MYSQL_PASSWORD`/`DM_PASSWORD` environment references or protected configuration.

```bash
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar check config/dm-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar run config/dm-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar status config/dm-v1.yml
```

`check` returns `dmStoragePlans`. JSON and precision>38decimals require `dm.acknowledgeTextConversions: true`; the wizard explains and requires this acknowledgement. Advanced configurations containing only native types may keep the default false. Acknowledgement does not change layout identity or permit pretending an existing layout is another type.

Linux, Docker, Helm and native Kubernetes share the task document. The manifests expect an existing DM instance.

As a source, select DM and its database and schemas from the saved source connection. Set every destination to Snapshot only. YAML uses `source.type: DM`, `source.jdbc.url`, `source.database`, `databases` for the schema list and `targets[].syncMode: SNAPSHOT_ONLY`. The native JDBC reader takes a consistent snapshot per table. DM source change capture is pending.

For an external journal, select DM in Targets and Log and bind a saved destination-role connection. Set `journal.mode: EXTERNAL`, `journal.product: DM` and a dedicated `journal.namespace`. The journal account needs native profile metadata access and permission to create and read/write its journal tables. A DBA can prepare the journal schema. Native DM 8.1.4.80 testing covered large Unicode payloads, MySQL change delivery and Worker restart using the original DM journal.

## Adopt existing tables for changes-only delivery

The MySQL 8.4.13 to Dameng 8.1.4.80 baseline profile uses one open instance. Select **Changes only** or set `syncMode: INCREMENTAL_ONLY`. Keep MPP, DPC and row-level security disabled for this profile. Pre-provision the business, receipt and ownership tables with compatible columns and primary keys. Foreign keys, triggers, additional uniqueness and partitioned tables require separate review.

The verified job account used `CREATE SESSION`, `CREATE TABLE` and `VTI`, with the business and management schemas authorized to that account. Grant explicit access to pre-provisioned business and receipt objects and reads on `SYS.DBA_TABLES`, `SYS.DBA_TAB_COLS`, `SYS.DBA_CONSTRAINTS`, `SYS.DBA_INDEXES` and `SYS.DBA_TRIGGERS`. The preflight queries `SYS.V$LICENSE`, `SYS.V$INSTANCE` and `SYS.V$DM_INI`. The Worker uses a native share-row-exclusive lock to compare the baseline. Reads can continue. A competing writer delays only this destination while the Worker retries. Use the existing acknowledgement for JSON text conversion. [Native fixture](../../tests/dm/dm-existing-baseline-native.py)

## Types and indexes

| Source model | First DM mapping |
|---|---|
| BOOLEAN / INT64 / UINT64 | BIT / BIGINT / DECIMAL(20,0) |
| DECIMAL precision≤38 | Declared precision/scale |
| DECIMAL precision>38 | VARCHAR(precision+3), lossless decimal text at source scale; acknowledgement required |
| JSON | CLOB preserving JSON text/numeric precision; acknowledgement required, not native JSONB |
| STRING | Bounded VARCHAR(n CHAR), large text CLOB |
| Bounded binary / large binary | VARBINARY / BLOB |
| DATE / DATETIME / TIMESTAMP | DATE / TIMESTAMP(6) |
| MySQL TIME | INTERVAL DAY(2) TO SECOND(6), preserving sign/microseconds/over24hours |

Wide decimal text preserves values, not native numeric ordering/comparison/aggregation. Review SQL/types before takeover. JSON text is not equivalent to every vendor JSON type/version. Supported generated expressions follow source support and become ordinary columns. Keyless tables retain `_rivomesh_row_id` and duplicate multiplicity.

Business UNIQUE defaults to ordinary indexes under valid source constraints, complete ordered replication and exclusive synchronization writes. Primary/actual identity keys remain. Simple business GSI can become ordinary indexes, losing global routing/uniqueness. Prefix/expression/descending/fulltext/spatial indexes need plans. CLOB/BLOB indexes cannot be silently copied: DM_LOB_INDEX_REQUIRES_PLAN. Existing UNIQUE is never automatically dropped. Arbitrary nonempty adoption, procedures/triggers/foreign keys/partitioning and full DDL evolution still need migration workflows.

## Transactions, failures and FAQ

Business changes and the destination checkpoint commit in one DML transaction, using metadata row locks and increasing epochs to fence old workers. DM DDL may auto-commit; preparation reacquires the fence and never inserts DDL into the business transaction. Targets acknowledge independently rather than using a global atomic commit.

- **Network/instance outage:** recognized transient connection errors back off/reconnect; other sinks continue until journal backpressure. Database operations promote/route primaries. Full primary/replica cluster acceptance is separate.
- **SQL failure:** only that subscription pauses. Repair permissions/constraints/types, then resume in the UI or with `resume config/dm-v1.yml dm-business <errorGeneration>` using the current status and the same JAR prefix. Original transactions retry; restart does not skip failures or bypass a pause.
- **Missing table/owner/checkpoint:** refuses an empty replacement under old progress. Preserve evidence and plan a rebuild/reconciliation.
- **Precision overflow:** do not force65digits into38. Review the lossless text plan and business SQL, acknowledge, then recheck.
- **Character capacity:** VARCHAR may default to bytes. Existing layouts check ALL_TAB_COLUMNS CHAR_USED/CHAR_LENGTH/DATA_LENGTH; byte-based VARCHAR must have worst-case four-byte UTF8 capacity. Binary width is checked and intervals need at least DAY(2)/SECOND(6). Character semantics, large values and page/row limits still need assessment; identical length numbers alone do not prove compatibility.
- **Case/empty-string/trailing-space differences:** check actual initialization/compatibility parameters. Existing custom column rules require separate assessment.
- **Existing rows/extra constraints:** never overwrites rows or silently removes constraints. Normal resume is not the full adoption tool. Reconciliation/repair/cutover workbench remains pending.
- **Trial expiry:** supply a lawfully licensed vendor build. Initialization may report trial limits; no license files/checks are bypassed or modified.

Run `bash tests/dm-pipeline-run.sh` with a locally supplied lawful image, or override `RIVOMESH_DM_IMAGE` for the same-layout build. The test creates an isolated project and removes only its own containers/volumes, without privileged mode/host parameter changes. Different images/versions require acceptance; fixture resource limits are not hardware capacity standards.

### Review existing receipt and ownership tables

New tasks use `rm_sink_job`, `rm_sink_table` and `_rivomesh_owner`. For a limited account, have the DBA provision the management and business schemas under the synchronization account. Existing tasks keep their paired journal, business rows and target receipts and resume with the original configuration. If the two layouts are mixed or a retained receipt table is missing, stop writes and verify the catalog. The next section covers migration for eligible legacy tasks.

With the task stopped and its Worker lease released, use the original task configuration and external Dameng JDBC driver.

```sh
java -cp "$app:$dm_jdbc" io.github.rivomesh.cdc.DmTargetLayoutReview task.yml target-id
```

The review checks one business schema, the receipt objects, the ownership row, the original journal generation and the confirmed sequence. It refuses a mixed layout, a conflicting name, shared ownership, dependencies or a moved checkpoint. It returns a digest of the verified state.

Create a read-only plan at the original cut and retain it for a later inspection. The observer reports which ordered rename stage matches the exact objects and receipt cut. It checks the snapshot receipt, ownership table and job receipt in that order. A replacement object or an altered receipt makes the plan stale.

```sh
java -cp "$app:$dm_jdbc" io.github.rivomesh.cdc.DmTargetLayoutReview plan task.yml target-id > plan.json
java -cp "$app:$dm_jdbc" io.github.rivomesh.cdc.DmTargetLayoutReview observe task.yml target-id plan.json
```

Dameng 8.1.4.80 native tests checked both values of `DDL_AUTO_COMMIT`. With `1`, a rename and preceding DML persisted despite rollback. With `0`, rollback reversed the most recent rename, but the first of two renames and preceding DML had already committed. The tool performs read-only review. Migration needs a recoverable multi-step procedure. [Dameng physical configuration](https://eco.dameng.com/document/dm/zh-cn/pm/physical-storage.html) · [Dameng transactions](https://eco.dameng.com/document/dm/zh-cn/pm/management-affairs.html)

The interruption fixture terminated separate mover JVMs after each committed rename and checked the same plan from new observer JVMs, including after an engine restart on the original storage. Restoring the original names retained object identity and let the Worker resume at its original receipt. [Native restart fixture](../../tests/dm/DmTargetLayoutRestartNative.java)

### Migrate legacy receipt and ownership names offline

The write profile uses standalone Dameng 8.1.4.80 with `DDL_AUTO_COMMIT=1` and the original local H2 journal. Use a drained snapshot-and-CDC task with one table, one Dameng destination, dedicated business and management schemas, and a verifiable nonzero receipt and snapshot. The account must be able to read native object and database identity catalogs and rename all three objects. Keep the original H2 directory, task configuration and Dameng storage. Stop Workers and external writes during the migration. An unreleased Worker lease is rechecked under lock after it expires.

```sh
java -cp "$app:$dm_jdbc" io.github.rivomesh.PipelineMain \
  prepare-dm-target-layout task.yml target-id --export-plan dm-plan.json
java -cp "$app:$dm_jdbc" io.github.rivomesh.PipelineMain \
  apply-dm-target-layout task.yml target-id --plan dm-plan.json \
  --expect-plan-sha256 "$plan_sha256" --confirm-offline-exclusive-writers
```

Keep the `sha256` returned by the first command. Apply synchronizes the H2 maintenance hold to disk, advances the Dameng receipt epoch to fence the previous writer, then renames the snapshot receipt, business ownership and job receipt in order. It checks the physical object IDs, business relation, snapshot and exact cut before certifying the new layout and releasing H2. After an interruption, retry with the same configuration, plan and digest. After `DM_TARGET_MIGRATION_APPLIED`, check and start the task with the same configuration. The Worker selects the certified layout and continues at its original position.

A changed local journal, business object or Dameng instance, or a missing intermediate intent, blocks progress. Preserve the original storage and plan while investigating the committed phase. Native testing used PostgreSQL 17.12 and Dameng 8.1.4.80 and covered process interruption at each phase, server restart, stale-writer refusal, legacy grants and continuation on the certified layout. [Execution fixture](../../tests/dm/dm-target-layout-execution.py)

### Native Dameng connection with an external Java 21 driver

The external-vendor candidate ran on Temurin 21.0.13 with operator-provided Dameng JDBC 8.1.3.140 against Dameng 8.1.4.80 ARM64 in native UTF-8 mode. The test confirmed both external driver origins, missing-driver refusal and the real Dameng missing-table error. MySQL 8.4.13 delivered exact DECIMAL(65,30), UINT64, JSON, binary and keyless data to Dameng and PostgreSQL 17.12. Dameng reconnected on its original endpoint after a database restart. Worker termination preserved the snapshot and progress, and each destination retried its original failed SQL transaction independently.

Run with a Java 21 JDK, a locally available compatible Dameng image and the two separately obtained driver files.

```bash
python3 tests/dm-external-jdbc-native.py --artifact "$candidate" \
  --mysql-driver "$mysql_driver" --dm-driver "$dameng_driver" \
  --java "$JAVA_HOME/bin/java" --output target/dm-external-jdbc-native
```

See the [external vendor JDBC build and classpath](release-inventory.md#candidate-with-external-vendor-jdbc-drivers).

Official references: [JDBC](https://eco.dameng.com/document/dm/zh-cn/pm/jdbc-rogramming-guide.html), [initialization](https://eco.dameng.com/document/dm/zh-cn/pm/dminit-parameters), [SQL definitions](https://eco.dameng.com/document/dm/zh-cn/pm/definition-statement.html), [storage/commit settings](https://eco.dameng.com/document/dm/zh-cn/pm/physical-storage).

# OceanBase synchronization and FAQ

中文：[OceanBase](../zh-CN/oceanbase.md). Example: [oceanbase-v1.yml](../../config/oceanbase-v1.yml).

## Current scope

OceanBase CE 4.3.5.6 in MySQL mode passed snapshot, CDC and recovery with MySQL 8.4.13 on Temurin 21. The local native fixture covers schema inspection, renamed tables across destination databases, independent progress on a PostgreSQL sibling, and replay from original receipts after an OBD restart. Oracle mode, OBProxy and multi-node deployments require separate acceptance. [Route acceptance](../sdd/004-task-operations-and-routing/acceptance.en.md)

An OceanBase source supports full loads. Select entire business databases or individual tables in the wizard. Reads use strong consistency and repeatable-read transactions. Changes originating in OceanBase require separate integration and qualification of the Binlog service. [OceanBase Binlog service](https://docs.oceanbase.com/oblogproxy)

`product: OCEANBASE` uses MySQL Connector/J 8.4.0 and `jdbc:mysql://`, normally port 2881. Connect to a **MySQL-mode user tenant**, usually with `rivomesh@business`, rather than `root@sys`. Every new connection verifies OceanBase identity, mode and a non-system tenant, then forces `ob_read_consistency=STRONG`. A MySQL wire version is not the OceanBase product version. Oracle mode, seekdb and other compatible products are outside this verified profile.

## Oracle-mode SQL model

The Standalone trial installer is an option for native Oracle tenant qualification. The local model uses Oracle Free 26ai and tests business and receipt writes within the same transaction. It preserves `NUMBER(38,5)` and `RAW` exactly and reads empty `VARCHAR2` as SQL NULL. A duplicate receipt rolls back the business update. `CREATE INDEX` commits earlier DML, so a writer needs to complete DDL before the business transaction. Reproduce with `tests/oracle-source-probe.py --oceanbase-oracle-sql-model`. The native OceanBase tenant must still verify JDBC, strong reads, null handling and failover. [Trial deployment](https://www.oceanbase.com/docs/common-oceanbase-database-standalone-1000000003577351) · [Model evidence](../verification/README.md#local-vendor-images-and-sql-models)

## Start and recover

Fill in source candidates, the user tenant and explicit database mappings, then supply `MYSQL_PASSWORD` and `OCEANBASE_PASSWORD`. Source GTID/ROW/FULL and privileges are documented in the [manual](pipeline.md); UI steps are in the [console manual](console-and-deployment.md).

```bash
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar check config/oceanbase-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar run config/oceanbase-v1.yml
```

In another terminal use `status config/oceanbase-v1.yml`. After repairing a deterministic failure, resume the affected target in the UI, or use `resume config/oceanbase-v1.yml oceanbase-business 7` with the same `java -jar ...` prefix. Replace 7 with the current `errorGeneration` from status; never guess it. Resume retries the original transaction. Select OceanBase in the wizard and provide a user-tenant identity. Extra destinations can select PostgreSQL or other products independently.

New tasks use `rm_sink_job`, `rm_sink_table` and `_rivomesh_owner`. Existing tasks resume from identity-matched original receipts. Retain their journal and business tables together. Give a new task separate management and business destinations when the existing namespaces hold legacy receipts. After a JDBC timeout during initial creation, run **Check** with the original account and verify the installed receipts and ownership before resuming. Keep writes stopped while reconciling a mixed layout.

## Adopt existing tables for changes-only delivery

An OceanBase CE 4.3.5.6 MySQL tenant with one observer supports preloaded tables from a MySQL source. Select **Changes only** or set `syncMode: INCREMENTAL_ONLY`. Use ordinary unpartitioned InnoDB targets with one signed BIGINT primary key. Foreign keys, triggers, generated or automatically updated columns and secondary uniqueness need a separate plan.

Connect directly to the observer with Connector/J, disable automatic reconnect and enable `enable_lock_priority` on the tenant. Grant the task account reads on the global dependency catalog, `LOCK TABLES` and required business writes, and access to the receipt and ownership metadata. Preload the exact source snapshot. The Worker compares rows under native multi-table read locks and commits all ownership before acknowledging adoption. Data differences pause the target even when counts agree. Restore the original snapshot values and resume with the same task journal and receipts.

The fixture observed TxShare throttling at a 2 GiB tenant unit. A 3 GiB unit allowed that DDL and baseline run to complete. Size each deployment for its own tables, metadata and concurrent workload. [Reproduction fixture](../../tests/oceanbase-target-layout-native.py)

## Data, transactions and indexes

The CE 4.3.5.6 MySQL-mode user tenant passed full copy, CDC and process restart from MySQL, PostgreSQL and Oracle sources on Temurin 21. Oracle projects `RAW(n)` to `VARBINARY(n)` and requires `utf8mb4_0900_bin` for text keys to retain trailing spaces. With lowercase physical table names, restart resolves the stored names through the target catalog and reuses the original snapshots. [Oracle source configuration](oracle-source.md#oceanbase-mysql-mode-destination) · [Verification](../verification/README.md#oracle-to-native-oceanbase)

Explicit mappings send each source database to a destination database in the same tenant. A configuration can fan out to OceanBase, PostgreSQL and other targets with independent acknowledgements and pauses. Rivomesh can create mapped databases/tables; it does not provision clusters, pools, tenants or users.

Business changes and the sink checkpoint commit in one destination transaction, with a metadata row lock and epoch fencing. An uncertain commit is resolved by rereading the sink checkpoint. Capture progress never substitutes for apply progress. Independent destinations do not share a global atomic commit.

Keyless tables gain `_rivomesh_row_id` to retain duplicate multiplicity; business users must not edit it. UINT64 uses DECIMAL(20,0), decimals keep declared precision, JSON uses native JSON, binary uses LONGBLOB, and temporal values follow the relational-target mappings. Supported source generated expressions are evaluated by the existing source adapter and their values are copied into ordinary target columns. Procedures, triggers, foreign keys, partition layouts, physical index distribution and generated expressions are not automatically reproduced. Existing incompatible targets require an adoption plan.

The default `uniquePolicy: DOWNGRADE_BUSINESS` converts business UNIQUE indexes into ordinary indexes. Primary/actual identity keys must remain unique. Plain BTREE/simple GSI can use the current ordinary-index plan; global routing, global uniqueness and source partition semantics are not preserved. Expressions, prefixes, descending keys, fulltext and spatial methods require an explicit plan. `PRESERVE` can retain representable business uniqueness, subject to native DDL constraints; it does not reproduce arbitrary GSI semantics.

Downgrading assumes exclusive synchronization writes, valid source constraints and complete ordered source transactions. It does not guarantee uniqueness under independent target writes. Existing UNIQUE constraints are never silently dropped. Before takeover, stop incremental writes, reconcile the data and restore required constraints. The complete automated takeover workflow remains pending.

## Deployment and privileges

The task **Check** action uses a zero-row SELECT and read-only EXPLAIN to review the active login’s privileges on existing routed business tables and management receipts. It checks DML operations independently and reports DDL as unattempted. The verified profile uses OceanBase CE 4.3.5.6 and a MySQL-mode tenant. [Native fixture](../../tests/oceanbase-permission-native.py) · [OceanBase EXPLAIN](https://en.oceanbase.com/docs/common-oceanbase-database-10000000001031774)

Use the same task YAML with Linux, Docker, Helm or native Kubernetes deployment. Rivomesh manifests do not deploy OceanBase itself; database operations manage production clusters, OBProxy, tenant resources and isolation. The target account needs metadata access and appropriate mapped-database/table/index creation and business/metadata read/write privileges. A successful connection check does not prove all DDL/DML privileges. Supply passwords through environment references or protected configuration.

LOCAL Journal supports same-host recovery. For an OceanBase journal, use a MySQL-mode user tenant, `journal.mode: EXTERNAL`, `journal.product: OCEANBASE` and a dedicated journal database. The wizard checks database visibility. Worker startup checks journal identity and uses the actual write and locking privileges. Journal reopen and writer fencing passed on a single observer. Cluster takeover requires separate qualification.

## Failures and FAQ

- **Tenant mismatch:** verify the user suffix, OBProxy routing and tenant compatibility mode. System/Oracle tenants are rejected; mode is never changed automatically.
- **Outage/restart:** recognized transient connection failures back off and reconnect, then catch up from destination progress. Other sinks continue until journal backpressure applies. OceanBase manages its own leader elections; multi-node/OBProxy failover needs separate acceptance.
- **SQL failure:** only the affected subscription pauses. Repair permissions, types or constraints, then use the current `errorGeneration` in UI/CLI to replay the original transaction. Restart does not bypass the pause or skip events.
- **Deleted tables/metadata:** an empty replacement is not silently created under an old checkpoint. Preserve evidence and plan a rebuild. A normal resume cannot repair deleted data or lost history.
- **Why STRONG reads:** a recovery decision must observe committed checkpoint state. WEAK reads can return an older value; URL settings cannot override this profile's STRONG requirement.
- **Why a separate product from MYSQL:** the wire protocol is similar, but vendor, tenant and consistency requirements differ.
- **Source DDL:** initial auto-creation does not imply complete online DDL. Unsupported structural changes retain safe progress and require a conversion plan; do not edit GTIDs to bypass them. Full DDL, reconciliation/repair and migration workflows remain pending.
- **Existing targets:** compatible empty tables can pass shape/ownership checks. A newly adopted nonempty table needs a provable baseline and adoption plan even if it looks identical. Rivomesh does not silently clear it or attach an unproved checkpoint.
- **Capacity:** fixture CPU/memory/disk quotas are correctness-test settings, not hardware throughput standards. Benchmark row width, transaction size, indexes, fan-out, backlog windows and tenant resources. Hardware capacity reports remain pending.

## Official references

- [Official Docker fixture and resource settings](https://github.com/oceanbase/docker-images/blob/main/oceanbase-ce/README.md)
- [MySQL-mode transaction control](https://docs.oceanbase.com/oceanbase-database/V4.2.1-control-mysql-transactions)
- [System variables](https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000005283255)

## Test-image startup diagnostics

The official all-in-one fixture passed with an 8 GiB observer limit, 1 GiB system memory, 3 GiB tenant unit, 10 GiB container cap and six CPUs. It used 5 GiB observer log and 2 GiB data sizing. These settings reproduce the correctness run. Size production from its own measured workload.

Unit memory is not exclusively business-tenant memory: an actual 2GiB unit probe showed roughly 1GiB for the user tenant after splitting with its metadata tenant. Other tenants, caches and host load affect recovery. A `boot success!` banner is insufficient; this image can print it even when OBD memory checks prevented observer startup. Check the actual observer process, user-tenant connection, container health and OBD logs together. Do not delete existing data or skip synchronization checkpoints to repair inadequate startup resources. Do not blindly use `obd cluster start -f`; this version's -f means force-delete, not bypassing resource checks.

## Reproduce native recovery

Build the current release, then run `tests/oceanbase-pipeline-run.sh`. It checks the tenant and transaction fence, then exercises full load, CDC, outage catch-up, SIGKILL resume, independent SQL failures on both targets, repair and missing-table isolation. It cleans up its own database resources. `RIVOMESH_TEST_ARTIFACT` selects a frozen repository-relative JAR. The default fixture stops and starts the observer with OBD in the same container and checks business-tenant readiness. Set `RIVOMESH_OB_RESTART_STYLE=container` to test a full container restart. The passing routed fixture uses the resource settings above. After a restart, transient OceanBase conditions such as 4030 tenant memory pressure retry from the durable receipt. Repeated 4030 errors call for checking tenant and host memory. Constraint and missing-table failures remain paused for repair. [OceanBase OBD commands](https://docs.oceanbase.com/obd/cluster-commands) · [OceanBase 4030](https://www.oceanbase.com/docs/enterprise-oceanbase-database-cn-10000000000372595)

## Temurin 21 native pipeline

Temurin 21.0.12.1 package `84bce56d75ce5bff72d783e03e3abbb9fcffe8b8329b44de2ed2ab52f1520b70` verifies actual MySQL 8.4.13 snapshot and CDC to this target and PostgreSQL 17.12. The test checks JSON, keyless multiplicity, original snapshot identity, target outage and restart, Worker SIGKILL and independent SQL repair. [Evidence](../verification/baseline.json)

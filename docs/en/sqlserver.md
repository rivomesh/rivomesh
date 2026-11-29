# SQL Server source and destination

| SQL Server | Tested engine build | CDC source | JDBC destination |
| --- | --- | --- | --- |
| 2017 | 14.0.3570.2 | Functionally verified | Functionally verified |
| 2019 | 15.0.4510.2 | Functionally verified | Functionally verified |
| 2022 | 16.0.4325.4 | Functionally verified | Functionally verified |
| 2025 | 17.0.5065.9 | Functionally verified | Functionally verified |

Install Microsoft's JDBC driver for JDK 21 on the Agent. Record the exact patch, edition, JDBC checksum and test results per version. Microsoft supports the native Linux images on x86-64. Use a trusted certificate with a matching hostname, and supply credentials in separate fields. [Microsoft CDC edition and version guidance](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/change-data-capture-and-other-sql-server-features) · [Microsoft container guidance](https://learn.microsoft.com/en-us/sql/linux/install-upgrade/quickstart-install-docker)

When importing the task examples into the console, keep `mode: LOCAL` and omit `journal.path`. The console assigns a journal directory to each data flow.

## Source

Configure one writable CDC database per task, list each `schema.table`, and put the schema names in `databases`. Enable database CDC, `ALLOW_SNAPSHOT_ISOLATION` and the CDC capture job. Use one all-column capture instance per table. Provision an independent CDC-enabled fence table with `id uniqueidentifier NOT NULL PRIMARY KEY`. Grant the capture login SELECT on enrolled business tables and CDC metadata/change tables. Grant SELECT and INSERT on the fence table so the login can resolve its capture instance’s low LSN and insert a marker. [Task example](../../config/sqlserver-source-v1.yml)

The bootstrap holds an exclusive table lock, commits a fence on a separate connection, waits for its captured commit LSN, and reads the held table. Check the lock duration and timeout for large tables. CDC is journaled concurrently. The stream merges tables by commit LSN and command order and preserves update images. Restart checks the database GUID, capture identities and durable LSN. If cleanup overtakes the checkpoint, preserve evidence and recover a provable log position or allocate a new baseline.

The current source handles integers, bit, exact decimals, bounded Unicode and binary columns, and keyless tables. Computed columns, LOB/MAX, native JSON, capture-instance rotation and DDL need additional work. The profile omits secondary index definitions. Always On listener changes and CDC job migration require separate qualification.

**Check connections and objects** reviews effective authorization for the selected business columns and the CDC change tables of their bound capture instances, including the fence capture instance. It checks the required columns of `cdc.ddl_history` and permission to insert into the dedicated fence table. Results account for a column-level `DENY`. The check reads authorization metadata. Use a test flow to verify CDC reads, capture-role authorization for LSN functions, SQL Server Agent, retention and recovery from the original LSN.

The CDC position check reports whether the database-wide processed maximum and each bound capture instance's retained minimum are readable. It distinguishes a missing configured CDC access role from an unconfirmed minimum. Position values stay out of the review result. Check the task's real saved LSN and the Agent job separately to verify restart. [SQL Server minimum CDC LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-min-lsn-transact-sql) · [SQL Server maximum CDC LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-max-lsn-transact-sql)

### Replay from a historical CDC commit LSN

For a new incremental-only message task, supply the historical CDC commit LSN and its source database GUID. Initial delivery includes complete transactions after that LSN. The journal persists the start, and subsequent restarts continue from the acknowledgment. Set `syncMode: INCREMENTAL_ONLY` on the message destinations in YAML.

Query the source database for its CDC upper bound and identity. For an earlier starting point, use a commit LSN from the retained CDC changes.

```sql
SELECT CONVERT(varchar(22), sys.fn_cdc_get_max_lsn(), 1) AS start_lsn,
       database_guid
FROM sys.database_recovery_status
WHERE database_id = DB_ID();
```

Set `source.sqlserver.startLsn` and `source.sqlserver.startDatabaseGuid` to the returned values. Before delivery, Rivomesh checks the database identity, each capture instance's retention floor, the commit boundary and subsequent DDL history. A failed check leaves the destination without deliveries. [Microsoft SQL Server CDC validity interval](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/about-change-data-capture-sql-server/) · [CDC commit LSN lookup](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-map-lsn-to-time-transact-sql)

### CDC retention gaps

For `SQLSERVER_CDC_RETENTION_GAP`, record the source LSN and all destination acknowledgments from the task details. Have the DBA query `sys.fn_cdc_get_min_lsn(capture_instance)` in the source database for each business capture instance and the fence instance. If `sys.fn_cdc_increment_lsn(checkpoint)` falls below any minimum, pause the task and retain the journal and destination receipts. Verify continuity from a backup or archive that still contains the complete interval. If that interval cannot be recovered, build a fresh full baseline in a separate destination schema and verify it before cutover. Set the cleanup job's retention to cover planned maintenance and the time needed for recovery. [Microsoft CDC minimum LSN reference](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-min-lsn-transact-sql)

## Destination

Provision the database. RivoMesh can create schemas, business tables and receipts with the required privileges. Supported projections include BIGINT, BIT, DECIMAL up to 38 digits, Unicode, binary and JSON text. Text primary keys, triggers, foreign keys and incompatible existing tables require a migration plan. Business rows and receipts use the same database transaction, and recovery retries from the original receipt. [Task example](../../config/sqlserver-target-v1.yml)

The writer can create schemas, business tables and receipts with CREATE SCHEMA and CREATE TABLE in the destination database and ownership of the new schemas. Grant access to existing schemas explicitly. Index validation reads the SQL Server index catalog without requiring database performance statistics permissions.

The task's read-only check separates this bootstrap from grants on installed objects. It checks CREATE SCHEMA for a missing schema, CREATE TABLE at database scope and ALTER on an existing destination schema. Normal writer receipt checks cover installed task, snapshot and ownership tables with the required SELECT, INSERT and column UPDATE grants. Snapshot-only tasks can pass without permission to update the incremental sequence column. An absent receipt or restricted catalog entry remains unconfirmed. Validate DDL execution and optional recovery objects under the selected deployment profile. [SQL Server CREATE TABLE](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-transact-sql) · [Metadata visibility](https://learn.microsoft.com/en-us/sql/relational-databases/security/metadata-visibility-configuration)

Changes-only adoption of existing tables was verified from MySQL 8.4.13 to SQL Server 2025 17.0.5065.9. Preload the original baseline, grant database-level `VIEW DEFINITION` to the target account, and select **Changes only** in the wizard. [Baseline verification](pipeline.md#verify-an-existing-baseline-before-changes-only-delivery)

All four versions passed CDC and destination tests in the same RivoMesh Docker instance with Microsoft JDBC 13.2.1. The tests covered LSN handoff, cross-table commits, keyless duplicates, Worker restart, target outage recovery, transaction rollback and retry, and CDC retention refusal. The first-release functional results come from the `linux/amd64` engines running under emulation on an ARM64 host. Measure performance on the deployment platform. [Run evidence](../verification/first-release-connectors.json)

Each version also passed with separate restricted capture and writer accounts and PostgreSQL 17.12 fan-out. PostgreSQL kept receiving commits while the SQL Server target was offline or paused on a constraint failure. SQL Server replayed the original transaction after recovery. [Run evidence](../verification/first-release-connectors.json)

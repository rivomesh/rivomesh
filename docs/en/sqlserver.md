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

## Destination

Provision the database. RivoMesh can create schemas, business tables and receipts with the required privileges. Supported projections include BIGINT, BIT, DECIMAL up to 38 digits, Unicode, binary and JSON text. Text primary keys, triggers, foreign keys and incompatible existing tables require a migration plan. Business rows and receipts use the same database transaction, and recovery retries from the original receipt. [Task example](../../config/sqlserver-target-v1.yml)

The writer can create schemas, business tables and receipts with CREATE SCHEMA and CREATE TABLE in the destination database and ownership of the new schemas. Grant access to existing schemas explicitly. Index validation reads the SQL Server index catalog without requiring database performance statistics permissions.

All four versions passed CDC and destination tests in the same RivoMesh Docker instance with Microsoft JDBC 13.2.1. The tests covered LSN handoff, cross-table commits, keyless duplicates, Worker restart, target outage recovery, transaction rollback and retry, and CDC retention refusal. The first-release functional results come from the `linux/amd64` engines running under emulation on an ARM64 host. Measure performance on the deployment platform. [Run evidence](../verification/first-release-connectors.json)

Each version also passed with separate restricted capture and writer accounts and PostgreSQL 17.12 fan-out. PostgreSQL kept receiving commits while the SQL Server target was offline or paused on a constraint failure. SQL Server replayed the original transaction after recovery. [Run evidence](../verification/first-release-connectors.json)

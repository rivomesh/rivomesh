# Native SQL workspace

| ID | Acceptance | Status |
|---|---|---|
| AC-SQL-01 | Administrators run SELECT, DML and DDL using the saved account. The database enforces its grants and the console audits the execution. | DONE |
| AC-SQL-02 | The full page offers connection and database selection, an object tree, columns and indexes, an editor and results. It requires no separate query profile. | DONE |
| AC-SQL-03 | Verify write refusal for a read-only account, committed changes for a writer, and cross-database browsing in a native database and browser. | DONE |
| AC-SQL-04 | Run queries and writes over a saved ClickHouse HTTP connection in the selected database and verify native grants and result limits. | DONE |
| AC-SQL-05 | Run queries and writes over a saved HiveServer2 connection and verify native grants and result limits. | DONE |
| AC-SQL-06 | Cap an ordinary single SELECT at 100 rows in the database, preserve explicit paging and writes, and open JSON and text details with clipping feedback. | DONE |
| AC-SQL-07 | Discover databases and the current session database for the saved account. Keep browsing and SQL execution in the selected database and hide known system objects while retaining application objects. | DONE |

## Verification

- SQL-01 · PostgreSQL 17, MySQL 8.4 and SQL Server 2025 verified native queries, table creation and committed writes. A bounded result did not cap the insert. Read-only accounts received native privilege errors. PostgreSQL confirmed the audit records the action and connection without storing SQL.
- SQL-02 · Chrome verified the full page, saved connections, columns, indexes, view definitions, generated SELECT, identifier insertion and the mobile viewport. Standalone and Ratis role, language and theme combinations passed browser checks.
- SQL-03 · 304 UI tests and 23 packaged Chrome checks passed. Live PostgreSQL and Chrome verified cross-database browsing and committed changes.
- SQL-04 · `tests/connection-catalog-clickhouse-native.py` verified the native catalog, selected database, account grants, DDL, inserts, NULL, decimal precision, row and response-size limits, and the SQL execution timeout on ClickHouse 25.8.33.6.
- SQL-05 · `tests/connection-catalog-hive-native.py` verified the saved account, default database, write refusal, DDL, inserts, NULL and result limits on HiveServer2 4.0.1 with custom SASL authentication and SQL standard authorization.

The current development container runs `ab01237ff651f8dfae284290c2457b3f8c1411a4cf71328f786c3b47ba69e40a`. All 23 packaged browser checks passed, and both existing tasks retained their connection bindings and checkpoints.

SQL-06 passed native PostgreSQL checks for automatic and explicit row limits. Chrome verified folded values, keyboard access, preservation of JSON integers and literal text, and the clipping notice.

SQL-07 passed PostgreSQL 17.12 and Chrome checks for role-specific database lists, the current session database, and browsing and executing in another database. The GaussDB UAT connection discovered 22 databases in a read-only probe and verified execution in another database. Filtering the default database hid 29 system schemas and kept 31 visible schemas, including `public`.

SQL-01 follow-up verified the workspace on KingbaseES V009R001C001B0025 PG/UTF8, Dameng 8.1.4.80, Doris 4.1.3 and ClickHouse 25.8.33.6. The fixtures cover native metadata, saved role credentials, read and write grants, and reads after reconnect. The database-selectable profiles also verify database discovery and the selected session database. [Kingbase](../../../tests/kingbase-permission-review-native.py) · [Dameng](../../../tests/connection-workspace-dm-native.py) · [Doris](../../../tests/connection-catalog-doris-native.py) · [ClickHouse](../../../tests/connection-catalog-clickhouse-native.py)

# RM-SDD-009 · Native SQL workspace

- SQL-01 · Administrators run SELECT, DML and DDL using the saved account. The database enforces its grants and the console audits the execution.
- SQL-02 · The full page offers connection and database selection, an object tree, columns and indexes, an editor and results. It requires no separate query profile.
- SQL-03 · Verify write refusal for a read-only account, committed changes for a writer, and cross-database browsing in a native database and browser.
- SQL-04 · Run queries and writes over a saved ClickHouse HTTP connection in the selected database and verify native grants and result limits.
- SQL-05 · Run queries and writes over a saved HiveServer2 connection and verify native grants and result limits.
- **SQL-06** Cap an ordinary single SELECT at 100 rows in the database, preserve explicit paging and writes, and open JSON and text details with clipping feedback.
- **SQL-07** Discover databases and the current session database for the saved account. Keep browsing and SQL execution in the selected database and hide known system objects while retaining application objects.

# KingbaseES

This module provides the native JDBC driver dependency, full snapshot source, target connection and receipt policy, relational journal, catalog browsing, SQL workspace, and V1 wizard declaration for KingbaseES. The task still uses `KINGBASE`, the V1 `jdbc` fields and the existing receipt and journal object names.

The default distribution includes driver 9.0.1. The external product distribution loads the product JAR and vendor driver on the controller and Worker classpath. Compatible PG mode and UTF8 remain the accepted profile.

## Native compatibility fixture

The [compatibility check](tests/verify.py) compares the same source position, table ID, rows, JDBC catalog and workspace results, and journal connection evidence across the previous release, the bundled candidate, and the frozen external core. Run it on a disposable Kingbase database named `test` as the fixture user `system`, with `KINGBASE_FIXTURE_PASSWORD` set.

```sql
CREATE SCHEMA migration_source;
CREATE TABLE migration_source.orders(id integer PRIMARY KEY, note varchar(30), amount numeric(10,2));
INSERT INTO migration_source.orders VALUES (1,'',123.45),(2,NULL,-3.14);
```

Run `python3 tests/verify.py --help` from this product directory for the artifact arguments. The repository's [native pipeline fixture](../../../../tests/kingbase-pipeline-run.sh) covers MySQL snapshots and incremental transactions, Kingbase and PostgreSQL targets, journal barriers, outages and Worker restarts.

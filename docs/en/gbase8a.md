# GBase 8a analytical destination

The `GBASE_8A` profile passed on GBase 8a MPP Cluster 9.5.3.28.12 FREE with JDBC 9.5.0.7-build1. The cluster ran two coordinators, two data nodes and two primary segments with one replica each. Install the vendor 8a JDBC driver on the JDK 21 Agent and connect to a coordinator. Use `gbase8a.expectedVersion` to select a patch release. Allocate separate metadata and business databases, and grant the writer schema, table, view and data privileges. [Task example](../../config/gbase8a-v1.yml) · [Vendor distribution and JDBC guide](https://www.gbase.cn/download/gbase-8a?category=DOCUMENT)

The writer stages append-only history and exposes read-only business views. A snapshot becomes visible after its completion marker. Incremental commit requires the registered business events and their physical rows to be available. A key move appends a tombstone for the old key and the latest version for the new key. The commit marker makes both legs visible together. Restart checks the original store identity and confirmation. Missing staged data blocks commit and can be replayed.

The profile supports integers, Booleans, exact decimals, text, JSON text and keyless row identity. Physical identifiers are folded to lowercase. Name collisions, existing objects and unsupported types require a plan. Each normalized message is bounded to 32 KiB. History retention affects capacity. Qualify capacity, cross-host failover and other patch releases on the intended deployment.

The deployed Docker artifact passed a PostgreSQL 17.12 writer model covering staged visibility, duplicate retry, original-store reconnect, missing physical rows and key migration. The model database was force-stopped after writing a two-namespace commit marker and losing the acknowledgment. After restarting on the same Docker volume, the original JDBC journal replayed the transaction. Both views kept the correct rows and the acknowledgment advanced once. The vendor MPP engine also passed commit-gated visibility, distribution-key changes, missing physical stage refusal, original-store reconnect and original JDBC journal replay. The ARM64 Docker host ran the vendor binaries under amd64 emulation. [Run evidence](../verification/first-release-connectors.json) [Docker model runner](../../deploy/development/verify-gbase8a.sh)

A MySQL 8.4.13 → GBase 8a task ran through the deployed Docker Worker. After the snapshot, the coordinator was stopped and MySQL committed a key move and a keyless deletion. The same Worker delivered the pending transaction when the coordinator returned, preserving decimal scale, Unicode and the keyless row count.

Table routing can rename a business view and place it in another database in the same virtual cluster. The metadata database holds the materialized history and publication receipts. A single-coordinator, single-data-node GBase 8a 9.5.3.28 FREE fixture with MySQL 8.4.13 verified one transaction updating two target databases, lost-confirmation replay and continuation on the original journal. For a virtual cluster, specify `vcName` and the connection database in the JDBC URL. [Route acceptance](../sdd/004-task-operations-and-routing/acceptance.en.md) · [Vendor JDBC guide](https://cdn.gbase.cn/products/30/DOCUMENT/GBase%208a%20%E7%A8%8B%E5%BA%8F%E5%91%98%E6%89%8B%E5%86%8CJDBC%E7%AF%87.pdf)

For native qualification, install the vendor JDBC driver in the Docker development instance. Use `RIVO_GBASE8A_URL`, `RIVO_GBASE8A_USER` and `RIVO_GBASE8A_PASSWORD` for a disposable test cluster reachable from that instance, then run `deploy/development/verify-gbase8a.sh native`. The fixture creates isolated `rm8a_` test databases and checks missing physical data, reconnect to the original storage and journal replay.


## Start changes-only delivery from a verified export

Use a MySQL source, one explicit unsharded table route, a new GBase 8a view
and a standalone local journal. The verified native scope is GBase 8a
9.5.3.28.12 FREE build `9.5.3.28.12509af275af`, one coordinator and one data
node. The existing writable target table stays in place. RivoMesh matches its
read-only export with the retained source snapshot, copies the matching rows
into owned storage, and enables the new view after validating all copied rows.

Pause other writes to the original table while exporting the agreed cut. On the verified one-coordinator build, an ordinary writer committed a new row while a separate session held `LOCK TABLES ... WRITE`. Keep the cut protected by the operator and the completed export mounted read-only. [Native write isolation probe](../../tests/gbase8a-export-baseline-native.py)

An operator exports only the mapped columns, in source column order, into one
file. Use ASCII decimal text for signed Int64 values, uppercase UTF-8 hex
prefixed with `S` for strings, and `N` for NULL. Separate fields with `|`
and terminate each row with LF. This preserves NULL, empty strings, Unicode,
delimiters and embedded line breaks. For an example with a key and a note:

```sql
SELECT CAST(id AS CHAR), CASE WHEN note IS NULL THEN 'N' ELSE CONCAT('S', HEX(note)) END
FROM existing.orders ORDER BY id
INTO OUTFILE '/operator-export/retained.psv'
FIELDS TERMINATED BY '|' LINES TERMINATED BY '\n';
```

Use an exclusive operator export directory. Place the finished file in a
dedicated directory mounted read-only in the Worker and set
`RIVOMESH_GBASE8A_SEED_DIRECTORY` to its absolute path. Supply the lowercase
SHA-256 of that exact file. The Worker rejects symlinks and never uses the
database's global FILE privilege. Restrict the database writer to its new
business and metadata databases. Keep the exact file until the native
visibility receipt commits. Later restarts use the retained journal and
native ledger and history table identities.

Select **Changes only** for GBase 8a in the task wizard, enter the file name
and SHA-256, and choose one table route. The equivalent target configuration
is:

```yaml
syncMode: INCREMENTAL_ONLY
explicitTablesOnly: true
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: analytics_new
    targetTable: orders_live
gbase8a:
  expectedVersion: '9.5.3'
  exportBaseline:
    file: retained.psv
    sha256: <lowercase SHA-256>
```

The bounded profile supports up to 4,096 rows, 1 MiB for the export and
canonical data, eight Int64 or String columns, and one non-null signed Int64
primary key. Writes to the old GBase table after export stay in the old table.
A new view follows the original MySQL cut. In-place takeover and clustered
Worker recovery remain separate profiles.
[Vendor export syntax](https://cdn.gbase.cn/products/30/WYp0qy85K9ciqDMnYt463/GBase%208a%20MPP%20Cluster%E4%BA%A7%E5%93%81%E6%89%8B%E5%86%8C_V953.pdf) · [Native fixture](../../tests/gbase8a-export-baseline-native.py)

### Keep the original read name during a maintenance window

Bring the managed view to the agreed cut, suspend application reads, writes and DDL on the original table, and verify rows, reader grants and dependencies. Record the original `TABLE_ID` from `information_schema.tables` and choose an unused archive name. Keep the table and view in the same virtual cluster.

```sql
RENAME TABLE existing.orders TO existing.orders_previous;
CREATE VIEW existing.orders AS SELECT id, note FROM analytics_new.orders_live;
```

The original name is unavailable between the statements. After a lost connection, check the catalog first. If the original name is free and the archive retains the recorded `TABLE_ID`, create the view. If the view already exists, verify its definition and application reads before reopening traffic. The archive retains the original rows. To reverse the change, verify that the archived state matches the intended cut, remove the matching view during a maintenance window and rename the table back. Verify grants and results with the application account. [GBase rename syntax](https://www.gbase.cn/news/4124) · [Native fixture](../../tests/gbase8a-export-baseline-native.py)

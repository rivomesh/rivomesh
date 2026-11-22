# Hive V3 destination, recovery and FAQ

中文：[Hive V3](../zh-CN/hive-v3.md). Example: [hive-v3.yml](../../config/hive-v3.yml).

## Status

**Hive 4.0.1 has partially verified profiles on Temurin 21.** Rivomesh supports CLI and console configuration, isolated JDBC, native HiveServer2 preflight, ACID ORC history and latest-version views. The MySQL 8.4.13 source profile verifies snapshots, CDC, keyless duplicates, exact types, Worker restart and isolated destination failures.

The ARM64 Docker profiles cover HiveServer2 binary TLS, external PostgreSQL Metastore restart and member failover, and an HDFS warehouse with two DataNodes. Each profile uses one physical host. Operator-driven PostgreSQL catalog promotion and HDFS QJM NameNode promotion have native verification. Tez, Kerberos, HiveServer2 discovery, automatic promotion and cross-host capacity require separate acceptance. [Verification records](../verification/README.md)

## Layout and consistency

Hive is a versioned analytical destination, not the transactional JDBC sink or a Journal. Each source table has a managed ACID ORC history table in `metadataSchema`. A view with the source table name in the mapped database selects the latest internal identity/version, filters tombstones and exposes source columns only.

A primary-key move writes an old-identity tombstone plus a new row. Identical keyless rows retain separate normalized identities. Retries may leave duplicate physical versions; the business view should expose one current row per identity. History row count is not source row count. Only Rivomesh writes this layout; do not edit history, ownership properties or tombstones.

One source transaction can span multiple Hive statements/tables: **cross-table source transaction visibility is not atomic**. JDBC commit is not an atomic business-data/checkpoint boundary here. An unfinished snapshot or backlog is not a cutover barrier, and this layout cannot directly take over OLTP writes.

## Types

| Normalized source type | Hive storage |
|---|---|
| BOOLEAN / INT64 | BOOLEAN / BIGINT |
| UINT64 | DECIMAL(20,0), bounded to unsigned 64-bit |
| DECIMAL precision ≤38 | DECIMAL(P,S), refusing overflow or rounding |
| DECIMAL precision >38 | STRING preserving digits and declared scale |
| FLOAT32 / FLOAT64 | FLOAT / DOUBLE; non-finite values refused |
| STRING / JSON / DATE / TIME / DATETIME / TIMESTAMP | STRING; not native JSON/temporal semantics |
| BYTES / GEOMETRY | base64 STRING preserving decoded bytes |

Generated columns retain evaluated values for expressions already supported by the source adapter; expressions are not recreated in Hive. Reassess comparison, ordering and query functions for the destination types, especially wide decimal strings. Full row images and explicit missing-vs-null checks remain required.

First-profile names use ASCII letters/digits/underscore, cannot start with a digit, and are at most128 characters; mapped databases also follow common configuration length limits. Unsupported source names are not silently rewritten. `_rivomesh_` columns are reserved.

## UNIQUE, GSI and ordinary indexes

Hive removed its old indexing feature from3.0; there is no equivalent ordinary B-tree conversion here. [Official index documentation](https://hive.apache.org/docs/latest/language/languagemanual-indexing/). Business secondary indexes are explicitly omitted. Review the differences and set `acknowledgeIndexOmission: true`; initialization refuses secondary indexes without that acknowledgement.

Source business UNIQUE is not enforced in Hive. GSI global routing, uniqueness, covering layout and performance are not retained. ACID/ORC/bucketing are not substitutes. Internal identity/version correctness is preserved. Convergence assumes an authoritative source, exclusive destination writes, complete catch-up and identity-preserving conversions; see [index policy](gaussdb-index-policy.md).

## Connection and deployment

Require `hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager`, `hive.support.concurrency=true`, `hive.query.results.cache.enabled=false`, and managed full-ACID ORC tables/views. Operate Metastore, warehouse, transaction cleanup and compaction; session flags alone are insufficient. [Hive transactions](https://hive.apache.org/docs/latest/user/hive-transactions/).

Only direct binary `jdbc:hive2://host:port/database` is accepted, with optional `auth=noSasl|none` and `ssl=true|false`. Discovery, HTTP, Kerberos, URL credentials, initialization scripts and arbitrary session options are refused. Credentials use separate fields/environment references. `noSasl` is a matching-server option, not the production security default. With `ssl=true`, configure the server certificate and provision its trust root in the JDK 21 runtime that runs the Worker. The direct binary TLS profile on Hive 4.0.1 rejects an untrusted certificate and a different hostname, then verifies snapshot, CDC, Hive restart and Worker restart. Reproduce with `tests/hive-pipeline-run.sh --tls`. The native TLS run uses embedded Derby and one host. [HiveServer2 TLS configuration](https://hive.apache.org/docs/latest/admin/setting-up-hiveserver2/) · [Verification](../verification/README.md#hiveserver2-binary-tls-and-receipt-recovery)

`queryTimeoutSeconds` is1–1800 (default300). Binary socket timeout is bounded to5–120 seconds and internal connect retries are0. A timeout does not prove the statement was absent. Default SQL/response limits are4MiB/16MiB, at most10,000 returned rows; overflow fails rather than confirming truncated results. Events also obey `maxMessageBytes`.

Use a dedicated writer with private metadata-table DDL/read/write and property/description/definition access, plus mapped view DDL/read. Minimum grants depend on the authorization plugin and remain to be verified. Readers should access business views only. `check` is read-only and cannot prove write permissions. Its `hiveIndexPlans` entries expose per-table index actions, required acknowledgement and `columnStorage` types; omission is never reported as an ordinary-index conversion.

A pinned standalone Hive SDK runs in a private classloader without replacing core logging/Jackson/Guava. First use extracts and verifies about42MiB under a private `java.io.tmpdir` cache. Read-only Docker/K8s filesystems need a restricted writable temporary volume; do not share an untrusted cache.

## Confirmation and recovery

Implementation writes versions, reads back actual identity/version/tombstone/values, writes and reads a target receipt, saves Journal transport progress, then advances the destination transaction checkpoint. Physical row count alone cannot confirm an uncertain write.

Reconnect checks ownership, layout, view definition, resource properties and the latest receipt. Established missing objects are not recreated at old progress. Resource UUID is a Rivomesh Metastore property, not independently authenticated storage identity. Coordinate Metastore, warehouse and Journal backups. Arbitrary partial-table/file rollback, forged metadata or partial history loss are not claimed to be fully detected.

The first independent native case passed server restart and refusal of an older nonempty Metastore+warehouse backup while Journal retains newer progress; see the exact release and scope in [evidence](../verification/README.md). Connection failures retry by classification; deterministic structure/permission/data errors pause this destination. Resume retries original data, without changing GTIDs or silently skipping. Pause cannot establish that every in-flight Hive request has been cancelled.

Journal ACK-based reclamation does not reclaim Hive history. Monitor history, tombstones, receipts and ACID delta files separately. Receipt compression, safe history GC, compaction soak and hardware sizing remain unfinished.

## FAQ

**Why append versions instead of ordinary UPDATE/DELETE?** History, versions and tombstones support snapshot replay, uncertain requests, PK moves and keyless identity under one layout. Read the view rather than the physical table.

**Can Hive take over the application?** This analytical layout has neither source cross-table atomicity nor enforced business UNIQUE. Takeover needs a separately designed data model, reconciliation, barrier and constraints.

**Does Hive block other destinations?** Delivery threads are independent; other destinations can progress while Hive is unavailable. Unconfirmed data retains shared Journal space and eventually causes capture backpressure at quota. The first mixed profile passed; Journal exhaustion and the wider fault matrix remain unverified.

**Can an existing nonempty table be adopted?** Arbitrary adoption/overwrite is not implemented. Ownership or shape mismatch is refused. Live DDL, nonempty adoption and repair require later workflows.

**How is the native case reproduced?** After building, run `bash tests/hive-materializer-run.sh`. It operates only its own named volumes and stops the server before coordinated Metastore/warehouse backup/restore. Failed raw logs stay in `target/`; inspect actual scenario coverage rather than relying on a marker alone.

The fixture uses `HIVESERVER2_PID_DIR` on a dedicated ephemeral runtime mount to avoid a stale PID matching a new process after container restart. Metastore and warehouse remain persistent volumes. This fixture correction is not a production Hive HA implementation.

## Query cache and consistent reads

The mixed fixture returned three detail rows but a cached COUNT0. A fresh session with only query-results cache disabled returned COUNT3 while stats optimization remained enabled. This observation does not establish the same problem for every Hive release/deployment. The first supported profile requires the server default and all reader sessions to use `hive.query.results.cache.enabled=false`; the writer session must also disable it. Read-only preflight and write-time checks refuse enabled cache with `HIVE_QUERY_CACHE_DISABLED_REQUIRED`, without silently changing global settings.

Disabling cache only on the writer cannot protect other readers. Do not re-enable it in application connections or manually add rows based on stale cached counts. Correct server/reader settings before check/resume; this does not require resetting data, task identity or checkpoints. The original cache-enabled mixed run was explicitly aborted and is not accepted complete recovery. The cache-disabled profile passed independent materialization/restart/older-backup refusal; the frozen-release complete mixed run passed too; see [evidence](../verification/README.md).

## Java 21 outage and batch verification

The ARM64 fixture uses MySQL 8.4.13 with PostgreSQL 17.12 and HiveServer2 4.0.1 destinations. When Hive stops, PostgreSQL continues and Hive keeps its journal acknowledgement and exact batch receipt. The fixture reads the original and later receipts directly from Hive and checks the same owner, resource UUID and warehouse location after HiveServer2 and Worker restart. Worker restart reuses the original snapshot. After a PostgreSQL constraint violation, replay to that subscription leaves the Hive receipt unchanged.

Build the Temurin 21 JAR and run `bash tests/hive-pipeline-run.sh`. Set `RIVOMESH_TEST_ARTIFACT` to test a different packaged JAR inside the repository. The fixture compiles its acceptance class and restarts a single HiveServer2 with its embedded Derby Metastore and local warehouse volumes. [Hive transactions](https://hive.apache.org/docs/latest/user/hive-transactions/) · [Verification record](../verification/README.md)

### Replace HiveServer2 at its original TLS endpoint

The native process-replacement fixture keeps the independent PostgreSQL catalog, Thrift Metastore and two HDFS DataNodes active. PostgreSQL delivery continues during the HiveServer2 outage. The existing Worker uses the same address to catch up, and the subsequent Worker restart preserves the original snapshot and native receipts. The fixture uses one physical host. [Verification record](../verification/README.md#hiveserver2-replacement-on-the-original-tls-endpoint)

### Metastore Thrift TLS with two endpoints

The external-catalog fixture can enable TLS on both Thrift Metastore endpoints. HiveServer2 uses the fixture trust store. The native probe verifies the trusted endpoints and rejects an untrusted certificate and a hostname mismatch. The failover exercise kills the original Metastore while HiveServer2 and the PostgreSQL catalog stay online. [Hive 4.0.1 Metastore TLS configuration](https://github.com/apache/hive/blob/rel/release-4.0.1/standalone-metastore/metastore-common/src/main/java/org/apache/hadoop/hive/metastore/conf/MetastoreConf.java)

```sh
bash tests/hive-pipeline-run.sh --tls --internal-metastore-tls --metastore-failover \
  --postgres-metastore /path/to/postgresql-jdbc.jar
```

## External PostgreSQL Metastore fixture

Supply the PostgreSQL JDBC driver separately to run the Java 21 pipeline against HiveServer2 4.0.1, a standalone Hive Metastore and a dedicated PostgreSQL 17.12 catalog. The stock Hive schema tool initializes and validates the disposable catalog. The port probe waits for HiveServer2 to accept connections and Rivomesh then runs its normal JDBC checks.

The completed native run passed seven checks. HiveServer2, Metastore and the catalog stopped together while the separate PostgreSQL business destination advanced. After restart, the PostgreSQL system identifier, Hive table ID, resource UUID, owner and warehouse location matched the original catalog. Worker SIGKILL resumed the original snapshot and four Hive batch receipts remained tied to the same resource. Replaying an independent PostgreSQL constraint error preserved the Hive receipts. [Verification record](../verification/README.md#hive-external-postgresql-metastore-full-restart-and-recovery)

```sh
bash tests/hive-pipeline-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar
bash tests/hive-materializer-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar
```

The local-warehouse fixture shares one volume between HiveServer2 and Metastore. The restart retains the same PostgreSQL catalog and warehouse volumes. PostgreSQL catalog promotion requires a separate profile. [Apache Hive Docker setup](https://hive.apache.org/docs/latest/admin/setting-up-hive-with-docker/)

The materializer fixture takes a cold copy of the PostgreSQL catalog and warehouse at acknowledged batch 1. Hive resumes and acknowledges batch 2. Restoring the older, nonempty copy removes the later visible row. Rivomesh reports `HIVE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED` and retains the original batch-2 journal position. [Native backup verification](../verification/README.md#hive-external-metastore-older-backup-refusal)

The isolated Metastore's Hadoop `core-site.xml` grants its notification API to the `hive` identity from the HiveServer2 Compose hostname. Without that entry, HiveServer2 can fail at startup with `get_current_notificationEventId` authorization errors even when the PostgreSQL schema has passed validation. [Hive 4.0.1 notification authorization](https://github.com/apache/hive/blob/rel/release-4.0.1/standalone-metastore/metastore-server/src/main/java/org/apache/hadoop/hive/metastore/HMSHandler.java#L8993-L9027)

### Metastore member failover

Configure HiveServer2 with both Thrift addresses in `hive.metastore.uris` and set `hive.metastore.uri.selection=SEQUENTIAL`. Both Metastore processes use the same PostgreSQL catalog and warehouse. The fixture kills the first Metastore with SIGKILL after the initial snapshot and CDC. HiveServer2 and the PostgreSQL catalog remain running. The second endpoint continues serving the original Hive table IDs, resource UUID, owner and warehouse location. The Worker confirms subsequent CDC, then restarts from the original snapshot and verifies the exact earlier batch receipts. An independent PostgreSQL subscription failure and repair leaves the Hive receipt unchanged.

```sh
bash tests/hive-pipeline-run.sh --metastore-failover --postgres-metastore /path/to/postgresql-42.7.14.jar
```

This single-host profile uses a shared local warehouse volume. Qualify the shared warehouse, catalog failover, and inter-host security separately for production. [Metastore configuration](https://hive.apache.org/docs/latest/admin/adminmanual-metastore-3-0-administration/) · [Native evidence](../verification/README.md#hive-metastore-member-failover)

## HDFS warehouse replica recovery

The HDFS profile runs Hadoop 3.3.6 with one NameNode and two DataNodes on separate named volumes. MySQL CDC feeds Hive ACID ORC and a PostgreSQL target. The fixture kills one DataNode, then restarts HiveServer2 and its external Metastore. Both destinations catch up while Hive uses one live replica. Returning the original DataNode restores two replicas for each existing and newly written warehouse block. [HDFS user guide](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html) · [Native evidence](../verification/README.md#hive-hdfs-warehouse-replica-recovery)

```sh
bash tests/hive-pipeline-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar --hdfs
```

### PostgreSQL catalog promotion

Hive Metastore uses a pgJDBC URL with both hosts and `targetServerType=primary`. The fixture seeds a physical PostgreSQL 17.12 standby and confirms catalog writes with `synchronous_commit=remote_apply`. Before promotion it checks that the standby has replayed the primary cut and fences the old primary. HiveServer2 and Metastore remain online. The original PostgreSQL system ID, Hive table ID, resource ownership and warehouse location are verified. The Worker resumes CDC and reopens the original snapshots after SIGKILL.

```sh
bash tests/hive-pipeline-run.sh --catalog-failover --postgres-metastore /path/to/postgresql-42.7.14.jar
```

The fixture uses operator-driven promotion and one physical host. Validate the production fencer, standby replication privilege, client TLS and replacement replica before returning the topology to its normal durability level. [PostgreSQL standby operations](https://www.postgresql.org/docs/17/warm-standby.html) · [pgJDBC connection properties](https://jdbc.postgresql.org/documentation/use/) · [Native evidence](../verification/README.md#hive-postgresql-catalog-promotion)

### HDFS QJM NameNode promotion

The Hadoop 3.3.6 fixture uses two NameNodes, three JournalNodes and two DataNodes. Hive retains the logical `hdfs://warehouse` URI. The fixture pauses one JournalNode, kills the active NameNode and then promotes the standby through the remaining journal quorum. It checks two healthy replicas of the original warehouse blocks, live HiveServer2 and exact batch receipts. The application resumes CDC and the original Worker snapshots. The former active is returned to the original volume as a standby.

```sh
bash tests/hive-pipeline-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar --hdfs-ha
```

The fixture performs fencing and manual promotion within one physical host. Keep all configured JournalNode addresses resolvable during a member failure. Qualify the production fencer and planned cross-host capacity separately. [HDFS QJM configuration](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

[Native NameNode promotion evidence](../verification/README.md#hive-hdfs-qjm-namenode-promotion)

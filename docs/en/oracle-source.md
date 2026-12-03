# Oracle source, archived capture and preflight

[中文](../zh-CN/oracle-source.md)

The Oracle 26ai profile verifies one writable CDB/PDB, archive mode, force and minimal supplemental logging, source identity and Flashback read access. Archived capture and durable SCN recovery to PostgreSQL were revalidated on ARM64 with Oracle Free 23.26.4.0.0, Temurin 21 and Oracle JDBC 23.26.4.0.0. SO-07 tracks the remaining versions, types, RAC and failover.

1. Provide an Oracle JDBC JAR compatible with your Java runtime alongside the Rivomesh JAR. [Oracle JDBC compatibility](https://docs.oracle.com/en/database/oracle/oracle-database/26/jjdbc/JDBC-getting-started.html)
2. Give the CDB-root account read access to `V_$DATABASE`, `V_$INSTANCE` and the selected PDB in `V_$PDBS`. Configure its `CONTAINER_DATA` visibility for that PDB. Give the PDB account read access to its `V_$PDBS` identity and `SELECT` and `FLASHBACK` on the declared tables. [Oracle container data privileges](https://docs.oracle.com/en/database/oracle/oracle-database/26/dbseg/managing-commonly-and-locally-granted-privileges.html)
3. Configure the two services and uppercase `OWNER.TABLE` names with the [probe example](../../config/oracle-source-probe.yml).

```sh
java -cp 'rivomesh.jar:ojdbc8.jar' io.github.rivomesh.Main probe-oracle config/oracle-source-probe.yml
```

The report includes DBID, the resetlogs SCN, PDB GUID and a common snapshot SCN. It checks a Flashback read in each table at that SCN and reports primary-key presence. For `ORACLE_WRITABLE_PDB_REQUIRED`, verify the PDB is open read/write and the root account can see that PDB. For `ORACLE_PDB_AUTHORITY_MISMATCH`, compare the supplied service and PDB identity.

The [native fixture](../../tests/oracle-source-probe.py) verifies keyed and keyless tables, a historical update/delete and rejection of the root service supplied as the PDB.

Add `--logminer` for the native archive verification. One commit XID contains an update and keyless delete with redo and undo SQL, and the committed-only result excludes a rolled-back insert. [Oracle LogMiner](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html)

Add `archiveWindow.startScn` and `archiveWindow.endScnExclusive` as decimal strings to validate a selected archived interval. The root account needs read access to `V_$THREAD` and `V_$ARCHIVED_LOG`. The check covers the current resetlogs incarnation and one redo thread. `CATALOG_CONTIGUOUS` reports uninterrupted catalog coverage. `ORACLE_ARCHIVE_LOG_GAP` indicates that the archive catalog does not cover the entire interval. Retain the original interval and verify physical files with LogMiner before a recovery.

Set `archiveWindow.decodeCommitted: true` to read the registered archive files with LogMiner. The CDB-root account additionally needs `LOGMINING`, `EXECUTE` on `SYS.DBMS_LOGMNR` and access to `SYS.V_$LOGMNR_CONTENTS`. The report includes the committed transaction count, operation counts and SHA-256 of typed changes. The probe reads the generated redo and undo statements as data. It accepts complete images for supported `NUMBER(p,s)`, `VARCHAR2`, `DATE` and `RAW` columns, and refuses crossing transactions, split redo statements, missing supplemental images and unsupported operations or types. Enable appropriate supplemental logging on each table before recording the interval.

The decoded output includes the last typed commit coordinate with commit SCN and XID. Replay groups complete transactions with per-transaction event ordinals. It refuses an ambiguous sequence if different XIDs share a commit SCN. The native fixture also rotates an initially unarchived suffix and verifies a second distinct commit coordinate.


For Oracle 19c and 21c, set `source.expectedVersion` to `"19"`, `"21"` or the exact database release. Oracle 26ai uses the existing `"23.26"` profile. Native Flashback, an archived LogMiner cut and retention-gap recovery are tracked separately for each family. [Oracle 19c LogMiner documentation](https://docs.oracle.com/en/database/oracle/oracle-database/19/sutil/oracle-logminer-utility.html)

Oracle 19c 19.3.0.0.0 and Oracle 21c XE 21.3.0.0.0 passed snapshot, archive capture and original-SCN restart under amd64 emulation in local Docker. The 19c test pinned the third-party `es9w/oracle19c` image and used 9 GiB and a DBCA initialization option. The end-to-end pipeline ran inside the existing development container. [Recorded version evidence](../verification/first-release-connectors.json)

The authorized Oracle 19.19 ARM64 image can run the disposable CDB/PDB fixture. It exercises Flashback, archived capture and restart at the original SCN, then removes the test container. Pull the image first and provide JDK 21, the application JAR and the Oracle JDBC driver. [Oracle ARM64 image](https://docs.oracle.com/en/learn/ol-db-arm/)

```sh
python3 tests/oracle-source-probe.py \
  --image container-registry.oracle.com/database/enterprise:19.19.0.0 \
  --oracle-platform linux/arm64 --root-service ORCLCDB --oracle-sid ORCLCDB --pdb ORCLPDB1 \
  --expected-version 19 --logminer --pipeline --archive-file-loss --startup-timeout 900 \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --jdbc-driver /path/to/ojdbc11.jar --output target/oracle-source-19c
```

To run the Oracle-to-PostgreSQL recovery fixture in the current development service, add `--dev-container rivomesh-dev-rivomesh-1`. The fixture checks the JAR checksum and uses a separate Controller port, Worker, task directory and journal in the same container. Database fixtures join the development Docker network.

You can also build the image on an ARM64 Docker host using the official scripts and an authorized Oracle 19.19 installer. Save the ZIP under the test workspace and verify the published checksum before building. To use the image built below, pass `--image rivomesh-test/oracle19c:19.19-arm64` to the same fixture. [Oracle ARM downloads](https://www.oracle.com/database/technologies/oracle19c-linux-arm64-downloads.html) · [Official image build guide](https://github.com/oracle/docker-images/blob/main/OracleDatabase/SingleInstance/README.md)

```sh
(
  set -e
  work=target/rivomesh-dev/oracle19-standalone
  installer="$work/LINUX.ARM64_1919000_db_home.zip"
  printf '%s  %s\n' '44e9fa1b5ca84781bb496fe200b9bd648438819f053b4227b74e5622d959f125' "$installer" | shasum -a 256 -c -
  if [ ! -d "$work/docker-images/.git" ]; then
    git clone --depth 1 --filter=blob:none --sparse https://github.com/oracle/docker-images.git "$work/docker-images"
  fi
  git -C "$work/docker-images" sparse-checkout set OracleDatabase/SingleInstance/dockerfiles
  dockerfiles="$work/docker-images/OracleDatabase/SingleInstance/dockerfiles"
  cp "$installer" "$dockerfiles/19.3.0/"
  cd "$dockerfiles"
  ./buildContainerImage.sh -v 19.3.0 -e -t rivomesh-test/oracle19c:19.19-arm64
)
```

Oracle 19c 19.3.0.0.0, Oracle 21c XE 21.3.0.0.0 and Oracle 26ai Free 23.26.4.0.0 passed physical archive loss and recovery. When a registered archive file is absent, capture holds the original SCN, target rows and receipts. Restore the same file and select **Resume after repair** in the console. The task replays the pending transaction from the original cut and preserves its snapshots. Reproduce with `--logminer --pipeline --archive-file-loss`. For the 21c XE fixture also pass `--init-archivelog --root-service XE --pdb XEPDB1`.

## Autonomous AI Database Free qualification

Oracle publishes `ghcr.io/oracle/adb-free` for local development and testing. On 2026-11-27, the public registry returned the following manifest digests and platforms. Use a digest reference for a repeatable run. [Oracle image guide](https://github.com/oracle/adb-free/blob/main/README.md) · [Official image tags](https://github.com/oracle/adb-free/pkgs/container/adb-free)

| Tag | Engine family | Platform | Manifest digest |
| --- | --- | --- | --- |
| `latest` | 19c | `linux/amd64` | `sha256:ce6c0f382de62571eab7112af026717882ba66f6fea44bfca27f6a178d10ba21` |
| `26.9.4.2` | 19c | `linux/amd64` | `sha256:d5ca7827715090a5269a4d02af3656d998615e0c19c75323a4e7a3b2a3220512` |
| `26.9.4.1-26ai` | 26ai | `linux/amd64`, `linux/arm64` | `sha256:17a6f98dc06548379555859091a2a3c28b674e20a8e674eb31790fa7f6bb0488` |

The `linux/arm64` image in the fixed 26ai index has digest `sha256:151cac4bcf3c4b0552975f3e4d5bb6c8d656e6626e31035a3573d2346033a16a`.

The prior local Docker probe used the same `26.9.4.2` manifest from Oracle Container Registry under amd64 emulation. Engine `19.33.0.1.0` started successfully. A local SYSDBA login to its CDB returned `ORA-01017`. The observations apply to that fixed digest. They cover startup and the attempted root login. [Recorded probe](../verification/first-release-connectors.json)

- **Connection and catalog.** Verified with the fixed 26ai ARM64 image, engine `23.26.3.3.0`, Oracle Thin `23.26.4.0.0`, and ATP PDB `MYATP`. The generated `myatp_low` mTLS descriptor used service `myatp_low.adb.oraclecloud.com` on container port 1522. The test trusted the generated server certificate and supplied the generated client keystore. Oracle JDBC refused untrusted and unmatched endpoints before login. The walletless port 1521 closed the TLS exchange before presenting a server certificate in this run. Oracle specifies 4 CPUs, 8 GiB memory, `SYS_ADMIN`, and `/dev/fuse`. [Oracle connection setup](https://github.com/oracle/adb-free/blob/main/README.md#connecting-to-oracle-autonomous-ai-database-free-container)
- **Destination writes and receipts.** Verified on that mTLS profile, with a writable AL32UTF8 PDB, separate business and receipt schemas, and grants scoped to the business schema. The Oracle destination wrote a snapshot and committed transaction, rolled back partial business changes and kept the original receipt when a later transaction hit `ORA-02290`, then reopened from the original sequence and hash in a fresh JVM. Retrying the identical transaction twice advanced the receipt once. The fixture uses synthetic normalized source records. A managed OCI deployment requires separate qualification. [Oracle destination profile](oracle-target.md) · [Native receipt probe](../../tests/oracle/AdbFreeSinkNative.java)
- **Archived CDC source.** The observed ADB Free application service failed the Oracle source preflight with `ORACLE_ROOT_CONTAINER_MISMATCH` and `CAPTURE_PREREQUISITE_FAILED`. Its generated wallet advertised only `MYATP` services. The preflight saw archive and LogMiner metadata and also flagged missing force or supplemental logging. Physical archive registration and SCN recovery remain unverified on ADB Free. The standard Oracle source profile requires access to `CDB$ROOT` and the documented source grants. [Oracle image guide](https://github.com/oracle/adb-free/blob/main/README.md) · [Source prerequisite probe](../../tests/oracle/AdbSourcePrerequisite.java)

Oracle Autonomous AI Database Serverless exposes a LogMiner interface scoped to the connected database and a supplied SCN or time range. Oracle documents that `DBMS_LOGMNR.ADD_LOGFILE` is unavailable through this interface. RivoMesh's archived CDC source registers physical redo files through that procedure from the CDB root. An application PDB connection leaves this source capability unverified. [Oracle Autonomous LogMiner](https://docs.oracle.com/en/cloud/paas/autonomous-database/serverless/adbsb/autonomous-logminer.html)

### ADB Free JDBC preflight

Run the [qualification harness](../../tests/oracle/AdbFreeQualification.java) from the repository root with JDK 21 or later, the RivoMesh application JAR and `ojdbc11.jar`. Use the intended executor's network and JVM truststore, and configure its client keystore for mTLS. Supply the strict TCPS URL in `RIVOMESH_ADB_URL`, the uppercase application account in `RIVOMESH_ADB_USER`, and its password in `RIVOMESH_ADB_PASSWORD`. Use the DNS name verified by the listener and database certificates. An example address is `jdbc:oracle:thin:@tcps://adb-free.example:1522/myatp_low.adb.oraclecloud.com?ssl_server_dn_match=true&oracle.net.ssl_allow_weak_dn_match=false`.

```sh
java -cp 'rivomesh.jar:ojdbc11.jar' tests/oracle/AdbFreeQualification.java \
  ghcr.io/oracle/adb-free@sha256:151cac4bcf3c4b0552975f3e4d5bb6c8d656e6626e31035a3573d2346033a16a \
  23.26.3.3.0 MYATP CATALOG_OWNER
```

The example pins the verified ARM64 image. Replace `CATALOG_OWNER` with the uppercase schema name. For another image or PDB, supply its manifest digest, exact five-part engine version, and PDB name. The JSON report records the declared digest, observed version, database and service, and server-reported `tcps`. The harness checks the login identity and reports up to ten visible tables for the selected owner, with a flag when more are visible. It exits with status `1` on failure.

Append `--fixture-write` only for a disposable, writable AL32UTF8 schema owned by the login account. The harness observes a commit and a rollback from a second JDBC session, then purges the table created by that run. Run the native receipt probe in separate `initialize` and `resume` JVMs to verify destination receipt recovery. It uses receipt owner `RIVOADBFIX`, business owner `RIVOADBBIZ`, writer password `RIVOMESH_ADB_PASSWORD`, and owner password `RIVOMESH_ADB_BUSINESS_PASSWORD`.

The local harness tests cover input and session identity validation and scoped cleanup after a failed commit. [Focused harness tests](../../tests/oracle/AdbFreeQualificationTest.java)

## Oracle pipeline

For saved connections, use a service name to address a specific PDB. The CDB root also accepts a configured listener SID. TCP service URLs may contain an ordered host list, such as `jdbc:oracle:thin:@//db1:1521,db2:1522/FREEPDB1`. Each endpoint must lead to the expected database and container. Use the root and PDB as separate saved source connections. Verify the deployment trust configuration before using single-DNS-host TCPS.

Use [the V1 example](../../config/oracle-source-v1.yml) with `source.type: ORACLE`. The first experimental profile uses Oracle 26ai Free 23.26.4.0.0 on ARM64 and PostgreSQL 17.12. Declare uppercase source owners and tables, owner-to-destination schemas and one writable PDB. The root account additionally needs read access to `V_$TRANSACTION` and `V_$PDB_INCARNATION`, plus the archive and LogMiner permissions above. Use all-column supplemental logging for each selected table. The PDB account reads the selected tables, their metadata and the common Flashback SCN.

```sh
java -cp 'rivomesh.jar:ojdbc8.jar' io.github.rivomesh.Main check config/oracle-source-v1.yml
java -cp 'rivomesh.jar:ojdbc8.jar' io.github.rivomesh.Main run config/oracle-source-v1.yml
```

For the UI, launch the runtime that owns the Worker (`serve` in combined mode or `agent` in a separated cluster) with the same classpath. In New task choose **Oracle** or import the V1 task. Enter the CDB root and PDB services separately, the PDB name and uppercase `OWNER.TABLE` selections. Map each source owner to a destination schema or message namespace and run **Check** on the assigned Agent before starting. The supervised Worker inherits the separately supplied Oracle JDBC driver from the owner’s classpath. The profile supports bounded `NUMBER(p,s)`, `VARCHAR2`, `DATE` and `RAW` in keyed and keyless rows. The snapshot uses one SCN per capture start. An interrupted unfinished snapshot can restart from a new Flashback view while completed snapshots remain reusable.

Capture polls closed archive segments. The durable coordinate binds CDB DBID and resetlogs, PDB GUID, UID and incarnation, captured SCN and the retained archive floor. A transaction already open at the snapshot can hold that floor back. When its commit lands in a closed archive, the complete transaction enters the journal. The floor advances only after coverage passes the SCN of a later active-transaction sample. Retain archives starting from the reported floor. Verify archive rotation and retention under the real workload.

A missing archive, unsupported record, ambiguous ordering or unreviewed DDL stops capture with the previous durable position. Use the capture review and preserve the source and journal. Source promotion, RAC, online-redo capture, native binary JSON, LOBs, other generated expressions and further target profiles require separate acceptance. [Oracle active transactions](https://docs.oracle.com/en/database/oracle/oracle-database/26/refrn/V-TRANSACTION.html) · [PDB incarnation](https://docs.oracle.com/en/database/oracle/oracle-database/26/refrn/V-PDB_INCARNATION.html)

### Capture profiles requiring a native environment

| Profile | Native pass condition |
| --- | --- |
| RAC with multiple redo threads | Interleave commits on independent instances. Verify mandatory archive sequences on each thread and preserve the original durable SCN and cross-thread commit order through instance loss. Missing required archives freeze progress. |
| Data Guard promotion | Switch roles and cut the former primary connection. Verify DBID, PDB GUID, resetlogs incarnation, archive coverage and original XIDs on the new primary before reconciling delivery. A divergent branch or missing required history holds the original checkpoint. |
| BasicFiles and SecureFiles LOBs and OSON | Use a licensed environment to prove a capture path with full images. XStream Out is a candidate. Verify chunked values, partial writes, repeated writes in one transaction, rollback, deletes, SQL NULL and replay. Compare each change's previous and next bytes and transaction position. |

The local Oracle Free profile covers one instance and one PDB. Traditional LogMiner lacked reliable LOB undo and OSON images in the tested cases. A Flashback read at a commit SCN verifies the final committed state of successive changes. Oracle licenses the XStream APIs through Oracle GoldenGate. Verify support for each type and chunk format on the deployed version. [Oracle edition matrix](https://docs.oracle.com/en/database/oracle/oracle-database/26/dblic/Licensing-Information.html) · [LogMiner limitations](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html) · [Oracle XStream](https://docs.oracle.com/en/database/oracle/oracle-database/26/xstrm/introduction-to-xstream.html)

For local testing, use the real single-PDB engine with two fault models. Archive coverage checks SCN spans and sequence numbers independently by thread and ignores redundant copies. The two-thread model refuses a missing sequence or SCN span even when another thread covers the same window. The runnable source still requires a single redo thread. The connection model sends two loopback routes to one Oracle Free instance. The running task holds its cut when both routes are down and resumes through the second route with the original DBID, PDB incarnation, snapshots and SCN lineage. Run the fixture with `--logminer --pipeline --source-endpoint-failover`. [Oracle JDBC routing](https://docs.oracle.com/en/database/oracle/oracle-database/26/jjdbc/data-sources-and-URLs.html) · [Archive sequences](https://docs.oracle.com/en/database/oracle/oracle-database/26/rcmrf/archivelogRecordSpecifier.html) · [Verification](../verification/README.md#oracle-archive-thread-coverage-and-jdbc-route-failover)

Oracle publishes `container-registry.oracle.com/database/rac:latest` and a Podman deployment guide for Oracle Linux. Verify binary terms and RAC entitlement before using it. Data Guard requires a database edition with that feature and an actual standby configuration. Two routes to one database cover transport failover. Role changes and cross-instance commit ordering require their respective topologies. [Oracle RAC container guide](https://github.com/oracle/docker-images/tree/main/OracleDatabase/RAC/OracleRealApplicationClusters) · [Oracle edition matrix](https://docs.oracle.com/en/database/oracle/oracle-database/26/dblic/Licensing-Information.html)

#### Full-image journal for application-managed writes

The local Oracle Free profile uses a managed writer that locks a row, reads its previous values, performs the business change and inserts ordered image chunks in the same Oracle transaction. The journal table uses scalar columns and `RAW` supported by the current LogMiner profile. Rivomesh sends its snapshot and archive CDC to PostgreSQL. The journal preserves BLOB bytes, encodes CLOB as UTF-8 and retains the native JDBC OSON bytes. Each value has a digest and chunk order. The consumer can distinguish an absent row, SQL NULL and JSON null.

This profile requires the application to route related DML and piecewise `DBMS_LOB` writes through the managed writer. Consumers reassemble images by event and column. Direct LogMiner capture of existing business tables retains the original preflight limits. Oracle documents paths where piecewise LOB updates bypass table DML triggers. The fixture writes the images explicitly in the transaction performing the update. Reproduce with `tests/oracle-source-probe.py --logminer --pipeline --managed-image-journal` and the application and Oracle JDBC arguments. [Oracle LOB restrictions](https://docs.oracle.com/en/database/oracle/oracle-database/26/adlob/LOB-restrictions.html) · [Fixture](../../tests/oracle/ManagedImageJournal.java)

### RAW and Redis Streams

Oracle Free 23.26.4.0.0 can deliver PostgreSQL and Redis Streams in the same V1 task. Add a `REDIS_STREAMS` target with the source owner-to-namespace mapping and a dedicated persistent stream. PostgreSQL stores supported `RAW(1..2000)` as `bytea`. Redis schema events describe the column as `BYTES` with its declared maximum length, and row events use Base64 for the bytes. SQL `NULL` stays separate. Capture reads the Flashback snapshot through JDBC and parses the archived `HEXTORAW` literals in matching redo and undo images. A LogMiner continuation record still stops the task at its previous SCN. [Oracle HEXTORAW](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/HEXTORAW.html)

Run the disposable native fixture with `--logminer --pipeline --redis --raw-values` and the packaged JDK 21 JAR and Oracle JDBC driver. It verifies nulls and duplicate keyless rows, the exact binary rows and messages, and resumption at the original SCN after stopping both Worker and Controller. The Redis stream retains the original IDs and snapshots and records the native transaction SCN and XID. Other broker topologies and Oracle-to-target combinations require their own operational qualification. [Native fixture](../../tests/oracle-source-probe.py) · [Evidence](../verification/README.md#oracle-raw-and-redis-streams)

Add `--clickhouse` to verify Oracle Free to ClickHouse 25.8.33.6 alongside PostgreSQL and Redis Streams. ClickHouse retains exact RAW bytes, SQL NULL and keyless row counts through snapshots, archive replay and restart.

Use `--logminer --pipeline --raw-values --rabbitmq` for the RabbitMQ 4.1.4 profile. The fixture sends Oracle Flashback snapshots and archived transactions to RabbitMQ and PostgreSQL, checks original SCN and XID, and restarts the single broker on the same storage and endpoint. After the Worker resumes, the original AMQP event IDs and snapshot IDs remain and offline archive work is delivered. [Native verification](../verification/README.md#oracle-to-native-rabbitmq)

Use `--logminer --pipeline --raw-values --classic` to verify one ActiveMQ Classic 5.19.12 KahaDB broker and a PostgreSQL subscription. The read-only OpenWire browser checks native JMS IDs and raw payload hashes before and after broker restart. The Worker resumes from the original SCN and confirms the offline transaction with its native XID. Original snapshot IDs and exact RAW and keyless row images survive the restart. [Native verification](../verification/README.md#postgresql-and-oracle-to-native-activemq-classic)

Oracle Free also passed RocketMQ 5.5.0 as a single synchronous master. Native pull readback preserves the original queue and CommitLog offsets and bytes. Archived work resumes at the original SCN after the Broker and Worker restart. Reproduce with `--logminer --pipeline --raw-values --rocketmq`. [Native verification](../verification/README.md#oracle-to-native-rocketmq)

Oracle Free 23.26.4.0.0 now has bounded native snapshot, archived CDC and original-SCN recovery evidence for all 18 implemented destination products. Pulsar 4.0.14 and Artemis 2.57.0 each preserve the previous native message positions and raw bytes after broker SIGKILL. Flashback snapshots remain unchanged. RAC, binary JSON and complete LOB image capture remain open. [Native verification](../verification/README.md#oracle-to-native-pulsar-and-artemis)

### MySQL destination

Oracle Free 23.26.4.0.0 to MySQL 8.4.13 passed Flashback, archive CDC and original-SCN restart with the `--mysql-target --raw-values` fixture. MySQL stores Oracle civil `DATE` as `DATETIME(6)` and `RAW(n)` as `VARBINARY(n)`. New destination tables use `utf8mb4_0900_bin`. Existing VARCHAR primary keys need the same binary NO PAD collation to preserve keys with distinct trailing spaces. Existing RAW columns must be sufficiently wide VARBINARY. [MySQL Unicode collations](https://dev.mysql.com/doc/refman/8.4/en/charset-unicode-sets.html)

Use **Check** before starting. A source NUMBER scale above 30 returns `ORACLE_MYSQL_DECIMAL_SCALE_UNSUPPORTED` so the task can review that projection before creating a target table. Native InnoDB column, row and key size limits apply. The fixture preserves a 38-digit NUMBER, a DATE in a civil-clock gap, SQL NULL and distinct text and RAW keys. Committed key changes and the offline transaction retain the original target snapshot IDs after restart. [MySQL DECIMAL limits](https://dev.mysql.com/doc/refman/8.4/en/precision-math-decimal-characteristics.html) · [InnoDB limits](https://dev.mysql.com/doc/refman/8.4/en/innodb-limits.html)

### OceanBase MySQL-mode destination

In the V1 wizard select **Oracle** as the source and **OceanBase** as the target. Map each selected Oracle owner to a destination database in one MySQL-mode user tenant. Connect with `jdbc:mysql://` and a tenant account such as `rivomesh@business`. Oracle `DATE` maps to `DATETIME(6)` and `RAW(n)` maps to `VARBINARY(n)`. The current NUMBER projection supports scales up to 30. [OceanBase configuration](oceanbase.md)

Run **Check** before starting. The tenant must provide `utf8mb4_0900_bin` and distinguish case, trailing spaces and distinct Unicode encodings. A failed collation check returns `OCEANBASE_ORACLE_BINARY_COLLATION_REQUIRED`. Existing text primary keys need VARCHAR columns with that collation. Use `--logminer --pipeline --raw-values --oceanbase-target` to reproduce Flashback, archived CDC and original-SCN restart. [Native fixture](../../tests/oracle-source-probe.py)

Oracle Free 23.26.4.0.0 and OceanBase CE 4.3.5.6 passed exact `NUMBER(38,12)`, civil DATE, SQL NULL and duplicate counts. After Controller and Worker SIGKILL, OceanBase reused the original SCN and target snapshots. With `lower_case_table_names=1` the tenant stores physical table names in lowercase. [Verification](../verification/README.md#oracle-to-native-oceanbase)

### openGauss A-mode destination

In the V1 wizard select **Oracle** and **openGauss**. Map the Oracle owners explicitly to openGauss schemas. Use `product: OPENGAUSS`, a `jdbc:postgresql://` URL and the bundled Gauss JDBC driver. Check requires an openGauss A-mode database. Commercial distributed GaussDB needs separate native multi-CN/DN acceptance for Oracle sources. [Gauss index policy](gaussdb-index-policy.md)

Oracle `DATE` maps to `TIMESTAMP(6)` without a time zone, `RAW(n)` maps to `BYTEA`, and NUMBER retains precision and scale. New text primary keys use `VARCHAR COLLATE pg_catalog."C"` to retain trailing spaces and case distinctions. Existing text keys need the same declaration. The Worker reports `OPENGAUSS_ORACLE_TEXT_KEY_COLLATION_REQUIRES_PLAN` on a mismatch. This profile verifies primary keys and keyless row identity. Review Oracle secondary indexes separately.

Oracle Free 23.26.4.0.0 to openGauss 7.0.0-RC3 A mode passed Flashback, archived CDC and forced restart at the original SCN. The fixture checks `NUMBER(38,12)`, SQL NULL, text and RAW key moves and keyless duplicates. Reproduce with `--logminer --pipeline --raw-values --gauss-target`. [Native fixture](../../tests/oracle-source-probe.py) · [Verification](../verification/README.md#oracle-to-native-opengauss)

### GBase 8c destination

The native GBase 8c V6 S1.3.0B19 PG/UTF8 profile maps Oracle owners to GBase schemas. Select **GBase 8c** in the V1 wizard and run **Check** with the vendor JDBC driver. Oracle `DATE` maps to a timestamp without a time zone, `RAW(n)` maps to `BYTEA`, and `NUMBER(38,12)` remains exact. Text keys retain trailing spaces. The fixture verifies text and RAW primary-key changes, deletion of one keyless duplicate and original-SCN recovery after forced restart. [GBase 8c target profile](gbase8c.md) · [Verification](../verification/README.md#oracle-to-native-gbase-8c)

### Kingbase destination

Oracle Free 23.26.4.0.0 to KingbaseES V009R001C001B0025 in PG/UTF8 mode passed the `--kingbase-target --raw-values` fixture. The target stores Oracle civil DATE as a timestamp without time zone and RAW as bytea. Text and RAW key changes, exact NUMBER and SQL NULL survive the original-SCN restart alongside the PostgreSQL subscription. [Kingbase target profile](kingbase.md)

### Dameng destination

Oracle Free 23.26.4.0.0 to Dameng 8.1.4.80 passed Flashback, archived CDC and original-SCN restart in native mode 0 with UTF-8, case sensitivity and `BLANK_PAD_MODE=1`. The fixture checks civil DATE including the time of day, exact `NUMBER(38,12)`, SQL NULL and distinct text and RAW keys. Oracle `RAW(n)` in the source profile fits the Dameng VARBINARY projection. A key change captured in the archives and a later offline commit reach Dameng and PostgreSQL with their original snapshots. [Dameng target profile](dm.md)

In the V1 task wizard select **Oracle** and **DM**, map each selected owner to a Dameng schema, and run **Check**. Supply the Oracle and Dameng JDBC drivers on the Worker host. To rerun the fixture, add `--logminer --pipeline --dm-target --raw-values` to the Oracle probe command above. [Native fixture](../../tests/oracle-source-probe.py) · [Evidence](../verification/README.md#oracle-to-native-dameng)

### Doris destination

Oracle Free 23.26.4.0.0 passed Flashback, archived CDC and original-SCN Worker restart with the Doris 4.1.3 all-in-one target and a PostgreSQL subscription. Doris preserves the Oracle civil DATE as text and RAW as Base64. The fixture checks exact `NUMBER(38,12)`, SQL NULL, trailing spaces in text keys, changes to text and RAW keys, and duplicate keyless rows. Use `--logminer --pipeline --doris-target --raw-values` with the native Oracle fixture. [Doris target profile](doris.md) · [Evidence](../verification/README.md#oracle-to-native-doris)

### Hive destination

Oracle Free 23.26.4.0.0 to Hive 4.0.1 with the embedded Derby metastore passed Flashback, archived CDC and Worker restart at the original SCN. The ACID view retains exact `NUMBER(38,12)`, Oracle civil DATE as text, Base64 RAW and SQL NULL. Both text and RAW key changes are visible, and deleting one duplicate leaves one original keyless occurrence. The fixture compares Hive’s native receipts across restart and verifies the offline commit. Use `--logminer --pipeline --hive-target --raw-values` with the native Oracle fixture. [Hive target profile](hive.md) · [Evidence](../verification/README.md#oracle-to-native-hive)

### Kafka and Redis Streams destinations

New tasks can replay from a prepared SCN to changes-only messaging destinations. Record the cut from a connection check before the replay window. Keep the corresponding archive files and the same table schema. [Prepared SCN procedure](pipeline.md#start-at-a-prepared-oracle-scn)

The native single-PDB fixture sends Oracle Flashback snapshots and archived transactions to Kafka 4.1.2 and Redis Streams 7.4.2 alongside PostgreSQL. Events retain Oracle schema metadata, the commit SCN and XID, and exact RAW row images. After Controller and Worker SIGKILL, both brokers retain the original snapshot identifiers and previously published positions. The offline transaction appends at the original Oracle cut. Consumer applications track their own processing and deduplicate stable event IDs.

In the V1 wizard choose **Oracle** and the broker as a destination. Map each selected owner to its event namespace. Reproduce with `--logminer --pipeline --raw-values --kafka --redis`. [Messaging configuration](messaging.md) · [Verification](../verification/README.md#oracle-to-native-kafka-and-redis-streams)

### NATS JetStream destination

The native `--logminer --pipeline --raw-values --jetstream` fixture sends Oracle Free 23.26.4.0.0 to a single NATS 2.11.8 file-backed stream and PostgreSQL. Events retain the Oracle SCN, XID and RAW row images. The fixture restarts the broker on its original volume while the Controller and Worker are stopped, verifies the original stream sequences and payloads, then applies archived transactions from the original SCN without replacing snapshot identifiers. [Messaging configuration](messaging.md#nats-jetstream) · [Verification](../verification/README.md#oracle-to-native-jetstream)

### Restart the same Oracle instance

The native fixture uses Oracle `SHUTDOWN ABORT` and `STARTUP` behind the same
listener. During the outage, the task keeps its durable SCN, target receipt and
snapshot IDs. Once the original PDB opens and the next log is archived, the task
continues automatically and verifies the original DBID and incarnations. A
separate Oracle Free image restart reran initialization and reached a PDB DDL
stop. Treat that as a DDL review at the recorded SCN. RAC and Data Guard promotion
require their own qualification. [Native verification](../verification/README.md#oracle-source-instance-abort-and-restart)

### Archived DDL review


When a selected PDB's archived DDL stops capture with `ORACLE_REDO_DDL_REQUIRES_PLAN`, open **Capture recovery** on the failed task or call its read-only `GET /api/tasks/{id}/capture-recovery` endpoint. The report binds the error generation and the last durable checkpoint hash. The `CURRENT_ORACLE_PDB_CATALOG_VS_JOURNAL` comparison uses the last recorded schema version and digest for each selected table, plus a separate digest of the definition visible now. It reports changes in supported column names, types, sizes, nullability, column order and the recorded primary key. Checkpoint admission checks that the retained Oracle source is eligible to revisit the cut.

The current catalog may reflect later DDL. It cannot establish the historical shape or the SQL at the blocked archive record. Oracle's versioned LogMiner dictionary tracking requires a different dictionary mode than the current online catalog reader. An unsupported shape or unavailable catalog check produces an `UNAVAILABLE` result with its source error. An unchanged visible definition can coexist with a blocked DDL record because the selected tables or the recorded metadata may omit the changed object. Preserve the archive floor and review a replacement baseline. Applying or advancing past Oracle DDL requires a separate approved transition. [Oracle LogMiner dictionary tracking](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html)

The disposable acceptance fixture uses `tests/oracle-source-probe.py --logminer --pipeline --ddl-review` with a Temurin 21 artifact and the Oracle JDBC driver. It compares the first current schema, a later edit and an unsupported current shape against the same recorded checkpoint.

When the stopping scan supplies a complete `USER DDL` or `INTERNAL DDL` row with verified PDB identity, the report also includes `blockedArchiveEvent`. The top-level `USER DDL (PlSql=0 RecDep=0)` form seen on Oracle Free 26ai qualifies. The report records the SCN, `RS_ID`, `SSN`, archive window and SHA-256 of the SQL text as read by JDBC. The journal stores the fingerprint with the failure generation under the capture lease. It checks the checkpoint hash again when serving the report. A subsequent catalog query or archive scan cannot substitute a different row for that failure. The journal keeps at most one observation per pipeline. A newer failure can replace the stored observation under its own generation.

An older failure, incomplete row or failed evidence write returns `ORACLE_DDL_EVIDENCE_UNRECORDED`. A corrupted or differently bound record returns `ORACLE_DDL_EVIDENCE_INVALID`. Both leave the existing DDL stop in force. The fingerprint documents the observed row from the online catalog session. Approval of a nullable column addition still needs the historical dictionary and complete DML at the boundary, a verified schema delta and target receipts at the original cut. Add `--ddl-fingerprint` to the disposable DDL review fixture to compare the stored hash with the archive record and then archive a later DDL and DML.

Capture recovery rereads the retained interval at the original SCN. When the exact verified archive event adds a nullable `NUMBER(p,s)`, `DATE` or `RAW(n)` column to a selected table, it returns `blockedArchiveOperation` with the owner, table, column and type-specific details. Another DDL shape appears as `UNCLASSIFIED`. A failed reread appears as `UNAVAILABLE`. The API exposes typed fields and the original digest. The operation stays blocked for review.

Oracle Free 26ai returned LogMiner status 2 for DML before an `ADD NUMBER` when read using the current online catalog. An independently extracted dictionary in redo and `DDL_DICT_TRACKING` returned the original and new column layouts with status 0 and identical bytes on both reads. Use `--logminer --ddl-dictionary-evidence` to reproduce the DBA-side test. Online catalog mining is the default Worker profile. [Oracle LogMiner dictionary tracking](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html) · [Evidence](../verification/README.md#oracle-archived-dictionary-and-ddl-operation-review)

### Track the archived dictionary

The opt-in `source.oracle.archiveDictionaryStartScn` profile uses archived dictionary tracking from the first baseline. As DBA in the CDB root, record `CURRENT_SCN` immediately before extracting the database dictionary with `DBMS_LOGMNR_D.BUILD` and `STORE_IN_REDO_LOGS`. Archive the completed dictionary, then configure the recorded decimal value as a quoted string. Maintain supplemental logging and retain one continuous set of archived redo from that SCN through the capture head. The configured value is part of the journal and source position identity. Use a separate baseline for a different dictionary floor. [Oracle LogMiner dictionary tracking](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html)

This limited profile covers one PDB and one redo thread. The Worker reuses the mining session when the same archive file sequence grows. It restores the stored schemas when all source snapshots are already complete. At the original DDL boundary, the Worker publishes old-layout transactions and lets existing subscriptions drain before approval of the supported nullable column addition. The approved source cut is the verified commit SCN of the archived DDL. Oracle Free 26ai passed 18 native checks, including restart and replay of later transactions in the same archive to two PostgreSQL targets with their original snapshots. The archive file bound and data type limits still apply. [Fixture](../../tests/oracle-source-probe.py) · [Verification](../verification/README.md#oracle-mixed-archive-replay-after-ddl-approval)

### Apply a reviewed Oracle column addition

Oracle Free 26ai single-PDB capture supports a reviewed addition of one nullable `NUMBER(p,s)`, `DATE` or `RAW(n)` column to a table with a primary key. PostgreSQL stores Oracle `DATE` as `timestamp without time zone` and `RAW(1..2000)` as `bytea`. Other DDL forms remain paused for review. The PostgreSQL targets and external PostgreSQL journal must share the JDBC endpoint, database and connection user. The retained closed archive must contain the exact positively matched DDL. The online dictionary profile requires all selected transactions through the closed archive SCN to be drained. The tracked dictionary profile requires selected transactions through the verified DDL commit SCN to be drained. The live catalog must match the original table layout plus the one column. Existing snapshots and target receipts must be complete and caught up.

1. Open **Capture recovery**, then **Review Oracle column addition**. Check the event SCN, target tables and digest. The plan binds the original source checkpoint and the closed SCN it will record.
2. Confirm **Apply reviewed column addition**. Both PostgreSQL target schemas, the versioned source definition, the captured SCN and the approval receipt commit in one PostgreSQL transaction. Existing rows receive SQL NULL in the new column. The task stays paused.
3. Select **Resume**. Both subscriptions continue from the approved closed SCN and keep their original snapshot IDs.

`ORACLE_DDL_PRECEDING_TRANSACTIONS_REQUIRE_REPLAY` preserves the old cut if selected work still needs to be delivered. Preserve the original archives and historical dictionary for review when the window contains mixed DML and DDL. The profile requires a separately reviewed migration for other schema shapes, standalone journals or independent target databases.

Send `expectedRevision` and `failureGeneration` to `POST /api/tasks/{id}/oracle-column/review`. Send the returned `approvedSha256` with the same fields and an `X-Request-ID` to `POST /api/tasks/{id}/oracle-column/apply`. In the Oracle JDBC classpath profile, the equivalent CLI commands are `plan-oracle-column config.yml failureGeneration` and `apply-oracle-column config.yml failureGeneration approvedSha256 requestId`. [Native execution and rollback](../verification/README.md#oracle-approved-nullable-number-addition)

### Savepoints and partial rollback

Archived capture uses LogMiner with `COMMITTED_DATA_ONLY`. On Oracle Free 26ai 23.26.4.0.0, the nested `SAVEPOINT` and `ROLLBACK TO` fixture produced seven canceled changes and seven compensation records in the unfiltered archive. The committed-only scan returned the four surviving changes for that transaction on both reads. The test covers successive changes to the same keyed row, a canceled primary-key change, a canceled delete and duplicate keyless rows. [Oracle LogMiner](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html) · [Oracle redo record fields](https://docs.oracle.com/en/database/oracle/oracle-database/26/refrn/V-LOGMNR_CONTENTS.html)

This acceptance covers the tested scalar columns on a single Oracle instance and closed archives. If a selected row still exposes a rollback flag, capture can stop with `ORACLE_REDO_PARTIAL_ROLLBACK_UNSUPPORTED` in the `SOURCE_DECODE` phase. Inspect the capture status with the DBA and retain the reported SCN, its archive floor and the journal. The target's skip and row repair workflows apply to journaled transactions. A source decode failure must be resolved at the source or through a reviewed rebuild from a new baseline.

Reproduce the closed-archive and Flashback comparisons with `tests/oracle-source-probe.py --logminer --savepoint-evidence`, the Temurin 21 JAR and the Oracle JDBC driver. Add `--pipeline --savepoint-pipeline` to check independent PostgreSQL subscriptions with separate data and metadata schemas, including original snapshots and target receipts after a forced Controller and Worker restart.

### BLOB and CLOB preflight

For a selected Oracle table with `BLOB` or `CLOB`, preflight checks the storage mode in `ALL_LOBS` and refuses archived capture. `ORACLE_SECUREFILES_LOB_UNDO_UNAVAILABLE` identifies SecureFiles, for which LogMiner does not supply LOB undo SQL. `ORACLE_BASICFILES_LOB_REQUIRES_PROFILE` identifies BasicFiles, which needs a separate complete-image and replay profile. `ORACLE_LOB_STORAGE_UNPROVEN` applies to partitioned LOBs or when the reader cannot determine the storage mode. [Oracle LogMiner data types and SecureFiles](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html) · [Oracle ALL_LOBS](https://docs.oracle.com/en/database/oracle/oracle-database/26/refrn/ALL_LOBS.html)

On Oracle Free 26ai 23.26.4.0.0, Flashback recovered the original nonempty values for BasicFiles and SecureFiles BLOB and CLOB. All 12 short-value updates for those tables yielded undo SQL with `PAYLOAD = NULL`, including updates with a known non-NULL prior value. A two-byte or two-character write into a 5,000-unit value emitted `SEL_LOB_LOCATOR` and `LOB_WRITE` records with status 2 and no undo. Two scans of the closed archive returned the same 30 records byte for byte. To reproduce with a disposable database and the source probe, add `--logminer --lob-evidence --lob-preflight` and supply the JAR and Oracle JDBC driver.

When preflight refuses a table, check the selected owner, table and LOB storage with the database administrator. Keep the durable SCN and its archives when investigating an existing job. If that table must migrate, arrange a separate LOB-capable migration and verify the contents before cutover. LOB locators and fragments alone cannot serve as full values, and empty LOBs have a different meaning from SQL NULL.

### Character data and padding

The Oracle source profile admits `VARCHAR2` with byte or character length semantics. It also admits `CHAR` when the PDB database charset is `AL32UTF8`, and `NVARCHAR2` and `NCHAR` when the PDB additionally uses `AL16UTF16` as its national charset. The three added types must be declared with at most 4,000 bytes in the Oracle dictionary. Preflight reports `ORACLE_CHARACTER_CHARSET_UNSUPPORTED` or `ORACLE_CHARACTER_STORAGE_UNSUPPORTED` when these checks fail. The PostgreSQL target stores the source character values in variable-length text, including the padding supplied by Oracle. [Oracle character types](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Data-Types.html)

Oracle Free 26ai 23.26.4.0.0 preserved supplementary characters, combining code points, quotes and trailing spaces in the tested Flashback and archived transactions. Empty character input became SQL NULL. Oracle padded `CHAR(8 CHAR)` by characters and `NCHAR(8)` by UTF-16 code units. LogMiner emitted escaped `UNISTR` literals for the national character rows and column extraction matched Flashback across 60 required images. Capture validates Unicode escapes and paired surrogates without executing the generated SQL. [Oracle nulls](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Nulls.html) · [Oracle UNISTR](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/UNISTR.html)

The restart acceptance used two PostgreSQL 17.12 subscriptions. Each kept its original snapshots and matched Oracle Flashback byte for byte through archived inserts, updates, SQL NULL assignments and keyed or keyless deletes. The Controller and Worker were forcibly stopped before the last two transactions. Reproduce archive and Flashback checks with `tests/oracle-source-probe.py --logminer --character-evidence`, Temurin 21 and the Oracle JDBC driver. Run the independent dual-subscription restart fixture with `--logminer --pipeline --character-pipeline`.

### Native binary JSON

The Oracle SQL `JSON` type stores OSON. Rivomesh preflight returns `ORACLE_REDO_COLUMN_TYPE_UNSUPPORTED` for a selected table with that type. In a disposable Oracle Free 26ai 23.26.4.0.0 PDB, enabling all-column supplemental logging succeeded, but traditional LogMiner returned 24 native JSON table records with status 2 and `Unsupported` in both SQL image fields. Four transactions covered keyed and keyless inserts, whole-document updates, path updates and deletes. LogMiner decoded each regular `VARCHAR2` marker, and both reads of the closed archive returned identical records. [Oracle JSON data type](https://docs.oracle.com/en/database/oracle/oracle-database/26/adjsn/json-data-type.html) · [Oracle LogMiner supported types](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html)

The local PDB LogMiner session recovered all four scalar control values. For the 24 native JSON records, `COLUMN_PRESENT` reported zero for both images and `MINE_VALUE` returned SQL NULL. Those results indicate absent images. Flashback JDBC could still read the full documents, distinguish SQL NULL from JSON null and preserve typed date and binary scalars with `OracleJsonValue`. On the tested driver, `getBytes()` on the native JSON column returned UTF-8 JSON text. The diagnostic uses `tests/oracle-source-probe.py --logminer --native-json-evidence` with a Temurin 21 runtime and the Oracle JDBC driver. [Oracle LogMiner column extraction](https://docs.oracle.com/en/database/oracle/oracle-database/26/arpls/DBMS_LOGMNR.html) · [Oracle JDBC JSON value types](https://docs.oracle.com/en/database/oracle/oracle-database/26/jajdb/oracle/sql/json/OracleJsonValue.html)

### Textual JSON columns

An Oracle `VARCHAR2` column declared with up to 4,000 bytes maps to PostgreSQL `jsonb` when an enabled, validated, nondeferrable `CHECK` tests that single column for strict JSON and unique object keys. The check can be declared at column or table level. Other `VARCHAR2` columns retain their string mapping. [Oracle SQL/JSON constraints](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/is-json-condition.html)

```sql
CREATE TABLE RIVO_APP.DOCUMENTS (
    ID NUMBER(12) PRIMARY KEY,
    PAYLOAD VARCHAR2(1000 BYTE)
        CHECK (PAYLOAD IS JSON (STRICT WITH UNIQUE KEYS))
);
ALTER TABLE RIVO_APP.DOCUMENTS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
```

Keep both modifiers inside the same parentheses. Oracle Free 23.26.4 returns `ORA-02252` for the split form `IS JSON (STRICT) WITH UNIQUE KEYS` in a `CHECK`.

Both Flashback and archived capture verify strict syntax, one complete JSON value and unique object keys. SQL `NULL` remains distinct from JSON `null`. PostgreSQL `jsonb` preserves the value and may change whitespace, member order and numeric formatting. Preflight returns `ORACLE_TEXT_JSON_PRIMARY_KEY_UNSUPPORTED` for a textual JSON primary key because distinct source strings can become equivalent target keys. Values outside either database's JSON representation use its usual error and recovery flow. [PostgreSQL JSON types](https://www.postgresql.org/docs/17/datatype-json.html)

Adding or removing this constraint on a synchronized column changes its target type mapping. Review the destination schema and existing data before resuming capture through the DDL recovery workflow. Oracle returns `ORA-40664` if the column already has an `IS JSON` constraint. Replace the existing constraint during the reviewed schema migration. [Oracle ORA-40664](https://docs.oracle.com/en/error-help/db/ora-40664/)

## Oracle DATE in PostgreSQL

Oracle `DATE` maps to PostgreSQL `timestamp(6) without time zone` and preserves the date, hours, minutes, seconds and SQL `NULL`. Capture sets the Gregorian calendar and American date language on its own Oracle sessions. PostgreSQL reads and writes use `LocalDateTime` so the Worker time zone does not move a valid Oracle wall-clock time during a daylight-saving transition. An existing destination column must also use `timestamp without time zone`. [Oracle DATE storage](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Data-Types.html) · [Oracle format models](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Format-Models.html) · [PostgreSQL JDBC date and time types](https://jdbc.postgresql.org/documentation/query/)

The profile accepts dates from 1582-10-15 through 9999-12-31. A value before that range, including BCE, raises `ORACLE_DATE_VALUE_OUT_OF_RANGE` when its era and format can be decoded. Unexpected LogMiner date masks raise `ORACLE_DATE_FORMAT_UNSUPPORTED`. Inspect the source values, the affected table and the durable position before retrying an interrupted run. Oracle's `TIMESTAMP` variants require a separate profile.

Run `tests/oracle-source-probe.py --logminer --pipeline` with the frozen JAR and Oracle JDBC arguments to reproduce the temporary real databases and actual SIGKILL/restart. Add `--text-json` for strict textual JSON or `--date-values` for Oracle DATE, covering Flashback, archived CDC and recovery for both keyed and keyless tables. [Evidence](../verification/README.md#oracle-archived-cdc-and-restart)

## Exact numeric virtual columns

For Oracle 26ai, select **Sync supported numeric virtual columns** in the Oracle source form or set `source.oracle.allowVirtualNumericColumns: true` in the V1 YAML. Check the task before starting.

The profile accepts multiplication of one physical numeric column by an integer constant, addition, subtraction or multiplication of two physical numeric columns, and a parenthesized sum or difference multiplied by an integer constant. A constant multiplier must be between 1 and 999. Specify a precision of 1 through 38 and a scale between zero and the declared precision for all operands and the output. The output must represent the complete declared operand ranges exactly. Sums and differences need at least the larger operand scale, and products need the sum of the scales. A `NUMBER(15,5)` result can hold the product of `NUMBER(8,2)` and `NUMBER(7,3)`. Preflight refuses a definition that requires rounding. Virtual primary keys, arbitrary functions, division and negative scales require separate support. [Oracle column expressions](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Column-Expressions.html)

The Worker reads the original Flashback value and verifies it against the same arithmetic used on archived physical operands. PostgreSQL receives a regular numeric column containing that value. Redo and undo generate separate before and after images, so repeated writes within one transaction and keyless duplicate rows keep their original values and multiplicity. A SQL NULL in either operand produces a SQL NULL result.

Enable the setting when creating the journal. It changes the source fingerprint. An existing task needs a separately reviewed schema and checkpoint migration before it can adopt this profile.

Run `tests/oracle-source-probe.py --logminer --pipeline --virtual-columns --startup-timeout 480` with the frozen application and Oracle JDBC arguments. The Oracle Free to PostgreSQL fixture checks before and after integer and decimal outputs, keyless duplicates, restart from the same snapshot IDs and unsupported expression refusal. Use `--virtual-evidence` for the separate dictionary, Flashback and archived operand inspection. [Verification evidence](../verification/README.md#oracle-exact-decimal-virtual-columns)

## Oracle virtual column feasibility

Oracle Free 26ai `23.26.4.0.0` exposed the virtual `NUMBER` definition `"AMOUNT"*2` without a physical segment column. A native Flashback read returned the original generated values and duplicate multiplicity at one SCN. The archived redo and undo contained the physical operands for two successive updates of the same row, a SQL NULL insert and a keyless delete. They omitted the generated value. The independent `COLUMN_PRESENT` probe returned `ORA-00904` for the qualified operand, so its presence flags are unavailable. That feasibility run established which operand images are available in native archives.

Use `tests/oracle-source-probe.py --logminer --virtual-evidence --startup-timeout 480` with the frozen application and Oracle JDBC arguments. This profile inspects a disposable native database. [Evidence](../verification/README.md#oracle-virtual-column-feasibility)

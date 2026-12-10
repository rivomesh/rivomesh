# PostgreSQL source

[中文](../zh-CN/postgresql-source.md)

Source profiles for PostgreSQL 17.12 and 18.7 passed native database acceptance. Both versions verified synchronized logical slot failover and protection against missing required WAL. PostgreSQL 17.12 covers all 18 implemented destinations. [Acceptance record](../sdd/001-control-recovery-compatibility/acceptance.en.md)

The source reads committed transactions from a writable PostgreSQL primary using built-in `pgoutput`. Configure one source database per task. Use `databases` to list source schemas and declare destination mappings with `targets[].mappings`.

## Configure and run

1. Set `wal_level=logical` and reserve slot capacity for the durable stream and an exported snapshot. Give the source role `LOGIN`, `REPLICATION` and `SELECT` on the published tables.
2. Create a publication that explicitly lists the synchronized tables and includes INSERT, UPDATE, DELETE and TRUNCATE. Set `REPLICA IDENTITY FULL` on each table to retain full before images, including for keyless rows. Keep the publication scope stable and pause for review before schema changes.
3. Use the [example configuration](../../config/postgresql-source-v1.yml) for the source, publication and destination. A PostgreSQL destination connection must be able to read `pg_control_system()` to verify physical identity. Configure distinct source and destination databases.
4. Run `check <config file>` to verify the connection and publication, then use `run <config file>`. In the management console, choose **PostgreSQL** as the source in New task or import the task configuration. Enter one database, the source schemas, the publication and slot prefix. The wizard offers PostgreSQL, MySQL, the Gauss JDBC family, Kingbase, Dameng, ClickHouse, Doris, Hive and the confirmed-event destinations. Save, run **Check** on the assigned Agent, then use **Start**.

PostgreSQL supplies a consistent position when creating a logical replication slot. Rivomesh imports an exported MVCC snapshot for each table and captures concurrent transactions through the original LSN stream. It reports the flushed LSN only after journaling the complete transaction. Each task uses a slot bound to its journal generation. [PostgreSQL replication protocol](https://www.postgresql.org/docs/17/protocol-replication.html) · [pgJDBC replication API](https://jdbc.postgresql.org/documentation/server-prepare/)

The PostgreSQL source uses pgJDBC 42.7.14 with automatic flush advancement disabled. Ordinary keepalives and WAL outside the publication leave the durable journal position unchanged. Monitor retained WAL during extended intervals without published transactions. [pgJDBC download](https://jdbc.postgresql.org/download/) · [Replication stream builder](https://github.com/pgjdbc/pgjdbc/blob/REL42.7.14/pgjdbc/src/main/java/org/postgresql/replication/fluent/ChainedCommonStreamBuilder.java)

## Profile and recovery

**Check connections and objects** and the mapping preview report whether the selected tables are in the logical publication. For an explicit historical slot, they inspect its database, plugin, flags, source lineage, activity, retained WAL and confirmed LSN. A runtime-generated slot is identified when the task has a journal generation. PostgreSQL 17.12 tests cover missing and active slots, a changed timeline and actual WAL loss. The preview reads catalog metadata without creating or advancing a slot. [Native fixture](../../tests/postgresql-permission-review-native.py) · [PostgreSQL slot catalog](https://www.postgresql.org/docs/17/view-pg-replication-slots.html)

- The initial type profile includes signed integers, booleans, bounded numeric values, text, JSON/JSONB and BYTEA. Keyed and keyless tables use full row identity.
- PostgreSQL `BYTEA` maps to PostgreSQL `BYTEA` and MySQL `LONGBLOB`. The logical connection uses hex even when the source server defaults to `escape`. Use the native fixture with `--source-image postgres:17.12 --bytea-values` and add `--bytea-escape-output` for the second profile to verify SQL `NULL`, empty values, raw octets and keyless multiplicity during snapshot, CDC, and restart. The fixture also checks unchanged out-of-line TOAST values and 16–32 KiB payloads. [PostgreSQL binary types](https://www.postgresql.org/docs/17/datatype-binary.html)
- PostgreSQL UUID values are copied as lowercase canonical text in `VARCHAR(36)`. PostgreSQL 17.12 to PostgreSQL 17.12 verified nullable UUID values and primary-key changes through CDC. Reproduce with `--uuid` in the native fixture. [PostgreSQL UUID representation](https://www.postgresql.org/docs/17/datatype-uuid.html)
- PostgreSQL `DATE` maps to `DATE` in both PostgreSQL and MySQL. The supported range is 1000-01-01 through 9999-12-31, and SQL `NULL` stays null. Snapshot and pgoutput use the same ISO representation. A civil date stays the same across Worker time zones and dates in the Gregorian calendar transition. [PostgreSQL date and time](https://www.postgresql.org/docs/17/datatype-datetime.html) · [MySQL DATE range](https://dev.mysql.com/doc/refman/8.4/en/datetime.html)
- PostgreSQL `TIME WITHOUT TIME ZONE` uses `TIME(6)` on PostgreSQL and MySQL targets, including the distinct `24:00:00` endpoint. Clock values retain microseconds and SQL `NULL`. `TIMETZ` remains unsupported. [PostgreSQL date/time types](https://www.postgresql.org/docs/17/datatype-datetime.html) · [MySQL TIME precision](https://dev.mysql.com/doc/refman/8.4/en/date-and-time-type-syntax.html)
- PostgreSQL timestamps with and without time zone use microsecond precision. A timestamp without time zone keeps its civil clock value, including civil times in a daylight-saving gap. A timestamp with time zone is copied as the equivalent UTC clock value. The PostgreSQL target stores `TIMESTAMP(6) WITHOUT TIME ZONE` and the MySQL target stores `DATETIME(6)`. Interpret the UTC column explicitly when a downstream application needs an instant. The shared range is `1000-01-01 00:00:00` through `9999-12-31 23:59:59.499999`. [PostgreSQL timestamp semantics](https://www.postgresql.org/docs/17/datatype-datetime.html) · [MySQL DATETIME range](https://dev.mysql.com/doc/refman/8.4/en/datetime.html)
- PostgreSQL 18 stored generated columns can be materialized as ordinary destination columns when the publication includes them. Use `ALTER PUBLICATION rivomesh_capture SET (publish_generated_columns=stored)` and retain `REPLICA IDENTITY FULL`. PostgreSQL 17 generated columns, PostgreSQL 18 virtual generated columns, publication filters, partition routing and automatic DDL migration require separate profiles. Preflight or capture reports unsupported relation changes and types.
- Restart uses the existing LSN and snapshot when the original primary, timeline, slot and journal remain available. Resume a failed target subscription after addressing its SQL error.
- With `POSTGRESQL_REQUIRED_WAL_UNAVAILABLE`, retain the old journal and record the last captured LSN. Evaluate whether the original slot and required WAL can be recovered. If needed, rebuild through a new pipeline and a reviewed destination scope.
- PostgreSQL and MySQL destinations support common-cut validation in the bounded profile below. Additional targets require qualification for the PostgreSQL source. Historical DDL application follows the LG-08 schema migration requirement.

### Additional destinations and secondary indexes

PostgreSQL 17.12 to PostgreSQL, ClickHouse 25.8.33.6 and Redis Streams 7.4.2 passed concurrent snapshot and WAL delivery. The test preserves JSON numbers, raw bytes and decimal precision, applies a primary-key update, removes one keyless duplicate, then verifies the same WAL slot, SQL snapshot IDs and Redis stream prefix after an abrupt restart. Redis COMMIT records retain the original PostgreSQL source position and namespace. Use the native fixture with `--redis-clickhouse`. Each other broker needs its own operational qualification.

The native `--doris` fixture verifies PostgreSQL 17.12 to single-node Doris 4.1.3 and PostgreSQL. Doris preserves exact DECIMAL and JSON numbers and stores bytes as Base64. The test updates a primary key, removes one duplicate and verifies target acknowledgements, the original WAL slot, and the PostgreSQL snapshots after SIGKILL. [Doris target configuration](../../config/doris-v1.yml)

The native `--kafka` fixture sends PostgreSQL 17.12 to Kafka 4.1.2 and PostgreSQL. It checks exact JSON integers, DECIMAL, BYTEA and distinct identities for equal keyless rows. Kafka records retain the source LSN and transaction identity across both mapped namespaces. A forced Worker restart preserves the original WAL slot, snapshots and Kafka offsets. During a Kafka broker outage the SQL subscription continues, and Kafka catches up from its retained log when the broker returns. [Verification](../verification/README.md#postgresql-to-native-kafka)

The native `--jetstream` fixture sends PostgreSQL 17.12 to three file-backed NATS 2.11.8 replicas and PostgreSQL. It checks typed WAL events, exact values and distinct row identities. Worker SIGKILL preserves the original WAL slot, snapshots and stream sequences. The fixture kills the stream leader, then reduces the cluster to one live member. The SQL subscription continues while JetStream confirmations stay at the last acknowledged transaction. Restarting an original replica on its original volume restores the majority and delivers the pending transaction. [Verification](../verification/README.md#postgresql-to-native-jetstream)

PostgreSQL 17.12 also passed with a SQL destination and three RabbitMQ 4.1.4 quorum replicas. The majority loss freezes the RabbitMQ receipt while SQL continues. Restarting the Worker preserves the logical slot and both original snapshots. Restoring the original replicas confirms the pending WAL transactions. The consumer verifies exact AMQP bytes before ACK. [Verification](../verification/README.md#postgresql-to-native-rabbitmq)

The ActiveMQ Classic 5.19.12 and Pulsar 4.0.14 profiles each send the same PostgreSQL 17.12 task to a single persistent broker and a PostgreSQL subscription. Exact values, two-schema transaction LSNs and distinct keyless row identities survive Worker restart. The SQL subscription continues with the broker down. Restarting the broker on its original storage preserves the prior JMS IDs or ledger entries and payload hashes while it catches up. [ActiveMQ Classic verification](../verification/README.md#postgresql-and-oracle-to-native-activemq-classic) · [Pulsar verification](../verification/README.md#postgresql-to-native-pulsar)

The same PostgreSQL 17.12 source fixtures pass Artemis 2.57.0 Core and RocketMQ 5.5.0 with a PostgreSQL subscription. SQL continues during broker downtime. Reopening the broker on its original journal preserves Core message IDs or RocketMQ queue and CommitLog offsets, raw bytes and the original source LSN. [Native verification](../verification/README.md#postgresql-to-native-artemis-and-rocketmq)

The `--doris-hive` fixture adds Hive 4.0.1 with an ACID ORC target, local Derby metastore and query-results caching disabled. Hive preserves DECIMAL, JSON numbers and Base64 bytes, applies a primary-key change and one keyless deletion, and acknowledges offline WAL after the original-slot restart alongside PostgreSQL and Doris. Review Hive index omission and configure the destination transaction manager before starting. [Hive profile](hive.md)

The `--kingbase` fixture verifies KingbaseES V009R001C001B0025 in PG mode with UTF8 and one writable instance. The native target retains exact DECIMAL, JSON numbers, bytea and duplicate occurrences. It applies a mixed-schema primary-key update, then resumes the original WAL slot and both targets' snapshots after SIGKILL. [Kingbase target profile](kingbase.md)

The native `--dm` fixture verifies PostgreSQL 17.12 to Dameng 8.1.4.80 native mode 0 with UTF8 and `BLANK_PAD_MODE=1`. Review JSON-to-CLOB and explicitly enable `dm.acknowledgeTextConversions`. Exact DECIMAL, JSON numbers, bytea stored as BLOB and keyless multiplicity survive restart at the original WAL slot. [Dameng target profile](dm.md)

The native `--oceanbase` fixture verifies PostgreSQL 17.12 to an OceanBase CE 4.3.5.6 MySQL-mode tenant and a PostgreSQL target. It checks exact DECIMAL, JSON integers, BYTEA, key changes and deletion of one duplicate. Both subscriptions retain their original snapshots and catch up from the original WAL slot after SIGKILL. [OceanBase target profile](oceanbase.md) · [Evidence](../verification/README.md#postgresql-to-native-oceanbase)

The native `--gbase8c` fixture sends PostgreSQL 17.12 to GBase 8c V6 S1.3.0B19 PG/UTF8 and PostgreSQL. It maps two source schemas, checks JSON integers, exact DECIMAL, BYTEA and keyless duplicates, and resumes from the original WAL slot after SIGKILL. Both destinations keep their original snapshots. [GBase 8c target profile](gbase8c.md) · [Verification](../verification/README.md#postgresql-to-native-gbase-8c)

Set `source.postgresql.captureSecondaryIndexes: true` when creating a task to include the PostgreSQL secondary-index catalog in the frozen schema. Snapshot acquisition checks the same catalog under the exported snapshot. The option belongs to the pipeline identity. Enabling it on an existing task requires a reviewed baseline because current journal schemas are immutable.

The openGauss 7.0.0-RC3 fixture uses `--gauss-indexes`. It compares ordinary and downgraded UNIQUE indexes with the physical target catalog. Primary keys remain unique. Partial, expression, non-default collation or operator class, INCLUDE, non-B-tree and non-default ordering require a reviewed index plan. Source SQL for those definitions is captured as metadata. Historical DDL execution and commercial distributed GaussDB remain in LG-08 and LG-01. [PostgreSQL index catalog](https://www.postgresql.org/docs/17/catalog-pg-index.html) · [Gauss index policy](gaussdb-index-policy.md)

### Exact numeric values

Source columns must declare a finite precision. PostgreSQL returns each value after applying its source precision and rounding rules. Rivomesh selects a target `DECIMAL` that fits every finite value in the declaration.

| Source declaration | PostgreSQL and MySQL target storage | Example |
| --- | --- | --- |
| `NUMERIC(p,s)` with `0 <= s <= p` | `DECIMAL(p,s)` | `NUMERIC(65,30)` retains all 65 digits |
| `NUMERIC(p,s)` with negative `s` | `DECIMAL(p + abs(s),0)` | `NUMERIC(4,-2)` uses `DECIMAL(6,0)` and copies the source-rounded integer |
| `NUMERIC(p,s)` with `s > p` | `DECIMAL(s,s)` | `NUMERIC(2,4)` uses `DECIMAL(4,4)` and copies the source's fractional values |

The shared profile allows up to 65 target digits and 30 fractional digits. These mappings preserve stored values, SQL `NULL` and row identities. PostgreSQL applies the original rounding and range to writes at the source. The target declaration can have a wider domain. The source adapter retains the original type modifier for its publication shape check. [PostgreSQL numeric types](https://www.postgresql.org/docs/17/datatype-numeric.html) · [MySQL fixed-point types](https://dev.mysql.com/doc/refman/8.4/en/fixed-point-types.html)

Preflight reports `POSTGRESQL_NUMERIC_PRECISION_REQUIRED` for unconstrained `NUMERIC` and `POSTGRESQL_NUMERIC_PROFILE_UNSUPPORTED` when the mapped precision or scale exceeds the profile. A non-finite value such as `NaN` causes `POSTGRESQL_NUMERIC_NONFINITE`. Capture holds its previous LSN and leaves the entire transaction unapplied. Preserve the slot and journal, then use the capture recovery review to confirm the retained checkpoint and affected subscriptions. A later source update does not remove the original transaction from WAL.

Append `--source-image postgres:17.12 --numeric-values` to the fixture command below to verify PostgreSQL and MySQL snapshots, key changes, duplicate keyless updates and deletes, restart at the original LSN, and rejection of a transaction containing `NaN`.

### Same-engine native type mapping

For a new PostgreSQL-to-PostgreSQL task, set `nativeTypeProfile: postgresql-scalar-v2` on the target in YAML. The profile preserves `smallint`, `integer` and both bounded and unbounded `varchar`. It also requires exact precision and scale for standard `numeric(p,s)` declarations. Numeric columns with negative scales or scales greater than their precision use the shared conversions described above.

The profile has its own configuration fingerprint. Use it for a new task or a fresh baseline. Existing tasks retain their mappings. The older `preserveNativeTypes: true` option keeps its integer-only mapping and is mutually exclusive with the new profile. Configure the new profile through YAML. [Database verification](../sdd/014-sync-performance/acceptance.en.md#postgresql-native-type-mapping)

### Floating-point types

PostgreSQL `REAL` and `DOUBLE PRECISION` map to the same types on a PostgreSQL target and to `FLOAT` and `DOUBLE` on MySQL. Snapshot and pgoutput sessions select exact floating-point text. Native checks cover adjacent representable values, subnormals, SQL NULL, keyless duplicates and continuation after restart. Both signs of zero are copied as zero and share the same row identity. [PostgreSQL floating-point types](https://www.postgresql.org/docs/17/datatype-numeric.html#DATATYPE-FLOAT) · [MySQL floating-point types](https://dev.mysql.com/doc/refman/8.4/en/floating-point-types.html)

NaN and positive or negative infinity cause `POSTGRESQL_FLOAT_NONFINITE`. At the affected streaming transaction, capture holds its previous LSN, both target receipts and the business rows. Append `--source-image postgres:17.12 --floating-values` to the native fixture command. [Verification](../verification/README.md#postgresql-real-and-double-precision-to-two-sql-targets)

### Native verification commands

Reproduce the native checks with `python3 tests/postgres-source-run.py --artifact <release jar> --output target/pg-source-proof`. The fixture simulates a lost PostgreSQL slot in disposable containers.

Add `--source-image postgres:17.12 --date-values` to run the civil date fixture against PostgreSQL and MySQL destinations. It covers a DATE primary-key change, an exact keyless occurrence, restart from the original slot and snapshot, and refusal of an infinite date without applying its transaction. BCE dates and dates outside the profile range produce the same `POSTGRESQL_DATE_OUT_OF_RANGE` diagnostic. Review source values and the retained LSN before retrying.

Add `--source-image postgres:17.12 --timestamp-values` to exercise both timestamp forms on the two SQL targets. The fixture checks DST boundaries, key changes, keyless duplicates, restart at the original LSN and refusal of the whole transaction when a timestamp yields `POSTGRESQL_TIMESTAMP_OUT_OF_RANGE`.

Add `--source-image postgres:17.12 --clock-values` to verify both SQL destinations, the two midnight endpoints, keys, keyless rows, restart at the original LSN and preflight refusal of `TIMETZ`.

Use Temurin 21 for builds and fixtures. [Verification record](../verification/README.md#single-temurin-21-release-baseline)

PostgreSQL 18.7 with PostgreSQL 17.12 as the destination passed eight Temurin 21 checks. The fixture covers stored generated values on keyed and keyless updates, materialization at the destination and omission from the publication. Add `--source-image postgres:18 --generated` to reproduce. [Generated column publication](https://www.postgresql.org/docs/18/logical-replication-gencols.html)

The PostgreSQL 18.7 promotion test also preserves the original synchronized logical slot and generated-column snapshots after primary SIGKILL. Deleting the slot halts capture at the last durable LSN. Reproduce with `--source-image postgres:18 --generated --failover`. [Native verification](../verification/README.md#postgresql-18-generated-columns-and-slot-promotion)

Native WAL expiry is covered on PostgreSQL 17.12 and 18.7. A visible slot with `lost / wal_removed` produces the missing-WAL recovery diagnostic while preserving the last durable LSN, destination receipt and snapshots. Use `--failover --lose-wal` in the isolated fixture. [Native verification](../verification/README.md#postgresql-source-milestone-and-native-wal-loss-boundaries)

## Compare PostgreSQL and MySQL targets at one WAL cut

Use `source.postgresql.commonCutValidation: true` and restart the Worker with the updated configuration. In addition to the ordinary replication and read grants, the source login needs permission to take a `SHARE` lock on the published tables. On PostgreSQL 17 and 18, grant `MAINTAIN` on the explicitly published tables. The login also needs to execute `pg_logical_emit_message(boolean,text,text,boolean)`. [PostgreSQL table locks](https://www.postgresql.org/docs/17/sql-lock.html) · [WAL logical message](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-REPLICATION)

In task details, select **Validate** and choose the PostgreSQL and MySQL subscriptions. Rivomesh holds a bounded write gate on the publication tables, opens one repeatable-read source view and flushes a logical message scoped to the slot. It waits for both selected target receipts at the exact message LSN. After the pipeline enters the durable validation pause, source writes can continue while the report scans the saved source view and both targets. Use **Resume** after reviewing the report to apply subsequent source commits from the original slot.

A missing lock grant is reported as `POSTGRESQL_COMMON_CUT_PRIVILEGE_REQUIRED`. Check the retained task intent and journal state before restarting. If the table lock, snapshot or target drain cannot be established within the requested limits, inspect the operation receipt and use a new validation request. The logical marker carries no row data. The configured publication remains the comparison scope.

Use the [native fixture](../../tests/postgres-source-run.py) with `--source-image postgres:17.12 --common-cut` to reproduce the PostgreSQL and MySQL comparison.

## Verified TLS connections

Set the PostgreSQL source and destination JDBC URLs separately. Each can use `sslmode=verify-full&sslrootcert=/run/rivomesh/trust/ca.pem&channelBinding=require` when the server requires SCRAM with channel binding. Place the public CA certificate in the execution Agent's read-only filesystem. The DNS name in each URL must match the server certificate, including the stable writer name when using a database HA service. Run **Check** on the execution Agent after changing certificates or mounts. [pgJDBC TLS](https://jdbc.postgresql.org/documentation/ssl/) · [pgJDBC connection properties](https://jdbc.postgresql.org/documentation/use/)

For the direct PostgreSQL 17.12 source and destination profile, add `--source-image postgres:17.12 --tls` to the native fixture. It generates temporary CAs and server certificates, inspects live TLS sessions and verifies that preflight refuses the wrong source hostname or target CA. [PostgreSQL TLS statistics](https://www.postgresql.org/docs/17/monitoring-stats.html#MONITORING-PG-STAT-SSL-VIEW)

For a saved connection, put the TLS options in its JDBC endpoint and enter each login under its Source or Destination role. The controller that runs a catalog or permission check needs the same public CA mount as the Worker that connects to PostgreSQL. Register a new connection revision when rotating credentials. Pause and rebind the affected tasks to that revision, then start them again to resume from their retained checkpoints. The PostgreSQL 17.12 saved-connection fixture adds `--verify-tls` to check certificate and hostname rejection, preserve the other role's credentials, and confirm that the original logical slot advances after the Worker restarts. [Saved connection fixture](../../tests/ratis-connection-binding-native.py)

## Synchronized standby promotion

For a new task, keep one stable PostgreSQL writer endpoint in `source.postgresql.url` and set `source.postgresql.failoverSlot: true`. Equip the primary with a physical standby slot listed in `synchronized_standby_slots`. Configure the standby with that `primary_slot_name`, `hot_standby_feedback=on`, `sync_replication_slots=on` and a valid database name in `primary_conninfo`. Verify that the logical slot on the standby is persistent, synchronized and has received the required WAL before routing a failover. [PostgreSQL slot synchronization](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html#LOGICALDECODING-REPLICATION-SLOTS-SYNCHRONIZATION) · [Failover checklist](https://www.postgresql.org/docs/17/logical-replication-failover.html)

The database HA service fences the previous primary, promotes the standby and routes the writer endpoint. Rivomesh reconnects through that endpoint. The promoted server must have the original system ID, an actual timeline history covering the durable LSN and snapshot coordinates, and the original failover slot. The slot must retain the required WAL and its confirmed LSN must not lead the journal. Retain the journal and old WAL if any of these checks fails. Configure the next physical standby before attempting another promotion.

PostgreSQL 17.12 on Temurin 21 passed actual primary SIGKILL, native promotion, continued delivery with unchanged snapshot IDs, and refusal of a route back to the original timeline. The fixture checks the active timeline via `IDENTIFY_SYSTEM`. Select `--source-image postgres:17.12 --failover` and append `--reject-old-primary` to run the divergent-route case. Load balancer products, cascading topologies and further version combinations have separate acceptance. [Streaming replication protocol](https://www.postgresql.org/docs/17/protocol-replication.html)

## Retain the original cut after TRUNCATE

Use a publication that includes `TRUNCATE` so the source can observe table removal through the WAL stream. With an explicit publish list, use `publish='insert,update,delete,truncate'`. If the publication omits the operation, **Check** returns `POSTGRESQL_PUBLICATION_TRUNCATE_REQUIRED`. Pause the task before changing publication settings. If the old publication omitted TRUNCATE, verify the existing copies before resuming from the retained cut. [PostgreSQL publication settings](https://www.postgresql.org/docs/17/sql-createpublication.html)

When a published transaction includes TRUNCATE, Rivomesh records `POSTGRESQL_TRUNCATE_REQUIRES_PLAN` and keeps the original LSN. Every change in that transaction stays unapplied, including inserts or updates that precede the clear operation. Open **Review capture recovery**, retain the required WAL and review a new source baseline before resuming delivery. The table structure can remain unchanged in the schema comparison. Both target receipts and the original snapshot remain available after restart.

When the stopped transaction contains a complete pgoutput Truncate message, the review shows **Original PostgreSQL TRUNCATE message**. The API returns `blockedTruncateEvent` with the transaction final LSN, the relation OIDs in message order, their recorded names when available, and the `CASCADE` and `RESTART IDENTITY` flags. The journal binds this observation to the failure generation and the preceding durable position. It records the relations in that published message. The blocked transaction can contain other statements as well. A missing or invalid observation has its own diagnostic while the failure and last durable cut remain available. [PostgreSQL message format](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html#PROTOCOL-LOGICALREP-MESSAGE-FORMATS-TRUNCATE)

The **Current publication catalog** list reports live identities independently of the original message. Its API field `blockedTruncateCatalog` compares each OID with the currently published relations. It identifies a rename, a same-name replacement or a relation absent from the publication. When the original message supplied only an OID, the report identifies the current name as a catalog observation. If the current catalog cannot be reached, use the preserved message and the diagnostic code in the recovery review.

Use the [native fixture](../../tests/postgres-source-run.py) with `--source-image postgres:17.12 --truncate-review`. The fixture exercises explicit publication setup, a truncate outside the publication, and a committed multi-table truncate with MySQL and PostgreSQL targets. It compares the original evidence and target cuts after Worker restart, corrupts the evidence hash in the disposable journal, then restores the original stopped LOCAL journal backup. [Verification](../verification/README.md#postgresql-original-truncate-evidence-and-local-journal-restore)

## Review a paused schema change

If a row transaction announces a changed relation through pgoutput, Rivomesh stops at the previous durable LSN with `POSTGRESQL_RELATION_CHANGED_REQUIRES_PLAN`. Open the capture failure review to compare the current publication against the journal schema. The read-only comparison shows table identity, recorded and current digests, and changed column names. A changed PostgreSQL type declaration, such as `TIMESTAMP` to `TIMESTAMP(6)`, is shown under modified columns. The view also flags relative reordering of existing columns. Treat it as an observation of the current publication. Later DDL can change the results because PostgreSQL pgoutput delivers relation metadata and row changes while DDL statements are outside the stream. A publication outside the supported profile returns the discovery diagnostic and retains the previous LSN. The review applies no DDL and makes no checkpoint changes. [PostgreSQL logical replication restrictions](https://www.postgresql.org/docs/17/logical-replication-restrictions.html) · [Relation messages](https://www.postgresql.org/docs/17/protocol-logical-replication.html)

When the failing row transaction contains a complete Relation message for a known table, the review also shows **Original PostgreSQL relation**. `blockedRelationEvent` records the transaction final LSN, relation OID, replica identity, published columns in order, each type OID and modifier, and a digest of the frozen journal schema. The journal binds the descriptor to the failure generation and durable checkpoint hash. A later DDL or a current catalog that cannot be read does not replace the original descriptor. Without a complete observation, the API reports `POSTGRESQL_RELATION_EVIDENCE_UNRECORDED`. The pgoutput descriptor provides the published column layout. Reconstructing historical SQL, constraints and indexes requires additional source evidence. In the meantime, keep the original slot and WAL and review a replacement baseline at the captured cut. [PostgreSQL message format](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html)

The **Original PostgreSQL relation** section includes a comparison with the current publication (`blockedRelationCatalog` in the API). `MATCH` covers the relation OID, qualified name, replica identity and ordered column names, type OIDs and modifiers. `COLUMN_LAYOUT_CHANGED` identifies column drift on the same relation. `REPLICA_IDENTITY_CHANGED` applies when the recorded identity differs from the table’s current `FULL` setting. `RELATION_RENAMED` means the same OID appears under a different name or schema. `RELATION_REPLACED` means the same qualified name now has a different OID, shown as `currentRelationOid`. `RELATION_NOT_PUBLISHED` means the current task publication contains neither identity. `UNAVAILABLE` includes a diagnostic code and leaves the original Relation visible. Historical index definitions, defaults and execution approval require separate evidence.

Run the disposable native example with `python3 tests/postgres-source-run.py --ddl-review --source-image postgres:17.12 --artifact <release jar> --output target/pg-ddl-review`.

### Approve and replay a retained TRUNCATE

The console and CLI can approve one retained native pgoutput Truncate message for one or more published tables with primary keys. Use PostgreSQL 17 or 18. All PostgreSQL subscriptions and the external journal must share the same destination JDBC URL and account. The plan binds every relation OID to its recorded schema, snapshot and affected destination cuts. The original transaction may contain row changes before and after the truncate. The target executes one explicit `TRUNCATE ... CONTINUE IDENTITY RESTRICT` for the approved table set in each subscription. Source `CASCADE` uses the affected relation list in the retained WAL message. The target statement can clear relations referenced by each other only when they all appear in the same reviewed target set.

To retain existing PostgreSQL target foreign keys, set `postgresExistingForeignKeys: true` on the target from initial task creation. After the original snapshots finish, install the reviewed keys in a maintenance window. The writer accepts `NO ACTION` and `RESTRICT` actions between tables owned by that subscription. An external reference or a change to a reviewed key's native identity invalidates the plan. Source `RESTART IDENTITY` projects explicit values that follow the source reset. A target-owned sequence requires a different plan. Keyless tables, triggers and multiple Truncate messages in the same WAL transaction require a separate recovery plan.

As an administrator, open **Review capture recovery** and select **Review PostgreSQL TRUNCATE**. Verify each source table, the WAL position and its listed destinations. Confirm the plan and choose **Approve transaction replay**. Wait for the task operation to report approval, then select **Resume**.

For a standalone task, use the CLI.

```sh
java -jar rivomesh.jar plan-postgres-truncate pipeline.yml FAILURE_GENERATION
java -jar rivomesh.jar approve-postgres-truncate pipeline.yml FAILURE_GENERATION APPROVAL_SHA256 REQUEST_UUID
java -jar rivomesh.jar resume-pipeline pipeline.yml RESUME_GENERATION
```

Wait for the complete DDL failure and a drained original delivery cut. The plan records the native relation OID and WAL boundary, snapshot, and each mapped target's current native cut. Compare the returned plan with the intended recovery before using its SHA-256. Approval records the receipt while the pipeline stays paused. Use the returned resume generation to replay the original WAL. The same request UUID and plan hash return the stored approval.

Each destination applies the truncate and all other changes in the original transaction with its normal checkpoint. A target SQL failure rolls back the whole transaction on that destination. Fix the target error and retry the failed subscription. The journal and the original logical slot preserve the transaction. Snapshots keep their recorded identities. Each PostgreSQL subscription commits independently.

Verified fixtures cover PostgreSQL 17.12 and 18.7, one or two destination subscriptions, a target error after the native truncate and a Worker restart. [Native verification](../verification/README.md#postgresql-approved-native-truncate)

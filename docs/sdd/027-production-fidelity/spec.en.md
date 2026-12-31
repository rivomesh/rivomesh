# RM-SDD-027 · Production fidelity and object lifecycle

[Spec](spec.en.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

Retain the [022](../022-connector-fidelity/spec.en.md) semantics and [026](../026-dataset-routing/spec.en.md) frozen layouts. Qualify production tasks by actual assembly, native readback and recovery. The following are requirements. See tasks for delivery status.

## A · Baseline and diagnostics

### PF-01 Assembly baseline

Read roles and routes from the app alone and with CSV and HTTP. Compare every frozen 022 profile, distinguish aliases, optional roles, journal and unprofiled targets, and hash each artifact.

### PF-02 Transfer and coverage checks

Enumerate all pairs in three modes for both assemblies. Separate row checks from provider checks. Fail on added, missing or duplicate roles or routes, changed conditions or unassigned coverage. Never credit static non-rejection as verification.

### PF-03 Production planning probe

With production services only, record three integer projections, secondary uniqueness, explicit profiles, unpinned and placeholder reference checks, and both PostgreSQL operation checks. Mark synthetic catalogs as planning evidence.

### PF-04 Inspection diagnostics

Distinguish missing and ambiguous inspectors, ambiguous routes, empty mappings, incompatible scope and transfer. Redact unknown failures, retain pinned rejection and show total and omitted risk counts.


## B · First strict path

### PF-05 Intent and origin

Resolve create, edit, clone, legacy import and resume on the server. Require strict equivalent peers and reversible heterogeneous transfers by default. Unknowns allow drafts only. Audit individual exceptions.

### PF-06 Real inspectors and scope

Bind one real inspector per observed version, topology, object and connection revision on both nodes. Distinguish absent, uncollected, denied and unparsed indexes. Block missing proof in the last column of a 65-table, 65-column fixture.

### PF-07 Executable plan

Persist versioned decisions by destination and physical object. Share them across preview, DDL, binding, snapshot, changes and readback. Reject tampering, drift, route changes and legacy profile conflicts before writes.

### PF-08 First strict MySQL path

Run default UI and equivalent YAML against empty, compatible and conflicting targets. Independently verify INT, BIT, ENUM, SET, time precision, defaults, auto-increment, business uniqueness and composite indexes. Exercise concurrent writes, key swaps, interruption and restart.

`MYSQL`


## C · Execution and upgrade

### PF-09 Route semantics

Separate row, approved, stream, snapshot and receipt paths. Select snapshot readers explicitly. Test PostgreSQL TRUNCATE, log-only Db2, RabbitMQ aliases and HTTP. Do not union capabilities across routes.

### PF-10 Destinations and datasets

Assess each destination independently and admit the whole task. Cover legacy routes, partitions, sharding, merges, multiple instances, derived keys and Parquet. Change frozen inputs through 026 cutover only.

### PF-11 Hot path and upgrades

Recheck at startup, takeover and schema changes without remote catalog scans per row. Upgrade and roll back old default and native-profile tasks, preserving identity, generation, journal, receipts and offsets until explicit migration.

### PF-12 Dependencies and existing targets

Order tables, types, sequences, generated columns, constraints, comments, partitions and views including materialized views. Compare existing targets read-only. Check ownership and grants. Block executable objects and grant changes by default and test for side effects.


## D · Relational cases

### PF-13 PostgreSQL static fidelity

Verify publication, replica identity, secondary index observations, UUID, JSONB, array bounds, sequence ownership, expression, partial and covering indexes. Never treat denied catalogs as empty.

`POSTGRESQL`

### PF-14 GaussDB static fidelity

Verify secondary indexes, NVARCHAR2, CLOB and distribution by centralized, CN, DN, compatibility mode and capture path. Prove slot, CSN, XID and DDL/DML boundaries using real logs.

`GAUSSDB`


## E · Dynamic objects and recovery

### PF-15 Explicit dynamic scope

Support static, instance, multiple database, whole database, schema, table and native scopes in UI, API and YAML. Preview future matches, case, quoting, exclusions, tenant boundary, loops and collisions. Keep legacy scopes frozen.

### PF-16 Identity and admission ledger

Separate the policy digest from appendable object revisions. Persist identity, generation, parent, definition digest, cut, destination and receipt. Admit legitimate additions, preserve identity on rename and assign new generations on recreation.

### PF-17 Database creation and empty databases

Discover a new empty database, create and read back its destination before admitting children. Isolate single-database scope. Separate admin and data connections, publications, slots, offsets and ownership. Deduplicate MySQL aliases.

### PF-18 Database rename and migration

Test database rename, collisions, reconnect, checkpoint continuity and scope moves. Prove native identity where available. Otherwise require approved migration or block. Never infer drop and recreate.

### PF-19 Standalone schema creation

Start with no tables. For PostgreSQL and GaussDB whole-database tasks in both change modes, create project_2027 and independently observe the empty destination schema before any table or row. Other selected schemas stay isolated.

### PF-20 Schema rename and scope moves

Exercise empty and populated schema renames, child remapping, grants, ownership, moves in and out of scope and collisions. Missing samples cannot prove rename or deletion.

### PF-21 Table creation and first write

Replicate empty tables. Create and immediately write during streaming, snapshot and downtime. Prove log coverage, cut, first write and order. Distinguish late inclusion of existing tables, snapshot-only scope and log gaps.

### PF-22 Table rename and relocation

Test chained and multi-table renames, cross-schema or database moves, collisions and surrounding DML. Preserve stable identity or block with the original object and checkpoint intact.

### PF-23 Column and constraint changes

Handle add, rename, drop, type, precision, defaults, nullability, keys, checks and sequences. Decode old logs with old definitions. Gate destructive changes and stop on conversion failure.

### PF-24 Independent index lifecycle

With no later DML, create ordinary, composite and unique indexes. Check names, order, method and duplicate rejection. Rename, rebuild and drop. Test implicit, prefix, descending, expression, partial and covering indexes, conflicts and idempotent retry.

### PF-25 Controlled destruction and recreation

Test truncate, drop table, schema and database, cascade, rollback and recreation. Verify per-target ownership and approval. Never drop based on lost access, timeout, exclusion or disappearance before discovery.

### PF-26 DDL ordering and recovery

Check transactional and implicit commits, adjacent DML and native readback on MySQL, PostgreSQL and GaussDB. Interrupt admission, execution, commit before receipt and takeover. Prove uninterrupted history, first writes and no duplicated effects after restart.

### PF-27 Progress and catch-up

Expose discovery, checks, baseline, replay, blockage, retries, offsets and latency per database, object and target. Prevent false catch-up on partial admission or target failure and protect tenant metadata.


## F · Product qualification and cleanup

### PF-28 Other relational databases

Run relational cases per product and route. Separate native channels, cooperative tables, schema events and reconciliation. Prove log privileges, cut, DDL and recovery without substituting protocol peers.

`DM` · `GBASE_8C` · `GBASE_8S` · `H2_DATABASE` · `IBM_DB2` · `KINGBASE` · `MARIADB` · `OCEANBASE` · `OPENGAUSS` · `ORACLE` · `OSCAR` · `PERCONA_SERVER` · `POLARDB` · `SAP_HANA` · `SQLSERVER` · `TIDB`

### PF-29 Analytical engines

Verify engine, partitions, buckets, order, distribution, aggregation or deduplication, external tables and materialized views. Independently confirm mutation semantics and asynchronous visibility.

`CLICKHOUSE` · `CLOUDBERRY` · `DORIS` · `GBASE_8A` · `GREENPLUM` · `HIVE` · `STARROCKS`

### PF-30 Document, wide-column and key-value

Check BSON, validators, collection identity and indexes in MongoDB, binary keys, types and expiration on Redis replay, and HBase families, versions, tombstones and WAL. Test native lifecycle separately.

`MONGODB` · `REDIS` · `HBASE`

### PF-31 Graph, search and vector

Test graph spaces, edge direction and traversal, search mappings, analyzers, aliases and queries, vector dimensions, distance, sparse and dense values and payload indexes. Check creation, rebuild, rename and refusal of inequivalent shapes.

`APACHE_AGE` · `NEBULAGRAPH` · `OPENSEARCH` · `ELASTICSEARCH` · `QDRANT`

### PF-32 Files and lakehouse

Check Parquet and CSV encoding, logical types, field order, partitioning, nulls, manifest versions, atomic publication, replacement conflicts, partial writes and safe reruns. Never claim streaming discovery from snapshots.

`PARQUET` · `CSV`

### PF-33 Messages and HTTP

Test namespaces, topics, queues, partitions, routing, repeated binary headers, keys, original payloads, ordering, offsets, acknowledgements and retries by protocol. Preserve independent subscriptions. Check lost replies, duplicate IDs and HTTP digest readback.

`ACTIVEMQ_ARTEMIS` · `ACTIVEMQ_CLASSIC` · `EMQX` · `IBM_MQ` · `KAFKA` · `NATS_JETSTREAM` · `PULSAR` · `RABBITMQ` · `RABBITMQ_QUEUE` · `RABBITMQ_STREAM` · `REDIS_STREAMS` · `ROCKETMQ` · `RIVOMESH_HTTP_RECEIPT`

### PF-34 Consolidation and retirement

Remove superseded checks, conversions, flags, obsolete tests and old writes per path. Check SPI, reflection, serialization, imports, backups, offline recovery and rollback. Verify migrations first and retain one compatible reader without a parallel engine.

### PF-35 Release qualification

Qualify every applicable frozen path on one candidate set. Require ordinary task success, refusal and recovery per product. Deliver native comparisons, diffs, wizard and YAML examples, upgrade, rollback and evidence index. Missing proof blocks release for that scope.

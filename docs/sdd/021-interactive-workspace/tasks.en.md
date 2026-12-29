# RM-SDD-021 · Implementation tasks

Development status, verification and release are independent. DONE covers development only. Release requires VERIFIED, READY, all dependencies and passing artifact checks. See the [decision matrix](acceptance.en.md) and [evidence](native-release.md).

**2026-12-22** · All connectors use the connection scopes granted to users and roles. Read, submit, approve and execute permissions apply without extra connection or data type switches. Approval alone does not grant data reads. Existing all-connection grants now cover supported resources that previously required activation. Review the affected roles. Cross-database write limits and database privileges still apply.

[Visual workspaces and browser acceptance V1–V5](visual-workspace.md)

[Overall review and delivery stages (Chinese)](delivery-review.md) · [47-product baseline (Chinese)](product-baseline.md)

Draft. See subtasks for progress. Attach evidence before closing.

[Implementation guide (Chinese)](implementation.md) · [WS-60 to 65 development qualification](qualification-60-65.md). WS-50 tracks release evidence separately.

Complete M0 before WS-03 and WS-05. WS-27 can run in parallel after WS-26.

## WS-01 · Compatibility baseline

- [x] T-WS-01 · M0 · P0 · Depends on — · TEST / UI / GOV · U J D
  - [x] WS-01a Map native and restricted queries, approval and direct execution to tests
  - [x] WS-01b Cover read-only legacy results without edit and reopening old receipts
  - [x] WS-01c Capture standalone, cluster and cold-load baselines

## WS-02 · Capabilities and boundaries

- [x] T-WS-02 · M0 · P0 · Depends on WS-01 · SPI / API · J U D
  - [x] WS-02a Define optional provenance and mutation capabilities with safe legacy defaults
  - [x] WS-02b Intersect actions on server and display denial reasons
  - [x] WS-02c Test decisions and denials with in-memory doubles. Verify discovery and installation in WS-20 and WS-26

## WS-20 · Discovery and registration

- [x] T-WS-20 · M0 · P0 · Depends on WS-02 · SPI / BUILD · J D
  - [x] WS-20a Inventory service loaders and compatibility resources by product, capability, version and origin
  - [x] WS-20b Validate duplicates, versions and missing dependencies with actionable diagnostics
  - [x] WS-20c Test metadata-only, implementation-only, broken, replaced and removed providers

## WS-24 · Composed capabilities and authorization

- [x] T-WS-24 · M0 · P0 · Depends on WS-20 · SPI / API · J D
  - [x] WS-24a Define capabilities, views, actions, limits, reason codes and versions independently of availability
  - [x] WS-24b Intersect node, tenant, connection, resource, actor, object and product limits per action while retaining old reads
  - [x] WS-24c Exercise partial availability, mixed versions, revocation and forged actions with fixtures only

## WS-21 · View registry and lazy loading

- [x] T-WS-21 · M0 · P0 · Depends on WS-24 · UI / API · U J D
  - [x] WS-21a Wrap grid and JSON views with mount, update and dispose contracts
  - [x] WS-21b Load trusted view keys, coalesce requests and dispose requests and listeners
  - [x] WS-21c Exercise cold loads, failure recovery, fast tenant switches, unknown views and localized messages

## WS-22 · Connection forms and localization

- [x] T-WS-22 · M0 · P0 · Depends on WS-24, WS-21 · UI / API / BUILD · U J D
  - [x] WS-22a Capture JDBC, analytics and message forms with visibility, required, exclusive, secret and localized fields
  - [x] WS-22b Bind declarative fields and server validation with distinct keep, replace and clear actions
  - [x] WS-22c Test create, edit, probe and legacy round trips for anonymous Kafka, Pulsar, multi-host ClickHouse and managed CA

## WS-23 · Dialect, catalog and completion contracts

- [x] T-WS-23 · M0 · P0 · Depends on WS-24 · SPI / UI / API · J U D
  - [x] WS-23a Map JDBC and restricted catalogs, distinguishing catalog, schema and native namespaces
  - [x] WS-23b Define quoting, keywords, functions and paged candidates with a safe fallback
  - [x] WS-23c Test two quoting styles, collisions, legacy versions and revoked access before WS-04 cursor logic

## WS-25 · Migrate product branches

- [x] T-WS-25 · M0 · P0 · Depends on WS-21, WS-22, WS-23 · API / UI / SPI · J U D
  - [x] WS-25a Record locations, behavior, owner, tests and justified exceptions within scope
  - [x] WS-25b Move one product path at a time, compare behavior and retain legacy record decoding
  - [x] WS-25c Remove dead paths and retest absent bundles, legacy forms and receipts. Record exceptions

## WS-26 · Frozen-core acceptance

- [x] T-WS-26 · M0 · P0 · Depends on WS-25 · TEST / BUILD · A J U D
  - [x] WS-26a Inventory protected sources, dependencies and assets. Seed forbidden driver and product dispatch examples
  - [x] WS-26b Run absent, installed, replacement and removal cases. Compare core digests, UI, permissions and audit
  - [x] WS-26c Automate checks and record reproducible commands and negative controls without masking changes by rebasing

## WS-03 · Tabs and drafts

- [x] T-WS-03 · M1 · P0 · Depends on WS-02, WS-26 · UI · U D
  - [x] WS-03a Extract state for one tab while preserving existing routes
  - [x] WS-03b Add tabs with generation-scoped execution, cancellation and catalog loading
  - [x] WS-03c Test same-name tables, late responses, draft guards and logout

## WS-04 · Scoped completion

- [x] T-WS-04 · M1 · P0 · Depends on WS-03, WS-23 · UI / API · U J D
  - [x] WS-04a Add tests for incomplete SELECT, aliases, strings and comments
  - [x] WS-04b Load scoped candidates lazily with versioned caches
  - [x] WS-04c Invalidate on database or grant changes without broad discovery on denial

## WS-05 · Result provenance

- [x] T-WS-05 · M1 · P0 · Depends on WS-02, WS-26 · SPI / API · J D
  - [x] WS-05a Describe columns and read-only reasons for table browsing
  - [x] WS-05b Issue expiring row handles with identity, original evidence and scope
  - [x] WS-05c Classify simple SELECT and reject missing keys, joins and forgery. Test empty results

## WS-06 · Typed grid

- [x] T-WS-06 · M1 · P0 · Depends on WS-03, WS-05 · UI · U D
  - [x] WS-06a Test draft coalescing, undo and insert-delete cancellation
  - [x] WS-06b Wire double-click, F2, types, selection, restore and reasons
  - [x] WS-06c Verify sorting, long integers, NULL, defaults and clipping

## WS-07 · Mixed batch preview

- [x] T-WS-07 · M1 · P0 · Depends on WS-05, WS-06 · GOV / SPI / UI · J U D
  - [x] WS-07a Reject empty, duplicated, mixed-table, oversized or SQL-bearing plan input
  - [x] WS-07b Compile ordered templates and parameters with zero preview writes
  - [x] WS-07c Render row diffs and invalidate changed plans without executing on save

## WS-08 · Authorization and receipts

- [x] T-WS-08 · M1 · P0 · Depends on WS-07 · GOV / API / UI · J U D
  - [x] WS-08a Use saved connection credentials and verify physical table identity without relaxing legacy checks
  - [x] WS-08b Persist intent and claim once. Reject self-review and proxy execution
  - [x] WS-08c Wire receipts, history and notifications. Test revocation, rebind, tampering and expiry

## WS-09 · PostgreSQL transaction

- [x] T-WS-09 · M1 · P0 · Depends on WS-08 · SPI / GOV / TEST · J P D
  - [x] WS-09a Prepare same-name tables and concurrent writers in isolated PostgreSQL
  - [x] WS-09b Verify atomic mixed DML, row counts and final data
  - [x] WS-09c Inject constraints, conflicts, lost commit replies and refresh failure. Prove no replay

## WS-10 · Cluster and audit

- [x] T-WS-10 · M1 · P0 · Depends on WS-08, WS-09 · GOV / TEST · J P D
  - [x] WS-10a Pin plans to ledger owner and directory. Reject incompatible versions
  - [x] WS-10b Submit, approve and execute across three peers. Check audit and notifications
  - [x] WS-10c Test election, owner loss and duplicate requests against stored rows

## WS-19 · Performance and release

- [x] T-WS-19 · M1 · P0 · Depends on WS-03, WS-04, WS-06, WS-10, WS-26 · TEST / UI / GOV · A F D
  - [x] WS-19a Measure five tabs, 10000 objects and a 100-by-20 grid
  - [x] WS-19b Compare startup, accessibility and single-node and cluster behavior to WS-01
  - [x] WS-19c Record build evidence and verify fallback with readable receipts

## WS-27 · Author guide and template

- [x] T-WS-27 · M1 · P1 · Depends on WS-26 · BUILD / TEST / SPI · A J U D
  - [x] WS-27a Supply a non-production sample with service registration, capabilities, bilingual form and read-only fixtures
  - [x] WS-27b Write bilingual build, load, probe, replace and rollback commands and troubleshooting steps
  - [x] WS-27c Repeat WS-26 under a new ID in a clean tree and exclude samples and fixture drivers from release artifacts

## WS-11 · Distributed GaussDB

- [x] T-WS-11 · M2 · P0 · Depends on WS-09, WS-10 · SPI / TEST · J R D
  - Accepted on 2026-12-22 using local GaussDB grid_b and gauss_local_fault.py. Dedicated CN failure evidence remains separate under WS-50.
  - [x] WS-11a Record local GaussDB version, isolated database and distribution key checks
    - Read-only catalog checks confirmed the version, 3 CNs, 3 DNs and key coverage. Multi-shard checks passed. A dedicated database is pending. See interactive.md.
  - [x] WS-11b Register capabilities and verify target and distributed transactions
    - The grid provider is registered and verifies stored values before commit. Cross-DN commit and conflict rollback passed. See unified-workspace.md. CN failure injection remains pending.
  - [x] WS-11d Verify HASH table timestamps, small integers, defaults and secondary indexes read-only and preview inserts on empty results
  - [x] WS-11c Simulate lost CN replies and verify concurrent changes, persisted rows and outcomes
    - [x] Local GaussDB Kernel 507.0.T1 with simulated CN metadata passed real three-row DML, concurrent conflict, lost INSERT and COMMIT replies and independent reads. Multi-DN routing remains unverified.

gauss_cn_fault.py requires a dedicated disposable CN on loopback and removes its random HASH table. PostgreSQL 17.12 passed the shared INSERT and COMMIT response loss, audit, replay rejection and readback checks. Dedicated GaussDB verification remains open.

## WS-12 · Additional SQL providers and keys

- [x] T-WS-12 · M2 · P1 · Depends on WS-09, WS-10 · SPI / TEST · J R D
  - [x] WS-12a Test composite keys and unique-key eligibility
  - [x] WS-12b Verify openGauss defaults, triggers, concurrency and rollback
  - [x] WS-12c Qualify MySQL transactional tables and row count semantics separately
  - [x] WS-12d Verify grid registration, MySQL text columns and SQL Server single-table support, preview-only behavior, mixed changes and conflict rollback
    - Isolated instances passed mixed grid mutations and conflict rollback. Composite and restricted unique keys remain fixture-only.

## WS-13 · Non-default database writes

- [x] T-WS-13 · M2 · P1 · Depends on WS-08, WS-10 · API / GOV · J P R D
  - [x] WS-13a Keep legacy multi-database reads separate from write scope
  - [x] WS-13b Bind grid writes to the saved connection account, revision and per-database grant version
  - [x] WS-13c Test identical names, switching, revocation and rebind without fallback

## WS-14 · Key and document browsing

- [x] T-WS-14 · M3 · P1 · Depends on WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [x] WS-14a Add key and document views alongside existing previews
  - [x] WS-14b Verify bounded Redis SCAN, types and TTL
  - [x] WS-14c Test MongoDB projection, BSON, cursor limits and grants

## WS-15 · Message browsing

- [x] T-WS-15 · M3 · P1 · Depends on WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [x] WS-15a Define read cursors and separate metadata and payload decisions
  - [x] WS-15b Verify Kafka reads preserve business membership and offsets
  - [x] WS-15c Verify Pulsar reads preserve subscriptions and leave no resources

## WS-16 · OpenSearch browsing

- [x] T-WS-16 · M3 · P1 · Depends on WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [x] WS-16a Add index and mapping views to OpenSearch preview
  - [x] WS-16b Limit DSL operations, budget and page results
  - [x] WS-16c Test inaccessible indices, clipped documents and timeout

## WS-17 · Native mutations

- [x] T-WS-17 · M4 · P2 · Depends on WS-08, WS-10, WS-14, WS-15, WS-16 · SPI / GOV · J R D
  - [x] WS-17a Keep native administration outside SQL grants
  - [x] WS-17b Test conditional document and key writes with stale versions and expiry
  - [x] WS-17c Verify uncertain delivery and partial search outcomes with item receipts

## WS-18 · Advanced tools

- [x] T-WS-18 · M4 · P2 · Depends on WS-04, WS-06 · UI / API · U J R D
  - [x] WS-18a Validate pasted rows without splitting batches silently
  - [x] WS-18b Separate page filtering, stable server paging and whole-set operations
  - [x] WS-18c Check plans, favorites, comparisons and permission changes

## v0.3 · Extended acceptance

[Inventory](product-baseline.md) · [Eight checks and product cards](unified-workspace.md) · [Thirteen families](workspace-families.md) · [Delivery rules](delivery-review.md) (Chinese)

## WS-28 · Product inventory

- [x] T-WS-28 · A · P0 · Depends on WS-01, WS-24 · BUILD / TEST · J D
  - [x] WS-28a Record the artifact digest, driver path and probe command
  - [x] WS-28b Record general and specialized catalogs, restricted SQL and grid registration per ID

## WS-29 · Capability opt-in and migration

- [x] T-WS-29 · A · P0 · Depends on WS-28, WS-08 · GOV / API / UI · U J R D
  - [x] WS-29a Confirm or revoke access per connection and reject stale versions
  - [x] WS-29b Recheck ownership and grants for restricted Redis and message metadata reads
    - [x] Verify bounded Redis shortcuts, direct Pulsar directory paths and classified directory errors
  - [x] WS-29c Migrate single opt-ins and display affected members, roles and inherited scope
  - [x] WS-29d Verify rebinding, rotation, restore and older nodes with pending applications
    - [x] Percona 8.4.13-13 credential rotation retains the pending proposal, rejects stale approval and revokes inherited reads.
    - [x] Verify separate encrypted grants, old decoder and legacy rewrite invalidation
    - [x] Message archive, restore, rebinding and legacy decoder probe

## WS-30 · Authorization and data egress

- [x] T-WS-30 · A · P0 · Depends on WS-29, WS-13 · GOV / API / TEST · U J R D
  - [x] WS-30a Intersect connection, database, object, field and action scope and reject self-review
    - [x] Gate scalar previews per binding and deny readers, stale grants and injected options
    - [x] Reject Redis object revocation and key substitution after approval
  - [x] WS-30b Compare SQL, grids and legacy routes across tenants and all-connection grants
    - [x] Verify reader and submitter discovery and previews before and after tenant migration
  - [x] WS-30c Clear drafts, pinned results and completions and check CSV formulas and large numbers
  - [x] WS-30d PostgreSQL 17.12 in-flight archive/restore and ALL grant revocation, tenant cancellation and history isolation. [Evidence](unified-workspace.md#ws-30)

## WS-31 · Table browsing and edit diagnostics

- [x] T-WS-31 · B · P0 · Depends on WS-28, WS-05, WS-06 · SPI / API / UI · U J R D
  - [x] WS-31a Reproduce missing actions on keyed tables and separate product, grant, database, schema and result causes
  - [x] WS-31b Implement bounded table reads, server projections and stable paging with separate clipping signals
    - Paging within the returned rows is available. The table protocol, stable server paging and separate continuation signal remain open.
  - [x] WS-31c Show read, draft, submit, direct and denied states without losing SQL or empty-table inserts

## WS-32 · Value fidelity and identity

- [x] T-WS-32 · B · P0 · Depends on WS-31, WS-07 · SPI / UI / TEST · U J R D
  - [x] WS-32a Distinguish missing, empty, null, default, masked, clipped and unloaded values through round trips
  - [x] WS-32b Check triggers, indexes, distribution keys and versions to prevent blind overwrites
    - [x] PostgreSQL and openGauss sorted results reject stale plans after adding a trigger or unique index
    - [x] MySQL 8.4 and PostgreSQL 17 isolated key, generated-column and type checks
    - [x] GaussDB global unique index, JSONB and NVARCHAR2 catalog checks and offline rollback tests
    - [x] Distributed GaussDB isolated table mutations, global index columns and conflicts
    - [x] GaussDB text[] binding, original-value comparison and isolated insert, update and delete readback. Show approval and execution hints from the server.
    - [x] Dedicated cluster fault injection and remaining products (three voters and isolated MySQL, GaussDB live CN failure remains in WS-50)

## WS-33 · Regression for five existing SQL providers

- [x] T-WS-33 · B · P0 · Depends on WS-32, WS-30, WS-12 · SPI / GOV / TEST · U J P R D
  - [x] WS-33a Compare source and sink, implicit and explicit databases, read-only credentials and empty tables
    - [x] MySQL and SQL Server role, database and empty grid matrix
  - [x] WS-33b MYSQL · Record version, operations, limitations and evidence separately
  - [x] WS-33c POSTGRESQL · Record version, operations, limitations and evidence separately
  - [x] WS-33d SQLSERVER · Record version, operations, limitations and evidence separately
  - [x] WS-33e OPENGAUSS · Record version, operations, limitations and evidence separately
  - [x] WS-33f GAUSSDB · Record version, operations, limitations and evidence separately

## WS-34 · Shared change contract

- [x] T-WS-34 · C · P0 · Depends on WS-28, WS-08, WS-24 · SPI / GOV / API · J U D
  - [x] WS-34a Add optional codecs, decisions, planning and receipts while preserving legacy providers
  - [x] WS-34b Separate submission, review and applicant execution. Recheck mandatory review and direct execution
  - [x] WS-34c Preserve pending legacy plans without requiring separate write profiles or experimental flags
  - [x] WS-34d Wire product providers to the shared approval path
    - [x] Exercise standalone Redis previews, submission, independent review, applicant execution, direct audit and conflicts
    - [x] Verify and preview a replacement in the workspace and clear stale output on edit
    - [x] Verify Redis 7 string provider with shared approval, applicant execution and claims

## WS-35 · Execution claims and recovery

- [x] T-WS-35 · C · P0 · Depends on WS-34, WS-10 · GOV / API / TEST · J P R D
  - [x] WS-35a Persist request IDs, claims, leases and item results with bounded logs
    - [x] Single-owner encrypted claims and item receipts, no replay after restart or expiry
    - [x] Verify shared ownership and evidence lookup across cluster nodes
  - [x] WS-35b Inject disconnections before and after commit, node loss and failed reconciliation. Check data and audit
    - [x] Restore unexpired local requests and results across restart, rechecking participants without automatic dispatch
    - [x] Reserve, approve and read across three nodes and verify the review after leader loss
    - [x] Lose Redis acknowledgement, fail evidence lookup and prevent replay after restart
    - [x] Drop PostgreSQL replies before and after commit, compare rows, receipt and audit, and reject replay
    - [x] Match final grid audit outcome and code to the receipt after conflicts and readback failures

## WS-36 · Cross-family reference paths

- [x] T-WS-36 · C · P0 · Depends on WS-30, WS-35, WS-26 · SPI / BUILD / TEST · A J R D
  - [x] WS-36a Exercise three receipt types, expiry and replay protection with isolated fixtures
  - [x] WS-36b Test missing drivers, old plugins, unknown versions, removal and conflicting descriptors
  - [x] WS-36c Verify live SQL, Redis and asynchronous analytics providers
    - [x] Verify PostgreSQL 17.12, Redis 7.4.2 and ClickHouse 25.3.14.14 in isolation. A test provider checks live ClickHouse jobs without enabling production writes
    - [x] Capture the exact original and absolute expiry through the extension and reject clipped input
    - [x] Redis 7.4.2 conditional replacement preserves absolute expiry

## WS-37 · MySQL-compatible engines

- [x] T-WS-37 · D1 · P0 · Depends on WS-32, WS-36 · SPI / UI / TEST · U J R D
  - [x] WS-37a Start with MariaDB and verify drivers, quoting, generated keys, row counts and rollback
  - [x] WS-37b MARIADB · Record version, operations, limitations and evidence separately
    - Verified bounded reads, opt-in changes and grid transactions on standalone 11.4. Three voters passed grant, replay, stale approval, owner restart and interrupted receipt checks.
  - [x] WS-37c PERCONA_SERVER · Record version, operations, limitations and evidence separately
    - Percona Server 8.4.13-13 passed standalone and three-voter checks. See unified-workspace.md for scope and commands.
  - [x] WS-37d OCEANBASE · Record version, operations, limitations and evidence separately
    - OceanBase CE 4.4.2.1 MySQL user tenant passed bounded reads, empty-table inserts, updates, deletes, conflict rollback, replacement rejection and three-voter grant, stale approval, replay, restart and interrupted receipt checks. See unified-workspace.md for limits.
  - [x] WS-37e POLARDB · Record version, operations, limitations and evidence separately
    - [x] Seven-product regression covers 20 task configurations and 14 bilingual capability entries. PolarDB cloud qualification remains a release gate.
  - [x] WS-37f TIDB · Record version, operations, limitations and evidence separately
    - TiDB 8.5.4 passed read-only snapshots, pessimistic writes, stale row and DDL conflicts, standalone and three-voter checks against three TiKV stores. Automatic retries are disabled. Storage failover is untested.

## WS-38 · Other relational engines

- [x] T-WS-38 · D2 · P0 · Depends on WS-32, WS-36 · SPI / UI / TEST · U J R D
  - [x] WS-38a Verify dialect, schema resolution, paging, binds, isolation and conflict checks per engine
    - [x] Six native engines and three local simulations passed. Native Db2, Oracle and HANA conflict tests remain release requirements.
    - [x] All nine relational profiles expose function and keyword hints in the packaged API. H2 2.2.224 passed tenant browser selection and execution of H2VERSION.
    - [x] Shared editor resolves explicit CTE lists, simple projections and AS aliases without querying a namesake table.
    - [x] relational_modes.py verified 36 snapshot and snapshot-plus-incremental configurations across nine sources and nine targets, including product identity and destination driver.
    - [x] relational_roundtrip.py delivered snapshots and transactions from isolated KINGBASE, GBASE_8C, OSCAR, DM, GBASE_8S and H2_DATABASE instances to PostgreSQL 17.12 and verified rollback, replay, restart and gap rejection.
  - [x] WS-38b GBASE_8C · Record version, operations, limitations and evidence separately
    - [x] Single node and three control nodes passed estimated plans, Chrome statistics, owner restart, replay and interrupted receipts.
    - [x] Isolated grid checks passed for empty inserts, atomic mixed batches, NULL and Unicode, stale rows, changed indexes, independent review, initiator execution and SELECT-only credentials.
    - [x] Verified scoped member reads, parameter binding, row limits, view and DML denial, database and workspace revocation, and tenant reads after migration on an isolated instance.
    - [x] Isolated destination passed snapshot, insert, update, delete, replay, conflict rollback and checkpoint verification after restart.
    - [x] Isolated snapshot, transactional insert/update/delete, resume and log gap refusal.
    - [x] Source and sink, default and explicit database, decimal pagination and concurrent rollback
  - [x] WS-38c KINGBASE · Record version, operations, limitations and evidence separately
    - [x] Single node and three control nodes passed estimated plans, Chrome statistics, owner restart, replay and interrupted receipts.
    - [x] Isolated grid checks passed for empty inserts, atomic mixed batches, NULL and Unicode, stale rows, changed indexes, independent review, initiator execution and SELECT-only credentials.
    - [x] Verified scoped member reads, parameter binding, row limits, view and DML denial, database and workspace revocation, and tenant reads after migration on an isolated instance.
    - [x] Isolated destination passed snapshot, insert, update, delete, replay, conflict rollback and checkpoint verification after restart.
    - [x] Isolated snapshot, transactional insert/update/delete, resume and log gap refusal.
    - [x] Source and sink, default and explicit database, decimal pagination and concurrent rollback
  - [x] WS-38d OSCAR · Record version, operations, limitations and evidence separately
    - [x] Isolated database passed member reads, separate approval, initiator execution, grid CRUD and batch rollback.
    - [x] Oscar isolated conditional DML, decimals, cross-role readback and two-session conflict rollback passed.
    - [x] Oscar 7.0.8 ARM64 and 8.0.251217 AMD64 report verified source, target and SQL roles. Test native profiles and both directions through relational_modes.py.
    - [x] Oscar 7.0.8 ARM64 and 8.0.251217 AMD64 passed isolated SQL CRUD, keyed snapshot, outbox inserts, updates, deletes, resume and gap refusal. Delivery passed snapshot, replay, conflict rollback, updates, deletes and receipt verification after restart.
  - [x] WS-38e DM · Record version, operations, limitations and evidence separately
    - [x] Isolated database passed member reads, separate approval, initiator execution, grid CRUD and batch rollback.
    - [x] Isolated destination passed snapshot, insert, update, delete, replay, conflict rollback and checkpoint verification after restart.
    - [x] Isolated snapshot, transactional insert/update/delete, resume and log gap refusal.
    - [x] DM8 reader catalog, grants, foreign key visibility and BIGINT pagination
    - [x] Isolated DM8 verified reader write denial, paging, NULL, Unicode updates, stale and matched deletes with driver 8.1.3.140.
  - [x] WS-38f GBASE_8S · Record version, operations, limitations and evidence separately
    - [x] Isolated database passed member reads, separate approval, initiator execution, grid CRUD and batch rollback.
    - [x] An isolated logged database passed destination snapshot, insert, update, delete, replay, conflict rollback and restart. The catalog fixture retains its incompatible receipt sentinel.
    - [x] GBase 8s 8.8 owner login, native key verification, transactional changes, resume and gap detection.
    - [x] GBase 8s SQLI login, column grants, index and constraint visibility
  - [x] WS-38g IBM_DB2 · Record version, operations, limitations and evidence separately
    - [x] Local JDBC compatibility simulation passed bounded reads, grid CRUD, stale batch and revocation rollback. Vendor validation remains a WS-50 release gate.
  - [x] WS-38h ORACLE · Record version, operations, limitations and evidence separately
    - [x] Local JDBC compatibility simulation passed bounded reads, grid CRUD, stale batch and revocation rollback. Vendor validation remains a WS-50 release gate.
  - [x] WS-38i H2_DATABASE · Record version, operations, limitations and evidence separately
    - [x] Single node and three control nodes passed estimated plans, Chrome statistics, owner restart, replay and interrupted receipts. Rolling upgrade, volume restore, audit scope and revocation passed.
    - [x] Verified mixed grid DML, empty inserts, independent review, SELECT-only refusal and stale row/index rollback over isolated TCP. Verified GRID catalog mapping to the saved grid path.
    - [x] Shared JDBC delivery passed snapshot, replay, conflict rollback, insert, update, delete and receipt verification after restart.
    - [x] Isolated snapshot, transactional insert/update/delete, resume and log gap refusal.
    - [x] H2 2.2.224 saved login reads passed platform and tenant checks, parameter binding, row limits, view and DML refusal, database and workspace revocation.
    - [x] Source and sink, default and explicit database, decimal pagination and concurrent rollback
  - [x] WS-38j SAP_HANA · Record version, operations, limitations and evidence separately
    - [x] Local JDBC compatibility simulation passed bounded reads, grid CRUD, stale batch and revocation rollback. Vendor validation remains a WS-50 release gate.
    - [x] HXE 2.00.089.06 with ngdbc 2.25.9 passed native row and column SQL CRUD, decimal pagination, snapshot to PostgreSQL, outbox inserts, updates and deletes, restart, gap refusal, target replay and rollback.
    - [x] HanaDelivery passed snapshot delivery, replay, rollback, update, delete and restart in the H2 simulation.

## WS-39 · Analytical engines

- [x] T-WS-39 · D3 · P0 · Depends on WS-32, WS-36 · SPI / UI / TEST · U J R D
  - Development acceptance only. See [the per-engine matrix](unified-workspace.md) for native and simulated coverage. WS-50 retains vendor qualification.
  - [x] WS-39a Start with ClickHouse engines, asynchronous receipts, final readback and cancellation. Verify partition and batch replacement separately
    - [x] All seven analytical profiles expose function and keyword hints in the packaged API. ClickHouse passed tenant browser selection, argument insertion and readback of toStartOfDay.
    - [x] sync_profiles.py checks all seven analytical products in both directions, including snapshot, incremental and protocol declarations. The combined suite covers 40 configurations and 24 capability entries.
  - [x] WS-39b CLICKHOUSE · Record version, operations, limitations and evidence separately
    - [x] ClickHouse browser passed function completion, native query and result statistics.
  - [x] WS-39c CLOUDBERRY · Record version, operations, limitations and evidence separately
    - [x] Single-table outbox and both task directions passed configuration checks. Native incremental qualification pending.
  - [x] WS-39d DORIS · Record version, operations, limitations and evidence separately
  - [x] WS-39e GBASE_8A · Record version, operations, limitations and evidence separately
  - [x] WS-39f GREENPLUM · Record version, operations, limitations and evidence separately
    - [x] Two segments passed bound pagination, stale update refusal and transaction rollback across sessions.
    - [x] 6.25.3 passed native snapshots, outbox inserts, updates and deletes, restart, gap refusal and PostgreSQL delivery.
    - [x] Greenplum 6.25.3 verified cross-segment movement, statement rollback and partitioned column-store changes.
  - [x] WS-39g HIVE · Record version, operations, limitations and evidence separately
  - [x] WS-39h STARROCKS · Record version, operations, limitations and evidence separately

## WS-40 · NoSQL operations

- [x] T-WS-40 · E1 · P1 · Depends on WS-30, WS-36 · SPI / UI / TEST · U J R D
  - [x] WS-40a Check TTL, document versions, row key bytes and timestamps. Reject blind replacement
  - [x] WS-40b REDIS · Record version, operations, limitations and evidence separately
  - [x] WS-40c MONGODB · Record version, operations, limitations and evidence separately
  - [x] WS-40d HBASE · Record version, operations, limitations and evidence separately
    - [x] HBase 2.1.3 single-region WAL replication, existing-row initialization, application feed compatibility, snapshot and incremental primary-key versions.
  - [x] WS-40e Redis CLI drafts for SET, single-key DEL, EXPIRE, PERSIST and RENAME use existing preview and confirmation. Keyboard navigation defers reads until focus settles. Isolated tenant browser coverage includes authorization, execution and unconfirmed deletion.
  - [x] WS-40e · Collection drafts. Single-member commands include `HSETNX h field value`, `HDEL h field`, `SADD s member`, `SREM s member`, `RPUSH l value`, `ZADD z NX 2.5 member` and `ZREM z member`. Preview before submitting or confirming execution. An addition to a missing key prepares creation. Removing the last member requires explicit key deletion with DEL. (`redis_tenant_browser.py`)
  - [x] WS-40e · Collection search. Filter the current page and press Enter to search up to ten subsequent pages, stopping at the first match. Continue or go back using the page controls. Search checks visible content, stops at truncation and may miss concurrent changes. (`redis_tenant_browser.py`)
  - [x] WS-40e · Live metrics. Select Refresh every 5 s in instance metrics, then pause or close as needed. Memory, clients, hit rate and operations per second show the latest 30 samples scaled to individual peaks. Background tabs skip automatic requests. Switching databases clears trends. (`redis_tenant_browser.py`)
  - [x] WS-40e V2 Redis database selection, tree, typed editors, CLI and metrics
  - [x] WS-40f V4 MongoDB collections, aggregation and typed preview
  - [x] WS-40g Standalone browser verification of logical database reads, metrics and collection details
  - [x] WS-40h MongoDB 8.0 and Chrome 159 verified switching from Redis, authorized collection visibility, equality, projection, exact 64-bit details, indexes and grouped counts for the first 500 matches. See `tests/fixtures/workspace/nosql_browser.py`.

Progress. WS-48c supports lazy loading and retry. WS-40e includes type and pattern scans, prefix groups, TTL, HEX and read shortcut and loaded key completion. Isolated Redis 7.4.2 covered four collections of 73 members each, eight per page, scores, clipping, invalid cursors and binary strings. WS-40g passed on a disposable standalone controller, Chrome 159 and Redis 7.4.2. A read-only member inspected metrics, switched to DB 2, verified same-key isolation, returned to the configured database and opened Hash details in `tests/fixtures/workspace/nosql_browser.py`. Platform and tenant routes verified denial, opt-in, revocation and stale versions in `granted_read.py`.

Redis 7.4.2 supports an existing hash field, list index, set membership and existing sorted set score in the default database. MEMBER_REPLACE_V1 requires explicit opt-in. Scalar grants do not carry over. Check type, old value and absolute expiry and reject last-member removal. See granted_read.py for platform and default tenant tests and nosql.py for MongoDB 8.0 version conflicts and typed readback. HBaseReadProbe.java checks malformed responses and denies writes.

hbase_workspace.py verified column families, two versions of a row, opt-in and revocation on platform and default tenant with HBase REST 2.1.3. Read only, UTF-8 row keys and half-open millisecond intervals. nosql_browser.py verified four Redis member edits in Chrome 159 with readback and absolute hash expiry. WS-40e uses one connection grant for Redis. NoSqlProbe verifies paging 73 stream entries in order. key_lifecycle.py verifies creation for five types, deletion, rename, expiry, persistence, collection changes, conflicts, review and revocation. redis_cluster_scan.py verifies 24 keys across three primaries, readback, partial scope and topology change. See unified-workspace.md for deployment limits.

Additional verification. nosql_browser.py checks memory samples, slow log redaction, and two-key expiry changes with separate applicant, approval-only and direct-execution accounts in Chrome. Redis is checked after each stage. granted_read.py covers unified Redis access and revocation.

## WS-41 · Message resources and metrics

- [x] T-WS-41 · E2 · P1 · Depends on WS-30, WS-15 · SPI / UI / TEST · U J R D
  - [x] WS-41a Verify hierarchy, units, paging, partial timeouts and unchanged offsets
  - [x] WS-41b KAFKA · Record version, operations, limitations and evidence separately
    - Kafka 3.9.2 passed 51-partition paging, zero offsets, partial timeout and denial probes, 64-bit offsets and unchanged group state. See WS-41h for known-group lag and offset rates.
  - [x] WS-41c PULSAR · Record version, operations, limitations and evidence separately
    - Pulsar 4.0.14 passed tenant, namespace, topic, subscription, paging, zero consumers and unchanged backlog checks. The isolated stats proxy returned 403, 504 and 404 while preserving live partition metadata. Recovery returned a real zero rate.
  - [x] WS-41d REDIS_STREAMS · Record version, operations, limitations and evidence separately
  - [x] WS-41e NATS_JETSTREAM · Record version, operations, limitations and evidence separately
  - [x] WS-41f V3 Pulsar and Kafka catalogs, partial access, metrics and lookup
  - [x] WS-41g Chrome 159, Kafka 3.9.2 and Pulsar 4.0.14 on an isolated standalone controller verified directories, position forms, metadata, revocation and unchanged consumption state. Set `RIVOMESH_TEST_CHROME` to the browser path for `tests/fixtures/workspace/kafka.py` and `pulsar.py`. Cluster parity remains open.
  - [x] WS-41h Kafka 3.9.2 scoped known-group offsets and lag per topic page. Isolated kafka.py and Chrome verified 2 − 1 = 1, missing offsets and unchanged membership and commits. console.test.mjs covers large offset rates.
  - [x] WS-41i Redis Streams 7.4.2 opt-in group list, consumer count, pending entries, last delivered ID and lag. streams.py verifies both delivery states, revocation, payload exclusion and unchanged groups.
  - [x] WS-41j NATS JetStream 2.11.8 uses the stream directory and connection workspace ACL. Isolated jetstream.py verifies durable pull consumer pending and unacknowledged counts and unchanged delivery and acknowledgment positions.
  - [x] WS-41k Redis read deltas and JetStream delivery rates and acknowledgment positions. See [evidence and scope](unified-workspace.md#ws-41).

## WS-42 · Remaining messaging catalogs

- [x] T-WS-42 · E2 · P1 · Depends on WS-30 · SPI / UI / TEST · U J R D
  - [x] WS-42a Check applicable virtual hosts, queues, routing, streams, clients and subscriptions using WS-41 metric rules
  - [x] WS-42b RABBITMQ · Record version, operations, limitations and evidence separately
  - [x] WS-42c RABBITMQ_QUEUE · Record version, operations, limitations and evidence separately
  - [x] WS-42d RABBITMQ_STREAM · Record version, operations, limitations and evidence separately
  - [x] WS-42e IBM_MQ · Record version, operations, limitations and evidence separately
  - [x] WS-42f EMQX · Record version, operations, limitations and evidence separately
  - [x] WS-42g ROCKETMQ · Record version, operations, limitations and evidence separately
  - [x] WS-42h ACTIVEMQ_ARTEMIS · Record version, operations, limitations and evidence separately
  - [x] WS-42i ACTIVEMQ_CLASSIC · Record version, operations, limitations and evidence separately

RabbitMQ 4.1.8 management lists up to 49 queues plus the exchange directory per page within the saved vhost. It shows type, durability, message counts, consumers and bytes. Readers use the connection-level WORKSPACE_READ grant. rabbit_queue.py checks one ready message and zero consumers after reading. RabbitDirectoryProbe.java rejects a simulated foreign vhost. console.test.mjs covers directory-only navigation. Exchange pages contain up to 50 items. A publish through sales verified publish_in, both directions of routing and the ready count on RabbitMQ 4.1.8. Bindings use local pagination within the bounded management response.

WS-42d uses the saved native Stream endpoint for named lookup. Names start with an ASCII letter or digit and may include dots, underscores and hyphens, up to 255 characters. No stream enumeration without a management endpoint. rabbit_queue.py verified empty and populated streams on 4.1.8. The first offset and committed chunk ID were zero for one message, while the committed record offset was unavailable. console.test.mjs covers keyboard lookup, large offsets and retained metrics on route expansion.

Isolated tests in `tests/fixtures/workspace/broker_directory.py` and `BrokerDirectoryProbe.java` verify initial denial, connection-level WORKSPACE_READ, listing, detail and stale access after revocation for the following three brokers on platform and default tenant routes. No messages are pulled or offsets committed.

- WS-42g RocketMQ 5.5.0 uses NameServer metadata in the configured single-broker cluster. Orders has two read queues and three write queues. No group is created. Queue counts do not measure lag.
- WS-42h ActiveMQ Artemis 2.57.0 lists queues and reports address, routing type, durability, messages and consumers via Core. Orders uses ANYCAST. This requires management access and a temporary reply queue.
- WS-42i ActiveMQ Classic 5.19.12 uses saved Jolokia settings for the configured broker. Queue detail includes enqueue, dequeue, in-flight, expired, size and consumer counts. Only supported queue identifiers are shown.
- WS-42f `emqx_directory.py` · For EMQX 5.8.8 create a separate source-only connection using the HTTPS management origin, API key as username and API secret as password. Use a system-trusted certificate. HTTP is limited to 127.0.0.1. MQTT connections remain for sync. Browse nodes and message counters, clients and sessions, subscriptions and current routes. Pages contain at most 50 items, responses are limited to 1 MiB and no payloads are fetched.
- WS-42e IBM MQ requests named queue depth, maximum depth and open input/output handles with MQOO_INQUIRE. IbmDirectoryProbe.java and check_inquiry verify SDK 9.4.4.0 presence and absence, system queue rejection and HTTP diagnostics. IBM MQ 9.4.5.1 verified queue depths 1, 1 and 0 after send, same-volume restart and consumption, plus handle counts, viewer denial and TLS peer checks.

rabbit_queue.py verified RABBITMQ 4.1.8 source mapping via controller HTTP. Explicit opt-in enables queue, exchange and bidirectional binding metadata. Revocation rejects the earlier request. No payload or position access. Ready and consumer counts stayed unchanged.

## WS-43 · Message content and changes

- [x] T-WS-43 · E2 · P1 · Depends on WS-35, WS-41, WS-42 · SPI / GOV / UI · U J R D
  - [x] WS-43a Verify side-effect-free samples, redaction and byte limits per product
    - [x] All four cursor providers verified one-time masked samples, rejection of RAW and unchanged consumer state. Kafka alone supports replay and skip via offset changes.
    - [x] Pulsar 4.0.14 verified 5999, 6000 and 6001 byte payloads by message ID, metadata suppression, in-flight revocation and unchanged subscription backlog.
    - [x] Kafka 3.9.2 verified 5999, 6000 and 6001 byte records. Platform and tenant routes returned four metadata columns without key, header or payload. Group membership and committed offsets were unchanged. See kafka.py.
    - [x] JetStream 2.11.8 metadata cursors cover deleted sequence gaps, revoked membership, consumer counts and delivery state. No payload returned.
    - [x] Redis Streams 7.4.2 verified inclusive XRANGE metadata, repeated binary field names, pending state and tenant access.
  - [x] WS-43b Test submission, approval, direct execution, duplicates and reconciliation separately for publishing and offset management
    - [x] Pulsar 4.0.14 passed platform and tenant approval, direct send, cancellation, stale tail and restart duplicate checks on unpartitioned and two-partition topics. Independent subscription reads verified payloads and partition isolation.
    - [x] Kafka 3.9.2 verified approved rewind, direct advance, rejection of active groups and stale offsets, restart deduplication and independent readback for an existing partition commit.
    - [x] Kafka 3.9.2 verified publishing to an existing partition on platform and tenant routes, independent review, requester execution, direct execution, cancellation, stale tail rejection, restart deduplication and independent readback.
    - [x] JetStream text publication on explicit subjects, approval and direct execution, duplicate requests and independent readback.
    - [x] Verified single-field text publication to an existing Redis stream through submission, independent review, requester execution, direct execution, cancellation, tail conflicts, restart deduplication and browser readback.

## WS-44 · Search, vectors and graphs

- [x] T-WS-44 · E3 · P1 · Depends on WS-30, WS-36, WS-32 · SPI / UI / TEST · U J R D
  - [x] WS-44a Bound depth, hits, vectors and document sizes and test alias drift
  - [x] WS-44b OPENSEARCH · Record version, operations, limitations and evidence separately
  - [x] WS-44c QDRANT · Record version, operations, limitations and evidence separately
  - [x] WS-44d APACHE_AGE · Record version, operations, limitations and evidence separately
    - [x] Verified label size, estimated rows, scan counts, analysis times and internal graph exclusion.
    - [x] Verified connection-scoped parameter binding, sorting, row limit, revocation and refusal of DML and administrator SQL for readers.
    - [x] Verified parameterized reads across three voters, cross-node readback, restart and cleanup.
    - [x] Verified AGE vertex CRUD alongside relational decimal and NULL changes, cross-role readback and preservation of the original graph.

Isolated containers, 2026-12-21. Scripts live in `tests/fixtures/workspace/`.

- OpenSearch 2.19.3 (`search.py`) passed single-index resolution, filtered alias document lookup, stale UUID rejection, clipping and conditional per-item receipts. Resolution and lookup require `indices:admin/get`.
- Qdrant 1.16.3 (`vector.py`) passed collection description, point lookup, single-field exact filtering and nearest search. One unnamed dense vector, up to 4096 dimensions and 20 neighbors. A supplied binding detects alias retargeting but cannot detect same-name recreation or a switch back between checks. Read only.
- Both passed platform and default tenant scoped access, query and revocation checks in `snapshot_read_http.py`.
- PostgreSQL 16 + AGE 1.6.0 (`age_graph.py`) passed labels, internal graph exclusion, vertices and one hop. `tests/ui/console.test.mjs` checks draft preservation and local neighbor navigation within 100 result rows. Vertex CRUD and cross-node SQL routing with a voter restart passed. Ordinary table CRUD, independent approval, concurrent conflicts and interrupted receipt recovery passed. See WS-44d in unified-workspace.md for the eight checks and limits.

The graph view filters relationship types and finds shortest directed paths in up to 100 complete, unredacted rows. It issues no additional SQL. Missing paths apply only to the filtered result.

## WS-45 · Lakehouse and files

- [x] T-WS-45 · E4 · P1 · Depends on WS-30, WS-35 · SPI / UI / TEST · U J R D
  - [x] WS-45a Cover encoding, nested types, path isolation, version conflicts and interruption recovery
  - [x] WS-45b CSV · Record version, operations, limitations and evidence separately
  - [x] WS-45c PARQUET · Record version, operations, limitations and evidence separately

## WS-46 · Workload isolation

- [x] T-WS-46 · F · P0 · Depends on WS-28, WS-19 · GOV / TEST · J R D
  - [x] WS-46a Check pools, task lag and cleanup with measured budgets
  - [x] WS-46b Keep authorized management tables visible and warn about writes to synchronized objects

## WS-47 · Observation and cancellation

- [x] T-WS-47 · F · P1 · Depends on WS-28, WS-24 · SPI / API / UI · U J R D
  - [x] WS-47a Separate stopping observation, remote cancellation and cursor resume. Verify backpressure and deduplication

## WS-48 · Workspace usability

- [x] T-WS-48 · F · P1 · Depends on WS-31, WS-18 · UI / TEST · U D
  - [x] WS-48a Cover lazy loading, retry, completion fallback, focus, both locales and narrow screens
  - [x] WS-48b Measure cold start, wide grids and large trees against recorded budgets
    - [Chrome timings and budgets](interactive.md#ws-48)
  - [x] WS-48c V1 view registry, isolation, lazy loading and localized failures

## WS-49 · Cluster and upgrades

- [x] T-WS-49 · F · P0 · Depends on WS-30, WS-35, WS-46 · GOV / TEST · U J R D
  - [x] WS-49a Verify parity, mixed plugins, offline nodes, reelection and timeouts
  - [x] WS-49b Upgrade old state, restore backups and roll back with unknown capabilities disabled

Set WS_UPGRADE_BASE to the absolute baseline JAR path and pass the candidate JAR to mysql.py. Roll three isolated voters, restore offline snapshots on the old build and upgrade again. Check sessions, grants, pending approvals, offline owner, interrupted responses and audit visibility. After revocation the old cookie and account token lost access on all three nodes.

Three-voter runs on 2026-12-21. tenant_voters.py reused one cookie across voters for north and rejected default. A separate cluster loaded CSV on a/b, mounted data on b only and verified both failure modes and routed preview. tests/ratis-worker-recovery.py --workspace-baseline OLD --artifact NEW --runtime-memory 3g --runtime-processors 2 upgraded and rolled back c, b and a. MySQL 8.4.13 to PostgreSQL 17.12 retained generation, advanced epoch and incremented sequence exactly once per new transaction. Only the local development build pair was tested.

## WS-50 · Full acceptance

- [x] T-WS-50 · F · P0 · Depends on WS-11, WS-33, WS-37, WS-38, WS-39, WS-40, WS-42, WS-43, WS-44, WS-45, WS-47, WS-48, WS-49 · BUILD / TEST · A U J P R D
  - [Development evidence, release blocked](ws96-c47a1d7a/delivery.json)
  - See the [current artifact review](native-release.md) and [action matrix](ws50-c47a1d7a/matrix.csv).
  - [x] WS-50d Review [47 products](capture-review-20261223.md), validate 94 role routes and test Elasticsearch SQL and JSON with scoped accounts.
  - [x] WS-50e [Recheck evidence for one artifact](release-20261223.md) across 35 products with live actions and 11 with simulations only. Oscar lacks evidence. Release remains blocked.
  - [x] WS-50f [Oscar JDBC](release-oscar-20261223.md) · Restore legacy Oscar JDBC initialization and verify queries, previews, submission, approval, direct execution, readback, browser exports and metrics. Cancellation and recovery remain unverified.
  - [x] WS-50g [Greenplum](ws50-c47a1d7a/GREENPLUM-browser.json) · All ten workspace checks passed on c47a1d7a · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50h [Redis](ws50-c47a1d7a/REDIS-browser.json) · All ten workspace checks passed on c47a1d7a · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50i [Redis Streams](ws50-c47a1d7a/REDIS_STREAMS-browser.json) · All ten workspace checks passed on c47a1d7a · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50j [Kafka](ws50-c47a1d7a/KAFKA-browser.json) · All ten workspace checks passed on c47a1d7a · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50k [Pulsar](ws50-c47a1d7a/PULSAR-browser.json) · All ten workspace checks passed on c47a1d7a · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50l [Cloudberry](ws50-c47a1d7a/CLOUDBERRY-browser.json) · All ten workspace checks passed on c47a1d7a · [CSV](ws50-c47a1d7a/matrix.csv)
  - Repeat WS-39 restricted reads, append recovery, coordinator transactions and sink visibility with vendor drivers and real accounts before release.
  - [ ] WS-38 · Verify Db2, Oracle and HANA grid changes and approvals on target versions, plus per-engine diagnostics and multi-node recovery before release.
  - [ ] WS-50a Repeat WS-19 and applicable F checks per batch with artifact, driver, version and topology
    - [x] Seven products on one artifact yielded 30 live and two simulated actions. JSON reconciliation rejects extra actions and promotion of simulations.
  - [x] WS-50b Check WS-11 dedicated environment evidence and unresolved gaps. Never test writes on business databases
  - [ ] WS-50c V4 product workflows and V5 standalone and cluster browser evidence
    - [x] [2026-12-22 evidence and rollback](release-20261222.md) covers 46 products with 177 live and 28 simulated actions. Release remains blocked.
    - [x] Chrome verified login, completion, live results, statistics and plans on H2, Kingbase and GBase 8c. HTTP verified three-node recovery separately.
    - [x] Single-node Chrome verified tenant login, catalog readiness, function completion, insertion, execution and readback for H2 and ClickHouse.

2026-12-21 WS-11 review found no dedicated distributed database or live CN failure evidence. Release remains blocked. WorkspaceInventory --details separates directories from message cursors. acceptance_gate.py reconciles 46 products and ten actions, reports absent records as unverified and exits nonzero for route, dependency or live evidence gaps.

## WS-51 · Five future families

- [x] T-WS-51 · G · P2 · Depends on WS-36, WS-47 · SPI / UI / TEST · A U J D
  - [x] WS-51a Map time series and the 53 API, SaaS, industrial IoT and observability candidates
  - [x] WS-51b Implement optional descriptors, budgets, observation leases, cancellation, recovery and views
  - [x] WS-51c Test time windows and late arrivals
  - [x] WS-51d Test API pagination and throttling
  - [x] WS-51e Test SaaS record versions and masking
  - [x] WS-51f Test point quality, command acknowledgement and timeout
  - [x] WS-51g Test log cursor reconnect and masking

## H · Replication capabilities and runtime checks

[2026-12-23 · Implementation and evidence scope](abstraction-review-20261223.md)

- [x] T-WS-52 · P0 · DONE · Separate snapshot loading and incremental apply for built-in sinks and check declared row operations by role.
- [x] T-WS-53 · P0 · DONE · Depends on WS-52 · Display and filter route evidence in the console and list both mechanisms for dual-route sources.
- [x] T-WS-54 · P0 · DONE · Separate journal generation from outbox epoch and test CRUD, restart, gaps and epoch changes on H2.
- [x] T-WS-55 · P0 · DONE · Depends on WS-52 · Check the full operation set, keys and replay conditions per sink mode at creation and startup with consistent rejection reasons.
- [x] T-WS-56 · P0 · DONE · Depends on WS-54 · Run a task with a persistent journal through first change, crash recovery, legacy checkpoints and outbox replacement. Verify target rows.
- [x] T-WS-57 · P1 · DONE · Depends on WS-52 · Give provider routes stable IDs, validate duplicates and overrides, derive legacy labels from declarations and check factory selection on resume.
- [x] T-WS-58 · P1 · DONE · Depends on WS-57 · Describe online and quiesced handoff, versions, privileges and alternative requirements. Reject silent fallback after position loss.
- [x] T-WS-59 · P1 · DONE · Depends on WS-53 · Separate availability, maturity and evidence. Bind reports to build, version, topology and operation with matching API and UI.
- [x] T-WS-60 · P1 · DONE · Depends on WS-59 · Declare resource-level query, mutation, review, metrics, export and recovery. Check connection permissions and runtime conditions on the server including revocation.
- [x] T-WS-61 · P1 · DONE · Depends on WS-55, WS-58 · Test handoff, deletes and resume separately for TiCDC, OceanBase CDC, Db2 logs and Redis PSYNC. Preserve existing routes.
- [x] T-WS-62 · P2 · DONE · Depends on WS-58 · Evaluate native capture per version for AGE, Doris, StarRocks and Hive. Verify updates, deletes and recovery and document limits.
- [x] T-WS-63 · P2 · DONE · Depends on WS-58 · Assess resumable subscriptions for ClickHouse, GBase 8a, OpenSearch, Elasticsearch and Qdrant. Keep published feeds where required.
- [x] T-WS-64 · P1 · DONE · Depends on WS-55 · Extend incremental apply for AGE, OpenSearch, Elasticsearch, Qdrant and StarRocks. Check idempotence, delete and recovery per product.
- [x] T-WS-65 · P2 · DONE · Depends on WS-55 · Define file replacement, removal and atomic publication for CSV and Parquet. Test interrupted recovery without claiming row updates.

## I · Native capture

[Native capture and evidence](native-capture.md)

- [x] T-WS-66 · P0 · DONE · Depends on WS-59, WS-61 · Unify capture selection and opening. Validate declarations, task identity and checkpoints without fallback.
- [x] T-WS-67 · P0 · DONE · Depends on WS-66 · Integrate TiCDC and test snapshot TSO, partition watermarks, deletes, replay and history expiry.
- [x] T-WS-68 · P0 · DONE · Depends on WS-66 · Integrate OceanBase CDC with tenant isolation, cross-partition commits, SCN and recovery.
  - [x] WS-68 · Development accepted with live single-tenant replay and injected foreign frames. The WS-75 release checklist retains concurrent tenants and task integration.
  - [x] WS-68 · Exercise libobcdc on OceanBase CE 4.4.2.1 and check tenant ID, cross-partition row images, rollback, six SCN flashback reads and microsecond replay.
- [x] T-WS-69 · P0 · DONE · Depends on WS-66 · Integrate Redis PSYNC and test RDB handoff, transactions, deletes, expiry, identity and backlog gaps.
- [x] T-WS-70 · P0 · DONE · Depends on WS-66 · Integrate Db2 log reads and verify chain identity, rollback, deletes, archive gaps and recovery.
  - [x] WS-70 · Development accepted using SDK synthetic records and simulated images. Live startup failed. The WS-75 release checklist retains real decoding, archives and recovery.
  - [x] WS-70 · Test unsigned boundaries, duplicates, regression, rollback and restart with synthetic LRIs.
- [x] T-WS-71 · P1 · DONE · Depends on WS-66 · Implement and verify logical capture, type decoding, deletion and recovery for AGE, KingbaseES and GBase 8c.
- [x] T-WS-72 · P1 · DONE · Depends on WS-66 · Qualify and adapt versioned DM, HANA, Oscar and GBase 8s log interfaces with licensing and gap handling.
  - [x] WS-72 · Development accepted for bounded GBase 8s and DM layouts. Oscar catalog and HANA monitoring do not qualify as log subscriptions.
  - [x] WS-72 · Recreate the GBase 8s SmartBlob session, compare replayed LSNs and row images, discard aborted changes before deletion and reject invalid start positions.
- [x] T-WS-73 · P1 · DONE · Depends on WS-66 · Qualify analytical change feeds and shard recovery. Implement routes with reliable deletes and resume.
  - [x] WS-73 · [Local qualification](analytical-evidence.json) for five published feeds. Multi-node release checks remain open.
  - [x] WS-73 · Reproduce stale materialized rows after a ClickHouse lightweight delete, mask application and key reuse.
- [x] T-WS-74 · P0 · DONE · Depends on WS-66 · Show selectable installed routes, requirements and evidence. Preserve selection on save and edit.
- [x] T-WS-75 · P0 · DONE · Depends on WS-67, WS-68, WS-69, WS-70, WS-71, WS-72, WS-73, WS-74 · Qualify handoff, row changes, failover, resume and gaps per route. Separate simulation from live evidence. [Local compatibility](native-capture.md) only. Vendor failover and release remain open.
  - [x] WS-75 · Check SDK and diagnostic evidence separately and reject duplicate cases and artifact mismatches.

## WS-76–96 · [CDC](native-release.md)

- [x] T-WS-76 · DONE · Model capture stage, policy and route verification scope.
- [x] T-WS-77 · DONE · Prefer native capture for new tasks and preserve old routes without silent fallback.
- [x] T-WS-78 · DONE · Integrate OceanBase continuous capture, SCN handoff and recovery.
- [x] T-WS-79 · DONE · Integrate GBase 8s streaming, row decoding and LSN recovery.
- [x] T-WS-80 · DONE · Integrate DM archive rotation, transactions and SCN recovery.
- [x] T-WS-81 · DONE · Integrate continuous Db2 capture and simulate transaction handling, restart and archive replay locally.
  - [x] WS-81a [Bounded Db2 DMS decoding and interleaved transaction replay](ws90-b65bd86d/db2.json) · synthetic input, packaged reader.
  - [x] WS-81b [Atomic data and checkpoint recovery across three JVMs](ws90-b65bd86d/db2.json) · simulated Db2 input and PostgreSQL 17.12 test receiver.
  - [x] WS-81c [Retain pending transactions across pages and reject gaps, overlaps and origin changes](ws81-80eea7e1/pages.json) · SIMULATED Db2
  - [x] WS-81d [LOCAL journal crash after append, lease takeover and replay deduplication](ws81-80eea7e1/pages.json) · SIMULATED Db2
  - [x] WS-81e [SDK page manifests, complete transaction boundaries and archive gap checks](ws81-1abd84e9/archive.json) · SIMULATED Db2
  - [x] WS-81f [Explicit archive factory, host generation binding and restart recovery](ws81-1abd84e9/archive.json) · SIMULATED Db2
  - [Db2 Community 11.5.9.0](ws90-b65bd86d/db2-startup.json) · Three SQL1042C startup failures. db2sysc terminated before live log capture.
  - [Task entry and continuous capture](ws81-cded8520/continuous.json) passed simulation. Live capture and restart after archive rotation still block release.
- [x] T-WS-82 · DONE · Audit Oscar and HANA subscription limits, enable explicit transactional outbox selection and test recovery. Native subscription acceptance remains pending.
  - [Development evidence, release blocked](ws82-d365a40d/development.json)
- [x] T-WS-83 · DONE · Qualify two-segment recovery boundaries and test coordinated snapshots, transactional outbox capture and target writes for Greenplum and Cloudberry.
  - [x] [Cloudberry 2.2.0](ws96-c47a1d7a/cloudberry.json) · Two-segment serial transaction mapping and restart replay. [Reverse commit order and split acknowledgement](ws96-c47a1d7a/cloudberry-overlap.json) reproduced. Global checkpoints and failover remain open.
- [x] T-WS-84 · DONE · Audit native delete capture limits for five analytical engines. Enable explicit append feeds and test updates, deletes, replay and gap rejection.
  - [Development evidence, release blocked](ws82-d365a40d/development.json)
- [x] T-WS-85 · DONE · Implement reliable search and vector subscriptions with delete recovery.
- [x] T-WS-86 · DONE · Extend Redis PSYNC types and topologies and verify recovery.
- [x] T-WS-87 · DONE · Bind each route to build, version, topology and live operations.
- [x] T-WS-88 · DONE · Run live product checks and promote only tested scopes.
- [x] T-WS-89 · DONE · Migrate old checkpoints and remove replaceable cooperative capture.
  - Isolated MariaDB rebase, rollback and restart without the outbox passed. Append feeds have simulated coverage only. Installed task cutovers remain a release condition. [Evidence](native-release.md#ws89-rebase)
- [x] T-WS-90 · DONE · Audit all replication routes and evidence by build in CI. Report missing live coverage by product, role, version and topology.
  - [x] [POSTGRESQL 17.12 · TARGET_APPLY](ws90-b65bd86d/live/POSTGRESQL_SINK.json) · b65bd86d · Live recovery and readback.
  - [x] [H2_DATABASE 2.2.224 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/H2_DATABASE.json) · b65bd86d · Live recovery and readback.
  - [x] [CLICKHOUSE 25.3.14.14 · APPEND_FEED](ws90-b65bd86d/live/CLICKHOUSE.json) · b65bd86d · Live recovery and readback.
  - [x] [TIDB 8.0.11-TiDB-v8.5.4 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/TIDB_OUTBOX.json) · b65bd86d · Live recovery and readback.
  - [x] [PERCONA_SERVER 8.4.13-13 · TRANSACTION_LOG](ws90-b65bd86d/live/PERCONA_SERVER.json) · b65bd86d · Live recovery and readback.
  - [x] [OSCAR 神通数据库管理系统V8.0.251217 for Linux(x86 64bit) (2000 connections) (license invalid after 180 days) · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/OSCAR_OUTBOX.json) · b65bd86d · Live recovery and readback.
  - [x] [MYSQL 8.4.13 · TRANSACTION_LOG](ws90-b65bd86d/live/MYSQL.json) · b65bd86d · Live recovery and readback.
  - [x] [MARIADB 11.4.13-MariaDB-ubu2404 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/MARIADB_OUTBOX.json) · b65bd86d · Live recovery and readback.
  - [x] [DM 8.1.4.80 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/DM_OUTBOX.json) · b65bd86d · Live recovery and readback.
  - [x] [ACTIVEMQ_CLASSIC 5.19.12 · STREAM_PUBLISH](ws90-b65bd86d/live/ACTIVEMQ_CLASSIC_SINK.json) · b65bd86d · Live recovery and readback.
  - [x] [ACTIVEMQ_ARTEMIS 2.57.0 · STREAM_PUBLISH](ws90-b65bd86d/live/ACTIVEMQ_ARTEMIS_SINK.json) · b65bd86d · Live recovery and readback.
  - [x] [NATS_JETSTREAM 2.11.8 · STREAM_PUBLISH](ws90-b65bd86d/live/NATS_JETSTREAM_SINK.json) · b65bd86d · Live recovery and readback.
  - [x] [PULSAR 4.0.14 · STREAM_PUBLISH](ws90-b65bd86d/live/PULSAR_SINK.json) · b65bd86d · Live recovery and readback.
  - [x] [ROCKETMQ 5.5.0 · STREAM_PUBLISH](ws90-b65bd86d/live/ROCKETMQ_SINK.json) · b65bd86d · Live recovery and readback.
  - [x] [MARIADB 11.4.13 · TRANSACTION_LOG](ws90-b65bd86d/live/MARIADB.json) · b65bd86d · Live recovery and readback.
  - [x] [PostgreSQL → PostgreSQL + MySQL](ws90-b65bd86d/truncate.json) · DML admission and TRUNCATE review boundary.
  - [Development evidence, release blocked](ws96-c47a1d7a/delivery.json)
  - [x] [Kafka 3.9.2 → PostgreSQL 17.12](ws96-c47a1d7a/live/KAFKA.json) · Partition offsets, retention, topic replacement and recovery.
  - [x] [NATS JetStream 2.11.8 → Kafka 3.9.2](ws96-c47a1d7a/live/KAFKA_SINK.json) · Offline target, journal replay and message readback.
  - [x] [Redis Streams 7.4.2 → PostgreSQL 17.12](ws96-c47a1d7a/live/REDIS_STREAMS.json) · Pending entry replay, history loss and stream replacement.
  - [x] [NATS JetStream 2.11.8 → PostgreSQL 17.12](ws96-c47a1d7a/live/NATS_JETSTREAM.json) · Acknowledgement after persistence, sequence gap and stream replacement.
  - [x] [RabbitMQ Queue 4.3.8 → PostgreSQL 17.12](ws96-c47a1d7a/live/RABBITMQ_QUEUE.json) · Redelivery, deduplication, queue replacement and recovery.
  - [x] [MariaDB 11.4.13 → PostgreSQL 17.12](ws96-c47a1d7a/live/MARIADB_OUTBOX.json) · Transactional outbox, snapshot, I/U/D, rollback, restart, epoch and gap checks passed.
  - [x] [TiDB 8.5.4 → PostgreSQL 17.12](ws96-c47a1d7a/live/TIDB_OUTBOX.json) · Transactional outbox, snapshot, I/U/D, rollback, restart, epoch and gap checks passed.
  - [x] [KingbaseES V009R001C001B0025 → PostgreSQL 17.12](ws96-c47a1d7a/live/KINGBASE_OUTBOX.json) · Transactional outbox, snapshot, I/U/D, rollback, restart, epoch and gap checks passed.
  - [x] [GBase 8c V6 S1.3.0B19 → PostgreSQL 17.12](ws96-c47a1d7a/live/GBASE_8C_OUTBOX.json) · Transactional outbox, snapshot, I/U/D, rollback, restart, epoch and gap checks passed.
  - [x] [DM 8.1.4.80 → PostgreSQL 17.12](ws96-c47a1d7a/live/DM_OUTBOX.json) · Transactional outbox, snapshot, I/U/D, rollback, restart, epoch and gap checks passed.
  - RabbitMQ Stream 4.3.8 recovery passed in both directions. MariaDB 11.4.13 rotation recovery passed on f325f33b only. [Batch evidence](native-release.md#ws90-recovery)
  - [x] [Cloudberry → PostgreSQL](ws96-c47a1d7a/live/CLOUDBERRY.json) · Snapshot, incremental delivery, restart and readback passed.
  - [x] [PostgreSQL → Cloudberry](ws96-c47a1d7a/live/CLOUDBERRY_SINK.json) · Snapshot, incremental delivery, restart and readback passed.
  - [x] [Greenplum → PostgreSQL](ws96-c47a1d7a/live/GREENPLUM.json) · Snapshot, incremental delivery, restart and readback passed.
  - [x] [PostgreSQL → Greenplum](ws96-c47a1d7a/live/GREENPLUM_SINK.json) · Snapshot, incremental delivery, restart and readback passed.
  - [x] [MySQL → Oscar](ws96-c47a1d7a/live/OSCAR_SINK.json) · Snapshot, incremental delivery, restart and readback passed.
- [x] T-WS-91 · DONE · Document native feasibility and limitations per product and version.
- [x] T-WS-92 · DONE · Compute native coverage by product, version and topology. Block unresolved scopes, incomplete declarations and missing live evidence.
- [x] T-WS-93 · DONE · Reconcile independently exported checkpoint bindings with migration inventory. Block omissions, route drift and remaining cooperative dependencies.
- [x] T-WS-94 · DONE · Audit live checks per role, route, version and topology. Report gaps without combining evidence across scopes.
- [x] T-WS-95 · DONE · Check runtime routes, descriptions, levels and console parity.
- [x] T-WS-96 · DONE · Implement a combined release gate for workspace actions, replication routes, native coverage, migration dependencies and console consistency. Reject missing or failed checks.

## K · [Capture extensions and build verification](capture-5473d858/README.md)

- [x] T-WS-97 · DONE · Separate capture, ownership and reader protocol. Keep unordered segment WAL out of task selection.
- [x] T-WS-98 · DONE · Verify Oscar system CDC subscription, position and replay separately from the trigger fallback.
- [x] T-WS-99 · DONE · Capture H2 changes with row triggers. Test rollback, concurrent ordering, database reopen and replication restart.
- [ ] T-WS-100 · PARTIAL · Qualify external HANA subscription independently of trigger automation and recovery.
- [x] T-WS-101 · DONE · Validate primary segment transactions and offsets. Require an authoritative distributed commit boundary and recovery.
- [x] T-WS-102 · DONE · Verify Cloudberry segment decoding and the handoff from snapshot to globally ordered changes.
- [x] T-WS-103 · DONE · Verify Greenplum segment decoding, updates, distributed transaction order and resume.
- [ ] T-WS-104 · PARTIAL · Align build grades across catalog, filters, details and wizard. Qualify each path independently and preserve existing tasks.

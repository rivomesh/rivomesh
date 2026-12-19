# RM-SDD-021 · Implementation tasks

Draft. See subtasks for progress. Attach evidence before closing.

[Implementation guide (Chinese)](implementation.md)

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

- [ ] T-WS-08 · M1 · P0 · Depends on WS-07 · GOV / API / UI · J U D
  - [ ] WS-08a Add plan routes without relaxing legacy checks
  - [ ] WS-08b Persist intent and claim once. Reject self-review and proxy execution
  - [ ] WS-08c Wire receipts, history and notifications. Test revocation, rebind, tampering and expiry

## WS-09 · PostgreSQL transaction

- [ ] T-WS-09 · M1 · P0 · Depends on WS-08 · SPI / GOV / TEST · J P D
  - [ ] WS-09a Prepare same-name tables and concurrent writers in isolated PostgreSQL
  - [ ] WS-09b Verify atomic mixed DML, row counts and final data
  - [ ] WS-09c Inject constraints, conflicts, lost commit replies and refresh failure. Prove no replay

## WS-10 · Cluster and audit

- [ ] T-WS-10 · M1 · P0 · Depends on WS-08, WS-09 · GOV / TEST · J P D
  - [ ] WS-10a Pin plans to ledger owner and directory. Reject incompatible versions
  - [ ] WS-10b Submit, approve and execute across three peers. Check audit and notifications
  - [ ] WS-10c Test election, owner loss and duplicate requests against stored rows

## WS-19 · Performance and release

- [ ] T-WS-19 · M1 · P0 · Depends on WS-03, WS-04, WS-06, WS-10, WS-26 · TEST / UI / GOV · A F D
  - [ ] WS-19a Measure five tabs, 10000 objects and a 100-by-20 grid
  - [ ] WS-19b Compare startup, accessibility and single-node and cluster behavior to WS-01
  - [ ] WS-19c Record build evidence and verify fallback with readable receipts

## WS-27 · Author guide and template

- [x] T-WS-27 · M1 · P1 · Depends on WS-26 · BUILD / TEST / SPI · A J U D
  - [x] WS-27a Supply a non-production sample with service registration, capabilities, bilingual form and read-only fixtures
  - [x] WS-27b Write bilingual build, load, probe, replace and rollback commands and troubleshooting steps
  - [x] WS-27c Repeat WS-26 under a new ID in a clean tree and exclude samples and fixture drivers from release artifacts

## WS-11 · Distributed GaussDB

- [ ] T-WS-11 · M2 · P0 · Depends on WS-09, WS-10 · SPI / TEST · J R D
  - [ ] WS-11a Document dedicated GaussDB versions, databases and distribution keys
  - [ ] WS-11b Register capabilities and verify target and distributed transactions
  - [ ] WS-11c Inject CN loss and concurrency. Compare data, receipts and unknown outcomes

## WS-12 · Additional SQL providers and keys

- [ ] T-WS-12 · M2 · P1 · Depends on WS-09, WS-10 · SPI / TEST · J R D
  - [ ] WS-12a Test composite keys and unique-key eligibility
  - [ ] WS-12b Verify openGauss defaults, triggers, concurrency and rollback
  - [ ] WS-12c Qualify MySQL transactional tables and row count semantics separately

## WS-13 · Non-default database writes

- [ ] T-WS-13 · M2 · P1 · Depends on WS-08, WS-10 · API / GOV · J P R D
  - [ ] WS-13a Keep legacy multi-database reads separate from write scope
  - [ ] WS-13b Bind database to plan after explicit policy confirmation
  - [ ] WS-13c Test identical names, switching, revocation and rebind without fallback

## WS-14 · Key and document browsing

- [ ] T-WS-14 · M3 · P1 · Depends on WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [ ] WS-14a Add key and document views alongside existing previews
  - [ ] WS-14b Verify bounded Redis SCAN, types and TTL
  - [ ] WS-14c Test MongoDB projection, BSON, cursor limits and grants

## WS-15 · Message browsing

- [ ] T-WS-15 · M3 · P1 · Depends on WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [ ] WS-15a Define read cursors and separate metadata and payload decisions
  - [ ] WS-15b Verify Kafka reads preserve business membership and offsets
  - [ ] WS-15c Verify Pulsar reads preserve subscriptions and leave no resources

## WS-16 · OpenSearch browsing

- [ ] T-WS-16 · M3 · P1 · Depends on WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [ ] WS-16a Add index and mapping views to OpenSearch preview
  - [ ] WS-16b Limit DSL operations, budget and page results
  - [ ] WS-16c Test inaccessible indices, clipped documents and timeout

## WS-17 · Native mutations

- [ ] T-WS-17 · M4 · P2 · Depends on WS-08, WS-10, WS-14, WS-15, WS-16 · SPI / GOV · J R D
  - [ ] WS-17a Keep native administration outside SQL grants
  - [ ] WS-17b Test conditional document and key writes with stale versions and expiry
  - [ ] WS-17c Verify uncertain delivery and partial search outcomes with item receipts

## WS-18 · Advanced tools

- [ ] T-WS-18 · M4 · P2 · Depends on WS-04, WS-06 · UI / API · U J R D
  - [ ] WS-18a Validate pasted rows without splitting batches silently
  - [ ] WS-18b Separate page filtering, stable server paging and whole-set operations
  - [ ] WS-18c Check plans, favorites, comparisons and permission changes

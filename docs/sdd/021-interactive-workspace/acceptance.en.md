# RM-SDD-021 · Acceptance

Development status, verification and release are independent. DONE covers development only. Release requires VERIFIED, READY, all dependencies and passing artifact checks. See the [decision matrix](acceptance.en.md) and [evidence](native-release.md).

| Task | Development | Verification | Release | Release acceptance |
|---|---|---|---|---|
| WS-50 | DONE | PARTIALLY_VERIFIED | BLOCKED | Attach reproducible per-action evidence for 47 products. Separate simulated, read-only, real write and unverified paths. Require all mandatory checks and publish changes and rollback steps. |
| WS-81 | DONE | SIMULATED | BLOCKED | Integrate live Db2 logs, transactions and archive recovery. |
| WS-82 | DONE | EXPERIMENTAL | BLOCKED | Qualify and integrate available Oscar and HANA native subscriptions. |
| WS-83 | DONE | PARTIALLY_VERIFIED | BLOCKED | Prove global commit order, atomic cross-segment checkpoints, redistribution and failover or provide reviewed native exclusions. |
| WS-84 | DONE | PARTIALLY_VERIFIED | BLOCKED | Implement available native analytical capture with delete recovery. |
| WS-89 | DONE | PARTIALLY_VERIFIED | BLOCKED | Migrate old checkpoints and remove replaceable cooperative capture. |
| WS-90 | DONE | PARTIALLY_VERIFIED | BLOCKED | Run end-to-end tests for all published replication routes. |
| WS-92 | DONE | PARTIALLY_VERIFIED | BLOCKED | Require complete coverage of feasible native capture. |
| WS-93 | DONE | SIMULATED | BLOCKED | Require zero replaceable cooperative dependencies. |
| WS-94 | DONE | PARTIALLY_VERIFIED | BLOCKED | Require full live evidence for every released route. |
| WS-96 | DONE | PARTIALLY_VERIFIED | BLOCKED | Block release for incomplete or failed qualification. |

Historical record, 2026-12-23 · [Recheck evidence for one artifact](release-20261223.md) across 35 products with live actions and 11 with simulations only. Oscar lacks evidence. Release remains blocked.

[Visual workspaces and browser acceptance V1–V5](visual-workspace.md)

Use isolated fixtures. Record product, version, actor, deployment, initial and final data, receipt, redacted audit and reproduction steps.

| ID | Criteria | Status |
|---|---|---|
| AC-WS-01 | Capture standalone and three-node query, cancellation, export, review, audit and routing behavior. Legacy providers can still read. | DONE |
| AC-WS-02 | Register a new test provider without core product branches. Reject forged capabilities, tenant mismatch and revoked grants. | DONE |
| AC-WS-03 | Open identically named tables in two databases. Isolate stale responses, guard drafts and clear sensitive state on logout. | DONE |
| AC-WS-04 | Test aliases, trailing FROM, quoting, comments, ambiguous names, hidden columns, tenant switches and invalidation. | DONE |
| AC-WS-05 | Prove keys for table views and simple SELECT. Reject missing keys, aggregate edits, joins, stale handles and forged columns. Test insertion into empty tables. | DONE |
| AC-WS-06 | Check double-click, keyboard, copy, undo, delete coalescing, sorting, numeric fidelity, NULL, defaults and clipped fields. | DONE |
| AC-WS-07 | Compile parameterized inserts, updates and deletes. Preview performs no writes. Reject modifications, wrong databases, oversized batches and stale revisions. | DONE |
| AC-WS-08 | Exercise all roles and combinations. Reject self-approval, execution by another actor, tampering and fallback to the default database. | DONE |
| AC-WS-09 | Verify mixed commits, concurrent edits, constraints, rollback, duplicates, disconnects and failed refreshes against actual persisted rows. | DONE |
| AC-WS-10 | Submit on A, review on B and execute on C. Verify election, offline owner, rolling upgrade, uncertain outcomes, redaction and notifications. | DONE |
| AC-WS-19 | Record baselines. No new editor requests outside workspace. Target warm completion and edit P95 below 100 and 50 ms respectively. Preserve pending intents during rollback. | DONE |
| AC-WS-11 | Verify distributed GaussDB database, distribution key and row identity checks. Test transactions, conflicts, persisted rows and receipts on local GaussDB with simulated CN metadata and lost replies. Track live cluster fault testing under WS-50. | DONE |
| AC-WS-12 | Record composite and unique keys, defaults, triggers, transactions and row counts per product. Disable unverified actions. | DONE |
| AC-WS-13 | Verify explicit rollout, unchanged historical grants, same-name tables, revocation and connection rebinding. | DONE |
| AC-WS-14 | Test bounded cursors, TTL, key types, projections, BSON, clipping and hidden collections. | DONE |
| AC-WS-15 | Browse by time, partition or ID. Preserve business offsets and subscriptions. Leave no resources or unauthorized payloads. | DONE |
| AC-WS-16 | Verify index scope, mappings, bounded DSL, paging, original documents and clipping. | DONE |
| AC-WS-17 | Verify document versions, expiry, duplicate delivery risk and partial search results. SQL grants do not authorize message administration. | DONE |
| AC-WS-18 | Test paste, filtering scope, paging, explain, favorites and comparisons. Check permissions before executing analysis. | DONE |
| AC-WS-20 | Load, replace and remove a test provider against one runtime. Conflicts, incompatible versions and missing drivers cannot advertise actions or break unrelated products. | DONE |
| AC-WS-21 | Render two views for an unknown product. Defer unused views, isolate retry from session changes and prevent unknown views from running external code. | DONE |
| AC-WS-22 | Use one descriptor for create, edit and probe. Align validation, preserve revisions, credential semantics and managed certificates, and never return secrets. | DONE |
| AC-WS-23 | Switch dialects and verify quoting, qualification, paging and candidates. Prevent metadata and cache disclosure of unauthorized fields. | DONE |
| AC-WS-24 | Exercise key-value plus stream, search plus document and SQL plus analytics. Read actions never imply mutations, publishing or administration. | DONE |
| AC-WS-25 | Inventory workspace, form and catalog branches. Prove parity before removing duplicates. Preserve legacy connections, pending approvals and CDC behavior. | DONE |
| AC-WS-26 | Install an unknown product on a frozen core and shared UI. Require static and black-box checks to pass and seeded violations to fail. | DONE |
| AC-WS-27 | Rename a clean sample and register, configure, query and remove it without shared-source edits. Document versions, dependencies, failures and verification. | DONE |
| AC-WS-28 | Reconcile 46 registered IDs, 38 workspace entries, five grid adapters and eight missing entries. Separate candidates from runtime evidence. | DONE |
| AC-WS-29 | Preserve read, submit, approve and direct execution. Bind opt-ins to tenant, connection revision, capability and version. Independently grant and revoke two capabilities on one connection without expanding legacy roles. | DONE |
| AC-WS-30 | Apply scope and masking across discovery, reads, edits, copy, export, history and audit. Confirm writes per extra database and suppress in-flight results after revocation. | DONE |
| AC-WS-31 | Explain action availability for empty tables, keys after column 12, aliases, quoted names, clipped and masked results. Paging must not broaden selection or reveal hidden keys. | DONE |
| AC-WS-32 | Test composite keys, identity and generated columns, precision, time zones, binary data and races. Require proven identity for row updates and deletes and assess inserts separately. | DONE |
| AC-WS-33 | Verify restricted reads, CRUD previews, approval, direct execution, conflicts and readback per engine. Limit GaussDB here to offline and read-only checks. WS-11 owns live distributed writes. | DONE |
| AC-WS-34 | Use immutable plans, previews and review across SQL and native changes. Preview has no business writes. Invalidate stale targets, parameters, grants or schema. | DONE |
| AC-WS-35 | Distinguish rollback, partial success, acceptance, uncertainty and failed post-commit readback. Reconcile uncertain calls after failover or response loss without repeating them. | DONE |
| AC-WS-36 | Exercise relational transactions, conditional Redis replacement and asynchronous analytics jobs. Install and remove an unknown provider without product-specific shared routing, grants or views. | DONE |
| AC-WS-37 | MySQL-compatible engines require all eight checks per product, including native and restricted queries, permissions and changes. Record unavailable actions by version and table model with reasons and tested alternatives. Keep gaps open. | DONE |
| AC-WS-38 | Other relational engines require all eight checks per product, including native and restricted queries, permissions and changes. Record unavailable actions by version and table model with reasons and tested alternatives. Keep gaps open. | DONE |
| AC-WS-39 | Analytical engines require all eight checks per product, including native and restricted queries, permissions and changes. Record unavailable actions by version and table model with reasons and tested alternatives. Keep gaps open. | DONE |
| AC-WS-40 | Browse keys, documents and column families with bounded scans and typed values. Verify conditional changes, conflicts and readback. | DONE |
| AC-WS-41 | Show applicable tenants, namespaces, topics, partitions, subscriptions or groups, backlog, rates, offsets and sample times. Distinguish zero, missing, stale and forbidden. Browsing never commits offsets. | DONE |
| AC-WS-42 | Add catalogs, details and applicable metrics for eight products. Separate management and broker endpoints and explain missing settings or access. | DONE |
| AC-WS-43 | Opt in separately to payload samples, publish, replay and offset changes. Reads never acknowledge, remove or advance messages. Recheck destination, scope and prior offsets. Never resend unknown outcomes automatically. | DONE |
| AC-WS-44 | Verify boundaries for indices and aliases, collections and vector dimensions, graphs and labels. Check versions before mutation. AGE requires both eight SQL checks and graph tests. | DONE |
| AC-WS-45 | Browse authorized files, schema, partitions and bounded previews. Verify version and atomic publication before replacement and reconcile failures against the prior version. | DONE |
| AC-WS-46 | Bound concurrency, duration, scans, response bytes and temporary storage by tenant and connection. Stress and cancellation tests preserve CDC identities, slots and checkpoints. | DONE |
| AC-WS-47 | Label metrics with unit, scope, source, sample time and quality. Bound refresh and cardinality and reclaim leases after disconnect, revocation, expiry or closure. | DONE |
| AC-WS-48 | Isolate tabs and scope completion to dialect and permissions. Support keyboard and double-click editing, undo, previews, result navigation and unsaved-change protection. | DONE |
| AC-WS-49 | Exercise isolation, execution ownership, revocation and audit across three nodes in one session. Rolling upgrade and rollback preserve grants, pending plans, volumes and checkpoints. | DONE |
| AC-WS-50 | Audit individual workspace actions across 47 products per build in CI. Distinguish simulated, read-only, live write and unverified evidence and list pending actions. | DONE |
| AC-WS-51 | Keep 69 candidates separate in the thirteen-family design. Verify contracts, budgets, revocation and uncertain outcomes with five isolated fixtures. Require separate product acceptance before claiming support. | DONE |

[WS-01a route and regression inventory](baseline.md). [WS-01b compatibility tests](baseline.md#ws-01b) passed. See [live and M0 evidence](baseline.md).

WS-29c · [Capability migration and impact tests (Chinese)](unified-workspace.md). WS-29d remains open.

WS-29d (partial) and WS-31a · [Lifecycle and projection tests](unified-workspace.md).

WS-31c · [Draft and execution hints verified](unified-workspace.md). WS-31b server projection and paging verified.

WS-39 covers development acceptance. See [vendor release gates](unified-workspace.md) under WS-50.

[2026-12-22 evidence and rollback](release-20261222.md) covers 46 products with 177 live and 28 simulated actions. Release remains blocked.

## H · Replication capabilities and runtime checks

[2026-12-23 · Implementation and evidence scope](abstraction-review-20261223.md)

| ID | Acceptance | Status |
|---|---|---|
| AC-WS-52 | Separate snapshot loading and incremental apply for built-in sinks and check declared row operations by role. | DONE |
| AC-WS-53 | Display and filter route evidence in the console and list both mechanisms for dual-route sources. | DONE |
| AC-WS-54 | Separate journal generation from outbox epoch and test CRUD, restart, gaps and epoch changes on H2. | DONE |
| AC-WS-55 | Check the full operation set, keys and replay conditions per sink mode at creation and startup with consistent rejection reasons. | DONE |
| AC-WS-56 | Run a task with a persistent journal through first change, crash recovery, legacy checkpoints and outbox replacement. Verify target rows. | DONE |
| AC-WS-57 | Give provider routes stable IDs, validate duplicates and overrides, derive legacy labels from declarations and check factory selection on resume. | DONE |
| AC-WS-58 | Describe online and quiesced handoff, versions, privileges and alternative requirements. Reject silent fallback after position loss. | DONE |
| AC-WS-59 | Separate availability, maturity and evidence. Bind reports to build, version, topology and operation with matching API and UI. | DONE |
| AC-WS-60 | Declare resource-level query, mutation, review, metrics, export and recovery. Check connection permissions and runtime conditions on the server including revocation. | DONE |
| AC-WS-61 | Test handoff, deletes and resume separately for TiCDC, OceanBase CDC, Db2 logs and Redis PSYNC. Preserve existing routes. | DONE |
| AC-WS-62 | Evaluate native capture per version for AGE, Doris, StarRocks and Hive. Verify updates, deletes and recovery and document limits. | DONE |
| AC-WS-63 | Assess resumable subscriptions for ClickHouse, GBase 8a, OpenSearch, Elasticsearch and Qdrant. Keep published feeds where required. | DONE |
| AC-WS-64 | Extend incremental apply for AGE, OpenSearch, Elasticsearch, Qdrant and StarRocks. Check idempotence, delete and recovery per product. | DONE |
| AC-WS-65 | Define file replacement, removal and atomic publication for CSV and Parquet. Test interrupted recovery without claiming row updates. | DONE |
| AC-WS-66 | Unify capture selection and opening. Validate declarations, task identity and checkpoints without fallback. | DONE |
| AC-WS-67 | Integrate TiCDC and test snapshot TSO, partition watermarks, deletes, replay and history expiry. | DONE |
| AC-WS-68 | Integrate OceanBase CDC with tenant isolation, cross-partition commits, SCN and recovery. | DONE |
| AC-WS-69 | Integrate Redis PSYNC and test RDB handoff, transactions, deletes, expiry, identity and backlog gaps. | DONE |
| AC-WS-70 | Integrate Db2 log reads and verify chain identity, rollback, deletes, archive gaps and recovery. | DONE |
| AC-WS-71 | Implement and verify logical capture, type decoding, deletion and recovery for AGE, KingbaseES and GBase 8c. | DONE |
| AC-WS-72 | Qualify and adapt versioned DM, HANA, Oscar and GBase 8s log interfaces with licensing and gap handling. | DONE |
| AC-WS-73 | Qualify analytical change feeds and shard recovery. Implement routes with reliable deletes and resume. | DONE |
| AC-WS-74 | Show selectable installed routes, requirements and evidence. Preserve selection on save and edit. | DONE |
| AC-WS-75 | Qualify handoff, row changes, failover, resume and gaps per route. Separate simulation from live evidence. | DONE |

WS-75 [Local compatibility](native-capture.md) only. Vendor failover and release remain open.

WS-68, 70 and 72 are complete for [local development](native-capture.md) only. Db2 used synthetic SDK records. Live validation and failover remain release requirements.
The separate [WS-50 batch](ws50-route-20261223/matrix.csv) covers H2, PostgreSQL and MySQL. Six read checks and fourteen write or workflow checks passed. The other 450 actions have no evidence in this batch. Do not merge results across artifacts. The release gate remains closed.

The [WS-50 matrix for 3eda33e8](ws50-3eda33e8/matrix.csv) covers H2, PostgreSQL, MySQL, Redis, Redis Streams, NATS JetStream, Oscar, DM and GBase 8s. This build has 19 read checks and 40 write or workflow checks. The release gate remains blocked on 411 missing actions.

## WS-76–96 · [CDC](native-release.md)

| ID | Acceptance | Status |
|---|---|---|
| AC-WS-76 | Model capture stage, policy and route verification scope. | DONE |
| AC-WS-77 | Prefer native capture for new tasks and preserve old routes without silent fallback. | DONE |
| AC-WS-78 | Integrate OceanBase continuous capture, SCN handoff and recovery. | DONE |
| AC-WS-79 | Integrate GBase 8s streaming, row decoding and LSN recovery. | DONE |
| AC-WS-80 | Integrate DM archive rotation, transactions and SCN recovery. | DONE |
| AC-WS-81 | Integrate continuous Db2 capture and simulate transaction handling, restart and archive replay locally. | DONE |
| AC-WS-82 | Audit Oscar and HANA subscription limits, enable explicit transactional outbox selection and test recovery. Native subscription acceptance remains pending. | DONE |
| AC-WS-83 | Qualify two-segment recovery boundaries and test coordinated snapshots, transactional outbox capture and target writes for Greenplum and Cloudberry. | DONE |
| AC-WS-84 | Audit native delete capture limits for five analytical engines. Enable explicit append feeds and test updates, deletes, replay and gap rejection. | DONE |
| AC-WS-85 | Implement reliable search and vector subscriptions with delete recovery. | DONE |
| AC-WS-86 | Extend Redis PSYNC types and topologies and verify recovery. | DONE |
| AC-WS-87 | Bind each route to build, version, topology and live operations. | DONE |
| AC-WS-88 | Run live product checks and promote only tested scopes. | DONE |
| AC-WS-89 | Migrate old checkpoints and remove replaceable cooperative capture. | DONE |
| AC-WS-90 | Audit all replication routes and evidence by build in CI. Report missing live coverage by product, role, version and topology. | DONE |
| AC-WS-91 | Document native feasibility and limitations per product and version. | DONE |
| AC-WS-92 | Compute native coverage by product, version and topology. Block unresolved scopes, incomplete declarations and missing live evidence. | DONE |
| AC-WS-93 | Reconcile independently exported checkpoint bindings with migration inventory. Block omissions, route drift and remaining cooperative dependencies. | DONE |
| AC-WS-94 | Audit live checks per role, route, version and topology. Report gaps without combining evidence across scopes. | DONE |
| AC-WS-95 | Check runtime routes, descriptions, levels and console parity. | DONE |
| AC-WS-96 | Implement a combined release gate for workspace actions, replication routes, native coverage, migration dependencies and console consistency. Reject missing or failed checks. | DONE |

## K · [Capture extensions and build verification](capture-5473d858/README.md)

| ID | Acceptance | Status |
|---|---|---|
| AC-WS-97 | Separate capture, ownership and reader protocol. Keep unordered segment WAL out of task selection. | DONE |
| AC-WS-98 | Verify Oscar system CDC subscription, position and replay separately from the trigger fallback. | DONE |
| AC-WS-99 | Capture H2 changes with row triggers. Test rollback, concurrent ordering, database reopen and replication restart. | DONE |
| AC-WS-100 | Qualify external HANA subscription independently of trigger automation and recovery. | PARTIAL |
| AC-WS-101 | Validate primary segment transactions and offsets. Require an authoritative distributed commit boundary and recovery. | DONE |
| AC-WS-102 | Verify Cloudberry segment decoding and the handoff from snapshot to globally ordered changes. | DONE |
| AC-WS-103 | Verify Greenplum segment decoding, updates, distributed transaction order and resume. | DONE |
| AC-WS-104 | Align build grades across catalog, filters, details and wizard. Qualify each path independently and preserve existing tasks. | PARTIAL |

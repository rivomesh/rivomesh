# RM-SDD-021 · Interactive data workspace

Development status, verification and release are independent. DONE covers development only. Release requires VERIFIED, READY, all dependencies and passing artifact checks. See the [decision matrix](acceptance.en.md) and [evidence](native-release.md).

[Visual workspaces and browser acceptance V1–V5](visual-workspace.md)

Grid editing requires no feature flag. The service checks connector capability, row identity and current permissions at runtime and uses the saved connection account after rechecking the connection revision and grants. Additional databases still require explicit grants.

Draft 0.4. [Full design in Chinese](spec.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

Users should be able to browse a table or run a simple SELECT, edit eligible cells, add and remove rows, preview the exact operations, submit for approval or execute directly and inspect the receipt without losing their working context. All new features are proposals.

## Same-family extension boundary

After the common contracts are established, add a same-family product through its module, resources, tests, documentation and any necessary module-list registration. Keep the runtime, shared UI, SPI, grants and sync engine unchanged. New protocols, data models or permission semantics require a separately reviewed compatible extension.

Separate bundled descriptions from installed providers and per-action availability. Compose key-value with stream, search with document or SQL with analytics. A view never grants access. Discovery at build or startup is sufficient. No live reload is promised.

## User flow

- Keep multiple tabs, scoped completion, catalog, grid, pending changes and receipts together. A draft belongs to one tenant, connection revision, database, table and result. Saving opens a review dialog. It never writes by itself.
- Use server-generated table views first. Handwritten SQL requires proven base columns and row identity. Keep joins, aggregates, ambiguous projections and results without dependable keys read-only. Generated, masked, lossy and truncated values cannot be edited. Support NULL, empty values and defaults separately.
- Retain resource checks and existing submit, approve and direct execution grants. Approval alone does not grant arbitrary queries. No self-approval. Only the original submitter executes approved changes. Platform administration alone grants no new business access. Only the default connection database is enabled by default. Administrators must enable additional databases individually and explicitly select submitters, approvers and direct writers. Existing roles gain no additional access. Require live connection grants and pin the database and grant revision through execution. A replacement grant cannot revive an old approval.
- Freeze the plan before approval, recheck identity and privileges before commit and expose only authorized details. Conflicts roll back the whole supported SQL batch. An uncertain commit needs reconciliation. A failed refresh after commit must never trigger a second write.
- Share shells, review and receipts across products. Documents, keys, messages and search have their own typed commands. Browsing must not affect business consumers. Never imply transaction guarantees the target cannot provide.

## Acceptance criteria

- **WS-01** Capture standalone and three-node query, cancellation, export, review, audit and routing behavior. Legacy providers can still read.
- **WS-02** Register a new test provider without core product branches. Reject forged capabilities, tenant mismatch and revoked grants.
- **WS-03** Open identically named tables in two databases. Isolate stale responses, guard drafts and clear sensitive state on logout.
- **WS-04** Test aliases, trailing FROM, quoting, comments, ambiguous names, hidden columns, tenant switches and invalidation.
- **WS-05** Prove keys for table views and simple SELECT. Reject missing keys, aggregate edits, joins, stale handles and forged columns. Test insertion into empty tables.
- **WS-06** Check double-click, keyboard, copy, undo, delete coalescing, sorting, numeric fidelity, NULL, defaults and clipped fields.
- **WS-07** Compile parameterized inserts, updates and deletes. Preview performs no writes. Reject modifications, wrong databases, oversized batches and stale revisions.
- **WS-08** Exercise all roles and combinations. Reject self-approval, execution by another actor, tampering and fallback to the default database.
- **WS-09** Verify mixed commits, concurrent edits, constraints, rollback, duplicates, disconnects and failed refreshes against actual persisted rows.
- **WS-10** Submit on A, review on B and execute on C. Verify election, offline owner, rolling upgrade, uncertain outcomes, redaction and notifications.
- **WS-19** Record baselines. No new editor requests outside workspace. Target warm completion and edit P95 below 100 and 50 ms respectively. Preserve pending intents during rollback.
- **WS-11** Verify distributed GaussDB database, distribution key and row identity checks. Test transactions, conflicts, persisted rows and receipts on local GaussDB with simulated CN metadata and lost replies. Track live cluster fault testing under WS-50.
- **WS-12** Record composite and unique keys, defaults, triggers, transactions and row counts per product. Disable unverified actions. Grid saves use the saved connection account with at most 16 changed rows. Results without verified identity stay readable.
- **WS-13** Verify explicit rollout, unchanged historical grants, same-name tables, revocation and connection rebinding.
- **WS-14** Test bounded cursors, TTL, key types, projections, BSON, clipping and hidden collections.
- **WS-15** Browse by time, partition or ID. Preserve business offsets and subscriptions. Leave no resources or unauthorized payloads.
- **WS-16** Verify index scope, mappings, bounded DSL, paging, original documents and clipping.
- **WS-17** Verify document versions, expiry, duplicate delivery risk and partial search results. SQL grants do not authorize message administration.
- **WS-18** Test paste, filtering scope, paging, explain, favorites and comparisons. Check permissions before executing analysis.
- **WS-20** Load, replace and remove a test provider against one runtime. Conflicts, incompatible versions and missing drivers cannot advertise actions or break unrelated products.
- **WS-21** Render two views for an unknown product. Defer unused views, isolate retry from session changes and prevent unknown views from running external code.
- **WS-22** Use one descriptor for create, edit and probe. Align validation, preserve revisions, credential semantics and managed certificates, and never return secrets.
- **WS-23** Switch dialects and verify quoting, qualification, paging and candidates. Prevent metadata and cache disclosure of unauthorized fields.
- **WS-24** Exercise key-value plus stream, search plus document and SQL plus analytics. Read actions never imply mutations, publishing or administration.
- **WS-25** Inventory workspace, form and catalog branches. Prove parity before removing duplicates. Preserve legacy connections, pending approvals and CDC behavior.
- **WS-26** Install an unknown product on a frozen core and shared UI. Require static and black-box checks to pass and seeded violations to fail.
- **WS-27** Rename a clean sample and register, configure, query and remove it without shared-source edits. Document versions, dependencies, failures and verification.

## v0.3 · Extended acceptance

[Inventory](product-baseline.md) · [Eight checks and product cards](unified-workspace.md) · [Thirteen families](workspace-families.md) · [Delivery rules](delivery-review.md) (Chinese)

WS-01 through WS-27 retain their scope. Allocate 46 registered products across five existing SQL engines, 39 specialist products and two file providers. Prioritize 19 relational and seven analytical engines. AGE needs both SQL and graph checks. Each product has one owner and shares applicable common checks. Track entry points, declared capabilities and verified outcomes separately.

- **WS-28** Reconcile 46 registered IDs, 38 workspace entries, five grid adapters and eight missing entries. Separate candidates from runtime evidence.

- **WS-29** Preserve read, submit, approve and direct execution. Bind opt-ins to tenant, connection revision, capability and version. Independently grant and revoke two capabilities on one connection without expanding legacy roles.

- **WS-30** Apply scope and masking across discovery, reads, edits, copy, export, history and audit. Confirm writes per extra database and suppress in-flight results after revocation.

- **WS-31** Explain action availability for empty tables, keys after column 12, aliases, quoted names, clipped and masked results. Paging must not broaden selection or reveal hidden keys.

- **WS-32** Test composite keys, identity and generated columns, precision, time zones, binary data and races. Require proven identity for row updates and deletes and assess inserts separately.

- **WS-33** Verify restricted reads, CRUD previews, approval, direct execution, conflicts and readback per engine. Limit GaussDB here to offline and read-only checks. WS-11 owns live distributed writes.

- **WS-34** Use immutable plans, previews and review across SQL and native changes. Preview has no business writes. Invalidate stale targets, parameters, grants or schema.

- **WS-35** Distinguish rollback, partial success, acceptance, uncertainty and failed post-commit readback. Reconcile uncertain calls after failover or response loss without repeating them.

- **WS-36** Exercise relational transactions, conditional Redis replacement and asynchronous analytics jobs. Install and remove an unknown provider without product-specific shared routing, grants or views.

- **WS-37** MySQL-compatible engines require all eight checks per product, including native and restricted queries, permissions and changes. Record unavailable actions by version and table model with reasons and tested alternatives. Keep gaps open.

- **WS-38** Other relational engines require all eight checks per product, including native and restricted queries, permissions and changes. Record unavailable actions by version and table model with reasons and tested alternatives. Keep gaps open.

- **WS-39** Analytical engines require all eight checks per product, including native and restricted queries, permissions and changes. Record unavailable actions by version and table model with reasons and tested alternatives. Keep gaps open.

- **WS-40** Browse keys, documents and column families with bounded scans and typed values. Verify conditional changes, conflicts and readback.

- **WS-41** Show applicable tenants, namespaces, topics, partitions, subscriptions or groups, backlog, rates, offsets and sample times. Distinguish zero, missing, stale and forbidden. Browsing never commits offsets.

- **WS-42** Add catalogs, details and applicable metrics for eight products. Separate management and broker endpoints and explain missing settings or access.

- **WS-43** Opt in separately to payload samples, publish, replay and offset changes. Reads never acknowledge, remove or advance messages. Recheck destination, scope and prior offsets. Never resend unknown outcomes automatically.

- **WS-44** Verify boundaries for indices and aliases, collections and vector dimensions, graphs and labels. Check versions before mutation. AGE requires both eight SQL checks and graph tests.

- **WS-45** Browse authorized files, schema, partitions and bounded previews. Verify version and atomic publication before replacement and reconcile failures against the prior version.

- **WS-46** Bound concurrency, duration, scans, response bytes and temporary storage by tenant and connection. Stress and cancellation tests preserve CDC identities, slots and checkpoints.

- **WS-47** Label metrics with unit, scope, source, sample time and quality. Bound refresh and cardinality and reclaim leases after disconnect, revocation, expiry or closure.

- **WS-48** Isolate tabs and scope completion to dialect and permissions. Support keyboard and double-click editing, undo, previews, result navigation and unsaved-change protection.

- **WS-49** Exercise isolation, execution ownership, revocation and audit across three nodes in one session. Rolling upgrade and rollback preserve grants, pending plans, volumes and checkpoints.

- **WS-50** Audit individual workspace actions across 47 products per build in CI. Distinguish simulated, read-only, live write and unverified evidence and list pending actions.

- **WS-51** Keep 69 candidates separate in the thirteen-family design. Verify contracts, budgets, revocation and uncertain outcomes with five isolated fixtures. Require separate product acceptance before claiming support.

## H · Replication capabilities and runtime checks

[2026-12-23 · Implementation and evidence scope](abstraction-review-20261223.md)

- **WS-52** Separate snapshot loading and incremental apply for built-in sinks and check declared row operations by role.
- **WS-53** Display and filter route evidence in the console and list both mechanisms for dual-route sources.
- **WS-54** Separate journal generation from outbox epoch and test CRUD, restart, gaps and epoch changes on H2.
- **WS-55** Check the full operation set, keys and replay conditions per sink mode at creation and startup with consistent rejection reasons.
- **WS-56** Run a task with a persistent journal through first change, crash recovery, legacy checkpoints and outbox replacement. Verify target rows.
- **WS-57** Give provider routes stable IDs, validate duplicates and overrides, derive legacy labels from declarations and check factory selection on resume.
- **WS-58** Describe online and quiesced handoff, versions, privileges and alternative requirements. Reject silent fallback after position loss.
- **WS-59** Separate availability, maturity and evidence. Bind reports to build, version, topology and operation with matching API and UI.
- **WS-60** Declare resource-level query, mutation, review, metrics, export and recovery. Check connection permissions and runtime conditions on the server including revocation.
- **WS-61** Test handoff, deletes and resume separately for TiCDC, OceanBase CDC, Db2 logs and Redis PSYNC. Preserve existing routes.
- **WS-62** Evaluate native capture per version for AGE, Doris, StarRocks and Hive. Verify updates, deletes and recovery and document limits.
- **WS-63** Assess resumable subscriptions for ClickHouse, GBase 8a, OpenSearch, Elasticsearch and Qdrant. Keep published feeds where required.
- **WS-64** Extend incremental apply for AGE, OpenSearch, Elasticsearch, Qdrant and StarRocks. Check idempotence, delete and recovery per product.
- **WS-65** Define file replacement, removal and atomic publication for CSV and Parquet. Test interrupted recovery without claiming row updates.

## I · Native capture

- **WS-66** Unify capture selection and opening. Validate declarations, task identity and checkpoints without fallback.
- **WS-67** Integrate TiCDC and test snapshot TSO, partition watermarks, deletes, replay and history expiry.
- **WS-68** Integrate OceanBase CDC with tenant isolation, cross-partition commits, SCN and recovery.
- **WS-69** Integrate Redis PSYNC and test RDB handoff, transactions, deletes, expiry, identity and backlog gaps.
- **WS-70** Integrate Db2 log reads and verify chain identity, rollback, deletes, archive gaps and recovery.
- **WS-71** Implement and verify logical capture, type decoding, deletion and recovery for AGE, KingbaseES and GBase 8c.
- **WS-72** Qualify and adapt versioned DM, HANA, Oscar and GBase 8s log interfaces with licensing and gap handling.
- **WS-73** Qualify analytical change feeds and shard recovery. Implement routes with reliable deletes and resume.
- **WS-74** Show selectable installed routes, requirements and evidence. Preserve selection on save and edit.
- **WS-75** Qualify handoff, row changes, failover, resume and gaps per route. Separate simulation from live evidence.

## WS-76–96 · [CDC](native-release.md)

- **WS-76** Model capture stage, policy and route verification scope.
- **WS-77** Prefer native capture for new tasks and preserve old routes without silent fallback.
- **WS-78** Integrate OceanBase continuous capture, SCN handoff and recovery.
- **WS-79** Integrate GBase 8s streaming, row decoding and LSN recovery.
- **WS-80** Integrate DM archive rotation, transactions and SCN recovery.
- **WS-81** Integrate continuous Db2 capture and simulate transaction handling, restart and archive replay locally.
- **WS-82** Audit Oscar and HANA subscription limits, enable explicit transactional outbox selection and test recovery. Native subscription acceptance remains pending.
- **WS-83** Qualify two-segment recovery boundaries and test coordinated snapshots, transactional outbox capture and target writes for Greenplum and Cloudberry.
- **WS-84** Audit native delete capture limits for five analytical engines. Enable explicit append feeds and test updates, deletes, replay and gap rejection.
- **WS-85** Implement reliable search and vector subscriptions with delete recovery.
- **WS-86** Extend Redis PSYNC types and topologies and verify recovery.
- **WS-87** Bind each route to build, version, topology and live operations.
- **WS-88** Run live product checks and promote only tested scopes.
- **WS-89** Migrate old checkpoints and remove replaceable cooperative capture.
- **WS-90** Audit all replication routes and evidence by build in CI. Report missing live coverage by product, role, version and topology.
- **WS-91** Document native feasibility and limitations per product and version.
- **WS-92** Compute native coverage by product, version and topology. Block unresolved scopes, incomplete declarations and missing live evidence.
- **WS-93** Reconcile independently exported checkpoint bindings with migration inventory. Block omissions, route drift and remaining cooperative dependencies.
- **WS-94** Audit live checks per role, route, version and topology. Report gaps without combining evidence across scopes.
- **WS-95** Check runtime routes, descriptions, levels and console parity.
- **WS-96** Implement a combined release gate for workspace actions, replication routes, native coverage, migration dependencies and console consistency. Reject missing or failed checks.

## K · [Capture extensions and build verification](capture-5473d858/README.md)

- **WS-97** Separate capture, ownership and reader protocol. Keep unordered segment WAL out of task selection.
- **WS-98** Verify Oscar system CDC subscription, position and replay separately from the trigger fallback.
- **WS-99** Capture H2 changes with row triggers. Test rollback, concurrent ordering, database reopen and replication restart.
- **WS-100** Qualify external HANA subscription independently of trigger automation and recovery.
- **WS-101** Validate primary segment transactions and offsets. Require an authoritative distributed commit boundary and recovery.
- **WS-102** Verify Cloudberry segment decoding and the handoff from snapshot to globally ordered changes.
- **WS-103** Verify Greenplum segment decoding, updates, distributed transaction order and resume.
- **WS-104** Align build grades across catalog, filters, details and wizard. Qualify each path independently and preserve existing tasks.

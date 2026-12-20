# RM-SDD-021 · Acceptance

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
| AC-WS-08 | Exercise all roles and combinations. Reject self-approval, execution by another actor, tampering and fallback to the default database. | PARTIAL |
| AC-WS-09 | Verify mixed commits, concurrent edits, constraints, rollback, duplicates, disconnects and failed refreshes against actual persisted rows. | PARTIAL |
| AC-WS-10 | Submit on A, review on B and execute on C. Verify election, offline owner, rolling upgrade, uncertain outcomes, redaction and notifications. | PARTIAL |
| AC-WS-19 | Record baselines. No new editor requests outside workspace. Target warm completion and edit P95 below 100 and 50 ms respectively. Preserve pending intents during rollback. | PARTIAL |
| AC-WS-11 | Verify database binding, distribution keys, identity, concurrency, CN failures and receipts on a dedicated distributed GaussDB cluster. | NEW |
| AC-WS-12 | Record composite and unique keys, defaults, triggers, transactions and row counts per product. Disable unverified actions. | PARTIAL |
| AC-WS-13 | Verify explicit rollout, unchanged historical grants, same-name tables, revocation and connection rebinding. | PARTIAL |
| AC-WS-14 | Test bounded cursors, TTL, key types, projections, BSON, clipping and hidden collections. | DONE |
| AC-WS-15 | Browse by time, partition or ID. Preserve business offsets and subscriptions. Leave no resources or unauthorized payloads. | PARTIAL |
| AC-WS-16 | Verify index scope, mappings, bounded DSL, paging, original documents and clipping. | DONE |
| AC-WS-17 | Verify document versions, expiry, duplicate delivery risk and partial search results. SQL grants do not authorize message administration. | PARTIAL |
| AC-WS-18 | Test paste, filtering scope, paging, explain, favorites and comparisons. Check permissions before executing analysis. | PARTIAL |
| AC-WS-20 | Load, replace and remove a test provider against one runtime. Conflicts, incompatible versions and missing drivers cannot advertise actions or break unrelated products. | DONE |
| AC-WS-21 | Render two views for an unknown product. Defer unused views, isolate retry from session changes and prevent unknown views from running external code. | DONE |
| AC-WS-22 | Use one descriptor for create, edit and probe. Align validation, preserve revisions, credential semantics and managed certificates, and never return secrets. | DONE |
| AC-WS-23 | Switch dialects and verify quoting, qualification, paging and candidates. Prevent metadata and cache disclosure of unauthorized fields. | DONE |
| AC-WS-24 | Exercise key-value plus stream, search plus document and SQL plus analytics. Read actions never imply mutations, publishing or administration. | DONE |
| AC-WS-25 | Inventory workspace, form and catalog branches. Prove parity before removing duplicates. Preserve legacy connections, pending approvals and CDC behavior. | DONE |
| AC-WS-26 | Install an unknown product on a frozen core and shared UI. Require static and black-box checks to pass and seeded violations to fail. | DONE |
| AC-WS-27 | Rename a clean sample and register, configure, query and remove it without shared-source edits. Document versions, dependencies, failures and verification. | DONE |

[WS-01a route and regression inventory](baseline.md). [WS-01b compatibility tests](baseline.md#ws-01b) passed. See [live and M0 evidence](baseline.md).

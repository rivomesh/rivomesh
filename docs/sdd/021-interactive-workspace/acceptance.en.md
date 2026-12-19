# RM-SDD-021 · Acceptance

Pending. Use isolated fixtures. Record product, version, actor, deployment, initial and final data, receipt, redacted audit and reproduction steps.

| ID | Criteria | Status |
|---|---|---|
| AC-WS-01 | Capture standalone and three-node query, cancellation, export, review, audit and routing behavior. Legacy providers can still read. | NEW |
| AC-WS-02 | Register a new test provider without core product branches. Reject forged capabilities, tenant mismatch and revoked grants. | NEW |
| AC-WS-03 | Open identically named tables in two databases. Isolate stale responses, guard drafts and clear sensitive state on logout. | NEW |
| AC-WS-04 | Test aliases, trailing FROM, quoting, comments, ambiguous names, hidden columns, tenant switches and invalidation. | NEW |
| AC-WS-05 | Prove keys for table views and simple SELECT. Reject missing keys, aggregate edits, joins, stale handles and forged columns. Test insertion into empty tables. | NEW |
| AC-WS-06 | Check double-click, keyboard, copy, undo, delete coalescing, sorting, numeric fidelity, NULL, defaults and clipped fields. | NEW |
| AC-WS-07 | Compile parameterized inserts, updates and deletes. Preview performs no writes. Reject modifications, wrong databases, oversized batches and stale revisions. | NEW |
| AC-WS-08 | Exercise all roles and combinations. Reject self-approval, execution by another actor, tampering and fallback to the default database. | NEW |
| AC-WS-09 | Verify mixed commits, concurrent edits, constraints, rollback, duplicates, disconnects and failed refreshes against actual persisted rows. | NEW |
| AC-WS-10 | Submit on A, review on B and execute on C. Verify election, offline owner, rolling upgrade, uncertain outcomes, redaction and notifications. | NEW |
| AC-WS-19 | Record baselines. No new editor requests outside workspace. Target warm completion and edit P95 below 100 and 50 ms respectively. Preserve pending intents during rollback. | NEW |
| AC-WS-11 | Verify database binding, distribution keys, identity, concurrency, CN failures and receipts on a dedicated distributed GaussDB cluster. | NEW |
| AC-WS-12 | Record composite and unique keys, defaults, triggers, transactions and row counts per product. Disable unverified actions. | NEW |
| AC-WS-13 | Verify explicit rollout, unchanged historical grants, same-name tables, revocation and connection rebinding. | NEW |
| AC-WS-14 | Test bounded cursors, TTL, key types, projections, BSON, clipping and hidden collections. | NEW |
| AC-WS-15 | Browse by time, partition or ID. Preserve business offsets and subscriptions. Leave no resources or unauthorized payloads. | NEW |
| AC-WS-16 | Verify index scope, mappings, bounded DSL, paging, original documents and clipping. | NEW |
| AC-WS-17 | Verify document versions, expiry, duplicate delivery risk and partial search results. SQL grants do not authorize message administration. | NEW |
| AC-WS-18 | Test paste, filtering scope, paging, explain, favorites and comparisons. Check permissions before executing analysis. | NEW |

# RM-SDD-021 · Interactive data workspace

Draft 0.1. [Full design in Chinese](spec.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

Users should be able to browse a table or run a simple SELECT, edit eligible cells, add and remove rows, preview the exact operations, submit for approval or execute directly and inspect the receipt without losing their working context. All new features are proposals.

- Keep multiple tabs, scoped completion, catalog, grid, pending changes and receipts together. A draft belongs to one tenant, connection revision, database, table and result. Saving opens a review dialog. It never writes by itself.
- Use server-generated table views first. Handwritten SQL requires proven base columns and row identity. Keep joins, aggregates, ambiguous projections and results without dependable keys read-only. Generated, masked, lossy and truncated values cannot be edited. Support NULL, empty values and defaults separately.
- Retain resource checks and existing submit, approve and direct execution grants. Approval alone does not grant arbitrary queries. No self-approval. Only the original submitter executes approved changes. Platform administration alone grants no new business access. Multiple readable databases do not silently expand write permissions.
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
- **WS-11** Verify database binding, distribution keys, identity, concurrency, CN failures and receipts on a dedicated distributed GaussDB cluster.
- **WS-12** Record composite and unique keys, defaults, triggers, transactions and row counts per product. Disable unverified actions.
- **WS-13** Verify explicit rollout, unchanged historical grants, same-name tables, revocation and connection rebinding.
- **WS-14** Test bounded cursors, TTL, key types, projections, BSON, clipping and hidden collections.
- **WS-15** Browse by time, partition or ID. Preserve business offsets and subscriptions. Leave no resources or unauthorized payloads.
- **WS-16** Verify index scope, mappings, bounded DSL, paging, original documents and clipping.
- **WS-17** Verify document versions, expiry, duplicate delivery risk and partial search results. SQL grants do not authorize message administration.
- **WS-18** Test paste, filtering scope, paging, explain, favorites and comparisons. Check permissions before executing analysis.

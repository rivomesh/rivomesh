# RM-SDD-021 · Acceptance

Pending. Use isolated fixtures. Record product, version, actor, deployment, initial and final data, receipt, redacted audit and reproduction steps.

## WS-01

**Compatibility baseline**

Capture standalone and three-node query, cancellation, export, review, audit and routing behavior. Legacy providers can still read.

## WS-02

**Capabilities and boundaries**

Register a new test provider without core product branches. Reject forged capabilities, tenant mismatch and revoked grants.

## WS-03

**Tabs and drafts**

Open identically named tables in two databases. Isolate stale responses, guard drafts and clear sensitive state on logout.

## WS-04

**Scoped completion**

Test aliases, trailing FROM, quoting, comments, ambiguous names, hidden columns, tenant switches and invalidation.

## WS-05

**Result provenance**

Prove keys for table views and simple SELECT. Reject missing keys, aggregate edits, joins, stale handles and forged columns. Test insertion into empty tables.

## WS-06

**Typed grid**

Check double-click, keyboard, copy, undo, delete coalescing, sorting, numeric fidelity, NULL, defaults and clipped fields.

## WS-07

**Mixed batch preview**

Compile parameterized inserts, updates and deletes. Preview performs no writes. Reject modifications, wrong databases, oversized batches and stale revisions.

## WS-08

**Authorization and receipts**

Exercise all roles and combinations. Reject self-approval, execution by another actor, tampering and fallback to the default database.

## WS-09

**PostgreSQL transaction**

Verify mixed commits, concurrent edits, constraints, rollback, duplicates, disconnects and failed refreshes against actual persisted rows.

## WS-10

**Cluster and audit**

Submit on A, review on B and execute on C. Verify election, offline owner, rolling upgrade, uncertain outcomes, redaction and notifications.

## WS-19

**Performance and release**

Record baselines. No new editor requests outside workspace. Target warm completion and edit P95 below 100 and 50 ms respectively. Preserve pending intents during rollback.

## WS-11

**Distributed GaussDB**

Verify database binding, distribution keys, identity, concurrency, CN failures and receipts on a dedicated distributed GaussDB cluster.

## WS-12

**Additional SQL providers and keys**

Record composite and unique keys, defaults, triggers, transactions and row counts per product. Disable unverified actions.

## WS-13

**Non-default database writes**

Verify explicit rollout, unchanged historical grants, same-name tables, revocation and connection rebinding.

## WS-14

**Key and document browsing**

Test bounded cursors, TTL, key types, projections, BSON, clipping and hidden collections.

## WS-15

**Message browsing**

Browse by time, partition or ID. Preserve business offsets and subscriptions. Leave no resources or unauthorized payloads.

## WS-16

**OpenSearch browsing**

Verify index scope, mappings, bounded DSL, paging, original documents and clipping.

## WS-17

**Native mutations**

Verify document versions, expiry, duplicate delivery risk and partial search results. SQL grants do not authorize message administration.

## WS-18

**Advanced tools**

Test paste, filtering scope, paging, explain, favorites and comparisons. Check permissions before executing analysis.

# RM-SDD-023 · Code governance

## Batch one

| ID | Criterion | State |
| --- | --- | --- |
| AC-CG-01 | Inventory modules and trace saved connections, message recovery, JDBC compatibility, SPI and lazy loading. Separate repository evidence from unknown live state. | DONE |
| AC-CG-02 | Share schema checks and failure cleanup for four transactional snapshots. Test ownership transfer, drift, catalog failure, cursor failure and simultaneous rollback and close failures. | DONE |
| AC-CG-03 | Use one issuance check for native and restricted queries. Allow row limits and reject missing, reordered, masked, clipped or ambiguously truncated projections. | DONE |
| AC-CG-04 | Share one eligibility check between the result toolbar and deferred drafts. Reject missing references, denied origins, masking and clipped values. Preserve row limits and empty tables. | DONE |
| AC-CG-05 | Compare position, baseline, acknowledgement and shutdown for Artemis, Classic and RabbitMQ Stream. Test the shared behavior and justify any distinct paths. | DONE |
| AC-CG-06 | Check both SDD languages, UI regression, relevant Java tests and packaged artifact. Record digest, commands, exclusions and unverified scope. | DONE |

[验证记录 / Evidence](verification.md)

## Batch two

| ID | Criterion | State |
| --- | --- | --- |
| AC-CG-07 | Share JDBC and MySQL preconditions, identity checks before and after changes, commit guard, rollback and close. Report unknown commit outcomes. Preserve SPI overloads and batch flags. | DONE |
| AC-CG-08 | Require one affected row. Preserve SQLState, bind order, dialect warnings, locking, binding, timeouts and read-back. | DONE |
| AC-CG-09 | Evaluate native SQL edit permissions once. Cover unsigned, multiple, empty, non-writable and writable results. Preserve restrictions on estimates, unavailable ledgers and read-only users. | DONE |
| AC-CG-10 | Run relevant Java tests, artifact checks, offline plans, isolated JDBC edits and bilingual SDD checks. Record evidence and exclusions. | DONE |

[验证记录 / Evidence](verification-02.md)

## Batch three

| ID | Criterion | State |
| --- | --- | --- |
| AC-CG-11 | Share discovery, schema checks and cursor transfer across JDBC catalog, PG-compatible, MPP and HANA sources. Preserve ordering, selection, immutable results and failure cleanup. | DONE |
| AC-CG-12 | Recheck source identity for each position and recovery check. Cover null checkpoints, dependency drift, topology changes and snapshot-only stream refusal. Keep position formats and capture mechanisms. | DONE |
| AC-CG-13 | Use JdbcSnapshotRows.catalogTables for MPP while retaining dialect filters, identity inputs in order, key constraints and diagnostics. Check selection and missing table rejection. | DONE |
| AC-CG-14 | Read head, schema and rows in the same outbox transaction for these catalogs. Check snapshot, failover and incremental reads without extra catalog connections. Reject schema drift and retain separate adapter entry points. | DONE |
| AC-CG-15 | Run position and catalog regression, isolated H2 full-load and outbox tests, MPP compatibility fixture, artifact and bilingual SDD checks. Record untested boundaries. | DONE |

[验证记录 / Evidence](verification-03.md)

## Batch four · Repository cleanup and consolidation

[Scope](spec.en.md) · [Execution and rollback](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

On closure link actual evidence in requirements.json with IDs, commands, expected and observed outcomes, affected paths and rollback results.

| ID | Criterion | State |
| --- | --- | --- |
| AC-CG-16 | Classify every baseline path and prior change. Map startup, reflection, injection, SPI, listeners, schedules, configured classes, serialization, public clients and lazy modules. Record scan, inspection, test or unknown coverage per module, existing failures and artifact hashes. | DONE |
| AC-CG-17 | Map code, formats, nodes, external readers, stored data, archives and rollback windows by business meaning. Distinguish current formats, equivalent branches, mixed writers and unknowns. A version suffix alone never triggers migration. Preserve and report unresolved retirement dependencies. | DONE |
| AC-CG-18 | Exclude dynamic use per candidate class, interface, method, field, constant, enum, duplicate model, stub and no-op. Prove dead branches by preconditions. Remove redundant conversions, checks and fallbacks after null, exception, cleanup and retry tests. Preserve external contracts. | DONE |
| AC-CG-19 | Trace startup, claims, cancellation, recovery and scheduled compensation across CLI, controller, agent and worker. Merge equivalent transitions. Test repeated commands, stale leases, leader changes and shutdown for single ownership, durable terminal state and correct routing. | DONE |
| AC-CG-20 | Trace sessions, roles, resource scope, connection binding, managed files and approvals. Merge checks within each layer while rechecking on execution. Test cross-tenant access, revocation, expiry, self-review rules and denial audit without exposing credentials. | DONE |
| AC-CG-21 | Trace snapshot handoff, journal, positions, in-flight work, target ownership and receipts. Merge equivalent checks. Inject failures around commit, lost acknowledgements, gaps and replay. Require no skipped or double-applied changes and reconcile unknown commits. | DONE |
| AC-CG-22 | Compare shared JDBC code, catalogs, capture, binding and error mapping per product. Share only equivalent protocols. Test declared snapshots, mutations or append, schema changes, reconnect and target reads. Keep native, log and outbox semantics distinct. | DONE |
| AC-CG-23 | Respect CG-05 protocol boundaries when removing duplicate setup, discovery, delivery and recovery dispatch. Test subscriptions, partition order, redelivery, duplicate acknowledgement guards, retries and downstream clustering and broadcast. Keep broker-specific acknowledgement timing. | DONE |
| AC-CG-24 | Trace paging, identity, capture and delivery for document, key-value, wide-column, graph, search, vector, CSV and Parquet adapters. Merge matching protocols. Test expired cursors, nulls, file boundaries, replay and supported deletes. Reject undeclared paths. | DONE |
| AC-CG-25 | Compare decoding, transport, target binding and fidelity claims. Round-trip null and empty, precise numbers, time zones, bytes, complex values and message headers on affected pairs. Forbid silent conversion, changed fidelity grades or substituting simulations for native evidence. | DONE |
| AC-CG-26 | Compare SQL, native and broker catalogs, queries, metrics, preview, request, review, direct execution and ledger. Remove duplicate orchestration while preserving product limits. Test default and selected databases, denial, revocation, conflicts, timeout retries and unchanged offsets on reads. | DONE |
| AC-CG-27 | Trace pages, components, routes and APIs from HTML, deferred modules, events and external clients in both directions. Remove proven orphans. Test cold load, deep links, refresh, navigation, tenant changes and remounts. Preserve external calls and access errors. | DONE |
| AC-CG-28 | Compare tabs, drafts, storage keys, cancellation, polling and dialogs. Share equivalent widgets and teardown. Test empty tables, limits, clipping, masking, paste, preview and submit. Reject stale responses after scope changes and remove listeners and timers on close. | DONE |
| AC-CG-29 | Trace dynamic styles, themes, product assets, computed translation keys and packaged paths. Remove unused assets. Check both languages, themes, narrow screens, keyboard use, fallback icons and product changes for missing resources or raw keys. | DONE |
| AC-CG-30 | Compare runtime entry points, connection forms, capability pages and both manuals by product, installation and role. Record snapshots, mechanisms, prerequisites, source and sink operations, workspace and evidence grades. Remove duplicate facts and reject execution claims for absent or unsupported combinations. | DONE |
| AC-CG-31 | Trace samples, environment, CLI and deployment keys to consumers and precedence. Distinguish absent, empty, zero and disabled values. Remove orphan settings. Test conflicts, invalid input, CA file references and redaction. Retire legacy aliases only after migration gates. | DONE |
| AC-CG-32 | Separate standalone fixture SQL from production DDL. Compare dialects, initialization, upgrades and repair for tables, columns, indexes, constraints and defaults. Remove equivalent definitions while retaining ordered migrations. Verify fresh and upgraded stores, repeat startup and interrupted retries. | DONE |
| AC-CG-33 | Check effective POMs, dependency trees, reflective drivers, private SDKs, test scopes, plugins, resource merges and licenses per module. Remove unused dependencies and duplicate assembly. Test discovery, startup, missing drivers and inventories for full, reduced and external provider packages. | DONE |
| AC-CG-34 | Compare arguments and mounts across Dockerfile, Compose, Helm, Kubernetes, Linux services, development scripts and tools. Remove unused settings and duplicate templates. Render offline and smoke-test health, permissions, certificates, volumes, restarts and rollback in isolation. Leave existing deployments unchanged. | DONE |
| AC-CG-35 | Compare inputs, assertions, fault injection, execution level and manual release entry points for each removal. Keep unique coverage, merge fixtures and replace assertion-free or always-passing mocks. Show a failing counterexample caught by retained tests and record counts and skip reasons. | DONE |
| AC-CG-36 | When legacy data or writers exist, rehearse backup restoration, draining, locks, idempotent migration, interruption and rollback on copies. Require authorization for live migration. Reconcile counts, links, encrypted references, grants, positions, receipts and pending messages. Justify each non-applicable object. | DONE |
| AC-CG-37 | Keep one execution path per meaning. For persisted versions require switched nodes, no existing or new legacy data, restorable archives and a satisfied rollback window before removing old code, writers, flags, registrations and packaging remnants. Document boundaries and exit criteria for required importers. | DONE |
| AC-CG-38 | Compare current entry points, arguments, samples, version constraints and manual checks. Remove stale guidance and fix language or link differences. Preserve historical evidence, audit records, licenses and attribution. Recheck affected sections and SDD index against the final diff. | DONE |
| AC-CG-39 | Run the full build, UI, SDD, packaging, deployment checks and affected isolated regressions on one candidate revision. Audit remaining references, registrations, old writers, dispositions and sensitive data. Attach test evidence, gaps and rollback outcomes per item. Close only after all prerequisites pass. | DONE |

[验证记录 / Evidence](verification-04.md)

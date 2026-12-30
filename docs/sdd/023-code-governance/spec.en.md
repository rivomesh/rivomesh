# RM-SDD-023 · Code governance

## Batch one

Baseline `d0276c49`. The [review brief](../../zh-CN/rivomesh-code-review-prompt.md) is limited to the tasks below. Preserve formats, grants, routing and acknowledgement semantics. No changes to live environments, checkpoints or active codecs.

- CG-01 Inventory modules and trace saved connections, message recovery, JDBC compatibility, SPI and lazy loading. Separate repository evidence from unknown live state.
- CG-02 Share schema checks and failure cleanup for four transactional snapshots. Test ownership transfer, drift, catalog failure, cursor failure and simultaneous rollback and close failures.
- CG-03 Use one issuance check for native and restricted queries. Allow row limits and reject missing, reordered, masked, clipped or ambiguously truncated projections.
- CG-04 Share one eligibility check between the result toolbar and deferred drafts. Reject missing references, denied origins, masking and clipped values. Preserve row limits and empty tables.
- CG-05 Compare position, baseline, acknowledgement and shutdown for Artemis, Classic and RabbitMQ Stream. Test the shared behavior and justify any distinct paths.
- CG-06 Check both SDD languages, UI regression, relevant Java tests and packaged artifact. Record digest, commands, exclusions and unverified scope.

## Batch two

- CG-07 Share JDBC and MySQL preconditions, identity checks before and after changes, commit guard, rollback and close. Report unknown commit outcomes. Preserve SPI overloads and batch flags.
- CG-08 Require one affected row. Preserve SQLState, bind order, dialect warnings, locking, binding, timeouts and read-back.
- CG-09 Evaluate native SQL edit permissions once. Cover unsigned, multiple, empty, non-writable and writable results. Preserve restrictions on estimates, unavailable ledgers and read-only users.
- CG-10 Run relevant Java tests, artifact checks, offline plans, isolated JDBC edits and bilingual SDD checks. Record evidence and exclusions.

## Batch three

- CG-11 Share discovery, schema checks and cursor transfer across JDBC catalog, PG-compatible, MPP and HANA sources. Preserve ordering, selection, immutable results and failure cleanup.
- CG-12 Recheck source identity for each position and recovery check. Cover null checkpoints, dependency drift, topology changes and snapshot-only stream refusal. Keep position formats and capture mechanisms.
- CG-13 Use JdbcSnapshotRows.catalogTables for MPP while retaining dialect filters, identity inputs in order, key constraints and diagnostics. Check selection and missing table rejection.
- CG-14 Read head, schema and rows in the same outbox transaction for these catalogs. Check snapshot, failover and incremental reads without extra catalog connections. Reject schema drift and retain separate adapter entry points.
- CG-15 Run position and catalog regression, isolated H2 full-load and outbox tests, MPP compatibility fixture, artifact and bilingual SDD checks. Record untested boundaries.

## Batch four · Repository cleanup and consolidation

v0.4 freezes the remaining scope. There are 39 items in four batches, with records for the first 15. Complete batch four in one pass without adding another batch.
[Scope](spec.en.md) · [Execution and rollback](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

The criteria below apply to candidates pending validation. See the plan for entry points, checks and migration conditions.

- CG-16 **Freeze scope and dynamic entry points**. Classify every baseline path and prior change. Map startup, reflection, injection, SPI, listeners, schedules, configured classes, serialization, public clients and lazy modules. Record scan, inspection, test or unknown coverage per module, existing failures and artifact hashes.
- CG-17 **Identify concurrent implementations and migration scope**. Map code, formats, nodes, external readers, stored data, archives and rollback windows by business meaning. Distinguish current formats, equivalent branches, mixed writers and unknowns. A version suffix alone never triggers migration. Preserve and report unresolved retirement dependencies.
- CG-18 **Remove unused declarations and unreachable logic**. Exclude dynamic use per candidate class, interface, method, field, constant, enum, duplicate model, stub and no-op. Prove dead branches by preconditions. Remove redundant conversions, checks and fallbacks after null, exception, cleanup and retry tests. Preserve external contracts.
- CG-19 **Consolidate task lifecycle and routing**. Trace startup, claims, cancellation, recovery and scheduled compensation across CLI, controller, agent and worker. Merge equivalent transitions. Test repeated commands, stale leases, leader changes and shutdown for single ownership, durable terminal state and correct routing.
- CG-20 **Align tenant, authorization and audit rules**. Trace sessions, roles, resource scope, connection binding, managed files and approvals. Merge checks within each layer while rechecking on execution. Test cross-tenant access, revocation, expiry, self-review rules and denial audit without exposing credentials.
- CG-21 **Consolidate replication progress and recovery decisions**. Trace snapshot handoff, journal, positions, in-flight work, target ownership and receipts. Merge equivalent checks. Inject failures around commit, lost acknowledgements, gaps and replay. Require no skipped or double-applied changes and reconcile unknown commits.
- CG-22 **Simplify relational and analytical adapters**. Compare shared JDBC code, catalogs, capture, binding and error mapping per product. Share only equivalent protocols. Test declared snapshots, mutations or append, schema changes, reconnect and target reads. Keep native, log and outbox semantics distinct.
- CG-23 **Clean up message delivery and recovery paths**. Respect CG-05 protocol boundaries when removing duplicate setup, discovery, delivery and recovery dispatch. Test subscriptions, partition order, redelivery, duplicate acknowledgement guards, retries and downstream clustering and broadcast. Keep broker-specific acknowledgement timing.
- CG-24 **Review non-SQL and file adapters**. Trace paging, identity, capture and delivery for document, key-value, wide-column, graph, search, vector, CSV and Parquet adapters. Merge matching protocols. Test expired cursors, nulls, file boundaries, replay and supported deletes. Reject undeclared paths.
- CG-25 **Consolidate type and fidelity rules**. Compare decoding, transport, target binding and fidelity claims. Round-trip null and empty, precise numbers, time zones, bytes, complex values and message headers on affected pairs. Forbid silent conversion, changed fidelity grades or substituting simulations for native evidence.
- CG-26 **Consolidate workspace server workflows**. Compare SQL, native and broker catalogs, queries, metrics, preview, request, review, direct execution and ledger. Remove duplicate orchestration while preserving product limits. Test default and selected databases, denial, revocation, conflicts, timeout retries and unchanged offsets on reads.
- CG-27 **Clean up pages, routes and API clients**. Trace pages, components, routes and APIs from HTML, deferred modules, events and external clients in both directions. Remove proven orphans. Test cold load, deep links, refresh, navigation, tenant changes and remounts. Preserve external calls and access errors.
- CG-28 **Consolidate UI state and shared components**. Compare tabs, drafts, storage keys, cancellation, polling and dialogs. Share equivalent widgets and teardown. Test empty tables, limits, clipping, masking, paste, preview and submit. Reject stale responses after scope changes and remove listeners and timers on close.
- CG-29 **Prune styles, icons and translations**. Trace dynamic styles, themes, product assets, computed translation keys and packaged paths. Remove unused assets. Check both languages, themes, narrow screens, keyboard use, fallback icons and product changes for missing resources or raw keys.
- CG-30 **Align connector capability and description sources**. Compare runtime entry points, connection forms, capability pages and both manuals by product, installation and role. Record snapshots, mechanisms, prerequisites, source and sink operations, workspace and evidence grades. Remove duplicate facts and reject execution claims for absent or unsupported combinations.
- CG-31 **Remove unused configuration, aliases and defaults**. Trace samples, environment, CLI and deployment keys to consumers and precedence. Distinguish absent, empty, zero and disabled values. Remove orphan settings. Test conflicts, invalid input, CA file references and redaction. Retire legacy aliases only after migration gates.
- CG-32 **Consolidate SQL scripts and embedded schema definitions**. Separate standalone fixture SQL from production DDL. Compare dialects, initialization, upgrades and repair for tables, columns, indexes, constraints and defaults. Remove equivalent definitions while retaining ordered migrations. Verify fresh and upgraded stores, repeat startup and interrupted retries.
- CG-33 **Clean dependencies and artifact assembly**. Check effective POMs, dependency trees, reflective drivers, private SDKs, test scopes, plugins, resource merges and licenses per module. Remove unused dependencies and duplicate assembly. Test discovery, startup, missing drivers and inventories for full, reduced and external provider packages.
- CG-34 **Align deployment and operational configuration**. Compare arguments and mounts across Dockerfile, Compose, Helm, Kubernetes, Linux services, development scripts and tools. Remove unused settings and duplicate templates. Render offline and smoke-test health, permissions, certificates, volumes, restarts and rollback in isolation. Leave existing deployments unchanged.
- CG-35 **Consolidate redundant tests and invalid mocks**. Compare inputs, assertions, fault injection, execution level and manual release entry points for each removal. Keep unique coverage, merge fixtures and replace assertion-free or always-passing mocks. Show a failing counterexample caught by retained tests and record counts and skip reasons.
- CG-36 **Rehearse and conditionally migrate legacy data**. When legacy data or writers exist, rehearse backup restoration, draining, locks, idempotent migration, interruption and rollback on copies. Require authorization for live migration. Reconcile counts, links, encrypted references, grants, positions, receipts and pending messages. Justify each non-applicable object.
- CG-37 **Retire duplicate versions and dispatch**. Keep one execution path per meaning. For persisted versions require switched nodes, no existing or new legacy data, restorable archives and a satisfied rollback window before removing old code, writers, flags, registrations and packaging remnants. Document boundaries and exit criteria for required importers.
- CG-38 **Reconcile bilingual documentation and runbooks**. Compare current entry points, arguments, samples, version constraints and manual checks. Remove stale guidance and fix language or link differences. Preserve historical evidence, audit records, licenses and attribution. Recheck affected sections and SDD index against the final diff.
- CG-39 **Accept the final batch and check for remnants**. Run the full build, UI, SDD, packaging, deployment checks and affected isolated regressions on one candidate revision. Audit remaining references, registrations, old writers, dispositions and sensitive data. Attach test evidence, gaps and rollback outcomes per item. Close only after all prerequisites pass.

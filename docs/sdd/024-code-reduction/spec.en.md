# RM-SDD-024 · Production code reduction and legacy retirement

v0.1 · Complete · 16 done · [Initial verification](verification.md) · [Follow-up](verification-02.md) · [Final verification](verification-03.md)

[Specification](spec.en.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md) · [baseline.json](baseline.json) · [requirements.json](requirements.json)

## Success criteria

Keep the [023 evidence](../023-code-governance/verification-04.md) intact. Including new untracked files, 023 added 388 production lines and deleted 514 relative to d0276c49, a net reduction of 126 lines with no whole file removed. The resulting tree is the starting point for 024. Do not credit prior work twice.

1. Eliminate the duplicate bodies in C01, C03 and C07. Preserve distinct grants, checked objects and interruption semantics. Document each earlier location, surviving implementation, caller, deletion and counterexample. If equivalence fails, preserve behavior, mark PARTIAL and report the difference for review. Do not substitute another target.
2. Account for all 61 groups and the dynamic entries in the plan. Justified retention is valid. Reviews, new base classes, tests and file splits alone earn no reduction credit. Report counts of removed files, types, methods, execution paths, registrations and switches, including zeroes.
3. Reduce both LF and nonblank production line counts. Report bytes, duplicate windows and subsystem deltas. Prove fewer execution paths separately. Do not compress formatting, trim comments for credit, hide code in templates or move it outside the measured tree. Count new implementation costs. Report tests, configuration, documentation and artifacts separately.
4. Require equivalent behavior, passing checks and all dependencies complete. Preserve 48 products, 94 roles and 105 replication profiles and their evidence grades. Protect external SPI, recovery, tenant isolation, approval, audit, managed CA files, snapshot handoff, fidelity, independent downstream consumption and workspaces. Keep checks at each trust boundary.

## Constraints

Follow the [review brief](../../zh-CN/rivomesh-code-review-prompt.md) and the recovery and compatibility rules of 023. Preserve behavior. No new connectors, protocols, authorization model, framework or format for code-only changes. Delete confirmed dead code directly. Leave no deprecated shells, commented copies or archive directories. Follow CR-02 through CR-04 for persisted state. This document grants no live change, commit, push or deployment authority.

Limit this batch to the named families, candidates and direct dependencies. Record unrelated discoveries separately. Keep the IDs, baseline and acceptance criteria fixed during implementation and validation. Block affected tasks on correctness issues. Any scope amendment requires a recorded specification change first.

## Acceptance requirements

- CR-01 **Pin inputs and verification rules**. Reproduce all four file digests and 61 groups, preserve a restorable copy and record prior failures. Register 024 in the SDD checker. Reject missing IDs, duplicate ownership, cycles and completion without evidence.

- CR-02 **Trace versioned readers and writers**. Trace every family in the version table through writers, readers, registrations, external consumers and restore paths. Distinguish current formats, stateless duplicates, coexisting versions and unknowns. Record migration needs and blockers when read-only evidence is insufficient.

- CR-03 **Migrate and verify legacy state first**. For each replacement, rehearse restore, drain, writer fencing, idempotent conversion, interruption and rollback on a copy. Require authorization and before, after and delta checks for a live cutover. Document exclusions per object if no migration applies.

- CR-04 **Retire obsolete execution paths**. Require retired writers, zero old live records and new old-format writes, restorable archives and an expired rollback window. Delete branches, switches, registrations and packaging and inspect the artifact. Retained importers must stay off normal execution paths.

- CR-05 **Consolidate connection administration**. C01–C02. Remove duplicated request handling for role configuration and credential rotation. Preserve distinct grants, creator scope and revision audits. Test denial, revocation, stale revisions, secret redaction and store failure with no rejected writes.

- CR-06 **Simplify task configuration and routing**. Compare tuning, full updates and local and Ratis dispatch step by step. Remove duplicate checks or prove distinct protected states. Test replay, stale revisions, TASK_BUSY, leadership changes and cancellation without duplicate starts or lost terminal states.

- CR-07 **Consolidate ledger checks and target probes**. C03–C07. Share validation for gap and exclusion ledgers while preserving both queries. Consolidate target probe outcomes. Test each missing table, empty results, other SQL errors, interruption, ambiguous commit and repeat recovery. Compare causes, checkpoints and receipts.

- CR-08 **Reduce relational and analytical adapter duplication**. C08–C35. Compare catalogs, queries, writes, snapshots and apply by dialect and loading boundary. Delete equivalent bodies and prove retained differences per product. Check snapshots, declared increments, readback, precision, locks, rollback, restart and rejection of unsupported operations.

- CR-09 **Reduce messaging duplication**. C36–C54. Revisit message schemas, empty snapshots, lifecycle and publish preparation against the protocol differences retained in 023. Verify generations, partitions, redelivery, lost acknowledgements, restart, competing consumers and broadcast. Keep acknowledgement timing intact.

- CR-10 **Reduce non-SQL and file paths**. C55–C61. Compare projection, pagination and close behavior per pair. Trace MongoDB, Redis, HBase, CSV and the shared search module. Test nulls, binary data, expired cursors, deletes, incorrect replay positions and file boundaries without silent degradation.

- CR-11 **Remove stale console state and assets**. Trace requests, polling, dialogs, drafts and assets from pages, deep links and lazy entry points. Remove orphaned paths and redundant lifecycle handling. Keep public APIs. Check navigation, remounts, tenant and connection changes, late responses, keyboard, themes and both locales.

- CR-12 **Delete dead code and ineffective abstractions**. List unused declarations by kind, unreachable branches, empty implementations and pass-through wrappers. Check dynamic entry points and delete confirmed dead code with registrations. Supply a caller or counterexample for each retention. Verify causes, cleanup and extensions.

- CR-13 **Clean configuration, SQL and storage defaults**. Compare configuration precedence and final schema per dialect. Delete unconsumed settings and redundant definitions. Distinguish unset, empty, zero and disabled. Test new stores, upgrades, restart, interrupted recovery, certificate files and secret references. Apply version rules to historic migrations.

- CR-14 **Clean dependencies, builds and deployment**. Trace effective POMs, transitive dependencies, private SDKs, assets, container parameters and mounts to consumers. Delete confirmed redundancies only. Verify bundled, external and minimal artifacts, missing-provider diagnostics, notices, rendered templates, isolated startup and volume restart.

- CR-15 **Consolidate tests and align manuals**. Map each proposed test deletion to inputs, assertions, faults, layer and replacement. Prove detection with a negative case. Remove always-passing doubles and obsolete steps. Check commands and links in both languages. Retain unique regressions, historical evidence and licenses.

- CR-16 **Verify net reduction and compatibility**. Resolve all 61 groups, eliminate the three specified duplicate bodies and reduce both production line counts. Check obsolete symbols, artifacts, capabilities and rollback. Close only with all prerequisites passed, no unresolved blockers and evidence for the same candidate.

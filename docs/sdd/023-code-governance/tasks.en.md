# RM-SDD-023 · Code governance

## Batch one

- [x] T-CG-01 Trace versions and extension points · DONE
- [x] T-CG-02 Unify JDBC snapshot opening · DONE
- [x] T-CG-03 Consolidate server grid checks · DONE
- [x] T-CG-04 Consolidate browser edit eligibility · DONE
- [x] T-CG-05 Review common queue boundaries · DONE
- [x] T-CG-06 Validate candidate artifact · DONE

## Batch two

- [x] T-CG-07 Share grid transactions · DONE
- [x] T-CG-08 Share single-row execution and evidence · DONE
- [x] T-CG-09 Centralize result edit actions · DONE
- [x] T-CG-10 Verify the second candidate · DONE

## Batch three

- [x] T-CG-11 Share per-table snapshot lifecycle · DONE
- [x] T-CG-12 Share snapshot position checks · DONE
- [x] T-CG-13 Remove duplicate MPP catalog loop · DONE
- [x] T-CG-14 Reuse the outbox read transaction · DONE
- [x] T-CG-15 Verify the third candidate · DONE

## Batch four · Repository cleanup and consolidation

v0.4 freezes the remaining scope. There are 39 items in four batches, with records for the first 15. Complete batch four in one pass without adding another batch.
[Scope](spec.en.md) · [Execution and rollback](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

Each line lists the task, priority, prerequisite IDs and status. Ranges are inclusive.

- [x] T-CG-16 Freeze scope and dynamic entry points · P0 · CG-15 · DONE
- [x] T-CG-17 Identify concurrent implementations and migration scope · P0 · CG-16 · DONE
- [x] T-CG-18 Remove unused declarations and unreachable logic · P1 · CG-16, CG-17 · DONE
- [x] T-CG-19 Consolidate task lifecycle and routing · P0 · CG-16 · DONE
- [x] T-CG-20 Align tenant, authorization and audit rules · P0 · CG-16 · DONE
- [x] T-CG-21 Consolidate replication progress and recovery decisions · P0 · CG-16 · DONE
- [x] T-CG-22 Simplify relational and analytical adapters · P0 · CG-21 · DONE
- [x] T-CG-23 Clean up message delivery and recovery paths · P0 · CG-21 · DONE
- [x] T-CG-24 Review non-SQL and file adapters · P0 · CG-21 · DONE
- [x] T-CG-25 Consolidate type and fidelity rules · P0 · CG-22, CG-23, CG-24 · DONE
- [x] T-CG-26 Consolidate workspace server workflows · P0 · CG-20 · DONE
- [x] T-CG-27 Clean up pages, routes and API clients · P1 · CG-16 · DONE
- [x] T-CG-28 Consolidate UI state and shared components · P1 · CG-26, CG-27 · DONE
- [x] T-CG-29 Prune styles, icons and translations · P1 · CG-27 · DONE
- [x] T-CG-30 Align connector capability and description sources · P1 · CG-22, CG-23, CG-24, CG-26 · DONE
- [x] T-CG-31 Remove unused configuration, aliases and defaults · P1 · CG-16, CG-17 · DONE
- [x] T-CG-32 Consolidate SQL scripts and embedded schema definitions · P0 · CG-16, CG-17 · DONE
- [x] T-CG-33 Clean dependencies and artifact assembly · P1 · CG-16 · DONE
- [x] T-CG-34 Align deployment and operational configuration · P1 · CG-31, CG-33 · DONE
- [x] T-CG-35 Consolidate redundant tests and invalid mocks · P1 · CG-16 · DONE
- [x] T-CG-36 Rehearse and conditionally migrate legacy data · P0 · CG-17, CG-20, CG-21, CG-32 · DONE
- [x] T-CG-37 Retire duplicate versions and dispatch · P0 · CG-31, CG-33, CG-36 · DONE
- [x] T-CG-38 Reconcile bilingual documentation and runbooks · P2 · CG-16 · DONE
- [x] T-CG-39 Accept the final batch and check for remnants · P0 · CG-16–CG-38 · DONE

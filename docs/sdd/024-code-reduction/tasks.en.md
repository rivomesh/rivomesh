# RM-SDD-024 · Production code reduction and legacy retirement · Tasks

v0.1 · Complete · 16 done · [Initial verification](verification.md) · [Follow-up](verification-02.md) · [Final verification](verification-03.md)

[Specification](spec.en.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md) · [baseline.json](baseline.json) · [requirements.json](requirements.json)

Follow dependencies, not numeric sequence. Start with 01. Use 02–04 for persisted versions, 05–14 for independent code and 15–16 for delivery. All removals involving old data belong to 04. Other tasks cannot bypass migration.

| Task | Candidate groups |
|---|---|
| 05 | C01–C02 · Connection administration |
| 07 | C03–C07 · Replication and recovery |
| 08 | C08–C35 · JDBC, relational and analytical |
| 09 | C36–C54 · Messaging |
| 10 | C55–C61 · Non-SQL and cross-product |

Each row lists the task, priority, dependencies and status.

- [x] T-CR-01 Pin inputs and verification rules · P0 · — · DONE
- [x] T-CR-02 Trace versioned readers and writers · P0 · CR-01 · DONE
- [x] T-CR-03 Migrate and verify legacy state first · P0 · CR-02 · DONE
- [x] T-CR-04 Retire obsolete execution paths · P0 · CR-03 · DONE
- [x] T-CR-05 Consolidate connection administration · P0 · CR-01 · DONE
- [x] T-CR-06 Simplify task configuration and routing · P0 · CR-01 · DONE
- [x] T-CR-07 Consolidate ledger checks and target probes · P0 · CR-01 · DONE
- [x] T-CR-08 Reduce relational and analytical adapter duplication · P1 · CR-01 · DONE
- [x] T-CR-09 Reduce messaging duplication · P1 · CR-01 · DONE
- [x] T-CR-10 Reduce non-SQL and file paths · P1 · CR-01 · DONE
- [x] T-CR-11 Remove stale console state and assets · P1 · CR-01 · DONE
- [x] T-CR-12 Delete dead code and ineffective abstractions · P1 · CR-02 · DONE
- [x] T-CR-13 Clean configuration, SQL and storage defaults · P1 · CR-02 · DONE
- [x] T-CR-14 Clean dependencies, builds and deployment · P1 · CR-01 · DONE
- [x] T-CR-15 Consolidate tests and align manuals · P2 · CR-04–CR-14 · DONE
- [x] T-CR-16 Verify net reduction and compatibility · P0 · CR-01–CR-15 · DONE

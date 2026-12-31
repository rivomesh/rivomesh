# RM-SDD-027 · Production fidelity and object lifecycle · Tasks

[Spec](spec.en.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)


## A · Baseline and diagnostics

- [x] T-PF-01 Assembly baseline · P0 · DONE · Depends on —
- [x] T-PF-02 Transfer and coverage checks · P0 · DONE · Depends on PF-01
- [x] T-PF-03 Production planning probe · P0 · DONE · Depends on PF-01
- [x] T-PF-04 Inspection diagnostics · P0 · DONE · Depends on PF-03

## B · First strict path

- [ ] T-PF-05 Intent and origin · P0 · PARTIAL · Depends on PF-02, PF-04
- [ ] T-PF-06 Real inspectors and scope · P0 · PARTIAL · Depends on PF-05
- [ ] T-PF-07 Executable plan · P0 · PARTIAL · Depends on PF-06
- [ ] T-PF-08 First strict MySQL path · P0 · PARTIAL · Depends on PF-07

## C · Execution and upgrade

- [ ] T-PF-09 Route semantics · P0 · PARTIAL · Depends on PF-07
- [ ] T-PF-10 Destinations and datasets · P0 · PARTIAL · Depends on PF-08, PF-09
- [ ] T-PF-11 Hot path and upgrades · P0 · PARTIAL · Depends on PF-07
- [ ] T-PF-12 Dependencies and existing targets · P0 · PARTIAL · Depends on PF-07

## D · Relational cases

- [ ] T-PF-13 PostgreSQL static fidelity · P0 · NEW · Depends on PF-09, PF-12
- [ ] T-PF-14 GaussDB static fidelity · P0 · NEW · Depends on PF-09, PF-12

## E · Dynamic objects and recovery

- [ ] T-PF-15 Explicit dynamic scope · P0 · NEW · Depends on PF-05
- [ ] T-PF-16 Identity and admission ledger · P0 · NEW · Depends on PF-15, PF-07
- [ ] T-PF-17 Database creation and empty databases · P0 · NEW · Depends on PF-16
- [ ] T-PF-18 Database rename and migration · P0 · NEW · Depends on PF-17
- [ ] T-PF-19 Standalone schema creation · P0 · NEW · Depends on PF-16
- [ ] T-PF-20 Schema rename and scope moves · P0 · NEW · Depends on PF-19
- [ ] T-PF-21 Table creation and first write · P0 · NEW · Depends on PF-16, PF-11
- [ ] T-PF-22 Table rename and relocation · P0 · NEW · Depends on PF-21
- [ ] T-PF-23 Column and constraint changes · P0 · NEW · Depends on PF-21, PF-12
- [ ] T-PF-24 Independent index lifecycle · P0 · NEW · Depends on PF-21, PF-12
- [ ] T-PF-25 Controlled destruction and recreation · P0 · NEW · Depends on PF-18, PF-20, PF-22, PF-23, PF-24
- [ ] T-PF-26 DDL ordering and recovery · P0 · NEW · Depends on PF-25, PF-13, PF-14
- [ ] T-PF-27 Progress and catch-up · P0 · NEW · Depends on PF-16, PF-21

## F · Product qualification and cleanup

- [ ] T-PF-28 Other relational databases · P1 · NEW · Depends on PF-10, PF-26
- [ ] T-PF-29 Analytical engines · P1 · NEW · Depends on PF-10, PF-26
- [ ] T-PF-30 Document, wide-column and key-value · P1 · NEW · Depends on PF-09, PF-16, PF-27
- [ ] T-PF-31 Graph, search and vector · P1 · NEW · Depends on PF-09, PF-16, PF-27
- [ ] T-PF-32 Files and lakehouse · P1 · NEW · Depends on PF-10, PF-16
- [ ] T-PF-33 Messages and HTTP · P1 · NEW · Depends on PF-09, PF-16, PF-27
- [ ] T-PF-34 Consolidation and retirement · P0 · NEW · Depends on PF-26, PF-27, PF-28, PF-29, PF-30, PF-31, PF-32, PF-33
- [ ] T-PF-35 Release qualification · P0 · NEW · Depends on PF-34

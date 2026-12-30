# RM-SDD-025 · Shared connector logic · Acceptance

[Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

| ID | Acceptance | Status |
|---|---|---|
| AC-CC-01 | Share failure cleanup. Preserve primary and suppressed exceptions and keep successful resources open. | DONE |
| AC-CC-02 | Share context conversion and common validation while retaining native and outbox modes and product rejection rules. | DONE |
| AC-CC-03 | Share column and snapshot eligibility while retaining product errors, receipts and export boundaries. | DONE |
| AC-CC-04 | Consolidate metadata and catalog logic without changing drivers, timeouts, write identity or standalone registration. | DONE |
| AC-CC-05 | Share position checks, initial snapshots and queue steps. Preserve decoding, partitions, generations, nulls and baseline errors. | DONE |
| AC-CC-06 | Share transaction and event creation while retaining IDs, raw content and field order. | DONE |
| AC-CC-07 | Share probe handling and explicit resource selection. Preserve authentication, network, profile and unknown errors and discovery. | DONE |
| AC-CC-08 | Share start and close delegation. Retain registration before start, protocol cancellation and acknowledgement timing. | DONE |
| AC-CC-09 | Share single-scope checks, fixed baselines and replication shutdown order. Preserve cursor disposal and protocol errors. | DONE |

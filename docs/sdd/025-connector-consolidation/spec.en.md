# RM-SDD-025 · Shared connector logic · Specification

[Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

Start at 6895b3cd with 42 groups and 118 repeated windows under the [024 rules](../024-code-reduction/plan.en.md). Limit work to the 25 groups below. Consolidate C12, 13, 20, 21, 22, 26, 27, 41 and 60 directly. The other 16 may use shared abstractions. Keep the remaining 17 groups. Preserve public APIs, SPI, storage, recovery and access control. Implement by group, recount, compile and run failure and protocol tests. Report residual matches without editing formatting to change counts.

- CC-01 **JDBC failure cleanup · C12, C27** Share failure cleanup. Preserve primary and suppressed exceptions and keep successful resources open.
- CC-02 **Snapshot settings · C13, C26** Share context conversion and common validation while retaining native and outbox modes and product rejection rules.
- CC-03 **Existing baselines · C20** Share column and snapshot eligibility while retaining product errors, receipts and export boundaries.
- CC-04 **PG workspace · C21, C22, C24** Consolidate metadata and catalog logic without changing drivers, timeouts, write identity or standalone registration.
- CC-05 **Message positions and empty snapshots · C36, C37, C38, C39, C42, C51** Share position checks, initial snapshots and queue steps. Preserve decoding, partitions, generations, nulls and baseline errors.
- CC-06 **Single-message transactions · C41** Share transaction and event creation while retaining IDs, raw content and field order.
- CC-07 **Message probes · C44, C45, C46, C47** Share probe handling and explicit resource selection. Preserve authentication, network, profile and unknown errors and discovery.
- CC-08 **Message readers · C49, C50, C53** Share start and close delegation. Retain registration before start, protocol cancellation and acknowledgement timing.
- CC-09 **Native and logical sources · C56, C58, C60** Share single-scope checks, fixed baselines and replication shutdown order. Preserve cursor disposal and protocol errors.

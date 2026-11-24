# Acceptance matrix

RM-SDD-002 · v0.1 · ff82b84

| Acceptance | Pass criteria | Current state |
|---|---|---|
| AC-EX-01 | The CLI, import, API, Worker and wizard use explicit formatVersion: 1. Reject superseded task files before writes. Remove legacy-only code and fixtures and preserve independently versioned position, journal and receipt contracts. | DONE |
| AC-EX-02 | Qualify CDB/PDB identity, same-SCN snapshots, committed archived changes, original-position restart and archive loss separately on Oracle 19c, 21c XE and 26ai Free. | DONE |
| AC-EX-03 | Use provisioned destination and receipt users on one PDB. Verify table creation, exact numeric and text semantics, atomic data and receipts, rollback, restart and exact retry. | DONE |
| AC-EX-04 | Verify MPP distribution-key changes, versioned writes, visibility at commit markers, safe duplicate batches and original-store recovery with the native engine and driver. | DONE |
| AC-EX-05 | Qualify snapshot and CDC LSN handoff, cross-table commit order, update images, restart and cleanup-gap refusal separately on SQL Server 2017, 2019, 2022 and 2025. | DONE |
| AC-EX-06 | Qualify schema and table creation, exact mappings, key changes, atomic cross-table writes and receipts, and original-transaction recovery separately on SQL Server 2017, 2019, 2022 and 2025. | DONE |

Oracle 19c 19.3.0.0.0, 21c XE and 26ai Free passed physical archive loss and original-SCN replay. The 19c pipeline ran an isolated Controller and Worker in the existing Docker development container. GBase 8a 9.5.3.28.12 FREE passed with the vendor MPP engine on two data nodes and two primary segments with one replica each. [Evidence](../../verification/first-release-connectors.json)

The SQL Server 2017, 2019, 2022 and 2025 source and destination passed first-release functional qualification. Docker ran the `linux/amd64` engines under emulation on an ARM64 host. [Run evidence by release](../../verification/first-release-connectors.json)

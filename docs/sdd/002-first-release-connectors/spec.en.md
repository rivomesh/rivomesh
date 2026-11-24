# First-release cleanup and connector specification

RM-SDD-002 · v0.1 · ff82b84

Temurin 21 is the runtime. Connectors share the table, transaction and position contracts and maintain destination-specific durable receipts. Candidate digests distinguish native runs, documented models and site qualification.

- **EX-01 · Single first-release task format and cleanup**. The CLI, import, API, Worker and wizard use explicit formatVersion: 1. Reject superseded task files before writes. Remove legacy-only code and fixtures and preserve independently versioned position, journal and receipt contracts.
- **EX-02 · Multi-version Oracle source**. Qualify CDB/PDB identity, same-SCN snapshots, committed archived changes, original-position restart and archive loss separately on Oracle 19c, 21c XE and 26ai Free.
- **EX-03 · Oracle relational destination**. Use provisioned destination and receipt users on one PDB. Verify table creation, exact numeric and text semantics, atomic data and receipts, rollback, restart and exact retry.
- **EX-04 · GBase 8a analytical destination**. Verify MPP distribution-key changes, versioned writes, visibility at commit markers, safe duplicate batches and original-store recovery with the native engine and driver.
- **EX-05 · SQL Server CDC source**. Qualify snapshot and CDC LSN handoff, cross-table commit order, update images, restart and cleanup-gap refusal separately on SQL Server 2017, 2019, 2022 and 2025.
- **EX-06 · SQL Server relational destination**. Qualify schema and table creation, exact mappings, key changes, atomic cross-table writes and receipts, and original-transaction recovery separately on SQL Server 2017, 2019, 2022 and 2025.

[Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md) · [JSON](requirements.json)

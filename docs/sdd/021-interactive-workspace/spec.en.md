# RM-SDD-021 · Interactive data workspace

Draft 0.1. [Full design in Chinese](spec.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

Users should be able to browse a table or run a simple SELECT, edit eligible cells, add and remove rows, preview the exact operations, submit for approval or execute directly and inspect the receipt without losing their working context. All new features are proposals.

- Keep multiple tabs, scoped completion, catalog, grid, pending changes and receipts together. A draft belongs to one tenant, connection revision, database, table and result. Saving opens a review dialog. It never writes by itself.
- Use server-generated table views first. Handwritten SQL requires proven base columns and row identity. Keep joins, aggregates, ambiguous projections and results without dependable keys read-only. Generated, masked, lossy and truncated values cannot be edited. Support NULL, empty values and defaults separately.
- Retain resource checks and existing submit, approve and direct execution grants. Approval alone does not grant arbitrary queries. No self-approval. Only the original submitter executes approved changes. Platform administration alone grants no new business access. Multiple readable databases do not silently expand write permissions.
- Freeze the plan before approval, recheck identity and privileges before commit and expose only authorized details. Conflicts roll back the whole supported SQL batch. An uncertain commit needs reconciliation. A failed refresh after commit must never trigger a second write.
- Share shells, review and receipts across products. Documents, keys, messages and search have their own typed commands. Browsing must not affect business consumers. Never imply transaction guarantees the target cannot provide.

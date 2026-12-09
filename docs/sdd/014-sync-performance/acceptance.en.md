# RM-SDD-014 v0.1 · Synchronization performance and native type fidelity · Acceptance

| ID | Acceptance criteria | State | Evidence |
|---|---|---|---|
| AC-SP-01 | Generic JDBC snapshots write in chunks. Batch failures roll back, and restarting preserves snapshot checkpoints and receipt semantics. | NEW | — |
| AC-SP-02 | Compatible sources and targets may use native type mappings. Existing validation and conversion apply to incompatible schemas, dialects and precision. | NEW | — |
| AC-SP-03 | CDC uses bounded memory acceleration and measures throughput, latency and capacity. Durability precedes source acknowledgement, and crash recovery preserves transaction order and receipts. | NEW | — |

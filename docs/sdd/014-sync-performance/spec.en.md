# RM-SDD-014 v0.1 · Synchronization performance and native type fidelity · Specification

- **SP-01 · P0** Generic JDBC snapshots write in chunks. Batch failures roll back, and restarting preserves snapshot checkpoints and receipt semantics.
- **SP-02 · P1** Compatible sources and targets may use native type mappings. Existing validation and conversion apply to incompatible schemas, dialects and precision.
- **SP-03 · P1** CDC uses bounded memory acceleration and measures throughput, latency and capacity. Durability precedes source acknowledgement, and crash recovery preserves transaction order and receipts.

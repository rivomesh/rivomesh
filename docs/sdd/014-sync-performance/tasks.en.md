# RM-SDD-014 v0.1 · Synchronization performance and native type fidelity · Tasks

- [ ] T-SP-01 Generic JDBC snapshots write in chunks. Batch failures roll back, and restarting preserves snapshot checkpoints and receipt semantics.
- [ ] T-SP-02 Compatible sources and targets may use native type mappings. Existing validation and conversion apply to incompatible schemas, dialects and precision.
- [ ] T-SP-03 CDC uses bounded memory acceleration and measures throughput, latency and capacity. Durability precedes source acknowledgement, and crash recovery preserves transaction order and receipts.

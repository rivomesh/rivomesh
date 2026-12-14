# RM-SDD-015 v0.1 · Implementation plan

First deliver one file resource service and console. Standalone uses private atomic writes. Ratis uses encrypted control records and CAS. Then integrate connection revisions and the editor, and qualify JDBC, HTTP, CDC and takeover by driver and operation. Reuse the existing connection SPI and cover the separate MySQL binlog client.

## Worker acceptance order

- Qualify each source, destination and external journal connection path before accepting a task binding. Keep the CA version pinned to the task revision and resolve that version on the authorized execution node before Worker launch.
- Verify that a running Worker keeps its revision through file rotation, node takeover and reconnect. Export references and keep executor-local paths out of task definitions.
- Apply the same pinned trust roots to both MySQL JDBC and binlog. Qualify peer identity, unrelated CA rejection and reconnect on both paths before enabling task binding.

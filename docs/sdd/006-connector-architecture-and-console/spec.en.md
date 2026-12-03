# Connector architecture and console operations

RM-SDD-006 · v0.1 · `ff900c7`

A browser review of the standalone development container found inconsistent task scope labels, missing destination-level recovery guidance, and scattered connection and maintenance entry points. Improve the common workflows, then prove module and durable protocol boundaries with an independent connector.

Preserve data-flow positions and receipt identities. Share eligibility across previews, displayed actions and execution authorization. Preserve native database and broker guarantees.

[Design](design.en.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

| Requirement | Priority and state | Title | Acceptance |
|---|---|---|---|
| PE-01 | P0 / DONE | Task action state, scope and recovery guidance | Show action scope for standalone and Ratis. Offer appropriate start, stop, pause and resume controls for running, stopped, paused and failed tasks. Keep recovery history and explain skip availability per destination. |
| PE-02 | P0 / DONE | Connection-first task creation and changes | Use saved connections for scope, synchronization mode, mapping and permission preview. Make configuration, export and destination addition discoverable on task details. Show actionable blockers and applicable profiles. |
| PE-03 | P0 / DONE | Connector capabilities and durable protocol boundaries | Define contracts for sources, destinations, journals, conversion and runtime operations. Keep task YAML at V1. Version events, positions, receipts and the SPI independently with identity and compatibility rules. Share the conversion plan between preview and apply. |
| PE-04 | P1 / DONE | Independent PostgreSQL module and contract tests | Assemble an independent PostgreSQL connector with both roles. Verify native MySQL to PostgreSQL and PostgreSQL to Kafka recovery on original checkpoints. Cover atomic append, subscription isolation and stale writer fencing in the H2 contract. |
| PE-05 | P1 / DONE | JVM metrics and lifecycle for all three roles | Collect JVM and process metrics separately for Controller, Agent and Worker. Query start attempts, readiness, exits and restarts by node and task. Avoid counting takeover twice and show when samples are missing or stale. |
| PE-06 | P1 / DONE | Page review, capability guidance and operation discovery | Review all entry points on standalone and Ratis with three account roles. Cover tasks, connections, nodes, capabilities, query, accounts, audit, recovery and help in both languages, light and dark themes, narrow layouts, keyboard navigation and reduced motion. |
| PE-07 | P1 / DONE | Runtime directory migration and distribution verification | Centralize artifact paths and move to runtime. Verify Maven, Docker, Linux, Helm, plain Kubernetes, tests and manuals. Start an existing task and verify its original checkpoint. |
| PE-08 | P1 / DONE | Console acceptance for existing advanced operations | Expose approved routing, destination adoption and recovery operations. Verify preflight, approval, post-restart receipts and scoped documentation per version, role and deployment. |
| PE-09 | P0 / DONE | Connector extension baseline and inventory | Reconcile products, profiles, roles and verification evidence. Record the source tree, artifact digest and the comparison procedure for configuration fingerprints, native positions, journals and destination receipts. |
| PE-10 | P0 / DONE | Message destination contract and built-in migration | Discover built-in and external message destinations in one registry. Verify migration and restart with the original V1 configuration, H2 journal and native NATS JetStream receipts, then freeze the accepted core tree and JAR. |
| PE-11 | P0 / DONE | External message destination acceptance | Use the identical core JAR with and without an external Provider. Verify a new product, custom fields, a same-origin logo, CLI preflight, managed bindings, an independent worker, restart recovery and missing dependencies. The runtime path is identical between the frozen core and external integration trees. |
| PE-12 | P0 / PARTIAL | Transactional JDBC destination extension | Use a shared transactional JDBC writer with built-in PostgreSQL and an independent compatible profile. Verify module-owned configuration, read-only catalogs, physical identity and type mapping. Resume an existing task across core artifacts with the same fingerprint, journal and receipts. Verify CLI, console binding and worker restart on the same core with the external profile and no runtime diff. |
| PE-13 | P0 / PARTIAL | Message source capture and acknowledgment contract | Load the migrated NATS JetStream source module through ServiceLoader. Acknowledge only after the transaction and native position become durable. Replace the previous worker with the new core on the original journal, consumer and destination. Exercise redelivery, retention loss and saved source connections. |

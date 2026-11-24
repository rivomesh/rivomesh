# Synchronization tasks, operations and routing

RM-SDD-004 · v0.1 · Baseline commit `ff82b84`

This baseline covers first-release task configuration, failure recovery, import and export, lifecycle, synchronization modes, metadata browsing and routing. Connector qualifications follow the [connector baseline](../002-first-release-connectors/spec.en.md) and cluster operations follow the [Ratis baseline](../003-ratis-control/spec.en.md).

## Decisions

- Task files use `formatVersion: 1`. New installations use version-neutral names for receipts and journals. Rebuild or migration of pre-release data has its own acceptance checks.
- Database sinks retain a target-side management schema or database for final receipts. Transactional sinks commit business writes and receipts together. Ratis can store control-plane state.
- Select snapshot and CDC modes per sink. New messaging sinks default to CDC-only. New transactional and analytical data stores default to snapshot followed by CDC. Existing tasks keep their applied modes and positions.
- Use isolated namespaces with an analytical query or a dedicated writer to consolidate shards. The first-release scope for this item is the guide.

## Requirements and acceptance criteria

| ID | Priority and status | Title | Criteria |
| --- | --- | --- | --- |
| UX-01 | P0 / DONE | First-release terminology and manuals | Use task configuration V1 consistently in both console languages and current manuals. Remove old version wording from the wizard and errors, and verify example links and import format. |
| UX-02 | P0 / PARTIAL | Version-neutral persisted object names | Give newly created receipts, journals and other persisted objects version-neutral names. Explicitly rebuild or migrate pre-release data and verify checkpoint recovery and state format transitions. |
| UX-03 | P0 / DONE | Source and sink compatibility matrix | List all connectors by direction, tested engine version, compatibility mode, driver and topology in both languages. Link native, simulated and outstanding coverage separately. |
| UX-04 | P0 / DONE | Local development, deployment and logging | Document JDK 21, local startup, manual Linux, Docker, Helm and plain Kubernetes in both languages. Trace common faults through controller and worker logs, rotation and permissions. |
| UX-05 | P0 / DONE | Synchronization events and task and sink status | Show desired and observed state, execution node, capture and acknowledgment positions, backlog, recent progress and blocking reason. Filter synchronization events by task, sink, phase and time and display observation timestamps. |
| UX-06 | P0 / DONE | Transaction skip and repair guidance | Show authorized users eligibility and blocking reasons per sink. Keep pause, fencing, evidence, confirmation and permission checks and link gaps, data repair, verification and resume. |
| UX-07 | P0 / DONE | Receipt namespaces and advanced options | Keep receipt schemas or databases on database sinks. Label the setting by product and explain its role and privileges. Document available uniqueness policies, index preflight and other hidden defaults. |
| UX-08 | P0 / DONE | Console and long dialog interactions | Review every page against the project design language. Keep dialog titles, close controls and footer actions visible and verify scrolling, narrow screens, keyboard navigation, restored focus and operation states. |
| UX-09 | P0 / DONE | Task configuration export | Let authorized users export reimportable V1 YAML from task details. Use environment references for credentials. Exclude raw secrets, internal secret references and runtime positions. Verify cross-endpoint authorization and round-trip import. |
| UX-10 | P0 / DONE | Task editing, archival, restoration and deletion | Expose editing, archival and restoration from task pages. Preserve revisions, ownership, audit and checkpoints. Require explicit authorization and confirmation for deletion, with separate cleanup of external data and business objects. |
| UX-11 | P1 / NEW | Per-sink synchronization mode and start position | Support snapshot-only, CDC-only and snapshot followed by CDC. Default new messaging sinks to CDC-only and data stores to snapshot plus CDC. Verify transaction boundaries, retention, restart, source failover and isolation from existing subscriptions. |
| UX-12 | P1 / NEW | Read-only source and sink schema browser | Browse actual catalogs, schemas, tables, columns, constraints and indexes. Distinguish planned and installed structures with pagination, refresh, observation time and execution-node authorization. |
| UX-13 | P1 / DONE | Data flow visualization driven by progress | Visualize capture, journal and per-sink progress, catch-up, pause, retries and blockage. Distinguish database commits, broker acknowledgments and analytical visibility. Respect reduced-motion settings. |
| UX-14 | P2 / PARTIAL | Table routes and cross-database mappings | Configure and preview table renaming, cross-schema and cross-database mappings. Verify route consistency across snapshots and CDC, ownership, collision detection, supported DDL and restart. |
| UX-15 | P2 / NEW | Row-based table and database sharding | Route with deterministic shard rules and test key changes, partial commits, replay, identity conflicts and the boundaries for keyless tables. |
| UX-16 | P2 / DONE | Analytical shard consolidation guide | Document writer ownership conflicts and give a consolidation example using isolated shard namespaces. Explain identity collisions, types, visibility and a single writer for a physical aggregate. |

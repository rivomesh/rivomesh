# Implementation plan

RM-SDD-004 · v0.1 · [Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

## First delivery: configuration, documentation and console

1. Inventory current console copy, examples and persisted identities. Fix terminology, then map owners, references, backup and recovery for each `rivomesh_v3` and `rm3_*` object before naming changes. Keep the existing Ratis stability candidate and volumes available for its validation and use an isolated environment for the naming checks.
2. Align compatibility, deployment and logging guides. Document product-specific options and privileges. Keep target-side receipt namespaces.
3. Standardize the console layout and status model. Show desired and worker state, phase, receipt checkpoint, observation time, gaps and the blocking reason. Reuse task-authorized diagnostics.
4. Connect skip and repair guidance to the existing APIs. Add portable configuration export, then enforce revision, ownership and audit guarantees for archival, restoration and deletion. Verify standalone and Ratis entry points.

## Second delivery: sink modes and observability

1. Persist each subscription mode and starting position. Resolve that position at first activation and check retention, transaction boundaries and historical schemas. Complete snapshot-only subscriptions after the last chunk acknowledgment.
2. Validate target addition, restart, source failover and target recovery. Track each historical target's retention needs.
3. Browse bounded metadata through configured connections on an authorized execution node. Verify pagination, observation time, timeouts, minimum grants and cache invalidation.
4. Drive flow animation with observed capture, journal and sink positions. Verify the different acknowledgment contracts for messaging, transaction and analytical sinks.

## Third delivery: routing and shard consolidation

1. Implement table renames, schema routes and connection mappings. Use the same persisted route in snapshots and CDC. Verify writer ownership, DDL, historical schemas and existing receipts.
2. Add deterministic row sharding. Verify key changes across shards, retries, intermediate states after failure and limits on keyless tables. Separate connections acknowledge using their own receipts.
3. Publish the shard consolidation guide independently. Built-in physical consolidation remains a possible follow-up.

Update bilingual [acceptance](acceptance.en.md) and task lists together. Mark a task complete after its dependencies and reproducible checks pass.

## Persisted object naming scope

| Existing identifier | Used by | Required checks |
| --- | --- | --- |
| `rivomesh_v3` | Default JDBC journal and receipt namespaces, analytical databases, YAML and wizard | Treat journal and receipt namespaces independently. Check case folding, privileges and database naming rules. |
| `rm3_job`, `rm3_log`, `rm3_snapshot*` and related names | Embedded and external JDBC journals | Check the source position, epoch, snapshot chunks, acknowledgments, gaps, pending recovery and writer ownership. |
| `rm3_sink_*`, `_rivomesh_owner_v3` | JDBC receipts and business namespace ownership | Stop the old writer, verify the original checkpoint and keep the new candidate from creating empty receipts beside the original ones. |
| `rm3_ch_*`, `rm3_doris_*`, `rm3_hive_*` | Analytical materialization and physical objects | Check business views, original acknowledgments and data visibility. Compare materialized history again after recovery. |

New deployments create objects with version-neutral names. Preserving existing development state requires an isolated check of offline backup, renaming and checkpoint recovery. Rebuild only from fixtures approved for recreation. Test the new candidate with old objects present and new objects missing to prevent empty-state initialization over existing business data. Verify internal journal formats through their own state transitions.

The target `metadataSchema` is part of the task fingerprint. Record the management namespace each old deployment actually uses in the offline migration plan and handle namespace and physical table renames separately. Check local journals, transactional SQL receipts, analytical read views and the archive manifest in the Ratis data group. Compare task fingerprints, journal generations, capture positions, every destination acknowledgment and any unfinished recovery plans before committing the cutover.

## Task archival, restoration and deletion

- Archive a stopped task after its Worker exits and pending operations finish. Record the actor and expected revision and retain the configuration, journal, receipts and destination ownership. Archival disables manual and automatic startup.
- Restoration keeps the task identity and returns the task to the stopped state. The next start checks connections, journal identity and fencing. Show the archive time, actor and configuration version.
- Deleting an archived task requires an administrator to confirm its ID. Commit a lifecycle record that protects the ID from reuse and unintended attachment to its old journal. Cleanup of business tables, topics and external journals follows a separate operation.
- Verify revision conflicts, request retries, permission changes, restarts, offline owners and checkpoint recovery through standalone and multiple Ratis entry points. Other tasks continue to see a conflict until destination ownership is released successfully.

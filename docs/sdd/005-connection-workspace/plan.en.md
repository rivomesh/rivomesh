# Rollout order for the connection workspace and outstanding work

| Order | Tasks | Delivery gate |
| --- | --- | --- |
| Complete | RT-09 | Independently qualify one continuous fault-injection hour on one host and archive the capacity data. See RT-12 for automatic takeover. The operator qualifies longer runs and independent physical failure domains. |
| 1 | CW-01, CW-02, CW-03 | Publish topology guidance and make error causes, logs, credential editing and sign-in settings discoverable. Existing tasks continue to use their current configuration entries. |
| 2 | CW-04, CW-05 and UX-02 | Establish connections, revisions and credential references. Compare existing tasks' native namespaces, source checkpoints and delivery receipts before and after conversion. Qualify remaining physical-object migrations per engine under UX-02. |
| 3 | CW-06, CW-07 and UX-11 | Select objects from a connection and preview real mappings and permissions. Prioritize isolated origins, retention and receipts when adding a destination to an existing flow. Qualify each remaining database and analytical baseline separately. Test multi-writer history and explicit-position failover as independent scenarios. |
| 4 | UX-14 | Use the same preview to verify routing across target products. Qualify cross-store and existing-shard cutovers with native receipts, failure recovery and rollback. |
| 5 | CW-08, CW-09, CW-10, CW-11 | Deliver 30-day metrics, the console design and controls review, and bounded read-only SQL. Qualify the ADB Free catalog, target write and source CDC profiles separately. |

## Connection and data-flow responsibilities

- A connection owns a stable ID, product, logical identity, endpoints, revision, credential references and access scope. Store definitions in the embedded control store or Ratis. Build Worker configuration from the approved revision. Check affected flows and executors before credential rotation, and revalidate native identity when changing addresses. Export portable configuration and external credential references.
- A data flow uses one source and one or more destinations. It owns data selection, transformations, routing, synchronization mode and origin, subscription IDs and receipts. Preserve the original configuration, source identity, journal generation and receipts when converting existing flows. Verify repeatable migration by interrupting a flow with real data.
- Report executor, observation time, scope and connection revision for probes and permission checks. Give catalog, row preview, SQL and writes separate permissions. Use runtime type and event projection for previews. The operator explicitly requests tests that perform real writes.
- Keep samples and monthly rollups in a metrics store. Ratis control keeps management definitions and operation receipts. Verify resets, missing samples, executor moves and cleanup against delivery.
- Expose routine operations in the console. The deployment manuals link system-level bootstrap steps to specific Linux, Docker, Helm and native configurations. Track the origin and redistribution terms of each product icon.

## Connection roles and separate Gauss products

1. **CW-04 connection forms.** Each product supports multiple saved connections. On each connection, record the common endpoint and database identity. Enable source, destination or both. Roles may share credentials or reference distinct least-privilege accounts. Validate fields for enabled roles.
2. **CW-04 product profiles.** Give openGauss and distributed GaussDB separate identities, driver or protocol profiles, capability statuses and native identity checks. Share verified protocol code where appropriate. Check distribution keys, UNIQUE constraints and global index handling explicitly against the distributed product profile.
3. **CW-05 bindings and migration.** Record connection ID, role and revision for new bindings. Preserve existing combined Gauss target behavior until the native engine is confirmed and the correct product is selected. Verify configuration migration, restart recovery and receipt continuity. Keep database and table selection, starting positions, routes and subscription identity in the data flow.
4. **CW-07 independent checks.** Check MySQL binlog and GTID, PostgreSQL logical replication, SQL Server CDC and Oracle LogMiner settings and permissions as applicable. Oracle root and PDB can use independent credentials. On destinations, check business and management schemas, DDL, writes and receipts. Report each result with the executor, observation time and remedy. The operator explicitly requests tests that perform real writes.

The [compatibility matrix](../../en/compatibility.md) lists source and target versions, capabilities and qualification levels. Update it alongside the acceptance evidence when a product profile is qualified.

Track work in the [task list](tasks.en.md) and record links to existing requirements in [requirements.json](requirements.json). Existing requirements keep their established acceptance criteria.

## Closing order for open tasks

T-CW-07 is complete with native openGauss evidence and a Huawei documentation model for distributed GaussDB previews, grants and recovery limits. Commercial write admission requires the installed CN/DN topology.

| Order | Task | Difficulty and dependencies |
| --- | --- | --- |
| 1 | T-UX-11 · Per-destination mode and starting position | High. T-UX-02 is complete, and the explicit historical start in a single-primary MySQL group is qualified. Finish existing-table incremental baselines, then destination and journal admission for append. |
| 2 | T-UX-14 · Table routing and cross-database mapping | Very high. Closure requires T-UX-11. Huawei Developer Edition routing is qualified. Cross-store cluster cutover and existing shard changes require decision recovery, data verification and write exclusion. |

T-UX-02 qualified version-neutral names and legacy layout handling. The commercial distributed GaussDB portion uses Huawei's documentation model. Site writes and migration still require the installed CN/DN topology. [Acceptance](../004-task-operations-and-routing/acceptance.en.md)

T-RT-09 passed one continuous hour of single-host fault injection. It is independent of the remaining tasks. [Acceptance record](../003-ratis-control/acceptance.en.md#independent-one-hour-rt-09-qualification)

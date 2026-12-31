# RM-SDD-026 · Implementation plan

[Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md) · [中文](plan.md)

Baseline f4b7f09e. Add an optional collapsed section inside table routing. When disabled, omit the configuration, keep the current wizard, wire format, fingerprints, receipts and checkpoints, and skip row evaluation. Retain collision refusal, PostgreSQL native hash partitions and cross-database floor modulo. Changes to active plans require cutover.

## 01–10 · Contracts and compiler

Freeze source ID, database, namespace and physical table after preview. Derive topology from inputs and layout. Combine NONE, UNION_ALL (snapshot), KEYED_MERGE (current state) or CHANGELOG with SINGLE, SHARDED or NATIVE_PARTITION. Align fields strictly by default. Union requires explicit nulls or deterministic defaults. Explicit mappings must preserve fidelity. Compile ordered typed fields once. Register trusted pure providers by type and version with parameter schemas, golden vectors and preview descriptions. No user scripts.

MODULO uses nonnegative integer residues. HASH_MOD version 1 uses SHA256_U64_BE_V1. For each field frame the type name and canonical value separately with four-byte big-endian lengths. Use strict UTF-8 without folding, raw bytes for binary, normalized booleans and exact numbers without trailing zeros. Reduce the first eight digest bytes as unsigned big-endian. Reject floating point, undefined types and missing fields. Null requires an explicit route. Empty strings are values.

RANGE uses explicit inclusion and omitted unbounded ends, unsigned UTF-8 ordering for text and no overlaps or empty intervals. LIST rejects canonical duplicates. A miss needs a fallback or another FIRST_MATCH branch. TIME_WINDOW uses explicit zones and half-open calendar windows. Reject ambiguous or nonexistent civil times. Absolute timestamps require offsets. Adapters must resolve offsetless timestamp semantics. PIPELINE builds an ordered path. FIRST_MATCH uses unique ascending priorities and propagates errors. Bind paths to validated physical objects. Pin inputs, mapping, field types, rules, zone data, algorithms and layout. Reuse the immutable revision across preview, capture, failover and replay. Block on drift.

## 11–15 · Delivery

Share the plan across snapshot and fanout. Use old and new images for moves and key changes. Never infer previous values from live reads. Check source images, target operations, constraints, existing objects and DDL through capabilities. Adapters own naming, partitioning and writes. Use local transactions where supported. Cross-database commits are independently visible. Bind child receipts to input, generation, transaction, ordinal, operation, plan and destination. Advance the journal after all children, preserving empty transactions.

## 16–19 · Merge

Use independent source boundaries, backlogs and positions under one group owner and fenced writer. Pause all on input failure. Preserve per-source order only. Qualify original keys with source and table by default. Reject global business key collisions unless priority, version or event time is selected. Break ties with stable source identity and position. Retain candidates and tombstones for deletion fallback. Never truncate unrelated inputs. Expose provenance columns explicitly. Durable identity lookup is P1.

For example, combine orders_00 through orders_63 into ods_orders and optionally repartition by month and tenant. Publish immutable files under one manifest and read the actual rows. Start with PostgreSQL snapshots for Parquet. CSV and Parquet remain snapshot only. No new lakehouse engines or messaging changes.

## 20–24 · Delivery gates

Validate history and boundaries before discovery or resharding. Reuse cutover tools. Share compilation between YAML and UI. Preview members, mappings, conflicts, sample skew, destinations and restrictions. Retain incompatible drafts while blocking submission. Record evidence by connector, role and mode. P0 assumes frozen inputs, static layouts and sufficient images. Follow requirements.json dependencies, including 18 before 17. Unit checks do not close the live gate in 24.

## First batch interface

The [example](plan.md#第一批接口与配置示例) is compiler input, separate from the task file until RT-22. Each frozen window uses a representative typed value. In the example both January paths need physical bindings. An unsharded plan uses the empty path. Standalone previews may omit the window list.

Register RuleCompiler.Provider with a type, version, parameter class and binding function. Bind fields through Context.field and children through Context.bind. A Rule evaluates rows and enumerates possible static paths. Preserve old versions for restore. RoutingPlan.Spec includes the revision, dataset, mapping and identity digest, and physical bindings. Adapters supply resolved storage identity and naming restrictions. Restore rechecks the saved reference against the full spec, logical schema and scopes. The delivery phase owns persistence alongside progress.

## Configuration and limits

Expand advanced sharding and merge under table routing and enable it explicitly. This task fragment assumes source ID source, database sales and destination fast mapping sales to ods. Enter one database.table per line or use selected tables. The 64 synthetic preview samples do not measure production skew. Leave the section disabled for legacy routing.

```yaml
sourceTables:
  sales: [orders_00, orders_01]
datasetRouting:
  revision: 1
  dataset:
    id: orders
    inputs:
      - {sourceId: source, database: sales, namespace: "", table: orders_00}
      - {sourceId: source, database: sales, namespace: "", table: orders_01}
    merge: KEYED_MERGE
    distribution: SHARDED
    rule:
      type: MODULO
      version: 1
      parameters: {field: tenant, buckets: 2}
  alignment: STRICT
  conflict: SOURCE
  identityIndex: false
  bindings:
    - path: ["0"]
      location: {targetId: fast, namespace: ods, object: orders_0}
    - path: ["1"]
      location: {targetId: fast, namespace: ods, object: orders_1}
```

- MODULO uses one integer field. HASH_MOD takes e.g. `{fields: [tenant, id], buckets: 2}`. The form supports ranges, lists, daily through yearly windows with an explicit field type and zone, pipelines and first-match rules. Generate single-target names with {dataset}, {path} or levels such as {1} and {2}. The preview lists up to 16 entries per side. Use the custom layout for hourly windows or multiple destinations. JSON parameters remain available. The connection selects the database. Keep native partitions on the existing table route. A merged Parquet snapshot uses SINGLE, one empty path and UNION_ALL.
- SOURCE qualifies keys by origin. Global policies REJECT, PRIORITY (input order), VERSION and EVENT_TIME use a durable index. The last two require decisionField. DDL, TRUNCATE, adoption and unsupported capture paths are blocked.
- Select base tables from the primary catalog using * or ? on the current page or candidate list. Only concrete names are frozen. Optional independent MySQL instances share the same database and table names. Pin each SOURCE role and revision, enforce tenant scope, and reject duplicate endpoints and inline readers at creation. Hosts can alternatively supply same-product readers via PipelineEngine.forDataset. DatasetDiscovery.preview proposes a frozen revision from a single-source catalog. Confirm sourceTables and backfill an independent destination.
- DatasetCutover.publish requires two paused, drained, unleased jobs at the same capture position with external writes frozen. Validate shard placement and retained content up to one million rows per revision. Only SOURCE may append inputs with complete receipts. The host atomically replaces its binding conditional on the prior fingerprint. Keep the old version on failure.
- `dataset-status config.yml` reports source backlog (at most 1000 pending events broken down by source), rule version and JDBC snapshot receipts. snapshotDifference applies to complete source-qualified snapshots only. Do not use legacy row repair for these plans.

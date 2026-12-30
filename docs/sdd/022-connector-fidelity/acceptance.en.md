# RM-SDD-022 · Frozen acceptance v0.1

[Specification](spec.en.md) · [Tasks](tasks.en.md) · [Cases](baseline.json) · [中文](acceptance.md)

## Scope

1. Each AC, its deliverables and boundary cases, its owned baseline.json rows and the common cases below define acceptance. Background reviews, examples, future versions and new products add no requirements. Test each listed direction and its existing routes in supported modes. Only FD-06 and FD-20 add cross-product directions. No Cartesian product.
2. Use the [build record](../021-interactive-workspace/review-cf4cb0ec/README.md) and [product review](../021-interactive-workspace/fidelity-review-20261229.md) to locate fixtures. Pin one existing supported version and topology per path in the evidence manifest before testing, except explicitly required modes. Do not switch to avoid failures. Missing instances are BLOCKED without adding deployment work.
3. Samples are positive type or semantic checks. Challenges are failure or boundary checks. Read back valid inputs natively. Reject incompatible input before writes or stop safely on drift. Padded keys must match. Narrowing must fail. A safe refusal of a required positive case still leaves that case open. Do not silently require another engine.
4. Owners designate accountability. Inventory does not prove endpoint compatibility. Share runs when applicable and report each path. Reserved domains use only the listed pairs. FD-01 closes inventory alone with the captured baseline and review.

## Common checks

|ID|Scope|Action and assertion|
|---|---|---|
|C1|Snapshot|Read boundary, ordinary and permitted null values. For SQL, use new and empty existing tables. Compare native definitions, constraints, values and identity independently. Read back complete files.|
|C2|Incremental|Test declared inserts, updates and deletes, reject undeclared operations without adding engines, and roll back where supported. Verify images, keys, order and results. Test one boundary write during handoff or isolation for quiescent modes. Incremental-only needs no snapshot.|
|C3|Restartable paths|Stop after durable append and after target commit before receipt. Resume twice from the original journal. Match completeness, duplicate contract, identities, cursors, receipts, expiry and transactions. Refuse invalid positions.|
|C4|Messages instead of C1/C2|Independent producer and consumer compare raw keys, values, headers, time, protocol samples and declared order. Interrupt before acknowledgement and verify redelivery.|
|C5|Workspace and control|Test specified entry points, edits and refusals. Preview cannot write or acknowledge. Keep browser assertions and server results.|
|C6|Foundation and release|Run listed counterexamples, compatibility and ownership checks. Extend with a test provider without core edits. Audit frozen evidence without adding cases.|

## Status and evidence

Keep development NEW, PARTIAL and DONE separate from compatibility, live and release verdicts. Check off only after dependencies are DONE and deliverables, tests and evidence exist. Local isolated compatibility can close implemented development work unless a real instance is explicitly required. Simulations cannot confer VERIFIED. FD-30 requires complete frozen release evidence. Missing instances do not block independent work.

Record task and case IDs, route, object, version and topology, build and plan digests, driver, command, input, expected and actual results, independent readback and report path. Use synthetic data without secrets. Record PASS, FAIL, BLOCKED or justified N/A per case. Missing results cannot pass. Never pool evidence across builds for current qualification. Record further gaps separately.

<!-- FD-INDEX -->
|ID|Fixed acceptance|State|Evidence|
|---|---|---|---|
| AC-FD-01 | Pin 47 role pairs, 105 routes, workspace declarations, aliases and five reserved domains to a build digest. Link each pair to its gaps and owner task. | DONE | [baseline.json](baseline.json) |
| AC-FD-02 | Round-trip nested shape, precision, encoding, stable identity and unknown parameters through provider extensions. Legacy providers default to unknown. | DONE | [C6](contract-tests.md) |
| AC-FD-03 | Report grades and reasons per field, stage and dimension. Cover identical values with different types, inapplicable stages, unknowns and a tested lossy conversion. | DONE | [C6](contract-tests.md) |
| AC-FD-04 | Default same-product pairs to strict. Intersect stages per sink. Reject snapshot-only decoding for CDC, unsupported deletes or TRUNCATE, collation collisions and unknown types. Preflight writes nothing. Drift cannot advance past failure. | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-05 | Resume legacy configs, journals and receipts in place. Pin new plan versions, replay exact bytes, nulls and transactions after failure, and reject incompatible plans or positions. | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-06 | Check numeric, NVARCHAR2, CLOB, BYTEA, JSONB, arrays and time zones across centralized, CN and DN paths. Test strict same-product and conditional lossless PostgreSQL writes, including before images and delete keys. | DONE | [C1–C3](sql-tests.md) |
| AC-FD-07 | Regress legacy integer and scalar-v2 profiles. Test UUID, domains, enums, array bounds, unusual scales, JSON versus JSONB, time and generated columns. Block unknown extensions. | DONE | [C1–C3](sql-tests.md) |
| AC-FD-08 | Regress scalar-v1 and test unsigned limits, padded binary keys, BIT, ENUM, SET, charset, collation, temporal precision and keyless replay limits. | DONE | [C1–C3](route-tests.md) |
| AC-FD-09 | Check MariaDB, Percona, PolarDB, OceanBase and TiDB individually for snapshots, each log or outbox route and same-product writes. Check re-encoding and version differences. Require PolarDB evidence for PolarDB. | DONE | [C1–C3](mysql-variant-tests.md) |
| AC-FD-10 | Check openGauss, KingbaseES and GBase 8c separately for dialect modes, empty strings, slots, decoder type sets and native readback. | DONE | [C1–C3](sql-tests.md) |
| AC-FD-11 | Cover Oracle NUMBER, DATE and LOBs, SQL Server seventh fractional digit and GUID, Db2 nullable variable rows, DECFLOAT and rollback. Reject incremental-only readers for snapshot handoff. | DONE | [C1–C3](sql-tests.md) |
| AC-FD-12 | Check numeric, text, temporal, LOB and vendor-specific types for DM, GBase 8s, Oscar, HANA and H2. Record data and journal roles separately. | DONE | [C1–C3](sql-tests.md) |
| AC-FD-13 | For all seven products check complex columns, nulls, partitioning, distribution, aggregation and deduplication. Query after merges and reject row loss or implicit aggregation in strict mode. | DONE | [C1–C3](analytics-tests.md) |
| AC-FD-14 | Use BSON readback for IDs, numeric widths, Decimal128, binary subtypes, absent versus null fields, order, nesting, indexes, transactions and token recovery. | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-15 | Cover raw keys and values, mixed types, logical databases, expiry, rename, Hash, List, Set, ZSet, Stream and module limits. Restarts cannot extend TTL or resurrect keys. | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-16 | Test binary keys, families, qualifiers, timestamps, versions, delete scopes and region changes per version. A projected table cannot qualify as an original table. | DONE | [C1–C3](route-tests.md) |
| AC-FD-17 | Preserve ordered duplicate typed headers, binary keys and payloads, empty versus tombstone values, schema, time and ordering scope. Distinguish source ID, cursor, destination ID and receipt. | DONE | [C6](contract-tests.md) |
| AC-FD-18 | Use independent consumers for bytes, partitions, duplicate headers, schema, time, batches and redelivery. Block mismatched partitions or unrecoverable properties in strict mode. | DONE | [C4](route-tests.md) |
| AC-FD-19 | Test payloads, properties, routing, expiry, acknowledgement and redelivery per protocol with ordinary clients and supported group or broadcast consumption without a platform SDK. | DONE | [C4](broker-tests.md) |
| AC-FD-20 | Test Kafka and Pulsar in both directions, database publication and message ingestion. Rebind schema IDs and disclose header, order or time mismatches before delivery. | DONE | [C4](route-tests.md) |
| AC-FD-21 | Read native vertices, labels, direction, rank, parallel edges, loops and dependent deletes in AGE and NebulaGraph. Reject vertex-only projections for graph scope. | DONE | [C1–C3](route-tests.md) |
| AC-FD-22 | Verify Elasticsearch and OpenSearch documents, IDs, routing, mappings, analyzers, aliases and query behavior separately. Block implicit keyword-to-text changes. | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-23 | Check Qdrant IDs, vector names, dense and sparse representations, precision, dimensions, distance and payload. Report neighbor tolerance separately from exact values. | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-24 | Test CSV BOM, quoting, newlines, leading zeros and nulls, Parquet physical and logical types, nesting, time units and atomic publication. Distinguish bytes from records. | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-25 | Test extension contracts with nanosecond collisions, API retry, absent SaaS fields, device quality codes and metric resets. Publish no product without a provider. | DONE | [C6](contract-tests.md) |
| AC-FD-26 | Round-trip typed previews and conditional edits. Cover large numbers, bytes, truncation, masking, export and stale approvals. Reject revoked access and overwrites from incomplete previews. | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-27 | Verify hierarchy, lookup, metric units, non-consuming browsing, controlled publication and offset operations per protocol. Distinguish denied, unavailable and zero. | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-28 | Both UI languages, API, CLI and worker agree on per-target plan digest, field risk, denial and remedy. Existing tasks remain unchanged. | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-29 | Separate support, fidelity, historical evidence and current build. Added types preserve qualified scopes. Mismatched versions or digests cannot raise current grades. | DONE | [C5/C6](planning-tests.md) |
| AC-FD-30 | Produce positive, negative, recovery, independent readback and upgrade or rollback evidence per route on one candidate. Missing coverage, real instances or invalid archives block affected release scopes. | DONE | [C6 · Development and release gaps](release-tests.md) |

# RM-SDD-022 v0.1 · Native types and data semantics across connectors

2026-12-29 · Implementation baseline · [中文](spec.md) · [Handoff](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md) · [Requirements](requirements.json)

**New same-product tasks default to STRICT_NATIVE. Preserve business values, native types, structure and required behavior exactly within the contracted scope or block.** Never silently substitute string conversion, event envelopes, another capture path or weaker delivery. This is a requirement. Acceptance records determine actual coverage.

## Scope

1. Use canonical product identity and resource shape. RabbitMQ queue ingress and egress IDs are aliases. Redis keys and Streams, RabbitMQ queues and streams, and MySQL and MariaDB remain distinct. Re-evaluate versions, dialects and topologies. Evidence does not transfer across products.
2. Declare selected resources and contracts. Same-product copies include data, native definitions, observable structure and behavior. For tables include keys, unique and foreign constraints, indexes, precision, charset, collation, defaults, generated values, sequences, comments and relevant partition semantics. Block if required structures cannot be recreated. A reduced projection or weaker policy requires explicit selection, disclosed omissions and no whole-object claim.
3. Physical addresses, internal transaction numbers, LSNs, SCNs, broker offsets and target internal versions can change. Retain source identity, order scope, cursor and traceable destination correspondence. Block when a business key or required identity cannot be preserved. Physical layouts may differ. Never automatically copy privileges, credentials, side-effect scripts or device commands.
4. The [inventory](baseline.json) and [product review](../021-interactive-workspace/fidelity-review-20261229.md) define 47 pairs across relational, analytical, NoSQL, messaging, graph, search, vector and lakehouse or file products. Time series, APIs and networks, SaaS, industrial IoT and observability get extension contracts only. Test H2 journaling independently. Reject unsupported paths. Positive tests must actually transfer data.

## Admission

|Policy|Rule|
|---|---|
|STRICT_NATIVE|Require EXACT for every required dimension. Resolve conditions to proven and pinned EXACT or reject. Confirmation cannot override strict checks.|
|AUTO|Select STRICT_NATIVE for same-product tasks. For other pairs prefer proven lossless paths. Stop and offer choices if none qualify.|
|LOSSLESS|Permit reversible representations with inverse conversion and equality proof.|
|COMPATIBLE / CUSTOM|Require explicit authorized choice and confirmation of specific differences bound to a plan digest. Never waive identity collisions, wrong deletes, broken transactions or cursor loss.|
|LEGACY|Existing tasks without the new setting retain their original profiles, fingerprints, checkpoints and receipts. Migration is separate.|

- Grade each destination, object, field, stage and dimension as EXACT, LOSSLESS, CONDITIONAL, LOSSY, UNSUPPORTED, UNKNOWN or NOT_APPLICABLE. Missing metadata or unverifiable behavior is UNKNOWN. Explain exclusions. Intersect mandatory checks. Workspace features cannot gate independent replication.
- Grade value, type, structure, metadata, identity, encoding, precision, time, ordering, transaction, delivery, lifecycle and query behavior separately. Specify ordering unit, replay, acknowledgement and deduplication window. Idempotent final state does not prove one delivery.
- Combined mode requires snapshot read, handoff, decoding, journal round trip, transformation, creation or existing schema check, binding and native readback. For incremental-only, snapshot-only and message flows check the applicable stages. Check source deletes and TRUNCATE against the sink. Never discard unsupported events. Replan on DDL drift.
- Preflight cannot mutate business data, resources, consumer positions or checkpoints. A mandatory failure at any sink prevents activation of the plan. Before start recheck the plan and resource identities. Stop affected processing at unknown types, recreated objects or incompatible drift. Retain replay data and safe positions. Keep durable source acknowledgement separate from target receipts. Do not acknowledge beyond a failed target event.
- Report source route, destination, path, actual and proposed definitions, risk, evidence and remedy. Separate grades from verification, historical evidence, current builds and observed activity. A verified replication route alone cannot qualify type fidelity.

## Requirements and acceptance index

<!-- FD-INDEX -->
|ID|Priority / state|Title|Fixed acceptance|
|---|---|---|---|
| FD-01 | P0 / DONE | Product inventory | Pin 47 role pairs, 105 routes, workspace declarations, aliases and five reserved domains to a build digest. Link each pair to its gaps and owner task. |
| FD-02 | P0 / DONE | Resource and type descriptors | Round-trip nested shape, precision, encoding, stable identity and unknown parameters through provider extensions. Legacy providers default to unknown. |
| FD-03 | P0 / DONE | Stage-specific fidelity | Report grades and reasons per field, stage and dimension. Cover identical values with different types, inapplicable stages, unknowns and a tested lossy conversion. |
| FD-04 | P0 / DONE | Planning and admission | Default same-product pairs to strict. Intersect stages per sink. Reject snapshot-only decoding for CDC, unsupported deletes or TRUNCATE, collation collisions and unknown types. Preflight writes nothing. Drift cannot advance past failure. |
| FD-05 | P0 / DONE | Journal, replay and legacy tasks | Resume legacy configs, journals and receipts in place. Pin new plan versions, replay exact bytes, nulls and transactions after failure, and reject incompatible plans or positions. |
| FD-06 | P0 / DONE | GaussDB same-product and PostgreSQL targets | Check numeric, NVARCHAR2, CLOB, BYTEA, JSONB, arrays and time zones across centralized, CN and DN paths. Test strict same-product and conditional lossless PostgreSQL writes, including before images and delete keys. |
| FD-07 | P0 / DONE | PostgreSQL pairs | Regress legacy integer and scalar-v2 profiles. Test UUID, domains, enums, array bounds, unusual scales, JSON versus JSONB, time and generated columns. Block unknown extensions. |
| FD-08 | P0 / DONE | MySQL pairs | Regress scalar-v1 and test unsigned limits, padded binary keys, BIT, ENUM, SET, charset, collation, temporal precision and keyless replay limits. |
| FD-09 | P1 / DONE | MySQL-compatible products | Check MariaDB, Percona, PolarDB, OceanBase and TiDB individually for snapshots, each log or outbox route and same-product writes. Check re-encoding and version differences. Require PolarDB evidence for PolarDB. |
| FD-10 | P1 / DONE | PG-compatible products | Check openGauss, KingbaseES and GBase 8c separately for dialect modes, empty strings, slots, decoder type sets and native readback. |
| FD-11 | P1 / DONE | Oracle, SQL Server and Db2 | Cover Oracle NUMBER, DATE and LOBs, SQL Server seventh fractional digit and GUID, Db2 nullable variable rows, DECFLOAT and rollback. Reject incremental-only readers for snapshot handoff. |
| FD-12 | P1 / DONE | Other relational products | Check numeric, text, temporal, LOB and vendor-specific types for DM, GBase 8s, Oscar, HANA and H2. Record data and journal roles separately. |
| FD-13 | P1 / DONE | Analytical products | For all seven products check complex columns, nulls, partitioning, distribution, aggregation and deduplication. Query after merges and reject row loss or implicit aggregation in strict mode. |
| FD-14 | P0 / DONE | MongoDB documents | Use BSON readback for IDs, numeric widths, Decimal128, binary subtypes, absent versus null fields, order, nesting, indexes, transactions and token recovery. |
| FD-15 | P0 / DONE | Redis keys and lifecycle | Cover raw keys and values, mixed types, logical databases, expiry, rename, Hash, List, Set, ZSet, Stream and module limits. Restarts cannot extend TTL or resurrect keys. |
| FD-16 | P1 / DONE | HBase wide columns | Test binary keys, families, qualifiers, timestamps, versions, delete scopes and region changes per version. A projected table cannot qualify as an original table. |
| FD-17 | P0 / DONE | Native message and delivery contract | Preserve ordered duplicate typed headers, binary keys and payloads, empty versus tombstone values, schema, time and ordering scope. Distinguish source ID, cursor, destination ID and receipt. |
| FD-18 | P0 / DONE | Kafka and Pulsar | Use independent consumers for bytes, partitions, duplicate headers, schema, time, batches and redelivery. Block mismatched partitions or unrecoverable properties in strict mode. |
| FD-19 | P1 / DONE | Nine other message pairs | Test payloads, properties, routing, expiry, acknowledgement and redelivery per protocol with ordinary clients and supported group or broadcast consumption without a platform SDK. |
| FD-20 | P1 / DONE | Cross-protocol and schema mapping | Test Kafka and Pulsar in both directions, database publication and message ingestion. Rebind schema IDs and disclose header, order or time mismatches before delivery. |
| FD-21 | P1 / DONE | Graph structure | Read native vertices, labels, direction, rank, parallel edges, loops and dependent deletes in AGE and NebulaGraph. Reject vertex-only projections for graph scope. |
| FD-22 | P1 / DONE | Search indexes | Verify Elasticsearch and OpenSearch documents, IDs, routing, mappings, analyzers, aliases and query behavior separately. Block implicit keyword-to-text changes. |
| FD-23 | P1 / DONE | Vector and AI storage | Check Qdrant IDs, vector names, dense and sparse representations, precision, dimensions, distance and payload. Report neighbor tolerance separately from exact values. |
| FD-24 | P1 / DONE | Files and lakehouse | Test CSV BOM, quoting, newlines, leading zeros and nulls, Parquet physical and logical types, nesting, time units and atomic publication. Distinguish bytes from records. |
| FD-25 | P2 / DONE | Five reserved contracts | Test extension contracts with nanosecond collisions, API retry, absent SaaS fields, device quality codes and metric resets. Publish no product without a provider. |
| FD-26 | P1 / DONE | Workspace and export | Round-trip typed previews and conditional edits. Cover large numbers, bytes, truncation, masking, export and stale approvals. Reject revoked access and overwrites from incomplete previews. |
| FD-27 | P1 / DONE | Message directory, metrics and actions | Verify hierarchy, lookup, metric units, non-consuming browsing, controlled publication and offset operations per protocol. Distinguish denied, unavailable and zero. |
| FD-28 | P0 / DONE | Task mapping preview | Both UI languages, API, CLI and worker agree on per-target plan digest, field risk, denial and remedy. Existing tasks remain unchanged. |
| FD-29 | P0 / DONE | Catalog and evidence | Separate support, fidelity, historical evidence and current build. Added types preserve qualified scopes. Mismatched versions or digests cannot raise current grades. |
| FD-30 | P0 / PARTIAL | Release qualification | Produce positive, negative, recovery, independent readback and upgrade or rollback evidence per route on one candidate. Missing coverage, real instances or invalid archives block affected release scopes. |

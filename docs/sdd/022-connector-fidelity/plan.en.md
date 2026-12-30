# RM-SDD-022 · Design and execution handoff

[Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md) · [Baseline](baseline.json) · [中文](plan.md)

## Start here

01–30 passed development checks. See the [implementation report](implementation-tests.md), [same-product readbacks](native-pair-tests.md), [route checks](route-tests.md), [SQL row checks](sql-tests.md) and [MySQL variant checks](mysql-variant-tests.md), [analytical checks](analytics-tests.md), [broker checks](broker-tests.md). FD-30 [development checks](release-tests.md) closed on 2026-12-30. The release remains blocked on three GaussDB checks and five PolarDB MySQL checks for candidate b6b805b0. The original sequence follows.

Read status and dependencies in [requirements.json](requirements.json) and the [product review](../021-interactive-workspace/fidelity-review-20261229.md). Implement 02 → 03 → 04 and 05. Start 29 after 03. First integrate 06, 28 and 29 for GaussDB to PostgreSQL and a same-product comparison. Use isolated fixtures only. Leave running tasks such as test222, replication slots, logs and checkpoints intact.

|Stage|Exit criteria|
|---|---|
|M0 Foundation|01–05. First reproduce an unsafe default conversion in a failing strict test. Cover descriptor round trips, admission, upgrades and crash recovery.|
|M1 Initial routes|06–08, 14, 15, 17, 18, 28, 29. Positive and negative cases, real readback and preview for SQL, BSON, keys and messages.|
|M2 Extensions|09–13, 16, 19–24. Deliver per product using baseline.json owner assignments. Track all source paths, destinations and gaps.|
|M3 Workspace and reserved domains|25–27. Test reads, writes, metrics and authorization separately. Reserved domains use contract fixtures only.|
|M4 Release|30. Collect evidence continuously, then recheck one candidate. Block untested release scopes.|

## Boundaries

1. Reuse ReplicationProfile in [connector-api](../../../connector-api/src/main/java/io/github/rivomesh/api/) for capabilities, mechanisms, operations, prerequisites and handoff. Extend JdbcTargetPairing and native providers. Providers supply declarations and comparators. Core negotiates without product switches. Keep legacy defaults compatible.
2. FD-02 starts with versioned values. Round-trip zero-padded binary, nested BSON, duplicate binary headers and unknown extensions. Preserve TableSchema and Cell reads. New fields must leave legacy serialization, hashes and original event IDs intact.
3. FD-03/04 share one immutable plan across ProjectionPreview, TargetConversion, JdbcSink and native targets. Reject variable columns lacking log decoders, key equality changes and a second sink missing deletes. Return reason, field path and remedy.
4. FD-05 uses PipelineConfig to distinguish legacy absence from new defaults. Preserve preserveNativeTypes and nativeTypeProfile behavior. Reject conflicting options. Digest identity, modes, definitions, rule versions, conditions and sink differences. Exclude credentials and volatile stats. Compare read-only before resume. If incompatible, retain the old chain, require an explicit new baseline and support rollback.
5. From FD-17 separate RAW, NATIVE, PAYLOAD_ONLY, SCHEMA_AWARE, ENVELOPE and CUSTOM output from fidelity policy. Retain originals independently of decoded views. Internal envelopes cannot replace business payloads. Check absolute expiry, destination IDs, deduplication and redelivery independently. Browsing must not acknowledge production messages. Reuse read, request, approve and execute plus tenant resource scopes without type switches.
6. FD-28/29 use a shared server result for UI, API, CLI and workers. Test creation, edits, cloning and legacy import separately. Migrate existing tasks explicitly. Show truncation, redaction and units. Preserve original values on write errors.

## Interface sketch

```text
Scope = product + version + dialect + topology + stableResourceId + revision
Descriptor = shape + nativeDefinition + logicalType + parameters + children + encoding
Route = sourceScope + captureRoute + handoff + sinkScope + applyMode + contract
Decision = route + fieldPath + stage + dimension + grade + conditions + reason + remedy
Plan = policy + version + decisions[] + transformations[] + exclusions[] + digest
Delivery = identity + orderScope + transactionScope + ackPoint + replay + dedupWindow
Evidence = route + planDigest + buildDigest + fixture + stage + operation + result + report
```

## At each handoff

Record changes, commands, evidence, blockers and next action by task ID. Update requirements.json and both languages of the specification, tasks and acceptance. Run relevant fixtures, then `python3 tests/sdd-check.py` from the repository root for traceability. Follow [CONTRIBUTING](../../../CONTRIBUTING.md) for builds and regressions. Keep missing commercial instances as release blockers and proceed with independent work.

## Frozen scope and ownership

Run `python3 tests/sdd-check.py` to check the [scope digest](scope.sha256). It covers structured requirements, product cases, bilingual rules, task bodies and the ownership table below. Status, checkmarks, evidence and handoff updates require no digest change. Never regenerate the digest to clear a failure.

Freeze v0.1 during implementation and acceptance. Each item can edit its own tests, fixtures, documentation and evidence. Failing a frozen assertion is a defect. Record additional requests as candidates only. They cannot expand tasks, ACs or release blockers. Baseline changes require a separate version diff, affected IDs, rationale, tests and explicit user confirmation. No incidental core refactoring, dependency upgrades or deployment.

|Area|Allowed production edits|Prohibited|
|---|---|---|
|docs / release|Inventory, test and evidence tooling|Runtime edits or forced passes|
|SPI|FD-02 and 17 add compatible optional connector-api contracts and generic values|Vendor imports, SDKs, protocol parsing, product switches and mandatory legacy methods|
|policy / planner / replay|FD-03–05 generic negotiation, preview and execution hooks, fingerprint and journal boundaries|Product IDs, type name lists, dialect SQL, product fallbacks or vendor dependencies in core|
|SQL / analytics / document / key / wide / broker / mapping / graph / search / vector / file|Matching connectors/products modules and registration resources only. Share dialect code in corresponding existing connectors/jdbc modules. Use provider contracts for cross-protocol mappings|Edits to runtime, connector-api or unrelated products, global switches or routing branches|
|contract|Test providers and fixtures only|Registering fake production products|
|workspace / console / catalog|FD-26–29 scoped workspace, task, catalog, client and provider wiring driven by descriptors|Client product switches, bypassed server checks or per-type grants|

Record file changes before and after each task. Check only its delta and preserve unrelated work. Log missing extension points. Route defects in agreed contracts to their foundation task. Review new APIs separately. Never bypass the SPI. Use only [fixed checks](acceptance.en.md). Identify each case by task, source, route, common check and sample. Reuse evidence where valid. Newly discovered types cannot add automatic obligations.

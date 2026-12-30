# RM-SDD-024 · Production code reduction plan

[Specification](spec.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md) · [中文](plan.md)

Deliver one batch in the dependency order in [requirements.json](requirements.json). After CR-01, investigate versions and stateless duplication independently. Route any deletion affecting historical reads or writes through CR-04. Other tasks can proceed during a migration block. CR-16 stays open.

## CR-01 · Reproducing the baseline

Run `git ls-files --cached --others --exclude-standard -- runtime connector-api connectors` at the root. Sort distinct relative paths and keep existing files with `/src/main/` in the path and a .java, .js or .css suffix. Group Java by top-level module and the rest under console. Include pending 023 changes and new files. Checking out d0276c49 alone will yield different results.

| Area | Files | LF | Nonblank |
|---|---:|---:|---:|
| connector-api | 175 | 11,605 | 9,691 |
| connectors | 618 | 82,542 | 74,762 |
| runtime Java | 393 | 93,399 | 86,376 |
| console | 29 | 29,603 | 28,995 |
| Total | 1,215 | 217,149 | 199,824 |

- Count raw bytes and LF bytes. Decode UTF-8 and count Python `splitlines()` entries with nonempty `strip()`, including comments. For each file append lowercase SHA-256 hex of its bytes, two spaces, its path and LF. Hash the resulting UTF-8 manifest with SHA-256 per group and overall. Compare with [baseline.json](baseline.json). Save and test a restorable copy. Isolate and document unrelated drift without resetting this baseline.
- Strip each of eight consecutive lines, keeping blanks. Exclude windows under 160 concatenated characters or containing a line starting with `import `, `package `, `//`, `/*` or `*`. Count each exact tuple occurring at least twice, including within one file. Order occurrences by path and line, grouping by the ordered combination of file stems. Each candidate stem identifies one baseline path. Each row in `starts` gives one-based locations aligned with `files`. The 160 repeated patterns form 61 groups. Overlapping hits cannot be summed as deleted lines. Use full paths for candidate comparisons and track renames and new duplicates.
- At implementation time register 024 in `tests/sdd-check.py`. Check fixed IDs, single ownership, dependencies, translations and completion evidence. Record existing failures separately and keep failing checks visible.

## CR-02 through CR-04 · Version decisions

| Entry | Writers, readers and recovery to trace |
|---|---|
| ConnectionRegistry, SavedConnectionV1 | encode, encodeCluster, decode, local and clustered secret references, configuration and credential revisions |
| ConfigurationVersions | DatabaseSourceV1, JdbcTargetV1, AnalyticalTargetV1 and NativeSnapshotV1 creation, update, import and restart |
| LegacyJdbcOperations, JdbcLegacyWriter | jdbc-operations-v1.json, JdbcTargets, JdbcSink, JdbcTargetRead, TargetOwnership and GaussLegacyTargetLayout assembly and readback |
| MessageConnectorV1, MessageRecoveryV1 | LegacyMessageTaskRoutes, MessageRecoveryHttp discovery, recovery endpoints, old clients and offline tasks |
| TenantMigration, TenantRoleMigration | Tenant and role mapping, upgrade order and permission boundaries |
| JournalObjectMigration, LocalJournalNamespaceMigration, JdbcTargetReceiptMigration | Namespaces, transaction order, pending writes, receipts and checkpoints |

1. Record node and artifact versions, plugins, consumers, active, paused and failed tasks, old record counts, last writes, archives and rollback deadlines. Retain sole current formats. Merge code duplicates. Choose one destination for coexisting versions. V1 and Legacy names alone prove nothing. Unknown writers, unreadable state or unknown rollback deadlines block retirement.
2. Rehearse on isolated copies. Test backup restoration, fence writers and leases, drain requests and capture watermarks. Convert idempotently by stable ID. Test interruption, retry and rerun. Compare counts, reference digests, grants, checkpoints, pending transactions and receipts. Never edit Ratis logs or replication slots directly.
3. Recheck prerequisites before an authorized live cutover. Fence old writes and reconcile deltas. On discrepancy stop writes, preserve evidence, restore prior artifacts and data as rehearsed and reconcile and replay subsequent writes. Block cutover if lossless rollback is unavailable. Retire old paths and wiring after the rollback window and removal of all live dependencies. Keep required archive importers isolated from routine execution. Supply object-level evidence even if no migration applies.

## CR-05 through CR-14 · Removal boundaries

| Task | Starting point and constraints |
|---|---|
| 05 | C01 in ConsoleServer. Share locked principal refresh, node checks and store failure handling in configureSavedConnectionRole and rotateConnectionCredential. Preserve distinct grants, creator scope and both audit revisions. Compare GaussDbRoleReadiness and ConnectionRoleChecks for C02. |
| 06 | Compare tuneConfiguration, updateConfiguration and commitConfiguration in TaskService with commit, replay and lease boundaries in LocalTaskPlane, RatisTaskCommands and OwnerWorkerLease. |
| 07 | C03 in JdbcSourceExclusion.verify. Execute the two fixed checks for source_exclusion and source_gap in order, sharing execution and error handling while preserving transaction checks. C07 in PipelineEngine. Share OBSERVED, BLOCKED and error mapping while preserving dispatch and interruption. Route migration removal in C04–06 through 04. |
| 08 | Compare Cloudberry and Greenplum workspaces and DM, GBase, Kingbase, PostgreSQL, SQL Server, Percona and PolarDB dialects. Preserve SPI constructors, dialect behavior, transaction and lock scope. |
| 09 | Compare table descriptions, empty snapshots, shutdown and publish preparation in Artemis, Classic, RabbitStream and peers. Preserve subscriptions, offsets, acknowledgements and redelivery. |
| 10 | Trace C55–61 across graph, vector, search, files and product boundaries. Check Elasticsearch consumers of shared search code and HBase and CSV boundaries. Preserve protocol-specific cursors, projection and release order. |
| 11 | Follow forgetSession and pollConsole in app.js, drafts and history in sql-workspace, connections.js and workspace-*.js. Trace dynamic injection, event cleanup and cancellation even without textual matches. |
| 12 | Scan production classes, interfaces, methods, fields, constants, enums and branches. Trace reflection, injection, SPI, serialization, scheduling, listeners, configuration and external calls. Check empty implementations, swallowed errors, tautologies and forwarding layers. |
| 13 | Trace configuration, environment and SQL scripts to consumers, defaults, precedence and resulting schemas. Preserve meaningful defaults and required upgrade chains. |
| 14 | Check effective POMs, SDKs, build/ProductReactor.java, AssembleConnectorCatalog, images, templates and mounts. Test plugins independently to catch dependencies masked by a full bundle. |

Place shared behavior in the narrowest existing common module. Establish identical inputs, outputs, errors and resource ownership before extraction. Express variation through existing contracts. Avoid new product switches, reverse dependencies or frameworks without callers.

## CR-15 through CR-16 · Regression and delivery

Prove replacement tests detect the original faults before removing duplicate assertions and invalid instructions. Run these commands for baseline and candidate in equivalent isolated environments.

```sh
python3 tests/sdd-check.py
mkdir -p target/test-tmp
JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=$(pwd -P)/target/test-tmp" ./build/maven -B -s build/settings.xml verify
npm --prefix tests/ui ci && npm --prefix tests/ui test
```

Use the [prior regression record](../023-code-governance/verification-04.md) and [product record](../023-code-governance/verification-04-products.md) to select affected paths under tests. Cover migration with message-connector-legacy, local-journal-migration and tenant-upgrade-docker. Exercise ratis-worker-recovery, checkpoint-inspection-native and outbox-recovery. Cover products with fidelity/check-pairs, fidelity/broker/check and workspace browser cases. Check delivery with workspace-extension-install, verify-artifact, release-inventory-test and deployment-check. Record sanitized arguments, artifact digests and exit results. Missing required environments leave tasks PARTIAL. Simulations cannot replace live evidence.

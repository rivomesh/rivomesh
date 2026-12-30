# RM-SDD-023 sequence

## Batch one

1. CG-01 traces production entry points and historical formats without touching live state. For old writers, document scope, backup, rehearsal, switch and rollback before retiring any reader.
2. CG-02 shares schema verification and failure cleanup for four dedicated transactions in JdbcSnapshotRows. Providers retain transaction setup, metadata and cursor creation. Exclude shared transactions and close-only paths.
3. CG-03 and CG-04 unify server issuance and browser eligibility separately. Preserve independent server checks, deferred loading, rejection of ambiguous responses and audit fields.
4. CG-05 reviews three queues. Preserve offsets, acknowledgement timing, identity and redelivery. CG-06 packages and tests the same sources and records evidence.
5. Roll back each batch by restoring its implementation and tests without disturbing unrelated work. No format changes. Track additional findings separately.

## Batch two

Trace SPI dispatch and overrides before merging transaction and evidence handling. Derive actions from query results and retain extension authorization. Test on disposable databases. Keep protocols, storage, live data and verification grades unchanged. Revert the shared class and callers together.

## Batch three

Save the first two batches in isolation and reproduce the extra connection. Share per-table reads and position checks before consolidating MPP and outbox lookups. Keep transaction setup, dialects, identity and feedback detection in product code. Revert all four consumers with the shared implementation. Do not rewrite checkpoints, deploy or change verification grades.

## Batch four · Repository cleanup and consolidation

[Scope](spec.en.md) · [Execution and rollback](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

### Execution boundary

Use `d0276c49` plus the first three working-tree batches. CG-16 through CG-39 are 24 checks in one final batch with one integrated acceptance run and report. Preserve earlier DONE records. Respect recovery, routing, extension, access, file, messaging, tenancy and fidelity contracts in SDD 001, 003, 004, 006, 013, 015, 016 and 018–022. Exclude new products, capture protocol changes, verification upgrades and new frameworks.

1. Start with CG-16 and CG-17. Freeze paths and version decisions. Capture branch, revision, diff, tool versions, known failures and JAR digest. Include tracked source and identified prior work only. Exclude personal drafts, credentials, local settings and business data. Check generated output against generators and release inventories.
2. Run CG-18 through CG-35 in dependency order. Establish counterexamples before edits and run targeted tests after each change. CG-18 owns general leftovers. Domain tasks own their implementations. Record each symbol once. Keep changes reversible. Reserve removals requiring old data for CG-36 and CG-37 while completing independent changes. CG-31 and CG-32 remove only items without historical dependencies. CG-37 reviews retained aliases and upgrade branches.
3. Limit CG-36 and CG-37 to objects identified by CG-17. Maintain CG-38 alongside changes and reconcile at the end. Record blockers and continue independent work. Report once in CG-39. Log new findings separately without adding tasks or batches. Safety or correctness gaps block affected closures.
4. Keep `requirements.json`, tasks and acceptance tables in both languages synchronized with evidence. NEW means unstarted. PARTIAL means unmet or blocked. DONE requires completed dependencies and acceptance. Empty findings require coverage, searches, dynamic checks and results. Justify non-applicability per object. Unknowns remain open.

### Removal and abstraction rules

- Record file, symbol, users, triggers, value, maintenance cost, risk, exclusions, disposition and tests. Check reflection, injection, SPI, external JARs, startup and shutdown, listeners, scheduled compensation, serialized properties, configuration, generated resources, public APIs and computed browser keys. Delete confirmed dead code with its callers and registrations. Leave no commented implementation or deprecated directory.
- Compare inputs, outputs, errors, permissions, transactions, retries and ownership. Record previous and new calls, the authoritative source, retained differences and counterexamples. Prefer removing indirection or reusing an existing function. Keep dialects, positions and acknowledgement timing in adapters. Use existing contracts in core without product switches. Keep browser hints separate from server authorization.
- Take the union of all 13 product categories, submodules and profiles, `connectors/jdbc`, compatibility resources, SPI, runtime catalogs and external plugins. Distinguish implemented, optional, planned and unknown. Include shared drivers and profiles for MariaDB, Percona, PolarDB, TiDB, Oscar and the Gauss family. Check Redis and Redis Streams, RabbitMQ roles and the shared OpenSearch and Elasticsearch module. Include API, SaaS, IoT, observability and time series even when only listed. Record snapshots, capture methods and requirements, operations on each end, message roles, workspace and evidence by product. Directory counts cannot establish product counts.

### Cutover and rollback

Default to repository work and isolated copies. CG-17 records nodes, running, paused, failed and archived tasks, readers, writers, formats, existing data and new writes per object. Retain the sole current format. Merge equivalent code directly where storage is identical. Preserve compatible access and block retirement if relevant writers, data or external readers remain unknown.

For old data, confirm restorable backups, previous artifacts, space, mapping, rollback window, drain owner and failover order. Reuse applicable tools. Require rehearsal and separate live authorization before draining transactions and messages, locking writes, fencing legacy writers and tracking migration per object. Stop and reconcile conflicts and ambiguous commits. Never rewrite Ratis logs, slots or positions. Reconcile snapshot, capture, apply, pending deliveries, grants and receipts. Test restart and archive recovery before retirement. Replay or reverse new writes before rollback. Never overwrite them with an old backup. With unchanged formats revert callers and shared code together, preserving other work and progress.

### Entry points and checks

Resolve paths from the repository root and Java classes by name. Console scripts live in runtime/src/main/resources/console and browser fixtures in tests/ui. Start with the entries below and use the test guide and script arguments for each fixture.

| Task | Code and resources | Verification entries |
| --- | --- | --- |
| CG-16 | `d0276c49 · git ls-files · META-INF/services · Main · ConsoleServer · ProductReactor` | `git diff --name-status · tests/verify-artifact.py` |
| CG-17 | `ConnectionRegistry · SavedConnectionV1 · DatabaseSourceV1 · LegacyJdbcOperations · MessageRecoveryV1 · ConfigurationVersions` | `ConnectionRegistryTest · tests/message-connector-legacy.py` |
| CG-18 | `connector-api/src/main · connectors/**/src/main · runtime/src/main/java · tools` | `*Test.java · tests/verify-artifact.py` |
| CG-19 | `PipelineMain · PipelineControls · AgentDirectory · TaskWorker · OwnerWorkerLease · DurableCommands · RatisTaskCommands` | `WorkerShutdownTest · RatisRoutedCommandsTest · tests/ratis-worker-recovery.py` |
| CG-20 | `AccessControl · AccountGrants · BrowserSessions · TenantDirectory · AuditStore · WorkerJdbcTrust` | `TenantAuditTest · ConnectionRoleBindingsTest · tests/ui/browser-secret-audit.mjs` |
| CG-21 | `PipelineEngine · PipelineReconciliation · SourceCaptureRecovery · SourceSchemaReview · SnapshotDispatcher · TargetOwnership · JournalStores` | `PipelineProgressTest · LocalJournalCheckpointRecoveryTest · tests/checkpoint-inspection-native.py` |
| CG-22 | `connectors/jdbc · relational · analytical · PipelineSources · PipelineSinks` | `JdbcGapVerificationTest · tests/outbox-recovery.sh · tests/connection-workspace-greenplum-native.py` |
| CG-23 | `messaging · MessageRecoveryV1 · MessageResourceCatalog · DurableMessageRecovery` | `MessageConnectorsTest · tests/message-source-external.py · tests/rabbit-stream-source-native.py` |
| CG-24 | `nosql · graph · search · vector · lakehouse · PipelineFileSnapshots` | `tests/fidelity/{Mongo,Redis,Index,File}Pair.java · tests/redis-provider-boundary.py` |
| CG-25 | `FidelityProvider · PipelineFidelity · FidelityEvidence · native-rows` | `PipelineFidelityTest · tests/fidelity/check-pairs.sh` |
| CG-26 | `WorkspaceExtensions · NativeSqlWorkspace · NativeDataWorkspace · MessageWorkspace · WorkspaceMutationLedger · RatisWorkspaceWriteRoutes` | `WorkspaceReadAccessTest · WorkspaceMutationLedgerTest · tests/workspace-stream-browser.py` |
| CG-27 | `index.html · app.js#installDeferredModules · ConsoleAssets · ConsoleServer · ConnectionQueryApi` | `console.test.mjs · workspace-cold.mjs · browser-smoke.mjs` |
| CG-28 | `connections.js · sql-workspace.js · workspace-*.js · configuration-editor.js` | `workspace-writes.test.mjs · browser-workspace-writes.mjs · browser-key-value.mjs` |
| CG-29 | `app.css · connection-metrics.css · theme.js · brand/ · compatibility/console` | `browser-layout.mjs · browser-workspace-accessibility.mjs · browser-editor-profiles.mjs` |
| CG-30 | `AdapterCatalog · ConnectorProductDetails · BuildQualification · *CapabilityCatalog · connector-catalog.json · product-details` | `tests/workspace-capability-report.py · tests/workspace-release-audit-test.py` |
| CG-31 | `config/ · Config · PipelineConfig · ClusterConfig · ConfigurationDocuments · ConnectionFormProfile` | `PlatformConfigurationTest · PipelineConfigTest · configuration-bindings.test.mjs` |
| CG-32 | `tests/**/*.sql · ControlStoreJdbcDialect · JdbcJournal · JdbcSchemaMigrationTask · connectors/` | `tests/tenant-upgrade-docker.py · tests/mysql-schema-migration-run.py` |
| CG-33 | `pom.xml · **/pom.xml · build/ · META-INF/services · NOTICE` | `tests/verify-artifact.py · tests/workspace-extension-install.py · tests/provider-release-gate.py` |
| CG-34 | `Dockerfile · .dockerignore · deploy/ · tools/ · build/runtime_artifact.py` | `tests/deployment-check.py · deploy/development/verify.py` |
| CG-35 | `**/src/test · tests/ · tests/ui/package*.json · tests/fixtures · tests/README.md` | `tests/workspace-fixture-guards.py · tests/release-inventory-test.py · Maven · npm` |
| CG-36 | `TenantMigration · TenantRoleMigration · JournalObjectMigration · LocalJournalNamespaceMigration · JdbcTargetReceiptMigration` | `TenantMigrationTest · tests/local-journal-migration.py · tests/ratis-authorization-migration-native.py` |
| CG-37 | `CG-17 · CG-36 · AssembleConnectorCatalog · ProductReactor · compatibility/` | `tests/verify-artifact.py · tests/tenant-upgrade-docker.py · tests/message-connector-legacy.py` |
| CG-38 | `README.md · CONTRIBUTING.md · docs/ · tests/README.md · LICENSE · NOTICE` | `tests/sdd-check.py · tests/prepare-release-documents-test.py` |
| CG-39 | `CG-16 … CG-38 · docs/sdd/023-code-governance` | `Maven verify · npm test · tests/sdd-check.py · tests/verify-artifact.py · tests/deployment-check.py` |

### Integrated acceptance

Run in an isolated physical checkout with Temurin 21, a Node version supported by tests/ui and Helm. Record digests for the full package, reduced variants and external plugins. Identify baseline failures. Never relax assertions or count skips as passes.

```sh
set -eu
mvn -version
test_tmp="$(pwd -P)/target/test-tmp"
mkdir -p "$test_tmp"
JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=\"$test_tmp\"" ./build/maven -B -s build/settings.xml verify
npm --prefix tests/ui ci
npm --prefix tests/ui test
python3 tests/sdd-check.py
python3 tests/verify-artifact.py
python3 tests/deployment-check.py
git diff --check
```

The commands cover the integrated baseline. Run affected browser, database, restart and migration cases at their existing verification levels. Apply tests/workspace-extension-boundary.py only to extension-only changes. Identify exact blocked paths when environments are unavailable. Do not deploy without authorization.

The final report maps IDs to module coverage, dispositions, abstraction comparisons, migration records and test totals. Separate pass, fail, skip, code completion, isolated verification, live cutover, retirement and release verification. Record sanitized summaries only, without business rows or credentials.

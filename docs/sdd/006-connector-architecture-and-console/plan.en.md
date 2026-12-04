# Implementation order

1. Correct task controls and explain unavailable actions. Verify standalone and Ratis state examples and packaged browser behavior.
2. Develop connection-first setup and define connector contracts in parallel. Describe capabilities per product, role, version, mode and topology. Use task state and permissions to explain current eligibility.
3. Extract a dual-role PostgreSQL connector. Verify its boundaries with MySQL, Kafka and H2, including connection loss, ambiguous commit and original-position recovery.
4. Link metrics and lifecycle records by process instance. Show capture, journal and target progress, including stale and missing observations.
5. Centralize artifact lookup, then move the former `sync-app/` module to `runtime/`. Check Java packages, the JAR, Docker, Linux and Kubernetes separately.
6. Walk through ordinary and advanced controls on standalone and Ratis in Chrome. Check visual components, text, accessibility and responsive layout against the website brand guidelines.

Verify the operator path from saved connections through task creation, preview, start, diagnostics and receipts. Verify the release path from packaging through resuming an existing bound task at its journal and destination positions.

## Message destination extension

1. PE-09 records `66a8f73` and the existing deployment artifact. Reconcile workbook row, product, protocol, role and verified profile. Record connection revisions, fingerprints, native source positions, journal generation, destination identities and receipts.
2. PE-10 migrates built-in NATS JetStream to the Provider contract and startup registry. The provider owns protocol, probes and resource identity. The runtime owns leases, delivery order, journals and acknowledgments. Freeze the core and artifact after checking V1 configuration and native `NATS_V1` progress.
3. PE-11 packages an external module independently, loading it through the startup classpath and `META-INF/services`. Verify both launch modes on the same core JAR, same-origin branding and recovery. Record the frozen and integrated trees, the `runtime/` diff and core SHA-256 from both launches.

## Dependencies and acceptance for later stages

- Stage 2 · Extract database destinations and message sources separately. Start with the existing PostgreSQL module and `ConversionPlan`. Keep catalog probes, JDBC type mapping, physical identity and native receipts in the module. The core continues to coordinate transactions and recovery. A message source uses `SourceAdapter` for native positions and acknowledges after the complete transaction and position are durable. Verify original-position restart, redelivery and expired positions.
- Stage 3 · Migrate analytical writers, document and key-value targets, historical starts and external journals by verified profile. Verify journal durability, fencing, independent subscriptions, retention and recovery. For multi-node assembly, verify module eligibility on controllers and agents, placement rejection and rolling upgrades. Update the catalog and compatibility guides by product role.

## Stage 2 implementation

1. Use stage 1 commit `f71b0fa` and its accepted core JAR as the previous worker baseline. Retain existing task configuration, H2 journals, PostgreSQL receipts, and NATS native positions and durable consumers.
2. PE-12 moves PostgreSQL catalog access, probes, identity, receipt layout and type mapping behind the JDBC destination Provider. Exercise an independently built compatible profile on the shared transactional writer. Freeze the core, add the module, and compare the `runtime/` trees and core JAR.
3. PE-13 moves JetStream pull delivery, native positions and acknowledgments to the NATS module. Keep the V1 configuration and use the source SPI for CLI, saved connection tests and catalog access. Exercise journal refusal, redelivery, worker takeover and retention gaps.

## Initial stage 3 implementation

1. Use commit `715e110` and the stage 2 artifact as the baseline for the local Doris journal and Stream Load receipts. Extract the analytical destination SPI and retain the receipt and recovery protocol of the existing qualified profile.
2. After freezing the analytical extension points, deploy a ClickHouse Atomic profile from an independent module. Check custom fields, browser binding, core artifact identity, native receipts and the empty `runtime/` diff.
3. Use a dedicated store role for external PostgreSQL journals. Preserve the original format for existing tasks and verify transaction boundaries, subscriber cursors, stale leases and retention. Track document and key-value destinations, historical recovery profiles and production rolling upgrades in later batches.

## Stage 3 completion batch

1. Use the frozen core and previously accepted local artifact from `ca4939e` as the existing-task baseline. Keep the V1 Redis key-value and MongoDB document configurations and durable protocols.
2. Move Redis key-value and MongoDB document destinations into separate modules. Share discovery, preflight and host fencing while preserving each native acknowledgment. Verify snapshot, CDC, replay and recovery in isolated databases.
3. Use the prepared PostgreSQL logical slot as the representative historical starting point. Verify journal reuse, refusal at the proven retention boundary, and recovery or replay against native fault positions and receipts.
4. Exercise capability mismatch, Worker fencing and rolling upgrades with the existing external ClickHouse profile in an isolated multi-node deployment. Retain artifact hashes and evidence that external module assembly leaves the runtime tree unchanged.
5. Record the tested versions, topologies, settings and recovery boundaries. Files, API and SaaS, graphs and vectors, time series, industrial and observability semantics advance through independent capability slices.

## PE-22 CSV snapshot delivery

1. Freeze the shared contracts for saved connections, read-only catalogs and queries, source snapshots, and file publication. Verify that the core artifact retains durable identities for existing PostgreSQL and Parquet tasks. Then build and load the independent CSV Provider and compare the core JAR SHA-256 and `runtime/` tree in both assemblies.
2. Use native PostgreSQL and isolated local directories to exercise both directions. Read UTF-8 CSV with a header and a stable first-column key. Cover nulls, empty strings, quotes, delimiters, newlines, and duplicate keys. Exercise saved connection catalogs and single-file previews, and pin the connection revisions on the tasks.
3. Exercise both directions with local and external PostgreSQL journals. Keep the file invisible until complete. Interrupt between file publication and receipt commit, then verify reuse of the published file and completion of the receipt on the original task and journal. Remove the Provider and verify an actionable failure with the original progress retained. Restore the Provider and verify restart from the original position.

The first profile, `CSV_UTF8_V1`, uses a local mount under `RIVOMESH_CSV_ROOT`. Import maps headers to text columns and uses the first column as the primary key. Export writes text cells with the single PostgreSQL primary key first. Unquoted `\N` represents NULL, quoted `"\N"` remains literal text, and an empty string stays empty. Limits are 32 MiB per file, 128 KiB per row, 256 columns, and 2,048 UTF-8 bytes per key. Publication uses a hard link on the same filesystem.

## Candidates for the next extension batch

- For graphs, start with Apache AGE 1.6.0, its PostgreSQL 16 graph snapshot and single-transaction publication fixture. Check vertex and edge identity, properties and destination endpoint mapping. [Apache AGE](../../../tests/apache-age/ApacheAgeSnapshotNative.java)
- For search, start with OpenSearch 2.19.3 and its bidirectional document snapshots, native document IDs, publication alias and batch receipts. [OpenSearch](../../../tests/opensearch/OpenSearchSnapshotNative.java)
- For vector storage, start with Qdrant 1.16.3 and its bidirectional snapshot fixture for single-node, single dense Float32 vectors with the Dot metric. Check point IDs, vectors and payloads. [Qdrant](../../../tests/qdrant/QdrantSnapshotNative.java)

Rerun the qualified full snapshots, local and PostgreSQL journals, and workspaces before evaluating independent role contracts and compatibility. Product badges retain their existing qualified versions, roles and modes.

## Native snapshot Provider migration

1. Use accepted CSV core `2fa08fcfc13b60a37eb49511769b37cc6508e4bdd01bac739bfe02dd90c97b92` as the previous artifact. Record three source and three target V1 YAML fingerprints, then the native journal, resource identity, snapshot and destination receipts. Keep `source.jdbc`, scope selections, destination mappings and existing product options through migration.
2. Establish generic native snapshot roles. The runtime keeps journals, positions, snapshots and leases. Providers own native connections, catalogs, read-only previews, capture, target publication and resource identity. The default distribution discovers the three first-party providers under `connectors/products/` through ServiceLoader. Build the separate core artifact for external assembly with `-Drivomesh.nativeSnapshot.external=true`. [Module paths and Maven coordinates](design.en.md#repository-layout-for-native-snapshot-connectors)
3. Qualify OpenSearch, then Qdrant, then Apache AGE. Rerun both snapshot directions on the qualified native versions with local H2 and PostgreSQL journals, saved connections and read-only workspace access. Interrupt capture or publication with the previous artifact, then recover from the original journal and target with the new artifact. Compare each product's native recovery evidence.
4. Freeze the generic extension and core artifact. Verify the same core JAR with zero, partial and full external assembly. Compare six legacy fingerprints and saved configuration, product status, role options, logos and missing-module diagnostics. Record completion for the verified versions and full-snapshot modes.

## Analytical aggregate split backlog

Move ClickHouse and Doris Providers, native writers, receipts and recovery into their respective first-party product modules. Place reusable protocol clients and SDK dependencies under `connectors/transports/`. Qualify cross-artifact resumption separately against the original fingerprints, batch visibility, native receipts and failure recovery. [Directory conventions](design.en.md#connector-directory-conventions)

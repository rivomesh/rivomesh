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

## Analytical product module split

Move ClickHouse and Doris Providers, native writers, receipts and recovery into their respective first-party product modules. Package isolated native clients and SDK dependencies with the products that use them. Qualify cross-artifact resumption separately against the original fingerprints, batch visibility, native receipts and failure recovery. [Directory conventions](design.en.md#connector-directory-conventions)

## Add connectors entirely within product directories

Product directories own implementations, SDK assembly, role and version profiles, connection settings, compatibility, diagnostics, branding, and product acceptance fixtures. The host owns authorization, lifecycle, routing, journal ordering, positions, fencing, retries, and commit coordination. Shared components accept product behavior through capability interfaces. Adding a product that uses existing semantics changes only its own directory, including the build descriptor, documentation and tests. A genuinely new host semantic starts with a reusable capability and separate compatibility acceptance.

The Maven reactor and default bundle originally listed products separately. The build entry point now generates both models from the product tree and keeps the application artifact entry point used by Docker and development scripts. The catalog assembler collects declarations, branding, and V1 resources from the product directories. The runtime still compiles the legacy host compatibility sources. The console reads runtime role capabilities and generated catalog data. The source factory, JDBC sink and journal, saved connections, and workspace still contain relational vendor paths. Subsequent work continues through the existing role SPIs and compatibility profiles.

| Batch | Delivery | Acceptance |
| --- | --- | --- |
| 0. Baseline | Preserve current work and record the bundled and external artifact hashes, release commands, role profiles, saved connections, task fingerprints, journal layouts, source positions, and native receipts in an isolated checkout. | Reuse original journals and target state. Record exact verified versions, roles, modes and topologies. |
| 1. Product-only installation | Version a product declaration, reuse existing role SPIs, and generate the Maven reactor and default assembly from discovered modules under the product tree. Reuse the same manifest for the CLI, Docker, development packaging and artifact checks. Workers inherit the validated module set of the execution node. | Add an executable product with a new ID using only its directory. Verify the same external core hash with and without the module, plus default distribution assembly. |
| 2. Catalog migration | Move roadmaps, assessment records, branding, credits, V1 arguments, and role-specific diagnostics and maintenance from the central catalog into product directories. Generate shared views and assets for the console. Support catalog-only entries. | Verify identity, display order, status, translations, legacy asset paths, missing modules and missing images. Remove the central per-product lists and resource concatenation. |
| 3. Relational migration | Start with Oscar's existing connection/workspace features and SAP HANA's existing snapshot source. Continue with Kingbase, GBase 8c/8s, DM and Db2, then MySQL variants and OceanBase, SQL Server and Oracle, and finally GaussDB and openGauss. Migrate all existing roles of each product together with its profiles and recovery. | Switch the CLI, console and Worker entry points and remove the legacy branches for each slice. Verify native positions and recovery, including MySQL GTID, centralized GaussDB LSN, distributed GaussDB CSN, permissions and DDL replay. |
| 4. Remaining role and embedded service cleanup | Audit messaging, NoSQL, analytical, graph, search, vector, lakehouse and file modules for assembly, UI, test and compatibility residue. Replace copied Java sources with ordinary compatibility artifacts. Package the H2 driver, file journal dialect and local recovery as the default journal backend. | The host depends on shared contracts and services. It can start and diagnose a missing execution module, and the default distribution opens an existing `LOCAL` journal at its original path. |
| 5. Freeze and qualify | In an isolated frozen tree add one executable product and one catalog-only entry. Test bundled and external assembly, duplicate IDs and aliases, API mismatch, missing SDKs or modules on nodes, and resource fallback. | The source delta is limited to the new directories. Exercise preflight, saved connections, browser fields and same-origin logo, an independent Worker, restart from the original position, and rolling compatibility for old tasks. |

Generate build manifests under the build output directory. Product authors declare Maven modules and dependencies in their own directories. Keep the executable and release entry points. The external artifact stays byte-identical when modules are added. The bundled artifact is assembled for the selected product set.

Product declarations link the product ID, category, versioned capability profiles, connection and task fields, branded resources and acceptance evidence. Execution modules register through existing role SPIs. The CLI, console, registered connections and Worker use the same resolved configuration. Assets, translations and operator guides load from the owning artifact. Native verification, position conversion and DDL use capability interfaces. Compatibility mappings preserve existing API endpoints, resource paths and error codes.

Preserve product IDs, aliases, YAML fields, fingerprints, encrypted connections, positions, receipts and signature inputs. Ship existing host-compiled compatibility, including the Kafka V1 adapters and wire types, as compatibility artifacts. Check a missing execution module with the original task and journal retained. Compare source inventories including untracked files against the isolated baseline. The checks cover the runtime, SDK, root POM, shared build, packaging, CI, central catalogs and shared tests. Report migration completion and the actual native verification scope separately.

## Follow-up on independent product directories

1. Move the three optional profiles while retaining their standalone POMs and product identities. Verify product-directory-only extension on a frozen core.
2. Consolidate role registration and pairing constraints. Preserve version, journal and runtime evidence requirements. Exercise a relational product that offers source, target, workspace and journal roles.
3. Separate the shared protocols used by OceanBase and MySQL, and by openGauss and GaussDB, into independently buildable components.
4. Keep historical V1 readers at compatibility boundaries and retire superseded dispatch. Compare configuration fingerprints, positions and receipts against the previous distribution.

Freeze the source and core JAR after establishing the extension points. The new product can alter only its own directory. The existing deployment artifact SHA-256 is `c3927b1b8c40fc3d19b8798fec681c37000bf557fadac78361f082281013dd02`.

# Connector and runtime design

[Specification](spec.en.md) · [Plan](plan.en.md) · [中文](design.md)

## Dependencies and assembly

`connector-api` defines capture, delivery, journals, conversion and capability descriptors. Product modules depend on these public interfaces. `core` orchestrates cross-target retries, journal acknowledgment and common previews. `runtime` registers bundled connectors and assembles the CLI, Controller, Agent, Worker and console. Product modules receive typed data, connection and receipt interfaces. The pilot retains persisted formats, product IDs and synchronization fingerprints.

## Position, acknowledgment and state

| Boundary | Semantics |
|---|---|
| Source position | Bind the protocol, logical source identity and native position. The matching adapter compares positions and checks retention. Message sources define individual partition positions and acknowledgment rules. |
| Journal record | Commit complete transactions, schema references and capture positions atomically. A subscription consumes one journal generation and sequence. Advance subscriptions independently and retain the earliest required replay position. |
| Destination receipt | Bind the task, subscription, journal generation, physical destination and acknowledged sequence. Document each product profile's guarantees. SQL commit, visible batches and broker publication have distinct proof. |
| Conversion plan | Bind source schema version, physical destination, routing, type policy and plan digest. Share the plan between preview and apply. Define missing fields, nulls, precision loss, primary-key changes and constraint downgrade explicitly. |
| Versions | Task YAML uses V1. Events, position encoding, receipts and the SPI record versions independently. Pause with a recognizable error when a persistent format is unknown. |

A lost commit response requires native receipt and journal generation verification before acknowledgment or retry. Cover changed source identity, replacement destinations, expired history and stale writer leases in fault tests. Verify fault domains for control state, journal data and business destinations independently. Document the active-task behavior during control loss per deployment profile.

The `rivomesh-connector-api` artifact retains the original Java class names and V1 payloads. `ConnectorProtocol` names each boundary independently. Capture transactions and the legacy checkpoint DTO have an implicit V1 format. Source positions use `formatVersion` and message envelopes use `version`. The writer validates a native receipt against its stored task, subscription, generation and destination authority before the dispatcher compares sequence, transaction ID and projected content hash. The stored journal layout and each product's native receipt encoding keep their own versions. An unknown source position version blocks capture progress; readers verify message envelope versions before using them for recovery.

The mapping preview and JDBC table preparation compile the same `ConversionPlan`. Its SHA-256 digest binds the source schema revision and digest, destination product, task-scoped target ID, namespace, table, unique-index policy, shard layout and logical-to-physical column decisions. Analytical targets supply the same column-type rules they use in their writers. Message previews describe the event envelope and row channel using the runtime definitions. Use the plan hash to compare mapping decisions across revision changes. Native ownership still requires the destination adapter's physical checks.

## Capabilities and operations

Product capabilities specify role, version, mode, topology, prerequisites and the scope of evidence. Current action eligibility additionally checks the task revision, journal state, destination, grants and executor. Return a stable reason, impact and actionable guidance. The backend revalidates impactful operations at execution, with the preview guiding the operator.

The permission checks, task revisions, action requests and asynchronous results run through the runtime control plane. Adapter declarations describe the evidence across server versions and roles. Each operation reviews the running task and connector prerequisites before creating a receipt. Offline mutations validate the approval again when applied.

Start with saved connections, let the user choose source and destination, and select the data scope independently. Preview type, index, routing and permission changes. Collect current actions, redacted exports and historical receipts in task details. Explain restrictions for the deployed profile and selected destination.

## Startup-discovered message destinations

Built-in NATS JetStream and external message destinations share `ConnectorProvider` and `ConfirmedPublisher`. The provider declares a product, profile, task options and packaged logo. It validates settings, performs read-only probes, identifies physical destinations and confirms publication. The runtime owns journal generations, leases, event order, checkpoints and subscription advancement. NATS keeps its V1 configuration, stream identity and `NATS_V1` receipts.

External destinations store an open product ID in V1 `product`. Product-specific fields are checked through `connectorOptions`. Options declared as part of physical identity contribute to the fingerprint. Credentials use existing connection bindings and worker projections. The first external profile accepts MySQL or PostgreSQL snapshot and incremental input with a local H2 journal. Connection selection, the task wizard and the capabilities page use the startup registry. Logos come from the provider's own JAR and use same-origin PNG URLs with content digests. Missing images use the generic icon.

Deploy these JARs on a trusted classpath. Use matching provider and dependency versions on the Controller and the executing Agent. Workers inherit the executor classpath. Without a provider, saved configuration is retained and the task reports `MESSAGE_CONNECTOR_NOT_INSTALLED`. Check the provider and SDK versions on each participating process before a rolling upgrade. Stage 1 exercised a standalone Controller with an independent Worker.

## Transactional JDBC and message source roles

A `JdbcTargetProvider` declares its transactional engine, product identity, options and logo through `ServiceLoader`. The provider owns endpoint validation, read-only catalogs, database identity, receipt layout checks and type mapping. The controller owns connection revisions and access. `JdbcSink` commits business data and its receipt together. Projection previews and table creation use the same type policy. Physical options contribute to the new profile's fingerprint. Built-in PostgreSQL keeps its V1 fingerprint and receipt format.

External JDBC configurations retain the product ID and `connectorKind: JDBC` for missing-provider diagnostics. The first engine profile uses PostgreSQL. Its external profile verifies the primary database, encoding and profile-specific type option. Catalog browsing exposes the current database and visible schemas. SQL workspace and external journals have their own qualification requirements.

A `MessageSourceProvider` receives login and capture settings derived from V1 configuration and yields complete transactions and native positions through `SourceAdapter`. NATS JetStream acknowledges the original delivery after the host journal callback succeeds. The broker can redeliver after journal refusal. Stream identity, consumer identity and sequence remain part of restart validation. A source configuration change creates a new adapter instance.

## Stage 3 · Analytical destinations and journal storage

An `AnalyticalTargetProvider` supplies connection checks, types, index plans and a confirmed publisher. The core owns task configuration, transaction delivery, leases and subscriber cursors. Built-in profiles retain their existing product IDs, fingerprints and receipts. Backup baselines and maintenance commands keep their dedicated paths.

External profiles retain their open product IDs and `connectorKind: ANALYTICAL`. The shared catalog, connection editor and wizard consume the registered option descriptors and same-origin logo. The ClickHouse Atomic example supplies its own `indexPolicy`. Options that affect physical structure contribute to the fingerprint. This profile supports MySQL snapshots and CDC following a snapshot with a local H2 journal.

The PostgreSQL `JournalStoreProvider` is discovered for a dedicated storage role. It owns the primary observation, layout checks and table-name migration diagnostics. The shared relational journal retains atomic commits of capture data and position, fencing, independent subscriber acknowledgments and garbage collection. Existing external journal configurations, schemas, tables and receipts remain compatible.

## Stage 3 · Key-value, documents and recovery

Redis key-value and MongoDB document destinations are loaded through `StatefulTargetProvider`. Each provider validates its endpoints, mappings and types and creates its native destination adapter. Redis AOF confirmation and MongoDB majority transaction receipts retain distinct native semantics. The host checks the writer lease and records destination identity and progress through a limited interface. Product IDs, configuration fingerprints, row keys and receipt formats are retained.

The PostgreSQL historical-start provider verifies the native slot and LSN at first start. An existing journal resumes at its durable position. Analytical targets can advertise native receipt verification. The host validates the durable cut and operation authority, while the product module checks its native receipt.

Execution eligibility follows each node's available providers. Previously admitted configurations and destination claims stay bound while an unavailable module blocks that task. Eligible tasks on the node continue. Restoring the module allows the original journal and native receipt to be resumed.

## Connector directory conventions

| Path | Purpose |
|---|---|
| `connectors/products/<product-module>/` | First-party product implementations. Each module owns its Provider, product configuration, and native read, write and recovery protocols. |
| `connectors/transports/` | Isolation and assembly for protocol clients and SDKs. Existing modules include the Pulsar, RabbitMQ Stream and Hive client dependencies. |
| `connectors/jdbc/` | Separate packaging for vendor JDBC drivers. |
| `connectors/examples/` | Independently built integration examples for connector authors. |

ClickHouse and Doris each own their Provider, native catalog, batch writes and receipt verification. The ClickHouse module also owns HTTP snapshot reads. The runtime keeps the common JDBC snapshot orchestration used by Doris, authorization, journals, leases and destination dispatch. Each analytical target module registers its own service. [ClickHouse module](../../../connectors/products/clickhouse/pom.xml) · [Doris module](../../../connectors/products/doris/pom.xml)

## Repository layout for native snapshot connectors

OpenSearch, Qdrant, and Apache AGE are under `connectors/products/`. The default Maven distribution bundles their `NativeSnapshotProvider` implementations and discovers them through `ServiceLoader`. Each module also builds a separate JAR for external assembly.

| Product | Module path | Maven coordinates |
|---|---|---|
| OpenSearch | `connectors/products/opensearch/` | `io.github.rivomesh:rivomesh-opensearch-snapshot-provider` |
| Qdrant | `connectors/products/qdrant/` | `io.github.rivomesh:rivomesh-qdrant-snapshot-provider` |
| Apache AGE | `connectors/products/apache-age/` | `io.github.rivomesh:rivomesh-apache-age-snapshot-provider` |

The verified and deployed CSV connector is under `connectors/products/csv/` and uses `SnapshotFileProvider` for mounted-file snapshots. Build and load its JAR separately. Directory placement follows maintenance ownership. Maven distribution profiles govern default assembly. [CSV assembly](../../../connectors/products/csv/README.md)

CSV and Parquet share `SnapshotFileProvider`. Parquet preserves the legacy V1 configuration and file ownership for document sources, document destinations and keyed relational destinations. The default distribution bundles Parquet. Operators can also load it separately with the external core. [Parquet assembly](../../../connectors/products/parquet/README.md)

MongoDB snapshots, Change Streams and destination writes share the `mongodb-target` artifact. Redis KV capture, read-only queries and destination writes share the `redis-target` artifact. Existing tasks use their current product IDs, and Redis Streams runs through the messaging path.

HTTP Receipt, PostgreSQL Text, and ClickHouse Atomic remain under `connectors/examples/` as integration examples for message, JDBC, and analytical destinations.

Product directories use the product or file format name. The MongoDB, Redis, CSV, Parquet, OpenSearch, Qdrant and Apache AGE paths are `mongodb`, `redis`, `csv`, `parquet`, `opensearch`, `qdrant` and `apache-age`. Maven coordinates identify the packaged artifacts and V1 product IDs identify existing tasks.

`CatalogSnapshotProvider` supplies ClickHouse, Doris and StarRocks snapshot sources and the StarRocks snapshot target. `DatabaseSourceProvider` opens the PostgreSQL, MongoDB and Redis KV sources. The runtime maps V1 fields to each product's settings. The analytical products own their task structure reads, and the MongoDB module owns its native catalog and queries. The runtime owns journals, leases, access control and cross-product admission.

## Acceptance layers

1. Run shared module fixtures. Verify snapshot to CDC, boundaries, reconnect and lost history for sources. Verify receipts, physical identity, repeated delivery and lost acknowledgment for destinations. Verify atomicity, subscriber isolation and writer fencing for journals.
2. Test native combinations. Start with MySQL to PostgreSQL, PostgreSQL to Kafka and the H2 journal. The declared profiles determine additional versions, topologies, native types and faults to test.
3. Register trusted modules in the Maven distribution. Verify binary and persistent-state compatibility with an existing task and original volumes, then verify module paths, release materials and startup entry points.

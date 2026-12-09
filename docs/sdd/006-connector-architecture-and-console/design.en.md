# Connector and runtime design

[Specification](spec.en.md) · [Plan](plan.en.md) · [中文](design.md)

## Dependencies and assembly

`connector-api` defines capture, delivery, journals, conversion and capability descriptors. Product modules depend on these public interfaces. `core` orchestrates cross-target retries, journal acknowledgment and common previews. `runtime` registers bundled connectors and assembles the CLI, Controller, Agent, Worker and console. Product modules receive typed data, connection and receipt interfaces. The pilot retains persisted formats, product IDs and synchronization fingerprints.

## Product categories and runtime contracts

| Category | Entry points | Product-owned behavior |
|---|---|---|
| Transactional databases | `DatabaseSourceProvider`, `JdbcTargetProvider` | Native capture positions, SQL dialects, types and bindings, and receipt verification. The shared JDBC sink commits business data and its receipt in one transaction. |
| Analytical databases | `CatalogSnapshotProvider`, `DatabaseSourceProvider`, `AnalyticalTargetProvider`, `JdbcAnalyticalProfile` | Native catalogs, snapshot reads, batch writes, and receipts. Product profiles also qualify shared PostgreSQL JDBC engines. |
| Messaging systems | `MessageSourceProvider`, `ConnectorProvider` | Broker partitions or stream positions, message encoding, and publishing confirmation. Source acknowledgment advances after the journal persists the message. |
| Document and key-value stores | `DatabaseSourceProvider`, `StatefulTargetProvider` | Object types, native writes, and native receipts. A provider can opt into `DataWorkspaceProvider` for a read-only workspace. |
| Graph, search, and vector stores | `NativeSnapshotProvider` | Native catalogs, projection, snapshot boundaries, and sealing. Apache AGE, OpenSearch, and Qdrant use this contract. |
| Files | `SnapshotFileProvider` | Mounted dataset reads and writes, file encodings, previews, and snapshot publication. |
| Synchronization journal | `JournalStoreProvider` | Connections, transaction dialect, compatible layout, and optional candidate placement probing. The core retains journal ownership, leases, positions, and writer handoff. |

A product JAR can register several roles. Redis key-value writes and Streams acknowledgment use the stateful and messaging contracts respectively. The capability directory shows the verification scope for each role and profile. Transactional JDBC and batch load profiles use the shared engines they declare.

## Position, acknowledgment and state

| Boundary | Semantics |
|---|---|
| Source position | Bind the protocol, logical source identity and native position. The matching adapter compares positions and checks retention. Message sources define individual partition positions and acknowledgment rules. |
| Journal record | Commit complete transactions, schema references and capture positions atomically. A subscription consumes one journal generation and sequence. Advance subscriptions independently and retain the earliest required replay position. |
| Destination receipt | Bind the task, subscription, journal generation, physical destination and acknowledged sequence. Document each product profile's guarantees. SQL commit, visible batches and broker publication have distinct proof. |
| Conversion plan | Bind source schema version, physical destination, routing, type policy and plan digest. Share the plan between preview and apply. Define missing fields, nulls, precision loss, primary-key changes and constraint downgrade explicitly. |
| Versions | Task YAML uses V1. Events, position encoding, receipts and the SPI record versions independently. Pause with a recognizable error when a persistent format is unknown. |

A lost commit response requires native receipt and journal generation verification before acknowledgment or retry. Cover changed source identity, replacement destinations, expired history and stale writer leases in fault tests. Verify fault domains for control state, journal data and business destinations independently. Document the active-task behavior during control loss per deployment profile.

The `rivomesh-connector-api` artifact retains the Java class names and V1 payloads of the shared contracts. Product compatibility artifacts carry their original message recovery protocols. `ConnectorProtocol` names each boundary independently. Capture transactions and the legacy checkpoint DTO have an implicit V1 format. Source positions use `formatVersion` and message envelopes use `version`. The writer validates a native receipt against its stored task, subscription, generation and destination authority before the dispatcher compares sequence, transaction ID and projected content hash. The stored journal layout and each product's native receipt encoding keep their own versions. An unknown source position version blocks capture progress; readers verify message envelope versions before using them for recovery.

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

External JDBC targets use the shared transactional engine. When the source profile requires database separation, the core uses the actual destination connection to verify physical identity through the source contract. Read-only preflight runs the same check. Workers verify each connection before initialization or writes. Older source modules can reuse their existing opened-connection identity hooks.

An independent JDBC engine declares `Engine.PROVIDER` and a stable engine ID, and supplies the driver, dialect, bootstrap, and receipt layout. The ID participates in the new profile's fingerprint. Table browsing and permission review use the product's own callbacks. Existing PostgreSQL-compatible profiles retain their engine, catalog fallback, and fingerprints. Provider `TaskProfile` declarations supply the source products and modes to both the wizard and backend. The host retains local journal admission, target checks and recovery boundaries, as well as the atomic commit of row changes and receipts. Incremental-only baselines and advanced maintenance require separate qualification.

Sources can opt into physical database separation checks with `requiresOpenedJdbcIdentity()`. Preflight invokes the check on a read-only connection. The Worker checks the actual external JDBC connection before initialization and writes. A journal installed through an external Provider also requires an actual connection check for opted-in sources.

A `MessageSourceProvider` receives login and capture settings derived from V1 configuration and yields complete transactions and native positions through `SourceAdapter`. NATS JetStream acknowledges the original delivery after the host journal callback succeeds. The broker can redeliver after journal refusal. Stream identity, consumer identity and sequence remain part of restart validation. A source configuration change creates a new adapter instance.

An external message source adds a `MessageSourceProvider` implementation, build descriptor, and `META-INF/services/io.github.rivomesh.api.MessageSourceProvider` in its product module. The Provider declares a stable profile, event namespace, task options, and optional Logo. The wizard renders the declared options and the task persists the `MESSAGE_SOURCE` role. Connection bindings supply the endpoint and credentials. Options that identify the physical capture resource are part of the fingerprint. The Provider validates destination combinations and advances the broker acknowledgment after the journal commits.

### Message product modules

`products/messaging/` owns message product SDK integration, source and target profiles, branding and recovery entry points. Redis Streams ships in the same Provider JAR as `products/nosql/redis`. `messaging/compatibility-v1/` declares the original YAML layout. Each product supplies the types and defaults of its source fields through `host-compatibility/`. New products use Provider discovery and `connectorOptions`.

`connector-api` defines the message recovery SPI, authorization scope, notice requests, and receipt review contracts. Runtime coordinates task state, durable record access, transaction fencing, and authorization. The Kafka product owns V1 notices, receipts, signatures, and grant encoding through its `wire/`, `protocol/`, and `recovery/` modules. The product compatibility catalog supplies legacy field names and HTTP identifiers.

Message products own capture, native positions, publishing, receipt verification, and brand assets. RabbitMQ keeps Queue, Stream, and Super Stream in one product with their distinct position and receipt formats. Kafka keeps the business protocol and the isolated Kafka 4.1 Topic ID client in separate Maven artifacts under the same product.

| Product module | Source and target responsibilities |
| --- | --- |
| `kafka/` | Topic capture, raw relay, event publication, and fixed-topic receipts |
| `rabbitmq/` | AMQP Queue and Stream capture, AMQP, Stream and Super Stream publication, and retained receipts |
| `pulsar/` | Persistent topic capture, subscription positions, publishing and dedicated-topic receipts |
| `rocketmq/` | Queue capture, consumer-group positions, publishing and verification of the preceding receipt |
| `activemq-artemis/` | CORE queue capture, retained positions, and publication receipts |
| `activemq-classic/` | OpenWire capture, Jolokia verification, retained positions and publication receipts |
| `emqx/` | MQTT 5 QoS 1 subscription and publishing |
| `ibm-mq/` | MQI persistent-queue capture and commit confirmation with the separately supplied IBM MQ SDK |
| `nats-jetstream/` | Native stream positions and receipts through message source and destination Providers |
| `redis/` | Redis Streams Providers in the same module as the Redis key/value roles |

Products register `MessageSourceProvider` and `ConnectorProvider` through ServiceLoader to supply `SourceAdapter` and `ConfirmedPublisher` to the engine. A publisher declares when the engine must persist an initial receipt before sending and how to resume an offline destination introduction. Kafka, RabbitMQ (Queue and Stream), Pulsar, RocketMQ, ActiveMQ Classic, ActiveMQ Artemis, EMQX, and IBM MQ map their original fields through product-owned `broker-message-bindings-v1.json` descriptors. V1 task fingerprints, positions, receipts, and asset URLs retain their original form. NATS JetStream and Redis Streams use their existing Provider registrations.

An external core can load NATS JetStream, Redis Streams, EMQX, IBM MQ, Pulsar, RocketMQ, ActiveMQ Classic, and ActiveMQ Artemis independently. The catalog keeps legacy product IDs and shows installation guidance when a module is missing. An external EMQX installation also includes the Paho MQTT 5 client. Connecting to IBM MQ requires the vendor MQI SDK. Kafka and RabbitMQ can also be loaded independently. Their Providers implement raw relay, native topic and receipt observations, notice transactions, Stream topology, and the prepared RabbitMQ origin and write-exclusion checks. The host coordinates authorization, journal commits, receipt fencing, and distributed claims. V1 wizards and connection bindings retain their original fields. [External assembly acceptance](../../../tests/broker-message-provider-v1.py)

The product compatibility descriptors own V1 source and destination fingerprint fields, default ports, supported source pairs, and the consumer resource shown in task details. Product Providers validate broker profiles. The host coordinates conflicts across tasks, durable journals and Ratis approvals. Legacy bindings preserve the existing YAML and console fields. [Kafka compatibility descriptor](../../../connectors/products/messaging/kafka/compatibility/META-INF/rivomesh/broker-message-bindings-v1.json)

Saved message connections use the protocols, source and target aliases, and binding fields declared by each product. Task export strips those connection fields and import binds them from the pinned connection revision. Credential replacement uses the existing endpoint comparison, including optional TLS and fallback addresses for streams. Product console resources declare wizard choices, ordering, endpoint examples, and selected connection-role fields. The connection registry retains its V1 storage format and credential-change checks. [Console declaration example](../../../connectors/products/messaging/rabbitmq/compatibility/console/message-profiles.js)

An external database source implements `DatabaseSourceProvider.NativeSettings` and uses the `DATABASE_SOURCE` role. Binding places the resolved endpoint in `source.jdbc.url`. Register `DataWorkspaceProvider` in the product JAR to expose a managed connection, read-only catalog and workspace, and optional Logo. Sources with projected structure can opt into the task structure view. The source supplies the snapshot cut and native positions. The host manages the journal generation, Worker restarts, and delivery receipts.

External native snapshot sources and targets persist the `NATIVE_SNAPSHOT` role. The console and CLI can identify a missing module from the saved role. Existing Apache AGE, OpenSearch, and Qdrant snapshot tasks retain their V1 encoding.

## Stage 3 · Analytical destinations and journal storage

An `AnalyticalTargetProvider` supplies connection checks, types, index plans and a confirmed publisher. The core owns task configuration, transaction delivery, leases and subscriber cursors. Built-in profiles retain their existing product IDs, fingerprints and receipts. Backup baselines and maintenance commands keep their dedicated paths.

External profiles retain their open product IDs and `connectorKind: ANALYTICAL`. The shared catalog, connection editor and wizard consume the registered option descriptors and same-origin logo. The ClickHouse Atomic example supplies its own `indexPolicy`. Options that affect physical structure contribute to the fingerprint. This profile supports MySQL snapshots and CDC following a snapshot with a local H2 journal.

An analytical provider with its own batch writer can declare `Engine.PROVIDER` and a stable engine ID. The engine ID contributes to the fingerprint of a new profile. The provider still owns publication confirmation. Profiles using the original engine enum retain their fingerprints and preflight fields.

The PostgreSQL `JournalStoreProvider` is discovered for a dedicated storage role. It owns the primary observation, layout checks and table-name migration diagnostics. The shared relational journal retains atomic commits of capture data and position, fencing, independent subscriber acknowledgments and garbage collection. Existing external journal configurations, schemas, tables and receipts remain compatible.

A new relational journal product supplies a unique product ID and a stable profile ID. Its `JournalStoreProvider` supplies the connection profile, transaction dialect, probing, and layout validation. The product JAR registers the implementation in `META-INF/services/io.github.rivomesh.api.JournalStoreProvider`. Saved journal connections use the existing `SINK` credential binding. The product and profile IDs participate in the fingerprint for new journal profiles. Legacy V1 tasks retain their original fingerprint rules. Providers must support the shared relational journal protocol. Managed handoff and legacy physical object migrations have their own capability requirements.

The restricted SQL workspace parses allowed projections and equality filters in the host, which also binds parameter values and enforces authorization, timeouts, result limits, and auditing. The PostgreSQL module receives a typed query without parameter values through `RestrictedJdbcQueryProvider.Dialect` and owns native SQL generation and physical column type checks.

## Stage 3 · Key-value, documents and recovery

Redis key-value and MongoDB document destinations are loaded through `StatefulTargetProvider`. Each provider validates its endpoints, mappings and types and creates its native destination adapter. Redis AOF confirmation and MongoDB majority transaction receipts retain distinct native semantics. The host checks the writer lease and records destination identity and progress through a limited interface. Product IDs, configuration fingerprints, row keys and receipt formats are retained.

The PostgreSQL historical-start provider verifies the native slot and LSN at first start. An existing journal resumes at its durable position. Analytical targets can advertise native receipt verification. The host validates the durable cut and operation authority, while the product module checks its native receipt.

Execution eligibility follows each node's available providers. Previously admitted configurations and destination claims stay bound while an unavailable module blocks that task. Eligible tasks on the node continue. Restoring the module allows the original journal and native receipt to be resumed.

## Connector directory conventions

| Path | Purpose |
|---|---|
| `connectors/products/<category>/<product-module>/` | First-party product implementations. Each module owns its Provider, product configuration, and native read, write and recovery protocols. |
| Client submodules inside products | Native clients that need separate artifacts are packaged with their products, including HiveServer2 and Kafka Topic ID. |
| `connectors/jdbc/` | Separate packaging for vendor JDBC drivers. |
| Optional profiles within product directories | Independently built integrations for connector authors. |

Implemented analytical products live under [`connectors/products/analytical/`](../../../connectors/products/analytical). Each module registers the services for its supported roles.

| Product | Product-owned behavior |
|---|---|
| ClickHouse and Doris | Catalog snapshots, batch writes, native receipts and recovery declarations. |
| StarRocks | JDBC snapshots and a sealed snapshot target, with the existing PostgreSQL source and snapshot-only admission rules. |
| Hive | HiveServer2 client, snapshots and ACID target, HDFS baseline, catalog, SQL session and receipts. |
| GBase 8a | Express snapshot source, export baseline, batch writes, catalog and native receipts. The vendor JDBC driver is supplied separately. |
| Greenplum and Cloudberry | Product profiles for MPP version, coordinator, heap and index behavior used by shared JDBC capture, target and external journal flows. |

The shared runtime owns authorization, scheduling, checkpoints, leases and the order of receipt confirmations. Hive and GBase 8a use contracts including `AnalyticalOperations` and `AnalyticalCatalog`, preserving V1 YAML fields, fingerprints and native receipt formats. Existing role and version declarations live with their products. The external core discovers implementations from installed product JARs and retains V1 product identifiers and missing-module diagnostics.

V1 tasks share an analytical options parser. Hive and GBase 8a retain their existing YAML option and baseline groups, while their Providers supply the schemas and defaults. Saved connections and console wizards use product compatibility resources for roles, endpoints, branding, and configuration rules. Greenplum and Cloudberry share MPP catalog and JDBC permission checks, with product profiles supplying driver selection, version checks, and native behavior.

V1 Hive and GBase 8a tasks bind their product IDs to the shared analytical target engine. ClickHouse and Doris own their native option types. Earlier public Java types remain available for binary compatibility with compiled Providers. MPP profiles supply catalog conditions for ordinary tables and ownership objects. Product manifests assemble the legacy brand assets and operator manuals at their existing console paths. The source object picker uses product-owned catalog declarations.

### V1 analytical and messaging product identifiers

MPP JDBC uses shared task, target, and external journal execution. Connections and tasks persist their V1 product IDs. The Worker uses the ID to select the product profile for snapshots, permission checks, receipts, and journal DDL.

Messaging `compatibility/` directories own legacy YAML profiles, console text and capability entry points. The shared console uses these profiles for protocol groups, role-specific options and recovery actions. Kafka’s `host-compatibility/` directory owns V1 recovery routes, approval validation, fixed-topic configuration validation and journal evidence I/O. Both distributions compile these legacy host adapters and register the HTTP routes through ServiceLoader. Installing or removing the native Kafka Provider preserves the stored configuration, approval and receipt formats. New messaging products use the common source, destination and publisher contracts.

The shared Worker launcher accepts a grant bound to the exact configuration digest. The product profile reserves the environment variable, and the launcher passes the grant only to the corresponding Worker. The host still controls authorization, transactional persistence and Ratis command application. Those boundaries retain the legacy Kafka command and evidence types. [Build assembly](../../../build/AssembleConnectorCatalog.java) · [Messaging compatibility fixture](../../../tests/broker-message-provider-v1.py)

Messaging product catalogs declare resource claim keys, preceding-receipt eligibility, gap-notice routing, offline append rules, and connection form fields. The shared runtime handles approvals, leases, journal commits, and task placement. Existing tasks retain their resource keys and error codes. Product descriptors own message-target form controls, defaults, display conditions and native validation. Kafka fixed physical-topic recovery uses a product capability declaration and the notice SPI. The RabbitMQ module validates prepared-vhost admission, native reservations and the initial receipt. Existing CLI aliases, Ratis command types and persistent fields remain compatible. The core still signs approvals, checks leases, commits journal transactions and schedules Workers.

Message product profiles also declare browsable resource names, page bounds, connection schemes, role admission, and when a changed connection requires credential re-entry. The core dispatches to discovered Providers and owns pagination and the existing connection wire format. Product assets supply the task wizard's source fields, V1 mapping rules, and allowed destination pairs. The RabbitMQ profile groups Queue and Stream for catalog display. Historical Kafka Ratis commands, journal tables, approval evidence, and V1 fields remain host compatibility interfaces.

The connection editor, object chooser, and task binding share the same product console profile for fields, aliases, and resource types. Kafka supplies notice publication and native receipt reconciliation through the journal-intent and commit-fence contract. The core obtains the publisher before persisting a skip intent. Upgrade the external Kafka JAR with the core for notice publication and transaction skips.

A product profile projects saved connection roles into the V1 task fields. Product profiles declare the role fields, defaults, update semantics and rejection codes. The core reads and writes the original flat fields so old and new builds can read each other’s encrypted connection records. Products declare how bootstrap addresses and stream endpoints populate the task. The Kafka profile supplies the fixed-Topic security policy, append conditions, preview envelope key, and codes. The host uses the shared preview path to coordinate the original journal cut and Ratis resource claim. The RabbitMQ profile supplies its prepared-vhost owner field and review budget, receipt flag, and fingerprint fields. Misplaced options keep their V1 rejection codes.

The messaging directory contains Kafka, Pulsar, RocketMQ, ActiveMQ Artemis, ActiveMQ Classic, IBM MQ, EMQX, RabbitMQ, and NATS JetStream implementations. The RabbitMQ module supplies the Queue and Stream roles, including Super Stream under the Stream role. Redis Streams is supplied by the Redis NoSQL module. The HTTP receipt Provider is an external example. Assessment entries such as Redpanda, Mosquitto, and SQS lack independent Providers.

## Repository layout for native snapshot connectors

OpenSearch, Qdrant, and Apache AGE are under `connectors/products/`. The default Maven distribution bundles their `NativeSnapshotProvider` implementations and discovers them through `ServiceLoader`. Each module also builds a separate JAR for external assembly.

Independent products using `CatalogSnapshotProvider` persist a `CATALOG_SNAPSHOT` role marker for each configured direction. Source and destination each verify their provider role. The built-in V1 profile keeps its existing wire format. Saved connection bindings add the marker for external products. Handwritten YAML can declare the same marker explicitly.

| Product | Module path | Maven coordinates |
|---|---|---|
| OpenSearch | `connectors/products/search/opensearch/` | `io.github.rivomesh:rivomesh-opensearch-snapshot-provider` |
| Qdrant | `connectors/products/vector/qdrant/` | `io.github.rivomesh:rivomesh-qdrant-snapshot-provider` |
| Apache AGE | `connectors/products/graph/apache-age/` | `io.github.rivomesh:rivomesh-apache-age-snapshot-provider` |

The verified and deployed CSV connector is under `connectors/products/lakehouse/csv/` and uses `SnapshotFileProvider` for mounted-file snapshots. Build and load its JAR separately. Directory placement follows maintenance ownership. Maven distribution profiles govern default assembly. [CSV assembly](../../../connectors/products/lakehouse/csv/README.md)

CSV and Parquet share `SnapshotFileProvider`. Parquet preserves the legacy V1 configuration and file ownership for document sources, document destinations and keyed relational destinations. The default distribution bundles Parquet. Operators can also load it separately with the external core. [Parquet assembly](../../../connectors/products/lakehouse/parquet/README.md)

External mounted-file products implement `SnapshotFileProvider.snapshotPeers(role)` to declare JDBC targets for file import and database sources for file export. An empty declaration excludes that role from task pairings. The default uses the V1 compatibility catalog. The controller publishes the same pairing metadata to the wizard. The runtime checks the installed peer, snapshot-only mode, and relational snapshot support on the opened source adapter. External JDBC targets retain their local-journal, target structure, and receipt constraints. New bound tasks persist the JDBC target role so a removed JAR can be identified precisely.

MongoDB snapshots, Change Streams and destination writes share the `mongodb-target` artifact. Redis KV capture, read-only queries and destination writes share the `redis-target` artifact. Existing tasks use their current product IDs, and Redis Streams runs through the messaging path.

HTTP Receipt, PostgreSQL Text, and ClickHouse Atomic live in their product directories as optional profiles for message, JDBC, and analytical destinations. Build and install them separately.

Product directories use the product or file format name. The MongoDB, Redis, CSV, Parquet, OpenSearch, Qdrant and Apache AGE paths are `mongodb`, `redis`, `csv`, `parquet`, `opensearch`, `qdrant` and `apache-age`. Maven coordinates identify the packaged artifacts and V1 product IDs identify existing tasks.

MongoDB, Redis and HBase keep old task declarations and console compatibility resources under `compatibility/` in each product directory. The build merges these fragments with the shared catalog. The bundled and external-products artifacts preserve legacy product IDs, configuration fields, brand URLs and missing-provider guidance. Redis KV and Streams share the Jedis connection wrapper inside the Redis product module.

`CatalogSnapshotProvider` supplies ClickHouse, Doris and StarRocks snapshot sources and the StarRocks snapshot target. `DatabaseSourceProvider` opens the PostgreSQL, MongoDB and Redis KV sources. The runtime maps V1 fields to each product's settings. The analytical products own their task structure reads, and the MongoDB module owns its native catalog and queries. The runtime owns journals, leases, access control and cross-product admission.

## Transaction boundaries for cross-database JDBC cutover

`JdbcCrossDatabaseRoutes.CutoverStore` owns participant database operations. These include creating the reservation namespace, reading and updating cutover reservations, reading the cutover receipt, and retiring the original destination's write fingerprint. The PostgreSQL module executes this SQL on the host-supplied connection and preserves the existing table names, state values, and receipt layout.

The host verifies approval, failure evidence, snapshot and subscription cuts, and coordinates prepare, commit, and crash recovery. Native SQL remaining in same-database cutover, bucket expansion, and destination metadata maintenance can follow the same boundary. Control-plane storage and the wire-protocol primitives shared with GaussDB and openGauss retain their own boundaries.

## JDBC destination receipt fingerprints

Maintenance workflows use `JdbcReceiptFingerprints` to read and change destination job receipts. Every scope includes the pipeline and subscription, with generation, transaction sequence or lease epoch as required by the workflow. Mutations match the expected fingerprint. The host still verifies the affected-row count and coordinates the journal, ownership and receipts in the same transaction. The PostgreSQL module supplies the capability, and other products can implement it if their receipt semantics match.

Same-database routing, cross-database cutover, bucket exchange and expansion, staged repartitioning, rekeying and target addition share this contract. Table ownership release uses the shared JDBC ownership registry. The host transaction still updates the journal's job fingerprint.

## JDBC observation, admission, and wizard capabilities

`JdbcTargetProvider.observationProperties` sets driver-specific properties for connection tests and catalog browsing. PostgreSQL supplies login, connect, and read timeouts in seconds. Other engines can return properties in their own units. The shared JDBC engine checks column and primary key shape. `JdbcTargetDialect.checkBusinessDependencies` checks native foreign keys and triggers, and `JdbcTargetMaintenance.ReferentialAction` standardizes referential actions. The host continues to verify the ownership of related tables and allowed actions.

`JdbcTargetProvider.recoveryCapabilities` declares the profiles an installed provider implements. Recovery still verifies the source scope, target receipts, write fences, and leases. Co-located DDL, cross-database cutover, and bucket exchange or expansion use their established transaction and journal boundaries. Admission to existing baselines, H2 checkpoint reconstruction, automatic failover, target adoption, and unique constraint restoration also checks the installed provider's capabilities.

An external JDBC target can admit an incremental-only task when its task profile allows the mode and the provider supplies `VERIFIED_BASELINE`, a target dialect, and transactional maintenance. The Worker compares the locked target against the durable source snapshot before committing ownership and a snapshot receipt. External profiles retain local-journal admission.

The Controller publishes the source `CaptureWizard`, target `Wizard`, and recovery capabilities. The wizard uses those declarations for publication scope, explicit historical positions, failover slots, indexes, and sharding. The compatibility catalog maps V1 products and field groups, supplies defaults for older providers, and reads legacy referential action codes. New engines declare their capabilities and usable implementations explicitly. Existing tasks keep their fingerprint, durable position, and receipt formats.

## Shared maintenance transactions and the PostgreSQL JDBC module

`JournalStoreProvider.targetMaintenance` declares JDBC target engine compatibility and co-located or cross-database maintenance. A cross-database journal profile also reads cut receipts. Routing, cross-database cutover, bucket maintenance, adoption, and unique restoration continue to verify their transaction boundaries, physical databases, accounts, and receipts. Earlier PostgreSQL journal providers use the V1 defaults. New journal products opt in explicitly.

Database sources declare catalog levels and explicit table selection through `ObjectScope`. The Controller publishes those declarations to the connection catalog and wizard. Task configuration checks explicit table scope against the same declaration. External JDBC targets continue to share `TaskProfile` for source products and synchronization modes. The V1 wizard uses established relational pairings, field groups, and mappings.

`TemporalValues` in `connector-api` derives comparison, correction, and JDBC read-back rules from persisted column semantics. Old journals can replay with the same rules when the source connector is absent. `runtime/control-store-jdbc` owns the platform control-store dialect, database clock, lock keys, and default session initialization. An installed product's JDBC session provider takes priority. A standalone deployment can supply the PostgreSQL JDBC client separately and use the platform's default session policy. `pgjdbc-client` wraps the driver and endpoint parser. `pg-sql-compat` provides shared catalog, session initialization and SQL value conversion. PostgreSQL, openGauss, and GaussDB use `pg-logical-decoder` on the product side. The PostgreSQL product retains its source, destination, journal and workspace SPI registrations.

## Acceptance layers

1. Run shared module fixtures. Verify snapshot to CDC, boundaries, reconnect and lost history for sources. Verify receipts, physical identity, repeated delivery and lost acknowledgment for destinations. Verify atomicity, subscriber isolation and writer fencing for journals.
2. Test native combinations. Start with MySQL to PostgreSQL, PostgreSQL to Kafka and the H2 journal. The declared profiles determine additional versions, topologies, native types and faults to test.
3. Register trusted modules in the Maven distribution. Verify binary and persistent-state compatibility with an existing task and original volumes, then verify module paths, release materials and startup entry points.

The default distribution loads the H2 2.2.224 embedded storage provider. The managed local journal keeps its checkpoints and receipts. The H2 Database TCP profile registers source, JDBC target, SQL workspace and external journal providers. It reads full table snapshots and accepts snapshot and incremental delivery from qualified sources. The Kafka product compiles its notice ledger, physical publication evidence and first-send intent in `recovery/`. The host supplies connections, object names and verified task scope. The external-products core retains the durable format and can omit the physical receipt implementation.

The GBase 8a V1 connection profile supplies its default destination port for resource identity. The Kafka recovery module registers physical receipt I/O, first-send intent, receipt verification and publication observation through service discovery. The host passes the fenced transaction scope and coordinates task state, authorization and audit. The H2 destination stores JSON and TIME as text. Zoned source timestamps use UTC at microsecond precision. An external H2 journal verifies its native engine on the opened connection to establish separation from a PostgreSQL source. Same-engine profiles still verify the source database identity.


### Selecting distribution products

The build selects optional product dependencies by `category/product`. The full distribution preserves the existing defaults. The `none` selection retains default local storage and legacy message recovery support unless their external switches are enabled. Distribution and plugin packaging supply the H2 Database TCP providers and other product providers. The shared control-store PG JDBC client can be supplied separately. Every product remains independently buildable with its dependencies through Maven's reactor selection.


### Embedded storage and broker recovery

`EmbeddedStorage` supplies native local JDBC connections, journal dialect, backup, exclusive access, catalog migration, and legacy target values. The product's `local/` module supplies the H2 implementation and the local journal's listener default. The wizard labels the storage mode as a local persistent volume. Product-dependent regressions in `tests/connectors/` run through the existing Maven test entry point. The V1 embedded target ID remains internal and task import continues to reject embedded endpoints.

Kafka transport lives in `protocol/`. The `recovery/` artifact supplies the physical receipt, first-send history, and notice ledger. The runtime owns task lifecycle, authorization, auditing, and commit fencing. The product catalog declares the V1 paths, signed input names, and stable faults. The compatibility types retain their original wire fields. The generated dependency POM selects optional host support, and ServiceLoader discovers the compiled implementations.


### Kafka notices and first-send history

The host uses `MessageNoticeRecovery` and `PublicationHistory` to represent notices, approvals, receipts, and first-send history. Kafka's `recovery/` provider owns writer validation, notice encoding, native receipt conversion, history signatures, and worker grants. Existing V1 JSON fields, signature domains, notice IDs, and receipts remain compatible. The host manages task authorization, audit, leases, and the commit fence. Operations requiring native Kafka recovery report a missing provider when its module is absent.

### Optional profiles, pairing, and saved connection V1 records

Standalone profiles keep their own POM, services and logo in their product directories. The product build descriptor controls default assembly. New product directories use the existing Maven discovery.

Targets can declare source products, synchronization modes and external journal products in `TaskScope.Pairing`. Task validation and the wizard catalog consume that declaration. Existing JDBC `TaskProfile` declarations map to the same contract. The host still checks source positions, target baselines, receipts and execution-specific limits. An external JDBC source uses `DATABASE_SOURCE` to enter its installed `Configured` provider. Products with a JDBC workspace and an object scope can use schema and table selection in the wizard.

OceanBase and MySQL share JDBC snapshots, row conversion and metadata permission checks. openGauss and GaussDB share the JDBC driver, catalog helpers and connection identity checks. The GaussDB product keeps its commercial topology and replication policies. `SavedConnectionV1` owns the persisted connection format while the connection registry owns encryption and storage.

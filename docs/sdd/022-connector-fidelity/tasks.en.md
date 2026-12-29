# RM-SDD-022 · Frozen tasks v0.1

[Order and boundaries](plan.en.md) · [Cases](baseline.json) · [Verdicts](acceptance.en.md) · [中文](tasks.md)

Follow dependencies. Each task covers only its listed scope and matching AC. Product tasks also cover all matching owner rows in baseline.json. No family-wide inference. Apply acceptance rules to boundary cases. Review new scope separately.

<!-- FD-INDEX -->

- [x] T-FD-01 Product inventory · M0 · P0 · DONE
  - Requires — · Area `docs`
  - **Deliver** Read-only inventory of all roles, queue alias and owners
  - **Boundary cases** Report duplicate IDs, omissions and workspace asymmetry
  - **Excluded** No regrading or live refresh

- [x] T-FD-02 Resource and type descriptors · M0 · P0 · DONE
  - Requires FD-01 · Area `SPI`
  - **Deliver** Optional descriptor SPI, stable refs, versioned values and extensions
  - **Boundary cases** Round-trip duplicate binary headers, nested missing fields and trailing zeros. Old provider returns UNKNOWN
  - **Excluded** No Cell enum or legacy encoding changes

- [x] T-FD-03 Stage-specific fidelity · M0 · P0 · DONE
  - Requires FD-02 · Area `policy`
  - **Deliver** Pure grade function with stable reason and path
  - **Boundary cases** Same value with different type, unresolved condition, inapplicable stage and verified lossy case
  - **Excluded** No database or SDK calls

- [x] T-FD-04 Planning and admission · M0 · P0 · DONE
  - Requires FD-03 · Area `planner`
  - **Deliver** Immutable plan, per-sink checks, identity recheck and drift pause
  - **Boundary cases** One of two sinks fails before activation. Reject snapshot-only decoder for CDC, missing TRUNCATE, key collisions and recreated objects
  - **Excluded** No automatic repair, rerouting or rebasing

- [x] T-FD-05 Journal, replay and legacy tasks · M0 · P0 · DONE
  - Requires FD-03 · Area `replay`
  - **Deliver** Legacy default, integer flag and two named profiles plus new versioned plan
  - **Boundary cases** Upgrade and resume. Crash after durable append and after target commit before acknowledgement. Reject changed plan with old cursor
  - **Excluded** No rewriting logs or old event IDs

- [x] T-FD-06 GaussDB same-product and PostgreSQL targets · M1 · P0 · DONE
  - Requires FD-04, FD-05 · Area `SQL`
  - **Deliver** GaussDB pair and PostgreSQL destination across existing centralized, CN and DN modes
  - **Boundary cases** Stop on duplicate or reordered CN transactions. Reject combined mode without DN handoff and preserve time semantics
  - **Excluded** No production CSN repair or new topology

- [x] T-FD-07 PostgreSQL pairs · M1 · P0 · DONE
  - Requires FD-04, FD-05 · Area `SQL`
  - **Deliver** New and empty existing tables, old integer and scalar profiles
  - **Boundary cases** Non-one array bound, domain mismatch, changed enum order and unknown extension
  - **Excluded** No extension installation or slot management

- [x] T-FD-08 MySQL pairs · M1 · P0 · DONE
  - Requires FD-04, FD-05 · Area `SQL`
  - **Deliver** InnoDB named and legacy paths
  - **Boundary cases** Padded binary key, collation collisions and keyless duplicates. Block ambiguous addressing
  - **Excluded** No legacy default changes

- [x] T-FD-09 MySQL-compatible products · M2 · P1 · DONE
  - Requires FD-08 · Area `SQL`
  - **Deliver** Reuse MySQL dialect per registered product and route
  - **Boundary cases** Compare snapshot and changed rows. Reject MySQL evidence for PolarDB and narrowing
  - **Excluded** No cloud deployment or failover

- [x] T-FD-10 PG-compatible products · M2 · P1 · DONE
  - Requires FD-07 · Area `SQL`
  - **Deliver** Three PG-compatible products with dialect in scope
  - **Boundary cases** Block empty-string differences and missing decoder fields
  - **Excluded** No plugin replacement

- [x] T-FD-11 Oracle, SQL Server and Db2 · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `SQL`
  - **Deliver** Oracle, SQL Server and Db2 catalog and native I/O
  - **Boundary cases** Reject LOB truncation, fractional digit loss and missing Db2 handoff
  - **Excluded** No new capture engine or HA cluster

- [x] T-FD-12 Other relational products · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `SQL`
  - **Deliver** Five listed products with catalog, snapshot and change images
  - **Boundary cases** Report scale narrowing, unrepresentable text and temporal unit changes
  - **Excluded** H2 journal cannot qualify application data

- [x] T-FD-13 Analytical products · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `analytics`
  - **Deliver** Seven products with columns, table models and post-merge queries
  - **Boundary cases** Reject implicit aggregation, changed uniqueness and stringified nested values
  - **Excluded** No new log capture

- [x] T-FD-14 MongoDB documents · M1 · P0 · DONE
  - Requires FD-04, FD-05 · Area `document`
  - **Deliver** Separate BSON originals and views with replica-set readback
  - **Boundary cases** Literal extended markers, missing vs null and repeated resume token without duplicate writes
  - **Excluded** No new sharding topology

- [x] T-FD-15 Redis keys and lifecycle · M1 · P0 · DONE
  - Requires FD-04, FD-05 · Area `key`
  - **Deliver** Standalone keys, DB selection and absolute expiry independent of browsing
  - **Boundary cases** Expired replay, empty bytes, identical names in different DBs, unknown module. No resurrection or cross-DB overwrite
  - **Excluded** No cluster, module SDK or slot migration

- [x] T-FD-16 HBase wide columns · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `wide`
  - **Deliver** Binary cells, versions, native delete scope and single-region restriction
  - **Boundary cases** Block conflicting timestamps, multi-region scope or incompatible projection
  - **Excluded** No multi-region scheduling

- [x] T-FD-17 Native message and delivery contract · M1 · P0 · DONE
  - Requires FD-02, FD-03 · Area `SPI`
  - **Deliver** Original message and delivery declarations for keys, headers, properties, time and identity
  - **Boundary cases** Empty vs tombstone, repeated headers, different acknowledgement points and expiry
  - **Excluded** No new broker client or changed default envelope

- [x] T-FD-18 Kafka and Pulsar · M1 · P0 · DONE
  - Requires FD-04, FD-05, FD-17 · Area `broker`
  - **Deliver** Independent consumers for Kafka and Pulsar pairs, preserve Kafka RAW
  - **Boundary cases** Block partition mismatch, unresolved schema, unrecoverable batch identity or expiration
  - **Excluded** No production group migration or offset cloning

- [x] T-FD-19 Nine other message pairs · M2 · P1 · DONE
  - Requires FD-04, FD-05, FD-17 · Area `broker`
  - **Deliver** Nine remaining pairs using independent clients and supported consumer modes
  - **Boundary cases** Reject missing routing, properties, expiration or ordering. Count redelivery per contract
  - **Excluded** No universal broadcast or group requirement

- [x] T-FD-20 Cross-protocol and schema mapping · M2 · P1 · DONE
  - Requires FD-18 · Area `mapping`
  - **Deliver** Kafka and Pulsar both ways, PostgreSQL to Kafka envelope, Kafka to PostgreSQL originals
  - **Boundary cases** Flag conflicting schema IDs, collapsed headers and narrowed time. No silent envelope change
  - **Excluded** No all-pairs matrix or new registry

- [x] T-FD-21 Graph structure · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `graph`
  - **Deliver** Each graph pair with two vertices, one loop, two parallel edges and dependent deletion
  - **Boundary cases** Reject missing or reversed edges, rank conflicts and vertex-only graph claims
  - **Excluded** No cross-engine query translation

- [x] T-FD-22 Search indexes · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `search`
  - **Deliver** Each search pair with document, definition, one exact query and aggregation
  - **Boundary cases** Block keyword conversion, lost routing or missing analyzer. No reuse of internal version
  - **Excluded** No system indexes or security settings

- [x] T-FD-23 Vector and AI storage · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `vector`
  - **Deliver** Qdrant points, vectors, distance, filters and three-point top-two query
  - **Boundary cases** Reject dimension, distance and precision changes. Neighbor match cannot prove value equality
  - **Excluded** No model training or cross-engine transfer

- [x] T-FD-24 Files and lakehouse · M2 · P1 · DONE
  - Requires FD-04, FD-05 · Area `file`
  - **Deliver** One complete publish and interrupted recovery per format
  - **Boundary cases** Reject partial publication and null conflation
  - **Excluded** No new format, lake engine or incremental discovery

- [x] T-FD-25 Five reserved contracts · M3 · P2 · DONE
  - Requires FD-02, FD-03 · Area `contract`
  - **Deliver** One representable and one refused case per reserved domain
  - **Boundary cases** Examples absent from released catalog and verified counts
  - **Excluded** No external service or product ID

- [x] T-FD-26 Workspace and export · M3 · P1 · DONE
  - Requires FD-04, FD-05 · Area `workspace`
  - **Deliver** PG numbers, MongoDB documents, Redis binary and Elasticsearch documents with supported conditional edits and PG export
  - **Boundary cases** Reject revocation, stale versions, changed identity, truncated write and rounding
  - **Excluded** No editor redesign, role or connection switches

- [x] T-FD-27 Message directory, metrics and actions · M3 · P1 · DONE
  - Requires FD-17, FD-26 · Area `workspace`
  - **Deliver** Eleven declared message workspaces and existing actions plus metric units and states
  - **Boundary cases** Compare positions before and after browsing. Simulate 403, timeout and zero. No acknowledgement or unintended publication
  - **Excluded** No undeclared administration or publication

- [x] T-FD-28 Task mapping preview · M1 · P0 · DONE
  - Requires FD-04, FD-05 · Area `console`
  - **Deliver** Create, edit, clone and import across bilingual UI, API and CLI
  - **Boundary cases** Opening legacy tasks preserves fingerprint. Reject stale or tampered plans server-side
  - **Excluded** No unrelated pages or workflow engine

- [x] T-FD-29 Catalog and evidence · M1 · P0 · DONE
  - Requires FD-03 · Area `catalog`
  - **Deliver** Separate role and path grades, history and current build
  - **Boundary cases** Reject mismatched version, digest, missing negative cases and simulated proofs for live grades
  - **Excluded** No bulk regrading

- [ ] T-FD-30 Release qualification · M4 · P0 · PARTIAL
  - Requires FD-06, FD-07, FD-08, FD-09, FD-10, FD-11, FD-12, FD-13, FD-14, FD-15, FD-16, FD-18, FD-19, FD-20, FD-21, FD-22, FD-23, FD-24, FD-25, FD-26, FD-27, FD-28, FD-29 · Area `release`
  - **Deliver** Aggregate frozen scope, contracts and prerequisite evidence per build
  - **Boundary cases** Block missing, failed, mixed-build, wrong-scope and missing-live evidence
  - **Excluded** No extra cases or automated deployment

# Rivomesh repository layout

Rivomesh synchronizes database snapshots and committed changes to SQL databases, analytical stores and message brokers. It includes a command-line runner, a controller and worker runtime, and a browser console. [中文](../zh-CN/repository-layout.md) · [Compatibility profiles](compatibility.md)

## Build and run

Use Eclipse Temurin 21 LTS and Maven from the repository root.

```sh
./build/maven -B -s build/settings.xml -DskipTests package
export RIVOMESH_TOKEN='replace-with-at-least-24-random-bytes'
java -jar "$(python3 build/runtime_artifact.py)" serve config/platform.yml
```

The local console listens on `http://127.0.0.1:8080`. Use the deployment guide for the Controller and Agent roles and production configuration. [Deployment guide](console-and-deployment.md)

For the Docker development instance, run `bash deploy/development/refresh.sh --artifact` to deploy the packaged JAR. The startup window defaults to 600 seconds and can be set with `RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS`. Refresh waits for readiness and checks the running JAR, existing volume and task checkpoints. It restores and verifies the previous image if the upgrade fails. For large audit stores, the container logs when chain verification starts and finishes. [Development refresh script](../../deploy/development/refresh.sh)

## Where changes belong

| Directory | Responsibility |
| --- | --- |
| [connector-api/](../../connector-api/) | The source, destination and journal interfaces, shared payloads and protocol tests. Product modules can depend on this artifact without pulling in the executable application or its native drivers. |
| [runtime/](../../runtime/) | Executable application, replication engine, control plane, console assets and Java unit tests. |
| [Runtime control-store JDBC implementation](../../runtime/src/main/java/io/github/rivomesh/platform/ControlStoreJdbcDialect.java) | The Controller uses this built-in implementation to check the shared control schema and configure JDBC sessions. It uses the PostgreSQL-compatible protocol. PostgreSQL source and target connectors are packaged separately. |
| [connectors/products/](../../connectors/products/) | First-party product connectors, including bundled modules and the independently assembled CSV Provider. |
| [connectors/jdbc/](../../connectors/jdbc/) | Shared PostgreSQL-family JDBC transport and protocol. Native GaussDB and GBase 8c drivers live with their products. |
| [Hive client](../../connectors/products/analytical/hive/transport/pom.xml) | The Hive product owns its HiveServer2 client and private SDK. Broker clients also belong to their product directories. |
| Optional profiles within product directories | [HTTP Receipt](../../connectors/products/messaging/http-receipt/), [PostgreSQL Text](../../connectors/products/relational/postgresql/profiles/text/), and [ClickHouse Atomic](../../connectors/products/analytical/clickhouse/profiles/atomic/) can be built and installed separately. |
| [config/](../../config/) | Example task and runtime configuration. |
| [deploy/](../../deploy/) | Linux service files, Docker Compose, Kubernetes manifests and Helm chart. |
| [tests/](../../tests/) | Cross-process, native database and broker fixtures, console tests and release checks. |
| [docs/](../../docs/) | English and Chinese manuals, SDD requirements and verification records. |
| [build/](../../build/) and [tools/](../../tools/) | Maven settings and operator audit utilities. |

Product modules live in `connectors/products/<category>/<product>/`. Redis shares one module for key/value and Streams. Kafka keeps its protocol and isolated Topic ID client under one product directory.

| Category | Products |
| --- | --- |
| `relational/` | Dameng, GaussDB, GBase 8c, GBase 8s, H2, IBM Db2, KingbaseES, MariaDB, MySQL, OceanBase, openGauss, Oracle, Oscar, Percona Server for MySQL, PolarDB MySQL, PostgreSQL, SAP HANA, SQL Server, TiDB |
| `analytical/` | ClickHouse, Cloudberry, Doris, GBase 8a, Greenplum, Hive, StarRocks |
| `messaging/` | ActiveMQ Classic, Artemis, EMQX, IBM MQ, Kafka, NATS JetStream, Pulsar, RabbitMQ, RocketMQ |
| `nosql/` | HBase, MongoDB, Redis |
| `graph/` | Apache AGE, NebulaGraph |
| `search/` | Elasticsearch, OpenSearch |
| `vector/` | Qdrant |
| `lakehouse/` | CSV, Parquet |

Products can share a module. MySQL-compatible products may use the same driver module, and Elasticsearch and OpenSearch share `search/opensearch/`. Check installed providers and verification evidence for available roles and verification levels.

`./build/maven` discovers product modules and assembles the reactor and default distribution. The root POM contains the shared modules and build settings. Select a connector by Maven artifact ID, for example `./build/maven -s build/settings.xml -pl :rivomesh-pulsar-transport -am verify`. Each module writes generated outputs under its own `target/`. Build and deploy CSV separately. Parquet is bundled by default and can be assembled as a standalone Provider. [Root POM](../../pom.xml) · [CSV build guide](../../connectors/products/lakehouse/csv/README.md) · [Parquet build guide](../../connectors/products/lakehouse/parquet/README.md) The bundled StarRocks module owns its JDBC profile, catalog and native snapshot publication. The runtime provides shared full-snapshot scheduling and journal storage. [StarRocks module](../../connectors/products/analytical/starrocks/README.md)

### Check the minimal core

Use this combination only when all products, local storage, message recovery and the control driver are external. Verification checks compatibility metadata and rejects unexpected product implementations, drivers, Kafka receipt registration and messaging SDKs. Use `python3 tests/verify-artifact.py` for the default distribution.

```sh
./build/maven -s build/settings.xml -pl :rivomesh-app -am -Dmaven.test.skip=true \
  -Drivomesh.products.include=none -Drivomesh.localStorage.external=true \
  -Drivomesh.messageRecovery.external=true -Drivomesh.control.pgjdbc.external=true package
python3 tests/verify-artifact.py runtime/target/rivomesh-app-*-selected-products.jar \
  --product-profile minimal --jdbc-profile external-vendor-jdbc
```

## Independent product installation

MongoDB, Redis and HBase keep their V1 declarations and console compatibility resources under `compatibility/` in their product directories. Both application packages include those resources, so saved tasks remain recognizable when a provider is absent.

The default assembly includes the JAR declared by each product POM. A product with several Maven modules or standalone delivery can set `modules`, `bundled` or `omitWith` in its own `connector-build.properties`. CSV is built and installed separately. Build the external-product runtime without those implementations, then build only the required product modules.

The standard external build keeps platform message recovery and its Kafka 3.9.2 client. The isolated Kafka Topic ID client and RabbitMQ SDKs ship with their products.

```sh
./build/maven -B -s build/settings.xml -Drivomesh.products.external=true -pl :rivomesh-app -am -Dmaven.test.skip=true package
./build/maven -B -s build/settings.xml -pl :rivomesh-postgresql-connector,:rivomesh-starrocks-connector -am -DskipTests package
core=$(python3 build/runtime_artifact.py --profile external-products)
python3 tests/verify-artifact.py "$core" --product-profile external
products="connectors/products/relational/postgresql/target/rivomesh-postgresql-connector-0.1.0-SNAPSHOT.jar:connectors/products/analytical/starrocks/target/rivomesh-starrocks-connector-0.1.0-SNAPSHOT.jar"
java -cp "$core:$products" io.github.rivomesh.Main serve config/platform.yml
```

Use the same launch classpath for the Controller, Agent and CLI. Locally launched Workers inherit it. Include each product's required third-party JARs, for example DuckDB JDBC for Parquet. For Redis key/value or Streams tasks, include the Redis product JAR and its Maven runtime dependencies. Install one implementation per product and role and restart the affected processes to discover a replacement. A compatible replacement preserves the product ID, V1 settings, native positions and receipt formats used by existing tasks. [Provider compatibility gate](../../tests/product-bundle-isolation.py) · [Parquet dependencies](../../connectors/products/lakehouse/parquet/README.md)

Place the POM, implementations, `META-INF/services/<interface>` entries and packaged resources in the product directory. Maintain candidates in `runtime/src/main/resources/console/connector-catalog.json` and the adjacent `brand/catalog/`. Remove the entry at release and keep shared icons. When a connector ships, put current product details in its Provider JAR and move the original evaluation to the product’s `docs/connector-evaluation.json`. Keep V1 wire profiles and shared compatibility resources in the product’s `compatibility/` directory. Connector capabilities lists the roles registered in the current Runtime. [Role contracts](../../connector-api/src/main/java/io/github/rivomesh/api/) · [Directory-only gate](../../tests/product-directory-assembly.py)

A connector JAR can supply `META-INF/rivomesh/product-details/<PRODUCT_ID>.json` with the product name, category, English and Chinese introductions and commercial support summaries. Use HTTPS product and support links. The Runtime reads the file from the artifact that registered the role. Registered roles remain visible when the file is absent. [Doris example](../../connectors/products/analytical/doris/src/main/resources/META-INF/rivomesh/product-details/DORIS.json)

Connection forms read `META-INF/rivomesh/connection-forms/<PRODUCT_ID>.json` independently from the same connector JAR. For example, `{"authentication":"TOKEN"}` shows only the token for authentication. Optional `authenticationRoles` restricts the credential fields to specific roles. The runtime derives common database fields from probe capabilities and roles. Connector wizards supply specialized controls. Providers still validate submitted values.

## Adapter and control contracts

Operators use the CLI, versioned YAML task configuration and the Console HTTP API. The Java contracts below describe extension points inside the repository. [Pipeline configuration](pipeline.md) · [HTTP API and console](console-and-deployment.md) · [example](../../config/pipeline-v1.yml)

| Change | Code entry point |
| --- | --- |
| Capture a source protocol | [SourceAdapter](../../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java), [PipelineSources](../../runtime/src/main/java/io/github/rivomesh/PipelineSources.java), [SourcePosition](../../connector-api/src/main/java/io/github/rivomesh/api/SourcePosition.java) |
| Persist and dispatch a committed transaction | [SourceTransaction](../../connector-api/src/main/java/io/github/rivomesh/cdc/SourceTransaction.java), [Journal](../../connector-api/src/main/java/io/github/rivomesh/cdc/Journal.java), [FanoutDispatcher](../../runtime/src/main/java/io/github/rivomesh/cdc/FanoutDispatcher.java) |
| Write to a destination | [SinkAdapter](../../connector-api/src/main/java/io/github/rivomesh/cdc/SinkAdapter.java), [PipelineSinks](../../runtime/src/main/java/io/github/rivomesh/PipelineSinks.java) |
| Share mapping decisions between preview and execution | [ConversionPlan](../../connector-api/src/main/java/io/github/rivomesh/api/ConversionPlan.java), [TargetConversion](../../runtime/src/main/java/io/github/rivomesh/cdc/TargetConversion.java) |
| Configure and expose adapters | [PipelineConfig](../../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java), [AdapterCatalog](../../runtime/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) |
| Change the CLI or management UI | [Main](../../runtime/src/main/java/io/github/rivomesh/Main.java), [TaskControlPlane](../../runtime/src/main/java/io/github/rivomesh/platform/TaskControlPlane.java), [console assets](../../runtime/src/main/resources/console/) |

Use the common replication contracts for snapshots, rows, checkpoints and acknowledgements. Package a product-specific client or SDK in a separate artifact under its product directory when dependency isolation is needed. Check both the core behavior and the relevant native source or destination profile. [Test guide](../../tests/README.md) · [Contributor guide](../../CONTRIBUTING.md)

Run the connector API tests with `mvn -B -pl connector-api -am test`. Runtime capability records identify an adapter by product and role. The HTTP catalog reports the SPI version and the role-specific position or checkpoint contract version. Its `nativeProfiles` summary lists the evidenced server versions, topologies and modes. Instance credentials, native identity, permissions and prerequisites are checked when a task uses the connection. [Protocol design](../sdd/006-connector-architecture-and-console/design.en.md)

## Apache preparation

Rivomesh source uses Apache License 2.0 with a project NOTICE. The source rights review, distribution terms for third-party components and the documents for an exact release package are tracked in LG-10. The release guide covers the external-driver candidate and its package inventory. [LICENSE](../../LICENSE) · [NOTICE](../../NOTICE) · [Rivomesh release inventory](release-inventory.md) · [ASF release policy](https://www.apache.org/legal/release-policy.html)

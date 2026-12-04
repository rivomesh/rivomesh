# Rivomesh repository layout

Rivomesh synchronizes database snapshots and committed changes to SQL databases, analytical stores and message brokers. It includes a command-line runner, a controller and worker runtime, and a browser console. [中文](../zh-CN/repository-layout.md) · [Compatibility profiles](compatibility.md)

## Build and run

Use Eclipse Temurin 21 LTS and Maven from the repository root.

```sh
mvn -B -s build/settings.xml -DskipTests package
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
| [connectors/products/](../../connectors/products/) | First-party product connectors, including bundled modules and the independently assembled CSV Provider. |
| [connectors/jdbc/](../../connectors/jdbc/) | GaussDB and GBase 8c JDBC wrapper modules and their vendor packaging rules. |
| [connectors/transports/](../../connectors/transports/) | Isolated Artemis, ActiveMQ Classic, Hive, IBM MQ, Kafka notice, Pulsar, RabbitMQ Stream and RocketMQ client modules. |
| [connectors/examples/](../../connectors/examples/) | Standalone Provider examples that demonstrate extension contracts. |
| [config/](../../config/) | Example task and runtime configuration. |
| [deploy/](../../deploy/) | Linux service files, Docker Compose, Kubernetes manifests and Helm chart. |
| [tests/](../../tests/) | Cross-process, native database and broker fixtures, console tests and release checks. |
| [docs/](../../docs/) | English and Chinese manuals, SDD requirements and verification records. |
| [build/](../../build/) and [tools/](../../tools/) | Maven settings and operator audit utilities. |

The root POM declares the default build and its assembly profiles. Select a connector by Maven artifact ID, for example `mvn -s build/settings.xml -pl :rivomesh-pulsar-transport -am verify`. Each module writes generated outputs under its own `target/`. Build and deploy CSV separately. Parquet is bundled by default and can be assembled as a standalone Provider. [Root POM](../../pom.xml) · [CSV build guide](../../connectors/products/csv-file-provider/README.md) · [Parquet build guide](../../connectors/products/parquet-file-provider/README.md) The bundled StarRocks module owns its JDBC profile, catalog and native snapshot publication. The runtime provides shared full-snapshot scheduling and journal storage. [StarRocks module](../../connectors/products/starrocks/README.md)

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

Use the common replication contracts for snapshots, rows, checkpoints and acknowledgements. Place protocol clients and SDKs under `connectors/transports/` when they need separate dependency isolation or packaging. Check both the core behavior and the relevant native source or destination profile. [Test guide](../../tests/README.md) · [Contributor guide](../../CONTRIBUTING.md)

Run the connector API tests with `mvn -B -pl connector-api -am test`. Runtime capability records identify an adapter by product and role. The HTTP catalog reports the SPI version and the role-specific position or checkpoint contract version. Its `nativeProfiles` summary lists the evidenced server versions, topologies and modes. Instance credentials, native identity, permissions and prerequisites are checked when a task uses the connection. [Protocol design](../sdd/006-connector-architecture-and-console/design.en.md)

## Apache preparation

Rivomesh source uses Apache License 2.0 with a project NOTICE. The source rights review, distribution terms for third-party components and the documents for an exact release package are tracked in LG-10. The release guide covers the external-driver candidate and its package inventory. [LICENSE](../../LICENSE) · [NOTICE](../../NOTICE) · [Rivomesh release inventory](release-inventory.md) · [ASF release policy](https://www.apache.org/legal/release-policy.html)

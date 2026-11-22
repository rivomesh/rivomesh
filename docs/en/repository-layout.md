# Rivomesh repository layout

Rivomesh synchronizes database snapshots and committed changes to SQL databases, analytical stores and message brokers. It includes a command-line runner, a controller and worker runtime, and a browser console. [中文](../zh-CN/repository-layout.md) · [Compatibility profiles](compatibility.md)

## Build and run

Use Eclipse Temurin 21 LTS and Maven from the repository root.

```sh
mvn -B -s build/settings.xml -DskipTests package
export RIVOMESH_TOKEN='replace-with-at-least-24-random-bytes'
java -jar sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform.yml
```

The local console listens on `http://127.0.0.1:8080`. Use the deployment guide for the Controller and Agent roles and production configuration. [Deployment guide](console-and-deployment.md)

## Where changes belong

| Directory | Responsibility |
| --- | --- |
| [sync-app/](../../sync-app/) | Executable application, replication engine, control plane, console assets and Java unit tests. |
| [connectors/jdbc/](../../connectors/jdbc/) | GaussDB and GBase 8c JDBC wrapper modules and their vendor packaging rules. |
| [connectors/transports/](../../connectors/transports/) | Isolated Artemis, ActiveMQ Classic, Hive, Kafka notice, Pulsar and RocketMQ client modules. |
| [config/](../../config/) | Example task and runtime configuration. |
| [deploy/](../../deploy/) | Linux service files, Docker Compose, Kubernetes manifests and Helm chart. |
| [tests/](../../tests/) | Cross-process, native database and broker fixtures, console tests and release checks. |
| [docs/](../../docs/) | English and Chinese manuals, SDD requirements and verification records. |
| [build/](../../build/) and [tools/](../../tools/) | Maven settings and operator audit utilities. |

The [root POM](../../pom.xml) declares the modules. Select a moved connector by Maven artifact ID, for example `mvn -s build/settings.xml -pl :rivomesh-pulsar-transport -am verify`. The Java package, artifact ID and application JAR path continue to identify the same components. Each module writes generated outputs under its own `target/`.

## Adapter and control contracts

Operators use the CLI, versioned YAML task configuration and the Console HTTP API. The Java contracts below describe extension points inside the repository. [Pipeline configuration](pipeline-v3.md) · [HTTP API and console](console-and-deployment.md) · [V3 example](../../config/pipeline-v3.yml)

| Change | Code entry point |
| --- | --- |
| Capture a source protocol | [SourceAdapter](../../sync-app/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java), [PipelineSources](../../sync-app/src/main/java/io/github/rivomesh/PipelineSources.java), [SourcePosition](../../sync-app/src/main/java/io/github/rivomesh/api/SourcePosition.java) |
| Persist and dispatch a committed transaction | [SourceTransaction](../../sync-app/src/main/java/io/github/rivomesh/cdc/SourceTransaction.java), [Journal](../../sync-app/src/main/java/io/github/rivomesh/cdc/Journal.java), [FanoutDispatcher](../../sync-app/src/main/java/io/github/rivomesh/cdc/FanoutDispatcher.java) |
| Write to a destination | [SinkAdapter](../../sync-app/src/main/java/io/github/rivomesh/cdc/SinkAdapter.java), [PipelineSinks](../../sync-app/src/main/java/io/github/rivomesh/PipelineSinks.java) |
| Configure and expose adapters | [PipelineConfig](../../sync-app/src/main/java/io/github/rivomesh/PipelineConfig.java), [AdapterCatalog](../../sync-app/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) |
| Change the CLI or management UI | [Main](../../sync-app/src/main/java/io/github/rivomesh/Main.java), [TaskControlPlane](../../sync-app/src/main/java/io/github/rivomesh/platform/TaskControlPlane.java), [console assets](../../sync-app/src/main/resources/console/) |

Use the common replication contracts for snapshots, rows, checkpoints and acknowledgements. Place a client in a separate Maven module when it needs its own dependency isolation or packaging. Check both the core behavior and the relevant native source or destination profile. [Test guide](../../tests/README.md) · [Contributor guide](../../CONTRIBUTING.md)

## Apache preparation

Rivomesh source uses Apache License 2.0 with a project NOTICE. The source rights review, distribution terms for third-party components and the documents for an exact release package are tracked in LG-10. The release guide covers the external-driver candidate and its package inventory. [LICENSE](../../LICENSE) · [NOTICE](../../NOTICE) · [Rivomesh release inventory](release-inventory.md) · [ASF release policy](https://www.apache.org/legal/release-policy.html)

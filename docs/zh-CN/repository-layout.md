# Rivomesh 仓库目录与接口

Rivomesh 提供数据库全量与增量同步，目标包括关系数据库、分析库和消息队列。应用包含 CLI、Controller、Worker 和浏览器控制台。[English](../en/repository-layout.md) · [兼容档案](compatibility.md)

## 构建和启动

在仓库根目录使用 Eclipse Temurin 21 LTS 与 Maven 构建。

```sh
mvn -B -s build/settings.xml -DskipTests package
export RIVOMESH_TOKEN='replace-with-at-least-24-random-bytes'
java -jar sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform.yml
```

本地控制台默认监听 `http://127.0.0.1:8080`。分开部署 Controller 和 Agent 或配置生产环境时，参见部署手册。[控制台与部署](console-and-deployment.md)

## 修改位置

| 目录 | 职责 |
| --- | --- |
| [sync-app/](../../sync-app/) | 可执行应用，同步引擎、控制面、控制台资源和 Java 单元测试。 |
| [connectors/jdbc/](../../connectors/jdbc/) | GaussDB、GBase 8c 驱动封装与厂商依赖打包。 |
| [connectors/transports/](../../connectors/transports/) | Artemis、ActiveMQ Classic、Hive、Kafka 通知、Pulsar 和 RocketMQ 客户端隔离模块。 |
| [config/](../../config/) | 任务与运行配置示例。 |
| [deploy/](../../deploy/) | Linux 服务、Docker Compose、Kubernetes 清单与 Helm chart。 |
| [tests/](../../tests/) | 跨进程实库、消息服务、控制台和制品验收。 |
| [docs/](../../docs/) | 中英文手册、SDD 需求和验证记录。 |
| [build/](../../build/) 和 [tools/](../../tools/) | Maven 配置与审计运维工具。 |

[根 POM](../../pom.xml) 声明全部模块。可用 Maven artifact ID 选择连接器，例如 `mvn -s build/settings.xml -pl :rivomesh-pulsar-transport -am verify`。Java 包名、artifact ID 和应用 JAR 路径继续沿用现有标识。各模块将构建产物写入自己的 `target/`。

## 适配器与控制面接口

运维入口包括 CLI、带版本的 YAML 任务配置和控制台 HTTP API。下表中的 Java 契约用于仓库内的适配器开发。[任务配置](pipeline-v3.md) · [HTTP API 与控制台](console-and-deployment.md) · [V3 示例](../../config/pipeline-v3.yml)

| 要修改的能力 | 代码入口 |
| --- | --- |
| 源采集与原生位点 | [SourceAdapter](../../sync-app/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java)、[PipelineSources](../../sync-app/src/main/java/io/github/rivomesh/PipelineSources.java)、[SourcePosition](../../sync-app/src/main/java/io/github/rivomesh/api/SourcePosition.java) |
| 事务持久化与分发 | [SourceTransaction](../../sync-app/src/main/java/io/github/rivomesh/cdc/SourceTransaction.java)、[Journal](../../sync-app/src/main/java/io/github/rivomesh/cdc/Journal.java)、[FanoutDispatcher](../../sync-app/src/main/java/io/github/rivomesh/cdc/FanoutDispatcher.java) |
| 目标写入与回执 | [SinkAdapter](../../sync-app/src/main/java/io/github/rivomesh/cdc/SinkAdapter.java)、[PipelineSinks](../../sync-app/src/main/java/io/github/rivomesh/PipelineSinks.java) |
| 配置与能力目录 | [PipelineConfig](../../sync-app/src/main/java/io/github/rivomesh/PipelineConfig.java)、[AdapterCatalog](../../sync-app/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) |
| CLI 与管理界面 | [Main](../../sync-app/src/main/java/io/github/rivomesh/Main.java)、[TaskControlPlane](../../sync-app/src/main/java/io/github/rivomesh/platform/TaskControlPlane.java)、[控制台资源](../../sync-app/src/main/resources/console/) |

新增适配器时沿用已有快照、行事件、断点与回执契约。需要独立隔离依赖或打包时，在 `connectors/` 放置相应客户端模块。测试覆盖通用语义和引擎特有行为。[测试入口](../../tests/README.md) · [贡献指南](../../CONTRIBUTING.md)

## Apache 筹备

Rivomesh 源码采用 Apache License 2.0，项目署名见 NOTICE。初始代码权属、第三方组件分发条款及具体发布包所需的许可和署名由 LG-10 跟踪。外置驱动候选包按实际内容核对清单。[LICENSE](../../LICENSE) · [NOTICE](../../NOTICE) · [Rivomesh 发布清单](release-inventory.md) · [ASF 发布政策](https://www.apache.org/legal/release-policy.html)

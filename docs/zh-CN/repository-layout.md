# Rivomesh 仓库目录与接口

Rivomesh 提供数据库全量与增量同步，目标包括关系数据库、分析库和消息队列。应用包含 CLI、Controller、Worker 和浏览器控制台。[English](../en/repository-layout.md) · [兼容档案](compatibility.md)

## 构建和启动

在仓库根目录使用 Eclipse Temurin 21 LTS 与 Maven 构建。

```sh
mvn -B -s build/settings.xml -DskipTests package
export RIVOMESH_TOKEN='replace-with-at-least-24-random-bytes'
java -jar "$(python3 build/runtime_artifact.py)" serve config/platform.yml
```

本地控制台默认监听 `http://127.0.0.1:8080`。分开部署 Controller 和 Agent 或配置生产环境时，参见部署手册。[控制台与部署](console-and-deployment.md)

升级 Docker 开发实例时，可以运行 `bash deploy/development/refresh.sh --artifact` 装配已打包的 JAR。启动窗口默认 600 秒，可用 `RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS` 设置。脚本等待应用就绪，核对运行 JAR、原数据卷和已有任务检查点，并在失败时回退和复检。大审计库的校验开始和结束会出现在容器日志中。[开发实例刷新脚本](../../deploy/development/refresh.sh)

## 修改位置

| 目录 | 职责 |
| --- | --- |
| [connector-api/](../../connector-api/) | 源、目标和日志接口，共享数据模型及协议测试。产品模块只需依赖该制品即可编译，无需引入运行程序及其原生驱动。 |
| [runtime/](../../runtime/) | 可执行应用，同步引擎、控制面、控制台资源和 Java 单元测试。 |
| [connectors/products/](../../connectors/products/) | 正式产品连接器，包括随默认包交付的模块和可选装配的 CSV。 |
| [connectors/jdbc/](../../connectors/jdbc/) | GaussDB、GBase 8c 驱动封装与厂商依赖打包。 |
| [connectors/transports/](../../connectors/transports/) | Artemis、ActiveMQ Classic、Hive、IBM MQ、Kafka 通知、Pulsar、RabbitMQ Stream 和 RocketMQ 客户端隔离模块。 |
| [connectors/examples/](../../connectors/examples/) | 供连接器作者参考的独立 Provider 和扩展契约示例。 |
| [config/](../../config/) | 任务与运行配置示例。 |
| [deploy/](../../deploy/) | Linux 服务、Docker Compose、Kubernetes 清单与 Helm chart。 |
| [tests/](../../tests/) | 跨进程实库、消息服务、控制台和制品验收。 |
| [docs/](../../docs/) | 中英文手册、SDD 需求和验证记录。 |
| [build/](../../build/) 和 [tools/](../../tools/) | Maven 配置与审计运维工具。 |

根 POM 声明默认构建及按档案装配的模块。可用 Maven artifact ID 选择连接器，例如 `mvn -s build/settings.xml -pl :rivomesh-pulsar-transport -am verify`。各模块将构建产物写入自己的 `target/`。CSV 单独构建和部署。Parquet 随默认包交付，也可装配独立 Provider。[根 POM](../../pom.xml) · [CSV 构建说明](../../connectors/products/csv-file-provider/README.md) · [Parquet 构建说明](../../connectors/products/parquet-file-provider/README.md) 内置 StarRocks 模块包含 JDBC 档案、连接目录和原生快照发布。运行时提供通用的全量调度和日志存储。[StarRocks 模块](../../connectors/products/starrocks/README.md)

## 适配器与控制面接口

运维入口包括 CLI、带版本的 YAML 任务配置和控制台 HTTP API。下表中的 Java 契约用于仓库内的适配器开发。[任务配置](pipeline.md) · [HTTP API 与控制台](console-and-deployment.md) · [示例](../../config/pipeline-v1.yml)

| 要修改的能力 | 代码入口 |
| --- | --- |
| 源采集与原生位点 | [SourceAdapter](../../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java)、[PipelineSources](../../runtime/src/main/java/io/github/rivomesh/PipelineSources.java)、[SourcePosition](../../connector-api/src/main/java/io/github/rivomesh/api/SourcePosition.java) |
| 事务持久化与分发 | [SourceTransaction](../../connector-api/src/main/java/io/github/rivomesh/cdc/SourceTransaction.java)、[Journal](../../connector-api/src/main/java/io/github/rivomesh/cdc/Journal.java)、[FanoutDispatcher](../../runtime/src/main/java/io/github/rivomesh/cdc/FanoutDispatcher.java) |
| 目标写入与回执 | [SinkAdapter](../../connector-api/src/main/java/io/github/rivomesh/cdc/SinkAdapter.java)、[PipelineSinks](../../runtime/src/main/java/io/github/rivomesh/PipelineSinks.java) |
| 预览和执行共用映射决策 | [ConversionPlan](../../connector-api/src/main/java/io/github/rivomesh/api/ConversionPlan.java)、[TargetConversion](../../runtime/src/main/java/io/github/rivomesh/cdc/TargetConversion.java) |
| 配置与能力目录 | [PipelineConfig](../../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java)、[AdapterCatalog](../../runtime/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) |
| CLI 与管理界面 | [Main](../../runtime/src/main/java/io/github/rivomesh/Main.java)、[TaskControlPlane](../../runtime/src/main/java/io/github/rivomesh/platform/TaskControlPlane.java)、[控制台资源](../../runtime/src/main/resources/console/) |

新增适配器时沿用已有快照、行事件、断点与回执契约。需要隔离协议客户端或 SDK 依赖时，在 `connectors/transports/` 放置客户端模块。测试覆盖通用语义和引擎特有行为。[测试入口](../../tests/README.md) · [贡献指南](../../CONTRIBUTING.md)

运行 `mvn -B -pl connector-api -am test` 检查连接器接口。能力档案按产品和角色标识适配器。HTTP 目录给出 SPI 版本以及对应角色的位点或回执契约版本。`nativeProfiles` 汇总已有实测的服务端版本、拓扑和同步模式。任务使用连接时，由运行时检查实例身份、账号权限和运行条件。 [协议设计](../sdd/006-connector-architecture-and-console/design.md)

## Apache 筹备

Rivomesh 源码采用 Apache License 2.0，项目署名见 NOTICE。初始代码权属、第三方组件分发条款及具体发布包所需的许可和署名由 LG-10 跟踪。外置驱动候选包按实际内容核对清单。[LICENSE](../../LICENSE) · [NOTICE](../../NOTICE) · [Rivomesh 发布清单](release-inventory.md) · [ASF 发布政策](https://www.apache.org/legal/release-policy.html)

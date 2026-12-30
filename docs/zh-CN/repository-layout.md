# Rivomesh 仓库目录与接口

Rivomesh 提供数据库全量与增量同步，目标包括关系数据库、分析库和消息队列。应用包含 CLI、Controller、Worker 和浏览器控制台。[English](../en/repository-layout.md) · [兼容档案](compatibility.md)

## 构建和启动

在仓库根目录使用 Eclipse Temurin 21 LTS 与 Maven 构建。

```sh
./build/maven -B -s build/settings.xml -DskipTests package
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
| [runtime 控制库 JDBC 实现](../../runtime/src/main/java/io/github/rivomesh/platform/ControlStoreJdbcDialect.java) | Controller 使用内置实现检查共享控制库结构并配置 JDBC 会话。它使用 PostgreSQL 兼容协议，业务数据的 PostgreSQL 源端和目标端连接器独立装配。 |
| [connectors/products/](../../connectors/products/) | 正式产品连接器、产品资源和需要供旧任务使用的兼容声明。 |
| [connectors/jdbc/](../../connectors/jdbc/) | PostgreSQL 系列共享 JDBC 传输与协议。GaussDB、GBase 8c 的原生驱动归入各自产品目录。 |
| [Hive 客户端](../../connectors/products/analytical/hive/transport/pom.xml) | HiveServer2 客户端与私有 SDK 随 Hive 产品装配。消息客户端也由各自产品维护。 |
| 产品目录内的可选档案 | [HTTP 回执](../../connectors/products/messaging/http-receipt/)、[PostgreSQL Text](../../connectors/products/relational/postgresql/profiles/text/)、[ClickHouse Atomic](../../connectors/products/analytical/clickhouse/profiles/atomic/)。可独立构建和外置加载。 |
| [config/](../../config/) | 任务与运行配置示例。 |
| [deploy/](../../deploy/) | Linux 服务、Docker Compose、Kubernetes 清单与 Helm chart。 |
| [tests/](../../tests/) | 跨进程实库、消息服务、控制台和制品验收。 |
| [docs/](../../docs/) | 中英文手册、SDD 需求和验证记录。 |
| [build/](../../build/) 和 [tools/](../../tools/) | Maven 配置与审计运维工具。 |

产品目录采用 `connectors/products/<分类>/<产品>/`。Redis 的键值和 Streams 共用 `nosql/redis/`。Kafka 的协议和隔离 Topic ID 客户端共用 `messaging/kafka/`。

| 分类目录 | 产品 |
| --- | --- |
| `relational/` | Dameng、GaussDB、GBase 8c、GBase 8s、H2、IBM Db2、KingbaseES、MariaDB、MySQL、OceanBase、openGauss、Oracle、Oscar、Percona Server for MySQL、PolarDB MySQL、PostgreSQL、SAP HANA、SQL Server、TiDB |
| `analytical/` | ClickHouse、Cloudberry、Doris、GBase 8a、Greenplum、Hive、StarRocks |
| `messaging/` | ActiveMQ Classic、Artemis、EMQX、IBM MQ、Kafka、NATS JetStream、Pulsar、RabbitMQ、RocketMQ |
| `nosql/` | HBase、MongoDB、Redis |
| `graph/` | Apache AGE、NebulaGraph |
| `search/` | Elasticsearch、OpenSearch |
| `vector/` | Qdrant |
| `lakehouse/` | CSV、Parquet |

表格按产品归类。MySQL 兼容产品可以共用驱动模块，Elasticsearch 与 OpenSearch 共用 `search/opensearch/`。运行时可用角色和验证等级以实际安装的 Provider 和验证证据为准。

`./build/maven` 从产品目录发现模块并生成 Maven reactor 和默认包装配清单。根 POM 保存共享模块和构建设置。可用 Maven artifact ID 选择连接器，例如 `./build/maven -s build/settings.xml -pl :rivomesh-pulsar-transport -am verify`。各模块将构建产物写入自己的 `target/`。CSV 单独构建和部署。Parquet 随默认包交付，也可装配独立 Provider。[根 POM](../../pom.xml) · [CSV 构建说明](../../connectors/products/lakehouse/csv/README.md) · [Parquet 构建说明](../../connectors/products/lakehouse/parquet/README.md) 内置 StarRocks 模块包含 JDBC 档案、连接目录和原生快照发布。运行时提供通用的全量调度和日志存储。[StarRocks 模块](../../connectors/products/analytical/starrocks/README.md)

### 检查最小核心包

仅在全产品外置且同时外置本地存储、消息恢复和控制库驱动时使用以下组合。检查器要求保留兼容元数据，拒绝意外打入产品实现、驱动、Kafka 回执注册或消息 SDK。普通完整包继续使用 `python3 tests/verify-artifact.py`。

```sh
./build/maven -s build/settings.xml -pl :rivomesh-app -am -Dmaven.test.skip=true \
  -Drivomesh.products.include=none -Drivomesh.localStorage.external=true \
  -Drivomesh.messageRecovery.external=true -Drivomesh.control.pgjdbc.external=true package
python3 tests/verify-artifact.py runtime/target/rivomesh-app-*-selected-products.jar \
  --product-profile minimal --jdbc-profile external-vendor-jdbc
```

## 独立安装产品模块

MongoDB、Redis 和 HBase 各自在产品目录的 `compatibility/` 中维护旧任务声明和控制台兼容资源。构建将这些内容装入默认包和外置核心，缺 Provider 时也能识别旧任务并显示缺失提示。

默认发行包选入各产品 POM 声明的 JAR。多模块、独立交付和特殊发行档案可在产品自己的 `connector-build.properties` 中设置 `modules`、`bundled` 或 `omitWith`。CSV 单独安装。下面以 PostgreSQL 和 StarRocks 为例。

普通外置产品包仍保留平台消息恢复模块和 Kafka 3.9.2 客户端。Kafka 的独立 Topic ID 客户端与 RabbitMQ SDK 随产品安装。

```sh
./build/maven -B -s build/settings.xml -Drivomesh.products.external=true -pl :rivomesh-app -am -Dmaven.test.skip=true package
./build/maven -B -s build/settings.xml -pl :rivomesh-postgresql-connector,:rivomesh-starrocks-connector -am -DskipTests package
core=$(python3 build/runtime_artifact.py --profile external-products)
python3 tests/verify-artifact.py "$core" --product-profile external
products="connectors/products/relational/postgresql/target/rivomesh-postgresql-connector-0.1.0-SNAPSHOT.jar:connectors/products/analytical/starrocks/target/rivomesh-starrocks-connector-0.1.0-SNAPSHOT.jar"
java -cp "$core:$products" io.github.rivomesh.Main serve config/platform.yml
```

Controller、Agent 和 CLI 使用同一套类路径，本地启动的 Worker 会继承。按产品补齐第三方依赖，例如 Parquet 所需的 DuckDB JDBC。外置 Redis 键值或 Streams 任务需装配 Redis 产品 JAR 和它的 Maven 运行时依赖。每个产品角色装载一份实现，替换 JAR 后重启相关进程。兼容替换需要保留存量任务使用的产品 ID、V1 配置格式、原生位点和目标回执格式。 [Provider 兼容门禁](../../tests/product-bundle-isolation.py) · [Parquet 依赖](../../connectors/products/lakehouse/parquet/README.md)

在产品目录中放置 POM、Provider 实现、各角色的 `META-INF/services/<接口全名>` 注册文件，以及随 JAR 打包的资源。待规划和待评估资料维护在 `runtime/src/main/resources/console/connector-catalog.json` 和同级的 `brand/catalog/`。发布时删除对应静态条目，保留其他产品共享的图标。实现连接器时，将当前产品资料加入 Provider JAR，将原评估记录移到该产品的 `docs/connector-evaluation.json`。V1 协议档案和兼容资源仍放在产品的 `compatibility/`。能力页按 Runtime 已注册的产品角色展示。 [角色契约](../../connector-api/src/main/java/io/github/rivomesh/api/) · [产品目录验收](../../tests/product-directory-assembly.py)

连接器可以随 JAR 提供 `META-INF/rivomesh/product-details/<PRODUCT_ID>.json`。填写名称、分类、中英文简介和可核实的商业支持说明，产品和支持链接使用 HTTPS。Runtime 从注册该角色的 Provider 所属产物读取资料。缺少资料文件时，控制台仍显示该连接器的已注册角色。 [Doris 示例](../../connectors/products/analytical/doris/src/main/resources/META-INF/rivomesh/product-details/DORIS.json)

连接表单独立读取同一连接器 JAR 中的 `META-INF/rivomesh/connection-forms/<PRODUCT_ID>.json`。例如 `{"authentication":"TOKEN"}` 只显示令牌。可选的 `authenticationRoles` 指定启用哪些用途时显示认证字段，省略时适用于所有用途。通用数据库字段按探测能力和用途生成，专用字段由连接器向导提供。表单提示不代替服务端校验。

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

新增适配器时沿用已有快照、行事件、断点与回执契约。产品专属客户端或 SDK 使用产品目录内的独立制品隔离。测试覆盖通用语义和引擎特有行为。[测试入口](../../tests/README.md) · [贡献指南](../../CONTRIBUTING.md)

运行 `mvn -B -pl connector-api -am test` 检查连接器接口。能力档案按产品和角色标识适配器。HTTP 目录给出 SPI 版本以及对应角色的位点或回执契约版本。`nativeProfiles` 汇总已有实测的服务端版本、拓扑和同步模式。任务使用连接时，由运行时检查实例身份、账号权限和运行条件。 [协议设计](../sdd/006-connector-architecture-and-console/design.md)

## Apache 筹备

Rivomesh 源码采用 Apache License 2.0，项目署名见 NOTICE。初始代码权属、第三方组件分发条款及具体发布包所需的许可和署名由 LG-10 跟踪。外置驱动候选包按实际内容核对清单。[LICENSE](../../LICENSE) · [NOTICE](../../NOTICE) · [Rivomesh 发布清单](release-inventory.md) · [ASF 发布政策](https://www.apache.org/legal/release-policy.html)

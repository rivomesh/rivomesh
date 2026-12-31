# RivoMesh 仓库、连接器与控制台架构

`connectors/products/` 按产品类型组织可执行模块和路线图条目。`connector-api/` 按能力定义 Java 契约，`runtime/` 按任务配置选择并组合这些能力。控制台复用同一套页面，再按产品、用途和能力档案显示适用的配置字段。一个模块可以实现多个角色，也可以覆盖多个产品 ID，例如 `redis/` 同时提供 `REDIS` 和 `REDIS_STREAMS`。

本文以当前工作区的代码与 Maven 装配为准，覆盖产品实现、V1 配置、控制台和 Worker 的接线。兼容档案按产品、角色、版本、拓扑和同步模式细分。[仓库布局](../docs/zh-CN/repository-layout.md) · [连接器设计](../docs/sdd/006-connector-architecture-and-console/design.md)

## 程序架构图

[查看独立 SVG 架构图](./rivomesh-program-architecture.svg)

[查看代码架构图](./rivomesh-code-architecture.svg)

![RivoMesh 程序架构](./rivomesh-program-architecture.svg)

[查看全部 48 个服务接口](./rivomesh-connector-abstractions.svg)

<details>
<summary>展开简化调用图（Mermaid）</summary>

```mermaid
flowchart TB
    accTitle: RivoMesh 程序架构
    accDescr: 控制台和 CLI 使用运行时，产品通过角色 SPI 装配。执行面采集源数据，经过任务日志独立分发给各目标，并在目标确认后推进订阅游标。
    subgraph EXTENSIONS["产品装配"]
        direction LR
        PLUGIN["connectors/products<br/>产品 JAR、Provider 与资源"]
        REG["角色注册表<br/>ServiceLoader 与产品 ID"]
        API["connector-api<br/>SPI、位点、事件与回执"]
        PLUGIN -->|"META-INF/services"| REG
        REG -->|"依赖角色契约"| API
    end
    subgraph PLATFORM["应用入口与控制面 · runtime/platform"]
        direction LR
        UI["浏览器控制台<br/>连接、任务配置与工作区"]
        HTTP["ConsoleServer<br/>HTTP API 与访问控制"]
        CONFIG["能力目录与连接注册表"]
        TASK["TaskService<br/>配置修订与任务路由"]
        CLI["CLI · PipelineMain<br/>run / check / status"]
        UI <-->|"HTTP"| HTTP
        HTTP --> CONFIG
        HTTP --> TASK
    end
    subgraph DATA["执行面 · PipelineEngine"]
        direction LR
        SOURCE["SourceAdapter<br/>全量扫描或增量采集"]
        LOG["任务 Journal<br/>事务、位点、快照与游标"]
        FAN["全量分发与增量扇出<br/>每目标独立订阅"]
        SINK["SinkAdapter<br/>应用数据并取得回执"]
        SOURCE --> LOG --> FAN --> SINK
        SINK -.->|"确认后推进订阅"| LOG
    end
    ENDPOINTS["外部数据库、Broker 与挂载文件"]

    EXTENSIONS -->|"提供角色和表单描述"| PLATFORM
    EXTENSIONS -.->|"发现源、目标与日志实现"| DATA
    PLATFORM -->|"控制面启动受管 Worker，CLI 可直接运行"| DATA
    DATA <-->|"采集及写入"| ENDPOINTS

    classDef entry fill:#edf2ff,stroke:#6d83be,color:#182449
    classDef control fill:#f1edfb,stroke:#8874b0,color:#2d2046
    classDef data fill:#e9f5f3,stroke:#559487,color:#123b35
    classDef spi fill:#fff4df,stroke:#c49756,color:#4b3512
    class UI,CLI entry
    class HTTP,CONFIG,TASK control
    class SOURCE,LOG,FAN,SINK,ENDPOINTS data
    class REG,API,PLUGIN spi
```

</details>

任务配置由 `TaskService` 管理。单机模式由本地控制面管理 Worker，Ratis 档案按任务归属路由操作及执行；本地或外部 JDBC Journal 承担同步进度持久化。CLI 的 `run`、`check` 等命令通过 `PipelineMain` 进入同一套执行与校验代码。图中的产品注册表概括了各角色各自的 Java 注册表。[Main](../runtime/src/main/java/io/github/rivomesh/Main.java) · [TaskService](../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java) · [部署档案](../docs/zh-CN/console-and-deployment.md)

## 仓库目录

| 路径 | 职责 |
| --- | --- |
| [`pom.xml`](../pom.xml) | Maven 父工程，定义 Java 21、Reactor 模块和构建档案。 |
| [`connector-api/`](../connector-api/) | 连接器依赖的公共制品。`api/` 定义 Provider、档案和设置类型等契约，`cdc/` 定义采集、写入、日志和事件模型。 |
| [`runtime/`](../runtime/) | `rivomesh-app`。Java 根包负责入口、V1 配置和 Pipeline，`cdc/` 负责运行期注册表、日志和分发，`platform/` 负责控制面、连接和工作区，`recovery/` 负责恢复。 |
| [`runtime/src/main/resources/console/`](../runtime/src/main/resources/console/) | 原生 HTML、CSS、JavaScript 控制台，由 Java `ConsoleServer` 一起提供。`tests/ui/package.json` 属于前端测试工具。 |
| [`connectors/products/`](../connectors/products/) | 可执行产品提供 POM、Java 实现和角色服务声明。产品目录还可承载品牌、表单、V1 兼容资源或 `catalog-v1.json` 目录条目。目录下的 POM 是产品装配模板。 |
| [`build/connector-resources/`](../build/connector-resources/) | 构建使用的共享控制台初始化与通用图标授权说明。产品声明由构建从各产品目录发现。 |
| [`connectors/products/`](../connectors/products/) 内的子模块 | 产品专有协议、客户端或 SDK 隔离，例如 Kafka 的 `protocol/` 与 `wire/`、Hive 的 `transport/`、GaussDB 与 GBase 8c 的 `driver/`。 |
| [`connectors/jdbc/`](../connectors/jdbc/) | PostgreSQL 兼容家族共享的 JDBC 驱动和协议模块。 |
| 产品目录内的可选档案 | [HTTP 回执](../connectors/products/messaging/http-receipt/)、[PostgreSQL Text](../connectors/products/relational/postgresql/profiles/text/)、[ClickHouse Atomic](../connectors/products/analytical/clickhouse/profiles/atomic/)，可独立构建和外置加载。 |
| [`config/`](../config/) · [`deploy/`](../deploy/) | 平台和任务 YAML 示例，以及 Linux、Docker Compose、Kubernetes、Helm 部署材料。 |
| [`tests/`](../tests/) · [`docs/`](../docs/) · [`diagrams/`](./) | 实库与制品验收、UI 测试、中英文手册、SDD 设计与验收记录，以及设计图。模块也在各自 `src/test/` 存放测试。 |
| [`build/`](../build/) · [`tools/`](../tools/) | Maven 设置、制品定位和运维脚本。`target/` 与 `data/` 分别用于构建/测试输出和本地运行数据。 |

## 产品抽象的三个维度

| 维度 | 分类依据 | 例子 |
| --- | --- | --- |
| 产品模块与装配 | 谁维护实现、资源和依赖，哪些 JAR 随发行包交付 | `redis/` 封装 Jedis 连接，CSV 是官方产品模块，单独装配。 |
| 运行角色与协议族 | 在任务中做什么，以及快照、目标回执或日志采用哪一套契约 | PostgreSQL 同时实现数据库源、JDBC 目标和外部 Journal；Redis KV 目标与 Redis Streams 目标走不同协议。 |
| 控制台用途与展示类别 | 可建立哪些用途的连接，能否浏览/查询，产品选择器放在哪一组 | `SOURCE`、`SINK`、`SQL` 是连接用途。分析、消息、NoSQL、文件等是界面分组。能力目录另有 `JOURNAL`，连接目录用 `journalConnection` 表达可绑定日志。 |

`ConnectorCapability` 的角色为 `SOURCE`、`SINK`、`JOURNAL`。`AVAILABLE`、`VERIFIED`、`PARTIALLY_VERIFIED`、`EXPERIMENTAL`、`PLANNED` 是能力状态，`nativeProfiles` 附版本、拓扑、同步模式等证据。运行时另外检查当前进程是否装有兼容 Provider，缺装可产生 `providerProblem`。任务启动还要校验具体源目标组合、对象、权限、实例和断点。[能力协议](../connector-api/src/main/java/io/github/rivomesh/api/ConnectorCapability.java) · [能力目录](../runtime/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) · [已安装角色检查](../runtime/src/main/java/io/github/rivomesh/platform/InstalledProductRoles.java)

### 产品目录中的文件与职责

| `products/<分类>/<产品>/` 中的内容 | 承载的信息 |
| --- | --- |
| `pom.xml`、可选的 `connector-build.properties` 及驱动或协议子模块 | 制品、依赖、默认装配范围。仅提供档案的产品可由共享引擎解释目录中的声明。 |
| `src/main/java/`、`src/main/resources/META-INF/services/` | 原生协议、读写、探测及回执实现，以及该模块公开注册的角色。一个产品 JAR 可注册多个角色。 |
| 随 JAR 的品牌、表单资源及 Provider 描述 | 产品名称、端点、选项、错误提示、工作区模式等控制台数据。 |
| `compatibility/` | 旧任务字段、产品 ID、连接档案、兼容资源及表单声明，按构建规则合入宿主资源。 |
| `catalog-v1.json` | 路线图或评估条目。纯目录候选也可通过该文件和品牌资源出现在能力页。 |

[产品仓库布局](../docs/zh-CN/repository-layout.md) · [Maven 装配](../build/ProductReactor.java) · [控制台资源装配](../build/AssembleConnectorCatalog.java)

### 按产品类型的结构与能力

普通任务以 `TableSchema` 描述对象列、类型、主键、行身份和结构版本，以 `Cell` 区分缺失字段、空值与实际值。`Change` 记录行操作及前后值，`SourceTransaction` 封装一组变化及其提交边界。`SourcePosition` 保存位点格式版本、源产品、逻辑源身份和原生载荷，由源适配器判断位点是否可比较、覆盖或恢复。非表格产品可用产品专属列投影到这套模型。[公共数据模型](../connector-api/src/main/java/io/github/rivomesh/cdc/) · [源位点](../connector-api/src/main/java/io/github/rivomesh/api/SourcePosition.java)

`SourceAdapter` 统一结构发现、带基线的分批全量和持续采集。`SinkAdapter` 统一目标初始化、全量分块、增量应用与检查点。其一致性声明涵盖事务提交、带版本的物化、批次发布、至少一次事件投递。运行时用 `Journal` 保存源事务、快照状态、各目标的确认游标和租约，目标按自己的原生协议证明写入完成。`ConversionPlan` 把表版本、列映射、目标类型和分区路由固定为可校验的计划。[源适配器](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java) · [目标适配器](../connector-api/src/main/java/io/github/rivomesh/cdc/SinkAdapter.java) · [转换计划](../connector-api/src/main/java/io/github/rivomesh/api/ConversionPlan.java)

#### 关系数据库 `relational/`

- **结构。** 库、Schema、表、列、主键或行身份、索引、原始类型及目标类型。连接档案补充驱动、数据库身份、SQL 方言和支持的拓扑。厂商差异可通过 `JdbcVendorProfile`、`JdbcRelationProvider`、`JdbcTargetDialect` 或协议档案承载。[关系产品](../connectors/products/relational/) · [表结构](../connector-api/src/main/java/io/github/rivomesh/cdc/TableSchema.java)
- **能力。** 源侧的 `DatabaseSourceProvider` 负责选表、全量切点和原生 CDC。历史档案可额外实现 `HistoricalStartProvider`。目标侧可用 `JdbcTargetProvider` 接入共享事务写入，把业务变更与回执放入同一目标事务。连接探测、SQL 工作区、外部 Journal、已有目标表接管及高级维护各自要求对应档案。[数据库源契约](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java) · [JDBC 目标契约](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java)
- **产品。** PostgreSQL 提供 WAL/LSN 采集、JDBC 目标、外部 Journal 和工作区。MySQL 用 GTID，Oracle 用 SCN，SQL Server 用 LSN，各自保存恢复所需的源身份。openGauss 有发布和复制槽采集档案，GaussDB 按版本和拓扑声明快照与采集范围。金仓、达梦、GBase 8c、GBase 8s 与 Db2 各有 JDBC 全量或写入档案。SAP HANA 有实验性全量源和工作区，Oscar 有连接、目录和 SQL 工作区。OceanBase MySQL 模式通过 `MysqlWireProfile` 复用 MySQL 协议，并声明自身的端点和实例校验。[兼容档案](../docs/zh-CN/compatibility.md) · [MySQL 协议档案接口](../connector-api/src/main/java/io/github/rivomesh/api/MysqlWireProfile.java)

#### 分析数据库 `analytical/`

- **结构。** Catalog、表或视图、列与原生类型、结构详情区块。分区、排序键、分桶、副本、外部表等由引擎声明。目标还要登记批次、基线、发布对象与确认回执。[分析目录模型](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalCatalog.java)
- **能力。** `CatalogSnapshotProvider` 提供目录、结构和分批全量，子接口可增加全量目标。`AnalyticalTargetProvider` 处理物化和批量写入。索引计划、已有数据基线、写入回执复核及维护由对应目标开放。不同引擎分别确定数据可见的时间和恢复依据。[目录快照接口](../connector-api/src/main/java/io/github/rivomesh/api/CatalogSnapshotProvider.java) · [分析目标接口](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalTargetProvider.java)
- **产品。** ClickHouse 有目录全量源及 HTTP／RowBinary 物化目标，Doris 有目录全量源和 Stream Load 目标。StarRocks 的源、目标均走全量档案，目标在表完成后发布业务视图。Hive、GBase 8a 有各自的原生档案，Greenplum 和 Cloudberry 用 `JdbcAnalyticalProfile` 提供共享 JDBC 路径需要的引擎检查。[分析产品](../connectors/products/analytical/) · [StarRocks 档案](../connectors/products/analytical/starrocks/README.md)

#### 消息系统 `messaging/`

- **结构。** Broker 端点、Topic／Queue／Stream、分区或消费者、消息键、负载与消息头。Broker 原生 offset、序列或投递标识用于消费恢复。RivoMesh 的 `MessageEvent` 信封另有稳定事件 ID、逻辑通道、事务和快照边界，供适用的下游按事件复核或去重。[事件信封](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageEvent.java)
- **能力。** `MessageSourceProvider` 提供资源发现、消费与恢复，源消息在事务及位点达到 Journal 持久要求后才确认。`ConnectorProvider` 和 `ConfirmedPublisher` 提供目的地探测、发布与 Broker 确认，可选声明原生进度、资源认领和预置目的地。Broker 确认表示目标已接收发布，下游业务消费需要自己的处理与确认。[消息源契约](../connector-api/src/main/java/io/github/rivomesh/api/MessageSourceProvider.java) · [发布契约](../connector-api/src/main/java/io/github/rivomesh/cdc/ConfirmedPublisher.java)
- **产品。** Kafka 的兼容转发可用 `NativeMessageRelay` 保留原生键、字节和消息头。NATS JetStream 的档案用持久消费者和流序列，RabbitMQ Queue 的档案用稳定 Message ID 与手动确认。Pulsar、RocketMQ、ActiveMQ、IBM MQ、EMQX 等也有各自的角色实现和证据范围。[消息产品](../connectors/products/messaging/) · [消息档案](../docs/zh-CN/messaging.md)

#### NoSQL `nosql/`

| 产品 | 数据结构和任务投影 | 已实现能力 |
| --- | --- | --- |
| MongoDB | 集合、文档身份和 BSON。源按 `document_key`、`document` 投影，使用 Canonical Extended JSON 保存 BSON 语义。 | 集合全量、特定副本集及前后镜像条件下的 Change Stream、resume token 恢复。文档目标有单独的写入和事务回执实现，并有原生数据工作区。[MongoDB 产品](../connectors/products/nosql/mongodb/) |
| Redis KV | 逻辑库、二进制键值与绝对到期时间。字符串源投影为 `redis_key`、`redis_value`、`expires_at_ms`。 | 字符串全量源、从有键 PostgreSQL 表写入的状态型目标及 `scan`、`get`、`ttl` 等受限工作区。相同模块的 `REDIS_STREAMS` 另注册消息源与发布目标。[Redis 档案](../connectors/products/nosql/redis/README.md) |
| HBase | 命名空间、表、行键、列族与单元格。源将二进制 `row_key` 和 JSON `cells` 投影给 PostgreSQL。 | 通过 `NativeSnapshotProvider` 提供 REST 目录、受限预览及停写时读取最新单元格的全量源。[HBase 产品](../connectors/products/nosql/hbase/) |

#### 图、搜索、向量 `graph/`、`search/`、`vector/`

这三类共用 `NativeSnapshotProvider` 的对象选择、探测、目录、受限查询和分块全量接口。产品在原生 API 上确定对象身份、投影、目标发布和回执。如下代表实现的源和目标都与 PostgreSQL 配对。[原生快照契约](../connector-api/src/main/java/io/github/rivomesh/api/NativeSnapshotProvider.java)

| 产品 | 原生数据如何投影 | 目标写入如何完成 |
| --- | --- | --- |
| Apache AGE `graph/` | 每张图投影为 `graph_entities`，包含实体 ID、节点或边类型、标签、两端 ID 和属性。源位点绑定数据库身份及 graph OID。 | 暂存快照分块，先创建节点并解析目标 ID，再创建对应边，图与发布标记在 PostgreSQL 事务中提交。[Apache AGE 档案](../connectors/products/graph/apache-age/README.md) |
| OpenSearch `search/` | 用具体索引的 UUID 绑定来源，文档投影为 `doc_id` 和 JSON `document`。 | 写物理索引，完成后禁止写入并核对文档数，再发布读别名。物理索引和回执索引用于恢复。[OpenSearch 档案](../connectors/products/search/opensearch/README.md) |
| Qdrant `vector/` | 集合中的点投影为 `point_id`、`vector` 和 `payload`。当前档案限定单路稠密 Float32 向量和 Dot 距离，保留无符号 64 位或 UUID 点 ID。 | 校验向量维度，写入快照和持久回执后发布集合别名。[Qdrant 档案](../connectors/products/vector/qdrant/README.md) |

#### 湖仓与文件 `lakehouse/`

- **结构与能力。** `SnapshotFileProvider` 定义执行节点上的挂载根、数据集、文件名、选取范围、关系或文档列投影，以及源目标配对。全量任务复用分块和发布流程，格式模块实现读取、编码和文件落地。[文件契约](../connector-api/src/main/java/io/github/rivomesh/api/SnapshotFileProvider.java)
- **产品。** CSV 支持挂载目录下的 UTF-8 全量导入导出。Parquet 源支持 `record_id`、`document` 文档投影，目标也支持部分带键的 PostgreSQL 关系表，并提供单文件受限 SQL 查询。Iceberg、Delta Lake、Hudi 等表格式，S3、对象存储和文件传输端点各有候选条目，分别涉及表快照提交、对象版本或传输语义。[CSV 档案](../connectors/products/lakehouse/csv/README.md) · [Parquet 档案](../connectors/products/lakehouse/parquet/README.md) · [湖仓目录](../connectors/products/lakehouse/)

#### 目前以目录声明为主的五类

以下五类当前提供 `catalog-v1.json` 路线图或评估条目。表中列的是各类候选需要表达的原生结构和能力边界。[连接器扩展分析](../docs/connector-extension-prompt-draft.md#工作簿候选的扩展边界) · [目录生成器](../build/AssembleConnectorCatalog.java)

| 分类 | 候选结构 | 候选能力与边界 |
| --- | --- | --- |
| 时序数据库 `timeseries/` | 指标或测点、事件时间、标签、值和采样精度，例如 InfluxDB、IoTDB、TDengine。 | 时间范围读取、历史补录、追加写入、有界轮询或订阅。需要定义乱序、迟到、同键覆盖和留存期对断点的影响。[时序目录](../connectors/products/timeseries/) |
| API 与网络协议 `api/` | 端点、认证、请求与响应、分页或增量令牌、事件 ID，例如 REST、Webhook、SSE、gRPC。 | 分页拉取、长连接订阅、推送接收和请求型目标。推送要定义持久化接受点，写请求要定义限流、幂等和超时后结果核验。[API 目录](../connectors/products/api/) |
| 企业应用与 SaaS `saas/` | 租户、业务对象、授权范围、版本或变更窗口，例如 Salesforce、Jira、SAP S/4HANA。 | 对象列表、全量分页、增量查询或事件订阅。业务写入需确定产品允许的权限、重复调用和回执行为。[SaaS 目录](../connectors/products/saas/) |
| 工业与物联网 `iot/` | 设备、网关、测点、采样时间和会话，例如 OPC UA、Modbus、ThingsBoard。 | 实时采样、历史回读和订阅。设备或网关切换需定义数据连续性，设备控制需独立的授权和确认。[物联网目录](../connectors/products/iot/) |
| 日志与可观测性 `observability/` | 日志、指标、链路及各自的资源、时间与位点，例如 Loki、Splunk、OpenTelemetry。 | 按信号类型接收、查询或批量投递，核对采样、租户、乱序、留存及恢复点。RivoMesh 的任务 Journal 另由日志存储角色提供。[可观测性目录](../connectors/products/observability/) |

### SPI 接口族

[查看全部 355 个接口与抽象类及服务实现](./rivomesh-connector-abstractions.md) · [放大查看服务接口图](./rivomesh-connector-abstractions.svg)

![按职责划分的 48 个连接器服务接口](./rivomesh-connector-abstractions.svg)

图中列出有直接服务声明的接口。沿任务执行路径查代码时，可从源端的 `SourceAdapter`、事务日志 `Journal` 和目标端的 `SinkAdapter` 入手。它们是运行时调用的契约，由不同角色的提供方或运行时适配层接入。

| SPI | 具体抽象 | 产品与运行期入口 |
| --- | --- | --- |
| `DatabaseSourceProvider<S>` | 把产品设置类型 `S` 和任务上下文转换为 `SourceAdapter`。处理源校验和准入，由产品解释原生位点、读取全量或采集 CDC。`HistoricalStartProvider` 承载额外的历史起点验证。 | PostgreSQL、MongoDB、Redis KV。`DatabaseSources`、`HistoricalStarts`、`PipelineSources`。 |
| `MessageSourceProvider` | 以消息源设置打开 `SourceAdapter`，并提供连接探测、流或主题浏览等能力。 | Kafka、NATS JetStream、Redis Streams 等。`MessageSources`。 |
| `CatalogSnapshotProvider` | 抽象数据库或分析引擎的目录、结构详情、查询语法和全量读取。实现子接口 `Target` 时也可提供全量写入。 | ClickHouse、Doris、StarRocks 全量源；StarRocks 同时实现全量目标。`CatalogSnapshots`。 |
| `JdbcTargetProvider` | 向公共 `JdbcSink` 提供目标身份、类型/SQL 能力、回执或维护策略。选配 `JdbcTargetDialect`、`JdbcTargetMaintenance`、权限复核等能力。 | PostgreSQL，另有 PostgreSQL Text 外置示例。`JdbcTargets`、`JdbcSink`。 |
| `AnalyticalTargetProvider` | 定义分析目标的设置、探测、写入确认，以及可选的索引计划、回执复核和控制台向导。`AnalyticalOperations`、`AnalyticalMaintenanceProvider` 承载可选操作。 | ClickHouse、Doris。`AnalyticalTargets`，由运行时桥接至 `SinkAdapter`。 |
| `ConnectorProvider` | 消息目标 SPI。定义地址和选项、目标探测、`ConfirmedPublisher` 以及可选的资源保留和确认进度等能力。 | NATS JetStream、Redis Streams，另有 HTTP 回执外置示例。`MessageConnectors`。 |
| `StatefulTargetProvider` | 打开键值或文档目标写入器，接收该任务的写入授权和初始化条件，维护产品的目标状态及回执。 | Redis KV、MongoDB。`StatefulTargets`。 |
| `SnapshotFileProvider` | 挂载文件的全量读写、文件预览和格式能力。 | CSV、Parquet。`SnapshotFiles`、`PipelineFileSnapshots`。 |
| `NativeSnapshotProvider` | 通过产品原生 API 或 JDBC 实现全量读取或写入，可声明目录、查询、品牌和提示能力。配对范围也由任务准入检查。 | OpenSearch、Qdrant、Apache AGE 的双向全量，HBase 的全量源。`NativeSnapshots`、`PipelineNativeSnapshots`。 |
| `JournalStoreProvider` | 提供外部事务日志库的方言与存储能力，例如对象布局、锁、事务和迁移。`JdbcJournal` 负责通用日志流程。 | PostgreSQL、金仓、GBase 8c 有服务声明。`JournalStores`，也保留既有日志档案及本地 H2 路径。 |
| `JdbcWorkspaceProvider`、`DataWorkspaceProvider`、`RestrictedJdbcQueryProvider`、`JdbcWorkspaceWriteProvider` | 按需提供 SQL/原生目录浏览、预览查询、受限查询或受控写入。工作区用途和任务采集/写入角色可分别启用。 | PostgreSQL 提供 JDBC 工作区、受限查询和受控写入；Doris、StarRocks 提供 JDBC 工作区档案；Redis KV、MongoDB 提供原生数据工作区。 |

编译时，运行时和产品模块都依赖 `connector-api`，产品模块可另外依赖原生客户端。产品用 `META-INF/services/<接口全名>` 声明自己的实现，可以注册多个实现，也可由一个类实现多个接口，例如 `StarRocksSnapshotProvider` 同时实现全量目标和 JDBC 工作区。运行时用 `ServiceLoader` 从当前进程的类路径发现实现，各角色注册表按产品 ID 检查冲突和契约兼容性。默认打包时 Maven Shade 合并服务声明，外置安装时 Controller、Agent 与独立 CLI 的类路径都需要相应实现和依赖，本地 Worker 继承启动方的类路径。[SPI 源码](../connector-api/src/main/java/io/github/rivomesh/api/) · [产品服务声明](../connectors/products/) · [运行时 POM](../runtime/pom.xml)

### 运行时统一的内容

- **采集与提交。** `SourceAdapter` 暴露源结构、带基线的全量读取和完整源事务。`SourcePosition` 封装 `formatVersion`、`sourceType`、`sourceId` 和原生位点载荷。LSN、GTID、消息序列等的比较与保留判断由对应适配器负责。增量事务与源位点写入 Journal，流水线达到所需持久性后返回确认回调，消息源据此确认原始投递。[SourceAdapter](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java) · [SourcePosition](../connector-api/src/main/java/io/github/rivomesh/api/SourcePosition.java)
- **路由与投递。** `PipelineEngine` 编排全量和增量，`SnapshotDispatcher` / `FanoutDispatcher` 按目标分发。每个目标独立记录全量状态和订阅游标。关系写入、原生消息确认、分析库批次写入和键值写入分别保有自己的确认与去重语义。[PipelineEngine](../runtime/src/main/java/io/github/rivomesh/PipelineEngine.java) · [SinkAdapter](../connector-api/src/main/java/io/github/rivomesh/cdc/SinkAdapter.java) · [ConfirmedPublisher](../connector-api/src/main/java/io/github/rivomesh/cdc/ConfirmedPublisher.java)
- **恢复与版本。** `Journal` 管理持久事务、订阅、租约与写入围栏。`ConnectorProtocol` 为 SPI、源位点、采集事务、消息事件、目标回执及转换计划分别定义协议版本。产品替换还依赖原 V1 配置字段、产品 ID、物理身份及已有位点和回执的兼容性。[Journal](../connector-api/src/main/java/io/github/rivomesh/cdc/Journal.java) · [ConnectorProtocol](../connector-api/src/main/java/io/github/rivomesh/api/ConnectorProtocol.java) · [装配隔离验收](../tests/product-bundle-isolation.py)

### 三个产品的接线

- **PostgreSQL。** `postgresql/` 一个模块注册多个服务。源端由 `PostgresqlSourceProvider` 读取并解释 WAL 位点，目标由 `PostgresqlTargetProvider` 提供 JDBC 策略，`PostgresqlJournalProvider` 提供日志库能力。历史起点、JDBC 工作区、受限查询和受控写入各有 SPI。原任务的 `source.postgresql` 等字段由 `DatabaseSourceV1` 转换为 Provider 设置。[服务声明](../connectors/products/relational/postgresql/src/main/resources/META-INF/services/) · [V1 适配](../runtime/src/main/java/io/github/rivomesh/DatabaseSourceV1.java)
- **Redis。** `redis/` 一个模块包含两个产品 ID。`REDIS` 走 Redis KV 的快照采集、状态型目标和数据工作区。`REDIS_STREAMS` 走 `MessageSourceProvider` 与消息目标 `ConnectorProvider`，使用 stream、消费组和消息确认。两条路径复用产品模块内的 Redis 客户端封装，任务模型、位点与回执按各自角色解释。[Redis 产品模块](../connectors/products/nosql/redis/) · [Redis 客户端](../connectors/products/nosql/redis/src/main/java/io/github/rivomesh/cdc/RedisConnections.java) · [Redis Streams V1 声明](../connectors/products/nosql/redis/compatibility/META-INF/rivomesh/message-connector-v1.json)
- **Doris。** `DorisSourceProvider` 提供目录和全量读取，并注册 JDBC 工作区能力。`DorisTargetProvider` 通过分析目标 SPI 提供目标写入、配置、探测和相关操作，入库经产品的 Stream Load 逻辑。向导读取产品 JAR 中的 `target-wizard.json`，V1 任务则继续保存 `targets[].doris`。[Doris 模块](../connectors/products/analytical/doris/) · [Doris 任务示例](../config/doris-v1.yml)

### 默认包、外置产品与 V1 兼容

`./build/maven` 从各分类的 POM 和可选 `connector-build.properties` 发现模块，生成 `rivomesh-product-bundle` 与 `rivomesh-standard-products`。默认运行时装入两组依赖。CSV 单独装配。`-Drivomesh.products.external=true` 去掉产品包依赖，标准产品组仍随核心交付，可再按需向类路径添加所需模块。`rivomesh.parquet.external` 和 `rivomesh.nativeSnapshot.external` 用于控制对应的默认装配。[Reactor 生成器](../build/ProductReactor.java) · [运行时 POM](../runtime/pom.xml) · [独立安装示例](../docs/zh-CN/repository-layout.md#独立安装产品模块)

各产品的 `compatibility/META-INF/rivomesh/*-v1.json` 保存已知产品的兼容规则，包括字段组、旧出错码和任务身份计算需要的字段。它随核心装配，所以核心仍能识别已有任务的产品 ID，并报告缺少相应 Provider。实际执行从角色注册表取实现。产品目录名、Maven 坐标、任务产品 ID、能力档案 ID 可以各自不同，迁移或升级应核对任务和持久状态实际使用的 ID。[产品目录](../connectors/products/) · [产品装配隔离验收](../tests/product-bundle-isolation.py)

### 尚未收口的迁移

SDD 006 的 `T-PE-40` 仍为 `PARTIAL`。当前源码中，MySQL、OceanBase、GaussDB、openGauss、PostgreSQL、Oracle、SQL Server 等的原生采集和产品专用实现由产品目录提供。MySQL 的 DDL 与归档、GaussDB 的 DDL 和采集恢复也已通过产品模块装配。旧任务可继续经过共享的 V1 解析、事务和恢复编排。原生实库验收范围按各产品档案记录。[任务清单](../docs/sdd/006-connector-architecture-and-console/tasks.md#产品目录内接入) · [MySQL 后续验收](../docs/sdd/006-connector-architecture-and-console/acceptance.md#mysql-核心引用清理) · [Gauss 系列与 PostgreSQL 后续验收](../docs/sdd/006-connector-architecture-and-console/acceptance.md#gauss-系列与-postgresql-零命中验收)

| 范围 | 当前边界 |
| --- | --- |
| H2 | 同步源、目标、外部 Journal 和工作区由 `rivomesh-h2-database-connector` 提供，本地存储助手单独打成 `rivomesh-h2-local-storage`。宿主仍有本地 Journal 的 H2 方言、部分 JDBC 目标类型分支、检查点恢复和日志命名迁移，审计和历史指标也直接打开 H2 数据库。[产品模块](../connectors/products/relational/h2-database/) · [Journal 方言](../runtime/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) · [本地检查点恢复](../runtime/src/main/java/io/github/rivomesh/cdc/LocalJournalCheckpointRecovery.java) · [审计存储](../runtime/src/main/java/io/github/rivomesh/platform/AuditStore.java) |
| PostgreSQL 控制面 | 同步连接器、pgJDBC 客户端与 PG 共享支持已分包。运行时仍直接使用 `pg-jdbc-support` 中的 PG 控制库方言和会话初始化，并依赖共享 `pg-sql-compat`。默认控制库发行档案在运行期装配 pgJDBC 客户端。[控制库回退](../runtime/src/main/java/io/github/rivomesh/platform/JdbcControlStore.java) · [会话初始化](../runtime/src/main/java/io/github/rivomesh/JdbcConnections.java) · [运行时装配](../runtime/pom.xml) |
| Kafka | 旧宿主源码注入已移除。`protocol/` 提供 Broker 读写与通知发送，`recovery/` 单独提供物理回执和证据存储。`runtime` 负责旧恢复的审批、任务路由、Journal 围栏和推进，编译时仍直接使用 `wire/` 中的 V1 回执和通知协议类型。默认产品包同时装配 `protocol/` 与 `recovery/`。[产品装配](../connectors/products/messaging/kafka/connector-build.properties) · [核心依赖](../runtime/pom.xml) · [宿主恢复编排](../runtime/src/main/java/io/github/rivomesh/cdc/MessageNoticePlanning.java) |
| 标准产品组 | MySQL、OceanBase、GaussDB、openGauss 和 H2 的标准模块在独立产品目录中，`external-products` 制品仍随标准组交付。源码归属和发行包是否包含产品由不同机制决定。[Reactor 生成器](../build/ProductReactor.java) · [运行时装配](../runtime/pom.xml) |

GBase 8a 的 `5258` 默认端口已移到产品的分析连接档案，任务地址归一化从档案读取端口。[GBase 8a 连接档案](../connectors/products/analytical/gbase8a/compatibility/META-INF/rivomesh/analytical-connections-v1.json) · [地址归一化](../runtime/src/main/java/io/github/rivomesh/platform/TaskDefinition.java)

### 新增关系数据库的模块边界

新产品使用独立产品 ID，且所需角色和任务组合均落在现有 SPI 与档案范围内，可以在 `connectors/products/relational/<product>/` 内完成接入。目录应包含 POM、实现、`META-INF/services/` 注册和所需资源。`./build/maven` 可发现这些模块。使用外置核心时，Controller、Agent 和 Worker 需要装载相应 JAR 及驱动。能力按角色单独声明。[构建发现](../build/ProductReactor.java) · [外置安装](../docs/zh-CN/repository-layout.md#独立安装产品模块)

| 需求 | 现有接入路径 |
| --- | --- |
| 全量源或原生 CDC | 目录型全量可用 `CatalogSnapshotProvider`。需要原生采集的源可用 `DatabaseSourceProvider<NativeSettings>`，在产品内实现快照、位点和具备相应语义的 CDC。外部数据库源通过控制台保存连接还需要 `DataWorkspaceProvider`。[源契约](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java) · [外部源验收](../tests/database-source-external.py) |
| 事务写入目标 | `JdbcTargetProvider` 支持 PostgreSQL 兼容引擎或独立 `Engine.PROVIDER`。通过 `TaskProfile` 声明源产品与同步模式，补齐对应方言、转换和回执。当前通用外部 JDBC 目标要求本地 Journal，且仅增量还受基线能力和全局准入限制。[目标准入](../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java) · [独立 JDBC 引擎验收](../tests/jdbc-engine-external.py) |
| SQL 工作区与外部 Journal | 工作区可通过 `JdbcWorkspaceProvider` 声明连接、方言和 SQL 角色，受限查询和受控写入分别扩展。外部日志库走 `JournalStoreProvider`，需要连接档案、事务方言和存储布局，并验证实际目标组合。[工作区接口](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java) · [外部 Journal 验收](../tests/journal-store-external.py) |

超出现有范围时，需要改对应的共享入口。例如要求通用外部 JDBC 目标同时使用外部 Journal，或让既有目标接受当前未开放的新 CDC 组合，需要先核对并扩展任务准入。若新增原生操作所需的事务、恢复或控制台交互无法由现有 SPI 表达，再扩展共享契约。已有验收分别验证过外部源、独立 JDBC 目标、外部日志及产品目录自动发现，各角色以对应的验收档案为准。[JDBC 任务准入](../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java) · [产品目录门禁](../tests/product-directory-assembly.py)

## 产品目录独立接入还需要的抽象

验收目标是新增一个产品目录后，现有构建发现并装配它，使用同一外置核心加载产品 JAR 后即可使用该产品已声明的角色。保存连接、浏览、任务向导、CLI 预检、Worker 运行和重启应识别同一份角色档案。产品负责实现其原生协议及提供适用的档案。宿主保留授权、资源认领、租约、事务顺序和结果不明时的恢复判定。现有 `product-directory-assembly.py` 已用一个消息发布目标和一个纯评估产品验证目录内新增及核心源码零变更。[现有目录门禁](../tests/product-directory-assembly.py)

### 优先收敛的共享入口

| 抽象 | 当前问题 | 收敛方式 |
| --- | --- | --- |
| 产品与角色目录 | `AdapterCatalog` 和 `ConnectionRegistry` 分别组装产品视图。连接目录在某些外置 JDBC、分析目标分支通过 `put` 写入单一 `SINK` 列表，同产品 ID 已聚合的源和工作区用途可能被覆盖。 | 按产品 ID 聚合，按角色与适用档案注册，统一检测同角色冲突。源、目标、工作区、Journal 的资格及缺装诊断独立保留。继续输出兼容 HTTP 字段，旧 Journal 连接的 `SINK` 凭据绑定仍可读取。[连接角色汇聚](../runtime/src/main/java/io/github/rivomesh/platform/ConnectionRegistry.java) · [能力目录](../runtime/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) |
| 源、目标、日志的组合准入 | 通用外置分析目标只接 MySQL。外置消息目标检查 MySQL 或旧配置来源。外置 JDBC 目标已有 `TaskProfile`，仍有固定的本地 Journal 限制。向导另外计算可选目标和日志模式。 | 从现有 `TaskProfile`、快照配对和 Journal 能力出发，建立同一份可查询的组合判定，读取源产出的数据和位点语义、目标可接收模式、日志能力及产品限定条件。向导、CLI 和 Worker 共用判定及原因码，实际连接身份、权限、基线等仍在运行前检查。已有硬约束须逐条确认适用范围，保持原有准入结果及有证据的组合。[后端任务准入](../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java) · [向导配对](../runtime/src/main/resources/console/app.js) |
| 角色配置和控制台描述 | JDBC 目标、消息、分析及原生快照各有选项描述。外部数据库源的连接描述、品牌及部分模式依赖 `DataWorkspaceProvider`。原生快照额外目标字段以整数选项为主。 | 让每个角色声明连接字段、任务字段、对象选择层级、凭据用途和可选工作区，通过现有控件渲染。复用连接、探测、目录和查询的独立能力。产品校验选项及规范值，宿主处理脱敏、最近检查、连接修订和授权。统一元数据输出，执行接口按角色保留。[数据库源目录投影](../runtime/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) · [原生快照 UI 契约](../connector-api/src/main/java/io/github/rivomesh/api/NativeSnapshotProvider.java) |
| 兼容配置、资源身份和恢复 | 新旧产品入口仍同时存在，运行时部分路径先根据 V1 字段组和旧产品标识分流。产品换包还需保证原位点及目标回执可读。 | 将产品 ID、角色、档案、选项和凭据整理为一份运行绑定，供预检、运行和恢复复用。新增产品使用通用配置位置，旧 V1 字段经兼容层传入相同执行入口。产品声明哪些规范化配置影响物理身份，并负责核对位点与回执，宿主负责调度与资源冲突裁决。旧任务的持久格式和指纹需要跨制品对照。[源端注册](../runtime/src/main/java/io/github/rivomesh/cdc/DatabaseSources.java) · [产品隔离验收](../tests/product-bundle-isolation.py) |

### 各品类需要进一步抽象的范围

| 分类 | 可以先复用的接口 | 还需收敛的边界 |
| --- | --- | --- |
| 关系库和任务 Journal | `DatabaseSourceProvider`、`JdbcTargetProvider`、`JdbcWorkspaceProvider`、`JournalStoreProvider`、原生方言和协议档案。 | 优先打通同一产品 ID 的源、目标、工作区及日志角色。补通用数据库源的专用选项与目录描述，统一目标的模式、源类型、基线和日志组合判定。外部日志和目标能否共享提交、围栏或维护操作应由对应实现与验收决定。[数据库源接口](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java) · [Journal 接口](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java) |
| 分析库 | `CatalogSnapshotProvider`、`AnalyticalTargetProvider`、`AnalyticalOperations`。 | 用目标档案表达可接受的行投影、同步模式、基线和物化回执，把新产品的准入从固定 MySQL 来源中收敛到通用组合判定。目录快照、批量写入、查询可见和恢复能力分别核验。[分析目标接口](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalTargetProvider.java) · [后端准入](../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java) |
| 消息系统 | `MessageSourceProvider`、`ConnectorProvider`、`ConfirmedPublisher`、`NativeMessageRelay`。 | 将关系 CDC 事件发布、原生消息转发和消息落库分别按契约准入。Broker 的载荷、资源身份、确认与可重放范围由档案声明。队列和分区日志的投递语义分别校验，分区调度或事务消费的新保证仍需引擎能力。[外部消息源入口](../runtime/src/main/java/io/github/rivomesh/cdc/ProvidedMessageSources.java) · [原生消息转发接口](../connector-api/src/main/java/io/github/rivomesh/api/NativeMessageRelay.java) |
| NoSQL | `DatabaseSourceProvider`、`StatefulTargetProvider`、`DataWorkspaceProvider` 以及 HBase 的原生全量。 | 把通用状态型目标默认采用的 PostgreSQL 来源约束表达为档案。显式核对目标接受的文档、键值或宽列投影、身份字段和回执范围。连接与只读工作区各自注册，产品按需实现。[状态型目标准入](../connector-api/src/main/java/io/github/rivomesh/api/StatefulTargetProvider.java) |
| 图、搜索、向量 | `NativeSnapshotProvider` 的目录、分块全量、批次发布及查询。 | 将单一 `peerProduct()` 扩为可验证的配对描述，并补现有控件能处理的通用选项。继续由产品声明节点和边、文档、向量点的投影。图增量、索引事件流和原生向量类型需要对应的持久或同步语义。[原生快照准入](../runtime/src/main/java/io/github/rivomesh/PipelineNativeSnapshots.java) |
| 湖仓和文件 | `SnapshotFileProvider` 已提供按角色声明的 `snapshotPeers()`。 | 先让挂载格式接入共用文件选择、投影与发布认领，配对改为按关系快照能力核验，避免仅看旧配置组。实际接入对象存储或表格式时，按需抽出存储访问、格式编解码、表目录和可恢复提交接口。[文件配对准入](../runtime/src/main/java/io/github/rivomesh/PipelineFileSnapshots.java) |
| 时序、API、SaaS、物联网、可观测性 | 当前以目录条目为主。适合现有任务模型的有界读取、分页、事件投递和普通批写可沿用现有契约。 | 选代表产品验证复用边界。共享运行时参与的推送监听、按分区恢复、事件时间处理、遥测信号投递和设备指令确认，仅在具体需求出现时新增相应能力。[候选范围](#目前以目录声明为主的五类) |

验收扩展建议先做一个同时声明源、目标与工作区的关系库夹具，再覆盖分析目标、原生消息转发、状态型目标、原生快照和挂载文件。冻结工作树并只新增夹具目录，覆盖默认包装配和同一外置核心加载。验证连接角色保留、向导与 CLI 同一组合结论、节点缺模块诊断，以及 Worker 从原回执或位点续传。用未声明的组合验证拒绝路径，并复验原有 V1 任务指纹、位点及回执。[当前 JDBC 外置夹具](../tests/jdbc-engine-external.py) · [当前消息外置夹具](../tests/message-connector-external.py) · [当前文件配对夹具](../tests/file-peers-external.py)

## 前端配置抽象

### 产品目录如何接入控制台

浏览器通过运行时的目录 API 和构建生成的资源认识产品。可执行模块用 `META-INF/services/` 注册 Java Provider，由服务器读取其 `Profile`、`ConsoleHints`、`ConnectionProfile` 或 `Wizard` 并序列化给共享页面。`compatibility/` 提供已知产品的 V1 字段、旧品牌和表单元数据。`catalog-v1.json` 由 `AssembleConnectorCatalog` 生成路线图和评估脚本，供能力页显示候选产品。[资源生成器](../build/AssembleConnectorCatalog.java) · [能力页](../runtime/src/main/resources/console/app.js) · [HTTP 路由](../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java)

| 前端功能 | 产品提供的描述或实现 | 宿主页面和后端分工 |
| --- | --- | --- |
| 能力页、路线图、产品选择器 | 产品 ID、角色、名称、分类、版本／拓扑／模式、品牌及验收说明。仅有 `catalog-v1.json` 的产品也可展示路线图或评估。 | 能力页将 `/api/capabilities` 和生成的候选目录合并。连接选择器从 `/api/connection-products` 取得可用角色，再使用 Provider 标签、兼容资源和已有分组规则显示选项。Logo 优先使用同源的带摘要地址，兼容产品可用 `/brand/connections/` 资源。[能力目录](../runtime/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) · [产品选择器](../runtime/src/main/resources/console/connections.js) |
| 保存连接和角色探测 | `jdbcConnector`、`messageConnector`、`analyticalConnector`、`fileConnector`、`dataConnector` 等传递各角色的端点格式、选项和表单说明。产品实现对应的探测。 | `connections.js` 生成表单，并按角色请求连接测试。`ConnectionRegistry` 保存地址、用途、角色凭据、修订和最近检查。一个物理地址可为源和目标分别配置账号。外部 Journal 有独立资格及绑定标记。[连接页面](../runtime/src/main/resources/console/connections.js) · [连接注册表](../runtime/src/main/java/io/github/rivomesh/platform/ConnectionRegistry.java) · [角色预检](../runtime/src/main/java/io/github/rivomesh/platform/ConnectionRoleChecks.java) |
| 对象浏览、结构和样本预览 | 可选的库与表、Topic 与 Queue、索引、向量集合、图或文件目录，部分引擎还提供分区和索引等结构区块。 | `connection-explorer.js` 复用对象树、详情和预览，按对应能力调用目录。后端通过 `ConnectionExplorer`、`ConnectionCatalog` 选择产品实现或兼容路径。[对象浏览页面](../runtime/src/main/resources/console/connection-explorer.js) · [目录服务](../runtime/src/main/java/io/github/rivomesh/platform/ConnectionCatalog.java) |
| 新建任务和编辑配置 | `sourceObjectScope`、`jdbcCaptureWizard`、`snapshotPeer`、消息选项、分析目标 `wizard` 等描述对象范围、可配对产品、同步模式和专属字段。 | `app.js` 按档案组合通用控件和产品选项。向导提交 V1 配置及连接 ID／修订，编辑器复用绑定和校验流程。实际组合、权限和运行条件由服务端复核。[任务向导](../runtime/src/main/resources/console/app.js) · [配置编辑器](../runtime/src/main/resources/console/configuration-editor.js) · [任务绑定](../runtime/src/main/java/io/github/rivomesh/platform/ConnectionTaskBindings.java) |
| SQL 与原生数据工作区 | `JdbcWorkspaceProvider`、`DataWorkspaceProvider`、原生快照或文件 Provider 可声明查询语法、命令、预览和使用说明。受限查询和受控写入有独立 SPI。 | `sql-workspace.js` 根据 `nativeSql`、`nativeData` 和目录能力选择工作区模式。服务器同时检查当前用户、节点和连接用途。受限查询和受控写入按各自的能力与权限流程开放。[工作区页面](../runtime/src/main/resources/console/sql-workspace.js) · [原生 SQL](../runtime/src/main/java/io/github/rivomesh/platform/NativeSqlWorkspace.java) · [原生数据](../runtime/src/main/java/io/github/rivomesh/platform/NativeDataWorkspace.java) |

因此，一个产品可以先出现在路线图或支持目录浏览，再逐项开放连接、任务角色和工作区。Controller 需要装入负责界面描述和探测的模块，执行节点上的 Worker 需要具备实际运行所需的 Provider 与依赖。已知产品缺模块时，目录可显示 `providerProblem`，供操作者定位部署差异。[已安装角色检查](../runtime/src/main/java/io/github/rivomesh/platform/InstalledProductRoles.java) · [装配隔离验收](../tests/product-bundle-isolation.py)

### 从产品描述到任务表单

**PostgreSQL 源。** `PostgresqlSourceProvider` 通过 `objectScope()` 声明按 Schema 浏览及显式选表，通过 `captureWizard()` 声明逻辑复制配置。向导据此展示对象范围和 publication／slot 字段，保存到原有的 `source.postgresql`。SQL 工作区的语法与连接描述由单独的 Provider 提供。[源 Provider](../connectors/products/relational/postgresql/src/main/java/io/github/rivomesh/PostgresqlSourceProvider.java) · [工作区 Provider](../connectors/products/relational/postgresql/src/main/java/io/github/rivomesh/PostgresqlWorkspaceProvider.java)

**Doris 目标。** `DorisTargetProvider.consoleWizard()` 读取产品包的 `target-wizard.json`。`AnalyticalTargets.describe()` 把它作为 `analyticalConnector.wizard` 返回。`app.js` 的 `renderAnalyticalFields()` 根据字段类型渲染输入控件并接入双语标签，`applyAnalyticalWizardOptions()` 将内容写到 `doris` 选项组及适用的基线设置。产品描述携带了 `loadUrl`、副本数、分桶数、次级索引和 Parquet 基线交互等差异，运行时负责最后的约束与写入语义。[向导 JSON](../connectors/products/analytical/doris/src/main/resources/META-INF/rivomesh/doris/target-wizard.json) · [分析目标注册表](../runtime/src/main/java/io/github/rivomesh/cdc/AnalyticalTargets.java) · [任务向导](../runtime/src/main/resources/console/app.js)

**Qdrant 与 HBase。** Qdrant 从原生快照 Provider 给出 `collections` 范围、品牌、查询示例和向量维度选项，控制台复用原生对象浏览、数据工作区和全量向导。HBase 在同一套页面展示全量源，以及表、列族和按行查询的说明。[Qdrant 产品](../connectors/products/vector/qdrant/) · [HBase 产品](../connectors/products/nosql/hbase/)

**消息与外置目标。** NATS JetStream 已注册源和发布服务，原有向导继续沿用 `message-profiles.js` 与兼容档案，把源选项保存为 `source.natsJetStream`。通用外置消息、JDBC、分析目标按 Provider 选项描述渲染字段，向导在适用的目标上写 `connectorOptions`、`connectorKind`。[NATS V1 档案](../connectors/products/messaging/nats-jetstream/compatibility/META-INF/rivomesh/message-connector-v1.json) · [连接表单](../runtime/src/main/resources/console/connections.js) · [V1 任务解析](../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java)

### 从保存连接到启动 Worker

```mermaid
sequenceDiagram
    participant UI as 浏览器向导或编辑器
    participant HTTP as ConsoleServer
    participant CONN as 连接目录与绑定
    participant TASK as TaskService 与 V1 配置
    participant WORKER as 执行节点 Worker
    UI->>HTTP: 获取能力、产品和已保存连接
    HTTP->>CONN: 合并 Provider 描述与连接视图
    CONN-->>HTTP: 角色、可用字段与连接修订
    HTTP-->>UI: 返回能力与连接数据
    UI->>HTTP: 提交 config 与 bindings 或导入 YAML
    HTTP->>CONN: 校验作用角色与修订，解析连接信息
    CONN-->>HTTP: V1 任务文档与绑定来源
    HTTP->>TASK: 交给本地控制面或所属节点
    TASK->>TASK: 解析、校验、提交配置修订
    TASK-->>HTTP: 返回结果与配置版本
    HTTP-->>UI: 返回提交状态
    UI->>HTTP: 检查连接和对象，显式启动
    HTTP->>TASK: 按任务归属执行命令
    TASK->>WORKER: 用已提交配置启动
    WORKER->>WORKER: 选择 Provider，读取任务 Journal 和目标回执
```

新建向导提交 `POST /api/v1/tasks`，`ConnectionTaskBindings` 在服务端验证源、各目标和适用的外部 Journal 等绑定的角色和修订，补入连接设置并保留绑定来源。适用的 Oracle 配置另引用 `oracleRoot`。`TaskDefinition` 通过 `PipelineConfig` 解析 `formatVersion: 1`、展开支持的环境变量并校验任务，随后运行时将 V1 配置映射为各 Provider 的 Settings 与 `TaskScope`。命令行直接读 V1 文件，复用任务解析和角色校验。[绑定实现](../runtime/src/main/java/io/github/rivomesh/platform/ConnectionTaskBindings.java) · [任务定义](../runtime/src/main/java/io/github/rivomesh/platform/TaskDefinition.java) · [任务准入上下文](../connector-api/src/main/java/io/github/rivomesh/api/TaskScope.java)

编辑流程按任务的 `expectedRevision` 预览并提交。凭据读取以不透明引用表示，服务端解析后写入访问受限的配置版本。更新已保存连接会产生新的连接修订，原任务继续绑定原修订，直到显式改绑。普通编辑检查同步指纹及日志位置，路由或物理身份变化走适用的迁移流程。较早的配置版本可经预览恢复为新修订，Worker 的数据进度仍从 Journal 和目标回执取得。[配置编辑与历史](../docs/zh-CN/configuration-editor.md) · [连接目录与工作区](../docs/zh-CN/console-and-deployment.md#独立连接目录)

## 按改动定位代码

| 改动 | 代码入口 |
| --- | --- |
| 调整产品读写、位点、回执或能力证据 | `connectors/products/<分类>/<产品>/` 内的 Provider、实现及服务声明。共享契约在 `connector-api/`。 |
| 接入可选产品 JAR 或调整默认发行 | 各产品 POM、服务文件和可选的 `connector-build.properties`。默认装配由 `build/ProductReactor.java` 生成。 |
| 调整产品专用输入项、文案或 Logo | 先看 Provider 的描述方法和模块资源，再查 `app.js` / `connections.js` 里对应控件及 V1 字段写入，兼容字段规则在各产品的 `compatibility/`。 |
| 调整连接角色、修订绑定或任务配置历史 | `ConnectionRegistry`、`ConnectionTaskBindings`、`TaskService`、`ConfigurationVersions` 和 `configuration-editor.js`。 |
| 调整全量/增量、日志、订阅或恢复行为 | `PipelineEngine`、`PipelineSources`、`PipelineSinks` 和 `runtime` 的 `cdc` Java 包中的调度、日志、分发代码。 |

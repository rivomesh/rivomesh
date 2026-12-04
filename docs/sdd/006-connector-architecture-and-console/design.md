# 连接器与运行时设计

[需求](spec.md) · [实施顺序](plan.md) · [English](design.en.md)

## 依赖与装配

`connector-api` 定义采集、写入、日志、转换和能力档案的数据结构。产品模块依赖这个公开接口。`core` 使用接口编排任务，负责跨目标重试、日志确认及统一预览。`runtime` 注册发行包中的连接器，装配 CLI、Controller、Agent、Worker 和控制台。产品模块通过传入的数据、连接和回执接口使用日志。首个模块优先保留现有持久格式、产品 ID 和同步指纹。

## 位置、确认与状态

| 边界 | 语义 |
|---|---|
| 源位置 | 绑定协议、逻辑源身份和原生坐标。只有匹配的适配器可以比较位点和验证保留窗口。消息源需要独立的分区坐标和确认规则。 |
| 日志记录 | 原子地写入完整事务、结构引用及采集位置。订阅消费使用日志代次和序号。每个订阅独立推进，保留按尚需重放的最低位置控制。 |
| 目标回执 | 绑定任务、订阅、日志代次、目标物理身份和确认序号。承诺由产品档案声明。数据库事务、批次可见性和 Broker 发布确认有独立判据。 |
| 转换计划 | 绑定源结构版本、物理目标、路由、类型策略和计划摘要。预览和执行使用同一计划。缺失字段、空值、精度损失、主键变化及约束降级由档案显式处理。 |
| 版本 | YAML 当前使用 V1。事件、位点编码、回执和 SPI 独立记录版本。新模块遇到未知持久版本时暂停并报告可识别的错误。 |

提交结果未知时，先核对原生回执及日志代次，再决定补确认或重试。源身份变化、目标同名替换、历史被清理及旧执行租约都应纳入故障契约。控制状态、同步日志与业务目标分别检查故障域。活跃任务的控制面失联条件由部署档案提供。

`rivomesh-connector-api` 制品保留原有 Java 类名和 V1 数据格式。`ConnectorProtocol` 中各项协议独立维护版本。采集事务和既有检查点采用隐式 V1。源位点使用 `formatVersion`，消息信封使用 `version`。目标写入器先按任务、订阅、日志代次和物理目标身份校验原生回执，分发器再核对序号、事务 ID 和投影内容摘要。同步日志布局和各产品原生回执编码分别维护自己的版本。遇到未知位点版本时禁止推进采集位置，消息恢复先校验信封版本。

映射预览与 JDBC 建表共用 `ConversionPlan`。计划摘要覆盖源表结构版本及其摘要、目标产品与任务内目标 ID、命名空间、表名、唯一索引策略、分片布局和列类型转换。分析库使用其写入器执行时采用的列类型规则。消息预览使用运行时的信封和行通道定义。可以用计划摘要比较配置修订前后的映射，目标物理身份由适配器核验。

## 能力目录与操作

产品能力记录产品、角色、版本、模式、拓扑、前置条件和验收范围。操作可用性另外结合任务修订、日志状态、目标、授权和执行节点。操作结果附稳定原因码、作用范围及可采取的下一步。危险操作通过后端实时复核，界面预检用于指导操作者。

运行时控制面处理权限、任务修订、操作请求及异步结果。能力档案描述各服务器版本与角色的验证范围。操作按当前任务和适配器前提生成回执，离线变更在应用时再次核对批准记录。

日常路径优先使用已保存连接。由操作者选定源和目标，单独选择要同步的数据范围。预览显示类型、索引、路由和授予权限的变化。任务详情集中查找当前动作、脱敏导出及历史回执。部署或目标档案受限时显示前置条件。

## 启动发现的消息目标

内置 NATS JetStream 与外部消息目标使用 `ConnectorProvider` 和 `ConfirmedPublisher`。Provider 声明产品、档案、任务字段和包内 Logo，提供本地配置校验、只读探测、物理目标标识和发布确认。运行时管理日志代次、租约、事件顺序、断点及何时推进订阅。NATS 保留原 V1 任务结构、流标识和 `NATS_V1` 回执。

外部目标在 V1 的 `product` 中保存开放产品 ID。产品专有字段通过 `connectorOptions` 严格校验，声明影响物理身份的字段进入指纹。凭据继续使用保存连接与 Worker 既有凭据投影。当前外部档案接收 MySQL 或 PostgreSQL 的全量和增量，使用本地 H2 日志。连接选择、向导和能力页使用启动目录。Logo 从 Provider 自己的 JAR 读取，作为含内容摘要的同源 PNG 提供，缺图时显示通用图标。

这些 JAR 由部署方放在可信 classpath 上。Controller 与负责执行的 Agent 使用相同的 Provider 和依赖版本，Worker 继承执行进程的 classpath。模块移除后，已保存配置保留，任务报告 `MESSAGE_CONNECTOR_NOT_INSTALLED`。滚动更新时先确认所有相关进程的模块和 SDK 版本；阶段 1 的实测部署采用独立 Worker 的单控制端模式。

## 事务 JDBC 与消息源的角色契约

`JdbcTargetProvider` 通过 `ServiceLoader` 声明事务引擎、产品身份、配置项和 Logo。Provider 负责端点校验、只读目录和数据库标识、回执布局检查及类型映射。控制面保留连接修订和权限，`JdbcSink` 继续把业务写入与回执放在同一数据库事务。控制台预览和建表取同一套类型策略。影响物理结构的配置计入新档案的指纹。内置 PostgreSQL 的 V1 指纹和回执保持兼容。

外部 JDBC 配置保存产品 ID 和 `connectorKind: JDBC`，以便缺插件时明确诊断。首个引擎档案采用 PostgreSQL，外部档案验证主库、数据库编码和专属类型选项。其目录开放数据库及有权限的 Schema。SQL 工作区及外置日志有独立资格条件。

`MessageSourceProvider` 接收现有 V1 配置的登录与采集选项，通过 `SourceAdapter` 输出事务和原生位点。NATS JetStream 在写入日志的宿主回调成功返回后确认原消息。写日志失败时 Broker 可以重投，流实例、消费者和原有序号继续用于恢复校验。源配置修订创建新的适配器实例。

## 阶段 3 · 分析目标与日志存储

`AnalyticalTargetProvider` 提供连接检查、列类型、索引计划和确认发布入口。核心继续管理任务配置、事务分发、租约及订阅游标。内置档案沿用已有产品 ID、物理指纹和回执；备份基线和维护命令继续使用专用路径。

外部档案保留开放产品 ID 和 `connectorKind: ANALYTICAL`。通用目录、连接表单及任务向导从服务声明读取字段和同源 Logo。ClickHouse Atomic 示例采用独立的 `indexPolicy`。改变影响物理结构的选项会改变指纹。该档案支持从 MySQL 开始全量及续接增量，使用本地 H2 日志。

`JournalStoreProvider` 以独立角色发现 PostgreSQL 日志档案。模块负责主库观测、表布局核对和命名迁移诊断；共享关系型日志继续负责原子保存事务和位点、围栏、订阅确认与回收。现有 `journal.mode: EXTERNAL` 配置、Schema、表名及回执格式保持兼容。

## 阶段 3 · 键值、文档和恢复

Redis 键值和 MongoDB 文档通过 `StatefulTargetProvider` 装配。Provider 负责限定端点、映射和列类型，并创建原生目标适配器。Redis 的 AOF 确认和 MongoDB 的多数派事务回执分别由各自模块维护。宿主通过受限接口检查写入租约、记录目标物理身份及确认进度。现有产品 ID、配置指纹、行键和回执格式继续适用。

PostgreSQL 的历史起点 Provider 在新任务启动时核对原生槽与 LSN。已有日志从持久位置续传。分析目标可以声明额外的原生回执核查能力，宿主核对持久切点和操作权限，产品模块检查对应原生记录。

多节点装配使用节点当前可用的 Provider 判定任务执行资格。保留已认可配置和资源认领，缺少模块的任务发布执行阻断原因。同一节点上的其他合格任务继续执行。恢复原模块资格后，已有任务从原日志和原生回执续传。

## 连接器目录约定

| 路径 | 用途 |
|---|---|
| `connectors/products/<产品模块>/` | 正式产品实现。模块拥有 Provider、产品配置和原生读写及恢复协议。 |
| `connectors/transports/` | 协议及客户端 SDK 的隔离装配。现有模块包括 Pulsar、RabbitMQ Stream 和 Hive 的客户端依赖。 |
| `connectors/jdbc/` | 厂商 JDBC 驱动的独立装配。 |
| `connectors/examples/` | 供作者参考的独立构建和外置接入示例。 |

ClickHouse 与 Doris 分别维护 Provider、原生目录、批次写入和回执核查。ClickHouse 的 HTTP 全量读取也由其模块维护。运行时保留 Doris 所用的公共 JDBC 快照编排，以及权限、日志、租约和目标分发。两个分析目标模块分别注册服务。[ClickHouse 模块](../../../connectors/products/clickhouse/pom.xml) · [Doris 模块](../../../connectors/products/doris/pom.xml)

## 原生全量连接器的仓库布局

OpenSearch、Qdrant 与 Apache AGE 位于 `connectors/products/`。默认 Maven 发行包从这三个模块装配 `NativeSnapshotProvider`，由 `ServiceLoader` 发现。各模块也可作为独立 JAR 装配到外置模式的核心。

| 产品 | 模块路径 | Maven 坐标 |
|---|---|---|
| OpenSearch | `connectors/products/opensearch/` | `io.github.rivomesh:rivomesh-opensearch-snapshot-provider` |
| Qdrant | `connectors/products/qdrant/` | `io.github.rivomesh:rivomesh-qdrant-snapshot-provider` |
| Apache AGE | `connectors/products/apache-age/` | `io.github.rivomesh:rivomesh-apache-age-snapshot-provider` |

已验收并部署的 CSV 位于 `connectors/products/csv/`，通过 `SnapshotFileProvider` 接入挂载文件全量流程。它继续作为可选 JAR 独立构建和装配。目录反映维护职责，默认装配由 Maven 发行档案决定。[CSV 装配](../../../connectors/products/csv/README.md)

CSV 和 Parquet 共用 `SnapshotFileProvider`。Parquet 保留原 V1 文档源、文档目标和带键关系表目标的配置及文件归属。它随默认发行包装配，也可以对同一个外置核心单独装载。[Parquet 装配](../../../connectors/products/parquet/README.md)

MongoDB 的快照、Change Streams 和目标写入共用 `mongodb-target` 制品。Redis KV 采集、只读查询和目标写入共用 `redis-target` 制品。存量任务沿用现有产品 ID，Redis Streams 继续通过消息链路运行。

HTTP 回执、PostgreSQL Text 和 ClickHouse Atomic 留在 `connectors/examples/`，分别展示消息、JDBC 与分析目标的独立接入。

产品路径使用产品名或格式名。MongoDB、Redis、CSV、Parquet、OpenSearch、Qdrant 和 Apache AGE 的目录分别为 `mongodb`、`redis`、`csv`、`parquet`、`opensearch`、`qdrant` 和 `apache-age`。Maven 坐标用于构建和发行，V1 产品 ID 用于已经保存的任务。

ClickHouse、Doris 与 StarRocks 的全量源端通过 `CatalogSnapshotProvider` 发现。StarRocks 的全量目标也经该契约打开。PostgreSQL、MongoDB 和 Redis KV 的源端通过 `DatabaseSourceProvider` 绑定，运行时把 V1 字段转换为产品的设置类型。三种分析产品的任务结构查询以及 MongoDB 的原生目录和查询分别由各自模块维护。日志、租约、权限和跨产品准入由运行时负责。

## 验收层次

1. 各模块执行稳定的公共夹具。源验证快照到增量、边界、重连和历史丢失，目标验证回执、目标身份、重复投递和确认丢失，日志验证原子提交、独立订阅和写入围栏。
2. 选代表真库验证协议交会。第一组覆盖 MySQL → PostgreSQL、PostgreSQL → Kafka 和 H2 日志。由能力档案决定需要额外实测的版本、拓扑、原生类型和故障。
3. 使用可信连接器随 Maven 发行包静态注册。使用已有任务和原数据卷复验二进制和状态兼容性，再验证模块路径、发行材料和服务入口。

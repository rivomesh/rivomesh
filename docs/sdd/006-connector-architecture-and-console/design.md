# 连接器与运行时设计

[需求](spec.md) · [实施顺序](plan.md) · [English](design.en.md)

## 依赖与装配

`connector-api` 定义采集、写入、日志、转换和能力档案的数据结构。产品模块依赖这个公开接口。`core` 使用接口编排任务，负责跨目标重试、日志确认及统一预览。`runtime` 注册发行包中的连接器，装配 CLI、Controller、Agent、Worker 和控制台。产品模块通过传入的数据、连接和回执接口使用日志。首个模块优先保留现有持久格式、产品 ID 和同步指纹。

## 产品分类与运行时契约

| 类别 | 入口 | 产品负责的行为 |
|---|---|---|
| 事务数据库 | `DatabaseSourceProvider`、`JdbcTargetProvider` | 原生采集坐标、SQL 方言、字段类型与绑定、回执校验。共享 JDBC 目标在同一事务中提交业务数据和回执。 |
| 分析数据库 | `CatalogSnapshotProvider`、`DatabaseSourceProvider`、`AnalyticalTargetProvider`、`JdbcAnalyticalProfile` | 原生目录、快照读取、批量写入和回执，或经产品档案核验后复用 PostgreSQL JDBC 引擎。 |
| 消息系统 | `MessageSourceProvider`、`ConnectorProvider` | Broker 的分区或流位点、消息格式和发布确认。源消息确认在日志持久化后推进。 |
| 文档与键值库 | `DatabaseSourceProvider`、`StatefulTargetProvider` | 对象类型、原生写入和回执。Provider 可选声明 `DataWorkspaceProvider` 提供只读工作区。 |
| 图、搜索与向量 | `NativeSnapshotProvider` | 原生对象目录、投影、快照边界及封存。Apache AGE、OpenSearch 和 Qdrant 使用这一契约。 |
| 文件 | `SnapshotFileProvider` | 挂载数据集的读写、文件格式、预览和快照发布。 |
| 同步日志库 | `JournalStoreProvider` | 日志连接、事务方言、兼容布局和可选的候选节点探测。核心仍持有日志、执行租约、位点及 Writer 交接协议。 |

同一产品 JAR 可注册多个角色。例如 Redis 的键值写入和 Streams 的投递确认分别走状态型与消息契约。能力目录按角色和档案展示验收范围。事务 JDBC 和批量装载的可插拔档案仍以各自声明的共享引擎为准。

## 位置、确认与状态

| 边界 | 语义 |
|---|---|
| 源位置 | 绑定协议、逻辑源身份和原生坐标。只有匹配的适配器可以比较位点和验证保留窗口。消息源需要独立的分区坐标和确认规则。 |
| 日志记录 | 原子地写入完整事务、结构引用及采集位置。订阅消费使用日志代次和序号。每个订阅独立推进，保留按尚需重放的最低位置控制。 |
| 目标回执 | 绑定任务、订阅、日志代次、目标物理身份和确认序号。承诺由产品档案声明。数据库事务、批次可见性和 Broker 发布确认有独立判据。 |
| 转换计划 | 绑定源结构版本、物理目标、路由、类型策略和计划摘要。预览和执行使用同一计划。缺失字段、空值、精度损失、主键变化及约束降级由档案显式处理。 |
| 版本 | YAML 当前使用 V1。事件、位点编码、回执和 SPI 独立记录版本。新模块遇到未知持久版本时暂停并报告可识别的错误。 |

提交结果未知时，先核对原生回执及日志代次，再决定补确认或重试。源身份变化、目标同名替换、历史被清理及旧执行租约都应纳入故障契约。控制状态、同步日志与业务目标分别检查故障域。活跃任务的控制面失联条件由部署档案提供。

`rivomesh-connector-api` 保留通用契约的 Java 类名和 V1 数据格式。历史消息恢复协议由对应的产品兼容制品提供。`ConnectorProtocol` 中各项协议独立维护版本。采集事务和既有检查点采用隐式 V1。源位点使用 `formatVersion`，消息信封使用 `version`。目标写入器先按任务、订阅、日志代次和物理目标身份校验原生回执，分发器再核对序号、事务 ID 和投影内容摘要。同步日志布局和各产品原生回执编码分别维护自己的版本。遇到未知位点版本时禁止推进采集位置，消息恢复先校验信封版本。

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

外部 JDBC 目标沿用共享事务引擎。源档案要求隔离数据库时，核心通过源端契约核对实际目标连接的物理身份。只读预检执行同一校验，Worker 在初始化和使用实际写入连接前再次核对。旧源端模块可复用其已打开连接的核验能力。

独立 JDBC 引擎通过 `Engine.PROVIDER` 和稳定的引擎 ID 注册，并提供自己的 JDBC 驱动、方言、建表和回执布局。引擎 ID 纳入新档案的指纹。产品可提供表目录与权限检查，运行时通过该产品的 Provider 调用。兼容的 PostgreSQL 档案沿用原引擎、目录回退和指纹。Provider 的 `TaskProfile` 声明源产品与同步模式，向导和后端使用同一份声明。宿主继续检查本地日志、写入前置条件和恢复边界，并在同一目标事务中提交行变更和回执。仅增量基线与高级维护需单独验证。

数据库源可以通过 `requiresOpenedJdbcIdentity()` 要求实际连接的物理库核验。预检以只读连接调用核验，Worker 在打开外部 JDBC 目标连接后同样调用，失败时停止初始化。通过外部日志 Provider 接入的日志库同样核验实际连接。

`MessageSourceProvider` 接收现有 V1 配置的登录与采集选项，通过 `SourceAdapter` 输出事务和原生位点。NATS JetStream 在写入日志的宿主回调成功返回后确认原消息。写日志失败时 Broker 可以重投，流实例、消费者和原有序号继续用于恢复校验。源配置修订创建新的适配器实例。

外部消息源在 `connectors/products/<分类>/<产品>/` 提供 `MessageSourceProvider` 实现、构建描述及 `META-INF/services/io.github.rivomesh.api.MessageSourceProvider`。Provider 声明产品 ID、稳定档案、事件命名空间、任务选项和可选 Logo。向导按声明生成采集字段，任务以 `MESSAGE_SOURCE` 保存角色。连接地址和凭据由源端绑定提供。影响物理采集身份的选项参与指纹。Provider 负责验证启用的目标组合，并在日志提交后推进 Broker 确认。

### 消息产品模块

`products/messaging/` 包含消息产品的原生 SDK 接入、源端和目标端档案、品牌资源及恢复入口。Redis Streams 由 `products/nosql/redis` 的同一 Provider JAR 提供。`messaging/compatibility-v1/` 声明旧 YAML 的字段布局，源端字段的类型和默认值在各产品的 `host-compatibility/` 中维护。新增产品通过 Provider 和 `connectorOptions` 注册。

`connector-api` 定义通用的消息恢复 SPI、授权作用域、通知请求和回执核验边界。Runtime 持有任务状态、历史记录读写、事务围栏和授权编排。Kafka 的 V1 通知、回执、签名和授权编解码归入产品的 `wire/`、`protocol/` 和 `recovery/`。Kafka 的 V1 持久字段和 HTTP 名称由产品兼容档案声明。

消息产品的采集、原生位点、投递、回执检查与品牌资产按产品存放。RabbitMQ 的 Queue、Stream 和 Super Stream 共用产品目录，保持各自的原生位点和回执。Kafka 将业务读写协议与需要 Kafka 4.1 Topic ID 能力的隔离客户端放在同一产品下的两个 Maven 制品中。

| 产品模块 | 源端与目标端能力 |
| --- | --- |
| `kafka/` | Topic 采集、原生消息转发、事务事件发布、固定 Topic 回执与 Topic ID 客户端 |
| `rabbitmq/` | AMQP Queue 和 Stream 采集，AMQP、Stream 和 Super Stream 发布，持久回执 |
| `pulsar/` | 持久 Topic 采集与订阅位点，持久发布和专用 Topic 回执 |
| `rocketmq/` | 队列采集、消费组位点、发布及前序回执检查 |
| `activemq-artemis/` | CORE 队列采集、保留队列位置和发布回执 |
| `activemq-classic/` | OpenWire 采集、Jolokia 核验、持久队列序号及回执 |
| `emqx/` | MQTT 5 QoS 1 订阅及投递 |
| `ibm-mq/` | MQI 持久队列采集及提交确认，运行时需装配 IBM MQ SDK |
| `nats-jetstream/` | 通过消息源与目标 Provider 装配，复用 JetStream 原生流及回执 |
| `redis/` | Redis Streams 通过消息源与目标 Provider 装配，与 Redis 键值角色共用产品模块 |

产品通过 ServiceLoader 注册 `MessageSourceProvider` 和 `ConnectorProvider`，为引擎提供 `SourceAdapter` 与 `ConfirmedPublisher`。发布器声明发送前是否需要持久化初始回执，以及离线新增目标后如何核对进度。Kafka、RabbitMQ（Queue、Stream）、Pulsar、RocketMQ、ActiveMQ Classic、ActiveMQ Artemis、EMQX 和 IBM MQ 的旧字段通过各产品的 `broker-message-bindings-v1.json` 装配，沿用 V1 任务指纹、位点、回执和资产 URL。NATS JetStream 与 Redis Streams 沿用既有 Provider 注册。

外置核心可独立装入 NATS JetStream、Redis Streams、EMQX、IBM MQ、Pulsar、RocketMQ、ActiveMQ Classic 和 ActiveMQ Artemis。缺失模块时，目录仍保留旧产品 ID 并提示安装。外置安装 EMQX 时同时装入 Paho MQTT 5 客户端，IBM MQ 的实际连接另需原厂 MQI SDK。Kafka 与 RabbitMQ 也可独立装入。Kafka 的原始消息直转、物理 Topic 核对、原生回执和通知事务，以及 RabbitMQ 的 Stream 目录、离线原点审阅和 Broker 排他校验均由产品实现。宿主负责任务授权、日志提交、回执围栏和跨节点认领。V1 向导和连接绑定保留原有字段。 [独立装配验收](../../../tests/broker-message-provider-v1.py)

V1 的源端与目标端指纹字段、默认端口、目标配对和任务详情资源声明由产品兼容目录提供。Broker 档案校验在 Provider 中执行。宿主保留跨任务冲突检查、持久日志和 Ratis 审批，小范围的旧字段绑定负责兼容已有 YAML 与控制台。 [兼容声明示例](../../../connectors/products/messaging/kafka/compatibility/META-INF/rivomesh/broker-message-bindings-v1.json)

已保存消息连接使用产品声明的协议、源目标别名和绑定字段。任务导出会移除该档案的连接字段，导入会从钉住的连接版本重新绑定。连接修订时沿用原来的端点比较，包括 Stream 可省略的 TLS 和候选地址字段。创建任务的产品选项、顺序、连接示例和部分连接角色字段由产品控制台资源提供。连接库继续保留 V1 存储格式及凭据变更审查。 [控制台声明示例](../../../connectors/products/messaging/rabbitmq/compatibility/console/message-profiles.js)

外部原生数据库源通过 `DatabaseSourceProvider.NativeSettings` 接收连接和采集范围。带 `DATABASE_SOURCE` 标识的任务以 `source.jdbc.url` 持久化解析后的端点。需要从控制台管理连接时，同一产品模块再注册 `DataWorkspaceProvider`，提供端点检查、只读目录、查询说明和可选 Logo。支持投影结构的源适配器可以开放任务表结构检查。全量切点和原生位点由源端实现，日志代次、任务重启和写入回执由共享引擎管理。

外部原生快照的源端与目标端均保存 `NATIVE_SNAPSHOT` 标识。控制台和 CLI 可在扩展模块移除时据此给出缺 Provider 诊断。既有 Apache AGE、OpenSearch、Qdrant 快照任务继续使用 V1 编码。

## 阶段 3 · 分析目标与日志存储

`AnalyticalTargetProvider` 提供连接检查、列类型、索引计划和确认发布入口。核心继续管理任务配置、事务分发、租约及订阅游标。内置档案沿用已有产品 ID、物理指纹和回执；备份基线和维护命令继续使用专用路径。

外部档案保留开放产品 ID 和 `connectorKind: ANALYTICAL`。通用目录、连接表单及任务向导从服务声明读取字段和同源 Logo。ClickHouse Atomic 示例采用独立的 `indexPolicy`。改变影响物理结构的选项会改变指纹。该档案支持从 MySQL 开始全量及续接增量，使用本地 H2 日志。

拥有独立批写实现的分析 Provider 可声明 `Engine.PROVIDER` 和稳定引擎 ID。引擎 ID 进入新档案的指纹，确认发布仍由 Provider 提供。使用原有引擎枚举的档案沿用现有指纹和预检字段。

`JournalStoreProvider` 以独立角色发现 PostgreSQL 日志档案。模块负责主库观测、表布局核对和命名迁移诊断；共享关系型日志继续负责原子保存事务和位点、围栏、订阅确认与回收。现有 `journal.mode: EXTERNAL` 配置、Schema、表名及回执格式保持兼容。

新的关系型日志库使用独有产品 ID 和稳定的档案 ID，实现 `JournalStoreProvider` 的连接档案、事务方言、探测及布局校验。产品 JAR 在 `META-INF/services/io.github.rivomesh.api.JournalStoreProvider` 声明实现。该角色使用现有保存连接的 `SINK` 凭据绑定格式。新任务的配置指纹带上产品 ID 与档案 ID，旧 V1 任务使用原指纹规则。Provider 必须兼容核心的关系型日志协议。托管交接、旧物理对象命名迁移等操作另有能力条件。

受限 SQL 工作区由宿主解析允许的投影与等值过滤，保留原参数绑定、授权、超时、结果限额和审计。PostgreSQL 模块通过 `RestrictedJdbcQueryProvider.Dialect` 接收不含参数值的类型化查询，生成原生 SQL 并验证实际列类型。

## 阶段 3 · 键值、文档和恢复

Redis 键值和 MongoDB 文档通过 `StatefulTargetProvider` 装配。Provider 负责限定端点、映射和列类型，并创建原生目标适配器。Redis 的 AOF 确认和 MongoDB 的多数派事务回执分别由各自模块维护。宿主通过受限接口检查写入租约、记录目标物理身份及确认进度。现有产品 ID、配置指纹、行键和回执格式继续适用。

PostgreSQL 的历史起点 Provider 在新任务启动时核对原生槽与 LSN。已有日志从持久位置续传。分析目标可以声明额外的原生回执核查能力，宿主核对持久切点和操作权限，产品模块检查对应原生记录。

多节点装配使用节点当前可用的 Provider 判定任务执行资格。保留已认可配置和资源认领，缺少模块的任务发布执行阻断原因。同一节点上的其他合格任务继续执行。恢复原模块资格后，已有任务从原日志和原生回执续传。

## 连接器目录约定

| 路径 | 用途 |
|---|---|
| `connectors/products/<分类>/<产品模块>/` | 正式产品实现。模块拥有 Provider、产品配置和原生读写及恢复协议。 |
| 产品内的客户端子模块 | 需要独立制品的原生客户端随产品装配，例如 HiveServer2 和 Kafka Topic ID。 |
| `connectors/jdbc/` | 厂商 JDBC 驱动的独立装配。 |
| 产品目录内的可选档案 | 供作者参考的独立构建和外置接入示例。 |

已实现的分析库集中在 [`connectors/products/analytical/`](../../../connectors/products/analytical)。各模块通过 ServiceLoader 注册适用角色。

| 产品 | 产品模块承担的行为 |
|---|---|
| ClickHouse、Doris | 目录快照、批量写入、原生回执和恢复声明。 |
| StarRocks | JDBC 快照和封存型目标，沿用原有 PostgreSQL 源及仅全量准入条件。 |
| Hive | HiveServer2 客户端、快照及 ACID 目标、HDFS 基线、目录、SQL 会话和回执。 |
| GBase 8a | Express 全量源、导出基线、批量写入、目录及原生回执。需装配厂商 JDBC 驱动。 |
| Greenplum、Cloudberry | 提供 MPP 版本、协调节点、行存和索引能力档案，供共享 JDBC 采集、目标与外部同步日志使用。 |

共享运行时负责权限、调度、位点、租约和回执确认顺序。Hive 和 GBase 8a 使用 `AnalyticalOperations`、`AnalyticalCatalog` 等契约，保留旧 YAML 字段、指纹和原生回执编码。版本和角色的既有能力声明随各产品模块维护。外置核心通过可装配的产品 JAR 查找实现，保留 V1 任务的产品标识和缺模块诊断。

V1 任务使用同一个动态分析库参数解析器。Hive 和 GBase 8a 继续导出原有 YAML 参数组和基线，参数结构与默认值由各自 Provider 提供。保存连接和控制台向导从产品兼容资源读取角色、端点、图标和配置规则。Greenplum 和 Cloudberry 复用 MPP 目录和 JDBC 权限检查，驱动选择、版本核验与产品实现仍由档案提供。

Hive、GBase 8a 的 V1 任务以产品 ID 绑定通用分析目标引擎。ClickHouse 与 Doris 的原生参数类型由各自产品模块持有，公开 API 中旧类型保留作已编译 Provider 的二进制兼容。MPP 产品档案提供普通表和所有权对象的目录条件。旧品牌地址及手册从产品兼容清单装配，控制台按清单提供相同路径。向导根据产品目录声明提供源对象选择器。

### 分析库与消息系统的 V1 产品标识

MPP JDBC 共用任务、目标和外部日志执行入口。连接和任务继续保存各自的 V1 产品 ID，Worker 用该 ID 找到产品档案。快照、权限测试、目标回执和日志 DDL 使用同一份产品规则。

消息产品目录中的 `compatibility/` 持有旧 YAML 档案、控制台文案及能力入口。共享控制台按档案渲染协议分组、角色专用字段和恢复操作。Kafka 的 `host-compatibility/` 持有 V1 控制面恢复路由、审批内容校验、固定 Topic 配置校验，以及旧同步日志的证据读写。构建将这些旧协议适配器编译进默认和外置核心，并通过 ServiceLoader 装配旧 HTTP 路由。安装或卸载 Kafka 原生 Provider 不改变已有任务的配置、审批或回执编码。消息产品的新任务和新模块仍通过通用的源端、目标端与发布器契约接入。

共享 Worker 启动层接收与当前配置摘要绑定的授权参数。产品档案声明保留的环境变量，授权内容只传给相应 Worker。控制日志的事务、Ratis 命令应用和任务授权继续由宿主负责，旧 Kafka 命令与证据类型仍在这些入口保留。 [构建装配](../../../build/AssembleConnectorCatalog.java) · [消息兼容验收](../../../tests/broker-message-provider-v1.py)

消息产品的 V1 档案声明控制面资源占用键、前序回执准入、缺口通知的路由形式、离线追加条件和连接表单字段。共享运行时负责审批、租约、日志提交和任务调度。旧资源键和错误码继续用于已有任务。消息目标的表单字段、默认值、显示条件和原生校验随产品配置。Kafka 固定物理 Topic 凭产品能力档案和消息通知 SPI 接入，RabbitMQ 的预置 vhost 准入、原生资源占用及起始回执由产品模块验证。旧 CLI 名称、Ratis 命令类型和持久化字段保持兼容。核心仍负责签署审批、核对租约、提交同步日志和调度 Worker。

消息产品档案还负责声明可浏览的资源名、分页上限、连接协议、角色准入方式和更改连接配置时的凭据重输条件。核心按档案调用已发现的 Provider，并负责对目录结果分页以及保存已有连接格式。任务向导直接从产品资源构建源端字段、序列化旧配置字段和组合目标约束，RabbitMQ 以产品声明聚合 Queue 和 Stream 的目录展示。Kafka 的历史 Ratis 命令、日志表、审批证据和 V1 字段持续作为宿主兼容接口。

消息连接编辑器、目录对象选择和任务绑定通过同一份产品控制台档案加载字段、连接别名和资源类型。Kafka 提供通知发送与原生回执复核，消费共享的日志意图和提交围栏契约。核心在写入跳过意图前取得产品发送能力。外置 Kafka JAR 需要同步升级才能执行通知发送和事务跳过。

保存连接按产品档案投影到 V1 任务字段。产品档案声明角色参数的字段、默认值、编辑时的合并规则和拒绝码。核心按档案读写既有的扁平字段，加密连接记录可以在新旧版本之间互读。Broker 候选地址与 Stream 端点由产品声明映射。Kafka 固定 Topic 的安全协议、追加条件、核对结果键和错误码来自产品档案，宿主使用统一的预检入口协调原日志切点和 Ratis 资源占用。RabbitMQ 预置 vhost 的所有者字段、审阅时限、回执标记及指纹字段来自 RabbitMQ 档案。识别错置字段时仍沿用 V1 拒绝码。

消息目录下的实际实现包括 Kafka、Pulsar、RocketMQ、ActiveMQ Artemis、ActiveMQ Classic、IBM MQ、EMQX、RabbitMQ 和 NATS JetStream。RabbitMQ 模块同时提供 Queue 和 Stream 角色，Super Stream 复用 Stream 角色。Redis Streams 随 Redis NoSQL 模块提供，HTTP 回执 Provider 是独立示例。评估目录中 Redpanda、Mosquitto、SQS 等条目没有独立 Provider。

## 原生全量连接器的仓库布局

OpenSearch、Qdrant 与 Apache AGE 位于 `connectors/products/`。默认 Maven 发行包从这三个模块装配 `NativeSnapshotProvider`，由 `ServiceLoader` 发现。各模块也可作为独立 JAR 装配到外置模式的核心。

采用 `CatalogSnapshotProvider` 的独立产品在任务中记录 `CATALOG_SNAPSHOT` 方向标识。源和目标分别核对各自的 Provider 角色。V1 内置档案继续按原格式保存。外部源端与目标端可以通过保存的连接创建绑定任务，手写 YAML 可以显式声明同一标识。

| 产品 | 模块路径 | Maven 坐标 |
|---|---|---|
| OpenSearch | `connectors/products/search/opensearch/` | `io.github.rivomesh:rivomesh-opensearch-snapshot-provider` |
| Qdrant | `connectors/products/vector/qdrant/` | `io.github.rivomesh:rivomesh-qdrant-snapshot-provider` |
| Apache AGE | `connectors/products/graph/apache-age/` | `io.github.rivomesh:rivomesh-apache-age-snapshot-provider` |

已验收并部署的 CSV 位于 `connectors/products/lakehouse/csv/`，通过 `SnapshotFileProvider` 接入挂载文件全量流程。它继续作为可选 JAR 独立构建和装配。目录反映维护职责，默认装配由 Maven 发行档案决定。[CSV 装配](../../../connectors/products/lakehouse/csv/README.md)

CSV 和 Parquet 共用 `SnapshotFileProvider`。Parquet 保留原 V1 文档源、文档目标和带键关系表目标的配置及文件归属。它随默认发行包装配，也可以对同一个外置核心单独装载。[Parquet 装配](../../../connectors/products/lakehouse/parquet/README.md)

外部挂载文件产品实现 `SnapshotFileProvider.snapshotPeers(role)`，分别声明文件源可写入的 JDBC 目标产品，以及文件目标可读取的数据库源产品。返回空集合表示该角色没有配对，默认值沿用 V1 兼容目录。控制器发布同一份配对声明给任务向导。运行时还会核对已安装的对应 Provider、仅全量模式和实际源适配器的关系快照能力。外部 JDBC 目标继续使用其本地日志、结构创建和回执约束。固定连接绑定会为新建的外部 JDBC 目标保存角色标识，以便移除 JAR 后定位缺失的角色。

MongoDB 的快照、Change Streams 和目标写入共用 `mongodb-target` 制品。Redis KV 采集、只读查询和目标写入共用 `redis-target` 制品。存量任务沿用现有产品 ID，Redis Streams 继续通过消息链路运行。

HTTP 回执、PostgreSQL Text 和 ClickHouse Atomic 位于各自的产品目录，分别展示消息、JDBC 与分析目标的独立接入。默认发行包按需装配这些可选档案。

产品路径使用产品名或格式名。MongoDB、Redis、CSV、Parquet、OpenSearch、Qdrant 和 Apache AGE 的目录分别为 `mongodb`、`redis`、`csv`、`parquet`、`opensearch`、`qdrant` 和 `apache-age`。Maven 坐标用于构建和发行，V1 产品 ID 用于已经保存的任务。

MongoDB、Redis 与 HBase 的旧任务声明和控制台兼容资源放在各产品的 `compatibility/` 下。构建将这些片段与共享目录合并，默认包和外置核心都保留旧产品 ID、配置字段、品牌地址及缺 Provider 提示。Redis KV 与 Streams 复用产品模块内的 Jedis 连接封装。

ClickHouse、Doris 与 StarRocks 的全量源端通过 `CatalogSnapshotProvider` 发现。StarRocks 的全量目标也经该契约打开。PostgreSQL、MongoDB 和 Redis KV 的源端通过 `DatabaseSourceProvider` 绑定，运行时把 V1 字段转换为产品的设置类型。三种分析产品的任务结构查询以及 MongoDB 的原生目录和查询分别由各自模块维护。日志、租约、权限和跨产品准入由运行时负责。

## JDBC 跨库切换的事务边界

`JdbcCrossDatabaseRoutes.CutoverStore` 负责参与库的原生操作，包括创建保留 Schema、查询和更新切换预留记录、读取切点回执、使原目标的写入指纹失效。PostgreSQL 产品模块在核心传入的连接上执行 SQL，保留现有表名、状态值和回执格式。

核心继续校验任务审批、故障证据、快照与订阅断点，并协调准备、提交和故障恢复。后续可按相同的事务归属迁移同库路由、分桶扩容及目标元数据维护中的原生 SQL。控制面存储和 GaussDB、openGauss 共用的协议组件按各自调用边界保留。

## JDBC 目标回执指纹

高级维护流程通过 `JdbcReceiptFingerprints` 读取和修改目标任务回执。作用域包含任务和订阅，可按原流程附带世代、事务序号或租约代次。更新必须匹配旧指纹，核心继续校验受影响行数，并在同一事务中协调任务日志、所有权和回执。PostgreSQL 模块通过目标维护能力提供实现。其他产品可在支持相同回执语义时提供自己的实现。

同库路由、跨库切换、分桶交换及扩容、分阶段重分区、换键和新增目标共用这一契约。表所有权释放使用共享 JDBC 所有权注册表。同步日志里的任务指纹更新仍由宿主事务负责。

## JDBC 连接观测、任务准入与向导

`JdbcTargetProvider.observationProperties` 为连接测试和目录浏览提供驱动自己的参数。PostgreSQL 使用秒级登录、连接和读超时，其他引擎可以提供自己的参数和单位。目标表主键与列结构由共享 JDBC 引擎核对。Provider 的 `JdbcTargetDialect.checkBusinessDependencies` 检查原生外键和触发器，`JdbcTargetMaintenance.ReferentialAction` 统一外键动作。宿主仍核对任务拥有的关联表和允许的动作。

`JdbcTargetProvider.recoveryCapabilities` 声明已实现的档案。恢复前还需满足原有的源范围、目标回执、停写与租约条件。同库 DDL、双库切换、分桶交换和扩容分别使用本来所属的事务与日志边界。已有数据基线、H2 本地断点重建、自动接管、既有目标接入和唯一约束恢复也按已安装 Provider 的能力准入。

外部 JDBC 的仅增量任务需要任务档案允许该模式，并提供 `VERIFIED_BASELINE`、目标方言和事务内维护实现。Worker 对照持久源快照检查锁定的目标表，校验一致后才提交任务归属和快照回执。外部档案沿用本地日志准入。

控制面将源 `CaptureWizard` 和目标 `Wizard` 及恢复能力发给向导。发布范围、专用槽的历史起点、备用槽、索引及分片等入口随声明启用。兼容目录继续提供 V1 产品和字段组、旧版 Provider 的默认能力和外键动作代码转换。新增独立引擎要显式声明支持的操作和实现，既有任务指纹、持久断点和回执格式继续沿用。

## 共享事务维护与 PG 驱动

日志库通过 `JournalStoreProvider.targetMaintenance` 声明可配对的 JDBC 目标引擎及同库、跨库维护能力。跨库档案还实现切点回执读取。同库路由、跨库切换、分桶、目标接管和唯一约束恢复继续核对原有事务边界、物理库、执行账号与回执。已有 PostgreSQL 日志 Provider 可通过 V1 档案取得默认能力，新日志产品显式声明后才进入维护流程。

数据库源通过 `ObjectScope` 声明目录对象层级和是否可逐表选择。控制面向连接目录和向导发布声明，任务配置使用同一声明校验显式表范围。外部 JDBC 目标的源产品和同步模式继续共用 `TaskProfile`。V1 向导使用已有关系目标配对，并继续读取原有源字段组与映射。

`connector-api` 的 `TemporalValues` 根据已持久化的列语义规范化运行时比较值、修复输入和 JDBC 回读。旧日志在源连接器缺席时仍能按同一规则重放。`runtime/control-store-jdbc` 持有平台控制库的事务方言、时钟、锁键和默认会话初始化。JDBC 会话优先选用已安装产品的实现。独立部署可从外部提供 PG JDBC 客户端，控制库使用平台默认会话策略。`pgjdbc-client` 包装驱动及地址解析。`pg-sql-compat` 提供共享目录、会话初始化和 SQL 值转换。

## 验收层次

1. 各模块执行稳定的公共夹具。源验证快照到增量、边界、重连和历史丢失，目标验证回执、目标身份、重复投递和确认丢失，日志验证原子提交、独立订阅和写入围栏。
2. 选代表真库验证协议交会。第一组覆盖 MySQL → PostgreSQL、PostgreSQL → Kafka 和 H2 日志。由能力档案决定需要额外实测的版本、拓扑、原生类型和故障。
3. 使用可信连接器随 Maven 发行包静态注册。使用已有任务和原数据卷复验二进制和状态兼容性，再验证模块路径、发行材料和服务入口。

### PostgreSQL 与 PG 兼容协议的分工

`connectors/products/relational/postgresql/` 持有 PostgreSQL 源端采集接口、目标端与日志库实现、目录 SQL 及能力声明。`pg-logical-decoder` 提供产品侧 pgoutput 解码和 LSN 位点，供 PostgreSQL、openGauss 和 GaussDB 使用。`pg-sql-compat` 提供共享目录查询、文本值转换和回执布局。两者均无驱动依赖，核心仅编译依赖后者。`connector-api` 保留持久数据类型和旧 Provider 链接入口。

JDBC 目标的 GaussDB 拓扑和模式由 Provider 声明。宿主验证已有目标结构、基线及日志约束，再给向导投影各模式和 DDL 重放能力。工作区可提供用于目录预检的 SQL 投影，平台绑定参数并控制游标、限额、超时和权限。高级操作依据目标回执与日志能力准入。不同产品进行联合回执迁移时需声明相同引擎内的兼容布局，并继续核对实际数据库和回执。

V1 产品及引擎 ID、任务 YAML、位点和回执名称保留。已安装 Provider 优先为旧档案提供能力，V1 默认值服务于已发布模块。新模块通过 SPI 注册能力，新增产品时无需扩充 V1 名单。

#### 共享运行入口

向导使用角色能力判断旧关系型配对及日志检查。默认 JDBC 产品只用于初始化选择，源端表单依据对象范围和采集能力，保留静态 V1 数据为旧模块和离线页面提供兼容值。连接注册表使用执行预检的同一判定生成日志检查字段。

`JdbcWorkspaceProvider.CatalogDialect` 向平台提供名称比较表达式、预览类型及观测连接属性。平台继续绑定查询参数，限制结果、网络和执行时间，并负责权限与审计。旧 PG 工作区 Provider 使用共用的 PG 目录规则。厂商的日志命名空间及回执布局由 `pg-sql-compat` 共享协议提供，执行回执迁移前仍按各自身份检查核对真实数据库。

托管重分片、跨库切换和分桶扩容共用停机、权限和执行租约复核。只有证实物理状态仍为原档案的确定性失败可结束操作。未知提交结果保留待处理记录供下次检查。重分片的请求字段、审批摘要、Ratis 序列化字段和 `APPLY_POSTGRES_REKEY` 历史操作名保持兼容。

默认发行包通过产品声明装配 H2 2.2.224 的本地存储 Provider。现有本机日志沿用原位点和回执，H2 Database 的 TCP 档案通过源端、JDBC 目标、工作区和外部日志 Provider 接入。源端提供普通表全量，目标端可接收受支持来源的全量和增量。Kafka 的通知台账、物理发布证据和首次发送意图编译到产品的 `recovery/`，宿主只传递连接、对象名和已核对的任务范围。外置核心保留 V1 持久数据格式，物理回执实现可以从核心制品中排除。

GBase 8a 的默认目的端端口随 V1 分析库连接档案发布，目标资源标识统一使用档案声明。Kafka 产品 recovery 模块通过服务发现提供物理回执读写、首次发送意图、回执验证和发布观察。核心传入已围栏的事务作用域，继续协调任务状态、审批和审计。H2 目标档案存储 JSON 和 TIME 的文本表示，有时区的源时间戳转成 UTC 后保留微秒。外部 H2 日志用已打开连接验证与 PostgreSQL 源属于不同引擎，同引擎档案继续执行源库身份核对。


### 发行包的产品选择

构建入口按 `category/product` 选择依赖组合。完整发行包继续使用现有默认值。选择 `none` 时默认保留本地存储和旧消息恢复实现，部署方可通过各自的外置参数排除。H2 Database TCP Provider 和其他产品 Provider 由发行包或独立部署提供。共享控制库的 PG JDBC 客户端可单独提供。所有产品模块保留 Maven reactor 项目入口，可以按 artifact ID 连同自身依赖独立构建。


### H2 本地存储和 Kafka 任务恢复

`EmbeddedStorage` 向运行时提供本地 JDBC 地址、日志方言、备份、独占锁、旧版对象迁移和历史目标列表示。H2 实现和本地日志的监听默认值归入产品的 `local/` 模块。向导按本地持久卷显示存储模式，产品专属回归通过 `tests/connectors/` 参加原 Maven 测试入口。控制台、Worker、校验及 Ratis 持久化沿用原文件格式、连接选项和权限检查。旧 H2 目标 ID 由产品声明保留为内部档案，任务导入继续拒绝该档案的嵌入式 JDBC 地址。

Kafka 的 Broker 传输位于 `protocol/`，物理回执、首次发送历史和通知台账实现位于独立的 `recovery/`。核心持有通用的控制请求、审阅、授权、审计、围栏、提交和重试编排。V1 的 HTTP 路径、签名域、持久字段和错误名由产品兼容档案声明。共享 V1 序列化类型继续保留历史名称和字段。构建器通过产品声明装配可选宿主支持模块，通过 ServiceLoader 装载实现，目录构建无需复制 Java 源码到核心。


### Kafka 通知与首次发送历史的宿主边界

核心以 `MessageNoticeRecovery` 和 `PublicationHistory` 表达通知、授权、回执和首次发送历史。Kafka 的 writer 校验、通知计划编码、原生回执转换、历史签名和 Worker 授权由 `recovery/` Provider 实现。原有 V1 JSON 字段、摘要域、通知 ID 和回执继续沿用。核心为控制面操作保留任务授权、审计、租约及提交围栏。未装配 Provider 时，使用 Kafka 原生恢复能力的请求会返回对应缺失错误。

### 可选档案、共享配对与 V1 连接

独立档案在产品目录内保留自己的 POM、服务声明和 Logo。产品的 `connector-build.properties` 声明哪些模块进入默认发行包。新增产品使用现成的 Maven 发现机制。

已有目标可通过 `TaskScope.Pairing` 声明来源产品、同步模式和外部 Journal 档案。任务验证与向导目录使用同一份声明，原有 JDBC `TaskProfile` 自动映射到这一契约。宿主仍验证复制位置、目标基线、写入回执与各执行路径的限制。独立 JDBC 源可以用 `DATABASE_SOURCE` 的公共配置进入已安装的 `Configured` Provider。提供 JDBC 工作区和对象范围的产品可在向导选择 Schema 和表。

OceanBase 和 MySQL 共享 JDBC 快照、行转换和元数据权限检查。openGauss 和 GaussDB 共享 JDBC 驱动、目录和连接身份检查。商业 GaussDB 的拓扑与复制策略在 GaussDB 产品中。旧连接的 V1 编解码在 `SavedConnectionV1` 内处理，加密、文件和集群记录由连接注册表负责。

# 数据工作区对象浏览、详情与指标设计

状态为设计草案，供下一轮实施。本文没有改变已部署能力、默认授权或 WS-11 的实库验收状态。基线见 [交互验收记录](interactive.md)，扩展约束见 [WS-21～WS-24](spec.md)。

## 1. 当前缺口与目标

用户选择连接后，应该能从目录进入对象，看到结构、关联对象、运行数据及当前可执行的操作。例如从一个积压订阅找到 Topic、最慢分区和消费者，再按时间定位消息。浏览过程不要求用户手写定位 JSON，不修改业务消费状态。

| 当前实现 | 已能做什么 | 需要补齐的部分 |
|---|---|---|
| WorkspaceExtension、WorkspaceExtensions | 按产品、能力和版本发现实现，支持来源、计划、浏览等扩展 | 增加可组合的目录、详情、关系、指标等读接口，保留旧 SPI |
| DataWorkspaceProvider.Preview | 表格列、行和截断标识 | 类型、来源、单位、分页、局部失败及对象引用 |
| MessageBrowse、MessageWorkspace | Kafka 和 Pulsar 的源端游标，每次 1～25 条，返回分区、位置、时间、大小 | 先浏览目录、订阅和指标，再用选中对象创建游标。现有路由只返回元数据 |
| ConsoleServer、ConnectionRegistry | 连接修订、租户、授权、配额、审计 | 统一资源级校验，区分对象发现、指标、消息元数据和正文 |
| sql-workspace.js | SQL、结果、草稿、手写消息定位条件 | 提取通用对象树、标签和详情面板，SQL 编辑器只负责 SQL |
| ConnectionMetrics、WorkspaceMetrics、HistoricalMetrics | 连接测试耗时、任务和运行时历史 | 对象级采样单独建模。复用可兼容的存储和降采样，保留小数精度与来源 |

本机部署核对了 44 种租户连接，另有 CSV、Parquet 文件入口。5 种注册结果编辑，22 种有 SQL 入口但没有结果编辑，5 种提供原生数据浏览，2 种有消息游标，2 种有流目录，8 种未注册工作区浏览。完整范围见[十三类产品设计](workspace-families.md)。注册结果不等于已验证线上权限、驱动、管理端点和所有表结构。

## 2. 用户操作与页面

- 顶栏显示平台租户、连接、当前数据库或消息范围、读取节点、最后更新时间。平台租户和 Pulsar Tenant 分开标注。
- 左侧按连接加载对象树，节点支持搜索、刷新、复制限定名、展开下一级。筛选已加载项与服务端搜索分开。显示总量未知、部分加载、无权访问、无对象、刷新失败等不同状态。
- 中间多标签。单击预览、双击固定。每个标签独立保存对象、查询、时间范围、排序、分页和未保存草稿。切换连接或授权变化时清理旧请求及敏感结果。
- 右侧或下方按能力显示概览、结构、关系、数据、指标、权限与操作。无可用动作时显示具体原因。指标独立刷新，不重绘编辑器、不重置滚动位置、不改变当前选中项。
- 消息浏览器从树中填充 Topic、分区和时间范围，显示本地时间及 UTC、原生位置、字节数、截断标志。正文、Key、Headers 和属性分别管控，默认隐藏。保持原 JSON 游标作为高级入口。
- 表格为空时，已验证的可写表显示新增行。单元格使用类型对应控件，分清未填写、默认值、NULL 和空字符串。明确提示必须显式填写的列。保存前由服务端决定预览、提交审批、直接执行和拒绝原因。

## 3. 模块和依赖方向

下列新名称都是建议接口。沿用现有 ServiceLoader、已保存连接、审批与审计，不再另建一个平行插件系统。

```text
console
  WorkspaceShell                         标签、选择、取消、布局
    ResourceTree / Search / Breadcrumbs    目录与关系跳转
    PanelRegistry                         概览、字段表、属性、趋势、事件列表
    SqlEditor / GridDraft / MessageViewer 产品无关的专项交互
        │ 只发送动作、资源引用、受限参数
runtime
  WorkspaceResourceRoutes                 同一套租户路由和错误协议
    WorkspaceAccess                       租户、主体、连接、动作、对象、字段
    WorkspaceDispatcher                   扩展选择、路由、预算、超时、审计
      ResourceHandleStore                 短期对象引用和分页游标
      MetricSampler → HistoryStore         当前采样、历史、保留策略
      ExistingChangeWorkflow              现有预览、审批、执行、回执
        │ 依赖 connector-api，禁止按产品名分支
connector-api
  WorkspaceExtension.Descriptor           保留原版本，新增独立能力描述
  ResourceCatalog / Inspector / Relations / Metrics / Browser
  MessageBrowse / Lineage / Planner / Writer 等既有接口
        ▲ 由产品模块实现
connectors
  relational / analytical / messaging / nosql / search / files
    产品目录、类型与标识、协议、权限探测、指标口径和错误映射
```

核心负责身份、限制和流程，产品负责原生语义。连接器不接收 HTTP 请求、浏览器角色或前端拼接的管理 URL。前端只接收声明式数据，不执行连接器下发的脚本、HTML、命令或任意链接。扩展可以共享 JDBC、消息管理客户端等库，不在核心维护产品枚举映射。

### 3.1 数据结构

| 类型 | 关键字段 | 约束 |
|---|---|---|
| CapabilitySpec | id、version、applicableKinds、actions、panels、inputSchema、limits | 每个能力独立启用。类型名用有命名空间的字符串。动作必须映射到平台认可的权限语义，未知动作拒绝 |
| CapabilityState | installed、configured、authorized、available、reason、retryable | 服务端按请求求交集。缺驱动、管理端点未配置、权限不足、暂时不可用分开。无对象发现权时不返回对象存在性 |
| ResourceRef | handle、kind、label、qualifiedName、generation | handle 是短期不透明引用，名称只用于显示。原生 ID、路径和修订留在服务端 |
| ResourceNode | ref、hasChildren、badges、summary、capabilities | 节点无递归全量 children。hasChildren 允许未知，不按名称拼路径 |
| ResourceEdge | from、relation、to、attributes | 表达订阅、绑定、路由、分片、副本、索引别名等多对多关系。两端分别鉴权，避免循环展开 |
| ResourcePage | items、nextCursor、partial、warnings、observedAt、consistency | 先鉴权再分页。游标绑定父对象、过滤、排序和授权上下文。无快照保证时标注近似 |
| FieldSpec / FieldValue | id、labelKey、nativeName、logicalType、unit、nullable、sensitivity、value、state | 区分缺失、无权、脱敏、未知和 0。大整数、十进制、位点用无损字符串传输 |
| DetailSection | id、titleKey、renderer、fields、rows、nextCursor、status | 标签按需请求。支持属性、表格、关系、时间序列和 JSON 等内置视图，未知视图回退安全文本 |
| MetricSpec | id、nativeName、kind、unit、scope、dimensions、aggregation、helpKey、source | 区分累计值、瞬时值、速率、分布。单位、求和范围、可聚合性由适配器声明 |
| MetricSample | ref、metricId、value、labels、observedAt、collectedAt、window、epoch、quality | 记录源时间和采集时间、重置周期、缺失分区、陈旧和部分结果。历史点独立保留精度 |
| ReadRequest | resource、projection、filter、sort、cursor、limit、deadline | 仅允许连接器声明的字段与条件。消息位置与对象分页游标分开 |
| EditDecision | allowedActions、blockedActions、reasons、columnRules、requiredFields | 分别表达新增、修改、删除、预览和提交。按列描述生成列、时间精度、分布键、可空与默认值 |
| ActionPlan | planId、revision、target、before、changes、template、parameters、risk、expiresAt | 对接已有服务端计划。浏览器不能自定义目标、权限或执行模板。未知提交状态禁止自动重放 |

### 3.2 读接口草图

```java
interface ResourceCatalog extends WorkspaceExtension {
    ResourcePage roots(ReadContext ctx, PageRequest page);
    ResourcePage children(ReadContext ctx, ResourceRef parent, PageRequest page);
}
interface ResourceSearch extends WorkspaceExtension {
    ResourcePage search(ReadContext ctx, ResourceRef scope, SearchRequest request);
}
interface ResourceInspector extends WorkspaceExtension {
    DetailSection describe(ReadContext ctx, ResourceRef ref, SectionRequest section);
}
interface ResourceRelations extends WorkspaceExtension {
    EdgePage related(ReadContext ctx, ResourceRef ref, RelationRequest request);
}
interface ResourceMetrics extends WorkspaceExtension {
    List<MetricSpec> definitions(ReadContext ctx, ResourceRef ref);
    SampleBatch sample(ReadContext ctx, MetricRequest request);
}
```

ReadContext 由服务端构造，提供受限连接工厂、授权复查、取消和剩余预算。history 由平台读取历史存储，原生历史数据源可独立实现。目录发现无需创建消息消费者。游标读取、发布、管理操作各自独立。无需每个产品实现所有接口。

### 3.3 拟议 HTTP 边界

沿用 `/api/tenants/{tenant}/v1/connections/{id}` 前缀。新增下列相对路径。复杂读取使用 POST 和结构化请求体，避免对象路径、过滤条件及游标进入访问日志。现有 SQL、query、预览和游标路由保持兼容。

| 路径 | 输入 | 输出 |
|---|---|---|
| GET workspace/capabilities | 连接修订、角色 | 根对象类型、面板、可用动作和限制 |
| POST workspace/resources/list | parent 可空、分页、过滤、排序 | ResourcePage |
| POST workspace/resources/search | scope、词、类型、分页 | ResourcePage |
| POST workspace/resources/detail | handle、section、分页 | DetailSection |
| POST workspace/resources/relations | handle、relation、分页 | EdgePage |
| POST workspace/metrics/definitions | handle | 可用 MetricSpec |
| POST workspace/metrics/query | handles、metricIds、时间范围、步长 | 采样或历史、覆盖率、部分失败 |
| POST workspace/messages/read | handle、原生定位条件、方向、限制 | 元数据页、下一位置及定位精度 |

请求必须检查平台租户、主体、授权修订、连接修订、源或目标角色、资源代次和动作。返回前复查，撤权后停止采样。节点切换后可以重查资源或明确提示引用失效，禁止静默切到另一连接。同一授权范围才可合并请求。目录、指标不增加已有 SQL 写权限。

## 4. 消息工作区

### 4.1 Pulsar

```text
连接
 ├─ 集群与 Broker（有管理权限时）
 └─ Pulsar Tenant
     └─ Namespace
         ├─ 持久化 Topic / 非持久化 Topic
         │   └─ Topic
         │       ├─ 分区 → 所属 Broker、位置、存储、流量
         │       ├─ 订阅 → 消费者、积压、投递情况
         │       ├─ 生产者
         │       ├─ Schema → 版本
         │       └─ 跨集群复制 → 远端集群
         └─ 策略与配额
```

| 选中对象 | 详情字段与关联 | 重点指标或状态 |
|---|---|---|
| Tenant | 名称、可用集群、Namespace 列表，管理角色按授权显示 | 可见 Namespace 数、目录覆盖范围 |
| Namespace | 全名、复制集群、保留时间与大小、TTL、积压配额、限速、去重、Schema 兼容策略、分区策略 | 可见 Topic 数、分区数、收发速率、存储量、订阅积压。明确原生统计或可见对象汇总 |
| Topic | 完整 URI、持久化类型、分区数、Schema 类型和版本、策略来源、所属 Broker、复制目标 | msgRateIn/Out、msgThroughputIn/Out、averageMsgSize、storageSize、生产者数、订阅数、消费者数、最慢订阅 |
| 分区 | 原生分区号、所有者、最后位置、订阅明细 | 分区收发、存储、积压、偏斜、最近采样时间 |
| 订阅 | 名称、类型、消费者、过滤、游标和最后确认时间（如可得） | msgBacklog、msgBacklogNoDelayed、unackedMessages、msgRateRedeliver、msgRateOut、阻塞状态、最早积压年龄（可选高成本项） |
| 消费者 | 名称、连接时间、客户端版本、地址脱敏、分配范围 | 可用额度、未确认数、出站速率、重投率、最近确认 |
| 生产者 | 名称、连接时间、版本、地址脱敏 | 入站消息率、字节率、平均消息大小 |
| Schema、复制 | 类型、版本、兼容性、复制方向和目标 | 复制连接状态、积压、延迟、速率。Schema 内容遵循连接的数据可见范围 |

使用已保存的管理端点读取[命名空间](https://pulsar.apache.org/docs/4.0.x/admin-api-namespaces/)和[Topic 统计](https://pulsar.apache.org/docs/4.0.x/admin-api-topics/)。分别发现分区与非分区 Topic，保留完整 URI 和原生 ID，不按名称后缀猜测归属。分区主题汇总与分区明细只取一个层级参与求和。Topic 的多个订阅可能消费同一条消息，积压之和表示待投递份数，不能标成唯一消息数。

### 4.2 Kafka

```text
连接 / Cluster
 ├─ Brokers → 角色、版本（可得时）、分区分布
 ├─ Topics → Topic → Partition → Leader、Replicas、ISR
 └─ Consumer Groups → Group → Member、分配、各 Topic 分区位点
```

不强制创建 Namespace。可按前缀做界面分组，不赋予分组原生 ACL 或管理含义。

| 对象 | 详情及指标 |
|---|---|
| Cluster / Broker | Cluster ID、Controller、Broker ID、机架、Leader 分布、离线分区和副本不足分区。CPU、磁盘、请求延迟等需要额外监控来源 |
| Topic | 名称、Topic ID（若可得）、分区数、各分区副本数、清理策略、保留时长与大小、最小同步副本、压缩策略。只取允许展示的配置 |
| Partition | 分区号、Leader、Replicas、ISR、最早位点、最新位点、选定隔离级别下的可读末端、离线副本、可得时展示日志大小 |
| Group | Group ID、状态、协调者、分配策略、成员数、订阅或分配的 Topic、总位点差、最大分区位点差、未提交分区数 |
| Member | 客户端 ID、实例 ID、地址脱敏、分区分配、最近采样时间；不得推断不存在的心跳时刻 |
| Group × Partition | committed offset、起始位点、末端位点、差值、差值变化率、超出保留范围、采样覆盖率 |

用 [Kafka Admin](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/admin/Admin.html) 分批取目录、分配和位点。差值按相同分区、隔离级别和相近时间的末端位点减已提交位点。未提交记为未知，提交点低于起点标明超出保留范围，高于末端标记异常并复采。压缩、事务和位点空洞会影响计数解释。位点差不能直接换算为秒或精确消息条数。吞吐、请求延迟和历史重平衡次数有独立监控来源时才显示。

### 4.3 其他消息产品

以下是适配目标。先确认已部署版本、管理接口和只读凭据，再逐项开放。原生 API 缺少字段时返回不可用原因。

| 产品 | 原生对象路径与关系 | 优先详情和指标 |
|---|---|---|
| [RabbitMQ](https://www.rabbitmq.com/docs/http-api-reference) | Cluster → Vhost → Exchange、Queue、Binding、Consumer | 交换机类型、路由、队列类型、持久化、Ready、Unacked、入站、投递、确认和重投速率 |
| RabbitMQ Queue | 与 RabbitMQ 共用管理适配器，默认聚焦授权队列 | 队列深度、消费者、死信路由、TTL、策略。禁止用取出再放回模拟无副作用浏览 |
| RabbitMQ Stream | Vhost → Stream 或 Super Stream → 分区、追踪消费者 | 副本、存储、首末位置、已追踪位点与差值。无原生位点来源时不推算 |
| [IBM MQ](https://www.ibm.com/docs/en/ibm-mq/9.3.x?topic=reference-display-qstatus-display-queue-status) | Queue Manager → Queue、Topic、Subscription、Channel | 当前与最大深度、输入输出打开数、最旧消息年龄、通道状态。打开数不等于消费者人数 |
| [EMQX](https://docs.emqx.com/en/emqx/latest/admin/api.html) | Cluster → Nodes、Clients、Subscriptions、Routes | 客户端在线、会话、QoS、Topic Filter、收发、丢弃和连接变化。路由与订阅无法代表所有历史 Topic |
| [NATS JetStream](https://docs.nats.io/running-a-nats-service/nats_admin/monitoring) | Account → Stream → Subjects、Consumers | 存储策略、副本、消息数、大小、首末序号、待投递、待确认、重投 |
| [Redis Streams](https://redis.io/docs/latest/commands/xinfo-groups/) | DB → Stream Key → Group → Consumer | 长度、首末 ID、最后投递 ID、PEL、空闲时间、原生 lag。不可用的 lag 不填零 |
| [RocketMQ](https://rocketmq.apache.org/docs/observability/01metrics/) | Cluster → Broker、Topic → Queue；Group 关联队列 | 可读写队列、消费位点、消费积压、等待时长、重试与死信。按部署版本探测命名空间 |
| [ActiveMQ Artemis](https://activemq.apache.org/components/artemis/documentation/latest/management.html) | Broker → Address → Queue → Consumer | 路由类型、积压、投递中、过期、计划投递、消费者和分页状态 |
| [ActiveMQ Classic](https://activemq.apache.org/components/classic/documentation/jmx) | Broker → Queue、Topic → Subscription | 入队、出队、处理中、消费者、持久订阅、过期和内存使用 |

### 4.4 指标口径与查询成本

- 统一图表单位为条/秒、字节/秒、字节、毫秒、百分比、原生位点或条数。以命名空间区分指标 ID，例如 pulsar.subscription.backlog、kafka.group.offset_gap、rabbitmq.queue.ready。只有语义一致时才共用总览卡片。
- 来源顺序为原生只读管理接口、已配置监控服务、明确标注的派生计算。各来源独立状态。Broker 连接可用不保证 Admin、JMX 或 Prometheus 可用。禁止根据 Broker 地址自行猜管理端口。
- 累计值用同对象同周期的增量除以实际时间。计数器重置、节点更换或采样断档打断曲线。原生速率不二次求导。分位数不能直接平均，多个分区的平均消息大小按消息量加权。
- 目录仅拉名称与轻量摘要。详情首屏只采当前对象。默认建议每页 50、最多 200；可见详情每 15 秒刷新，后台标签暂停。批量、超时、取消、退避和单连接并发上限由服务端执行。上游只支持全量列表时设置最大字节和对象预算，超限时要求缩小范围。
- 仅对显式选中的对象保留历史，建议先提供 15 分钟、1 小时、24 小时区间。历史未采集时标明起始时间。高基数维度如客户端、分区默认实时按需。集群同一采样目标只由持有有效租约的节点采集，读历史重新鉴权。
- 故障视图并排展示积压及变化、流入与流出、最慢分区、消费者和异常状态。仅在采样连续且净消化率稳定为正时估算追平时间，标注窗口和估算依据。
- 示例：某个订阅有 3 个分区，前两个各积压 80 和 20，第三个无权或超时。只显示已取得的 100 及“统计不完整”。无权对象数量也受保护时不展示分母。禁止将缺失补为 0 或把部分和当成总量。

## 5. 其他工作区如何复用

| 产品族 | 目录与对象详情 | 指标与可选操作 |
|---|---|---|
| 关系库 | 实例、库、模式、表、视图、列、键、索引、约束、分区、依赖和建表定义。MySQL 不额外虚构一层 Schema | 行数估值及来源、大小、索引、活跃会话和锁等待。按能力提供 SQL、补全、计划和行编辑 |
| 分布式关系库 | 在表上附加分布策略、分布键、节点组、索引范围及执行节点 | 分片大小与偏斜、节点状态。CDC 的复制槽和任务指标通过有权关系跳转，不能混作查询或消息消费延迟 |
| 分析库 | Catalog、库、表、分区、分桶、物化视图、外部表、异步作业 | 扫描量、执行耗时、队列、分区大小、合并或导入状态。提交成功与作业完成分开。禁用未验证的逐行更新 |
| Redis、MongoDB、HBase | DB、键前缀、键、集合、索引、列族、行键等原生层级 | TTL、内存、文档与索引大小、分区。按原生版本或条件写入能力决定修改。禁止全量阻塞扫描 |
| OpenSearch、Qdrant | 集群、索引、别名、集合、分片、副本、映射、字段及向量配置 | 健康、文档或点数、存储、索引和搜索性能。区分别名与物理目标，批量结果逐项反馈 |
| 文件 | 授权文件、版本、字段、行组 | 预览限制、大小、行数和版本。查看、使用、下载和归档分别授权 |

对象结构只访问一次即可支持对象树、SQL 自动补全、字段提示、生成显式列查询、表格编辑说明。补全基于当前标签作用域、别名、CTE 和已授权元数据，不异步扫描整库。目录缓存不作为写入依据。真正提交时重新验证对象、字段类型、完整键、并发条件、权限和计划。

一套能力可独立复用到多个协议。例如 Redis 键浏览与 Redis Streams 通过关系跳转；RabbitMQ 三个连接产品共享 Vhost 与管理接口读取；ClickHouse 等产品可先启用目录、结构、查询和指标，后续独立补作业追踪。已有 22 种 SQL 产品不因兼容 JDBC 协议自动继承 MySQL 或 PostgreSQL 的写入语义。

## 6. 权限、兼容与验收

### 权限

统一采用[四项授权和 39 种产品实施清单](unified-workspace.md)。下表描述服务端的动作策略。用户只勾选只读、变更申请、审批、直接执行。连接策略决定可见内容、是否允许发布、是否强制审批，不新增用户权限项。

| 动作 | 默认边界 |
|---|---|
| 目录、详情 | 复用连接可见性，再校验发现范围。允许访问已知对象不等于可列出同级所有对象 |
| 指标和历史 | 对象授权内的脱敏状态。跨租户、集群全局、其他账号活动和客户端地址另行限制 |
| 消息元数据 | 保留原读取限制，使用无副作用的原生读取。目录不可用时，保留已授权的手动定位 |
| 消息正文、Header、Key、Schema 内容 | 默认关闭，按连接策略控制内容范围、大小和脱敏。导出另行判权 |
| 消息发送、重放、重置位点、清空、建删对象 | 由连接器声明动作，平台决定风险、确认和审批。第一阶段不实现。SQL 直写权不包含这些动作 |

已有 guard 当前主要复查租户和连接，接口接收 topic、partition 并不证明已经具备对象 ACL。新增目录不能把系统账号可见的所有资源直接转授给普通用户。建议按平台租户、连接、原生资源范围、动作求交集，旧角色不自动获得正文或管理权限。只读探测不得加入业务组、提交位点、自动创建 Topic、创建持久订阅、确认或重投业务消息。无法保证时只显示目录和指标。日志只记对象代号、动作、耗时、数量、结果和审计关联号。

### 分阶段实施清单（优先级以统一工作区清单为准）

| 阶段 | 交付 | 验收场景 |
|---|---|---|
| A | 资源引用、目录和详情 SPI、权限、通用树和能力面板 | 虚拟插件接入两种不同对象树及交叉关系。无产品名分支；模拟撤权、切节点、过期游标、空目录、超时和未知面板 |
| B | Pulsar 和 Kafka 目录、详情、实时指标及游标联动 | Pulsar 从 Tenant 定位最慢订阅，Kafka 从 Group 找最慢分区。缺 Admin 权限仍保留已授权游标。验证业务组、位点、订阅、Topic 清单前后不变 |
| C | 采样历史、集群去重、覆盖率和诊断 | 验证计数器重置、分区增减、空样本、无权限、不足一页、分区统计与总量不重复、切主不重复采样 |
| D | 其余 10 种消息产品按可用管理接口分批接入 | 每种分别验收只读权限、真实数据对照、无副作用和资源释放。无可用测试实例标为未验收 |
| E | SQL、分析库、NoSQL、搜索和文件渐进接入 | 优先复用已验证的元数据和渲染器。覆盖同名跨库、DDL 后失效、空表新增、只读用户、复合结果和操作拒绝原因 |
| F | 按需开放原生写操作 | 每种产品分别验证条件写、冲突、超时、重复提交、部分失败、审批和回执。无法证明的动作不开放 |

新增一个使用已有能力的连接器，预期只改产品实现、SPI 注册、资源文案、打包清单及测试。出现新的交互类型、权限语义、跨节点一致性要求或历史数据结构时，才单独评审平台扩展。验收时以实际代码差异、无该插件的启动测试和真实连接对照为准。

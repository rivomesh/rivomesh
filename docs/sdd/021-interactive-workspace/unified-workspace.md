# 统一工作区权限、原生数据与连接器实施范围

总体范围见[十三类产品与能力组合](workspace-families.md)。当前 46 种已注册产品均纳入验收，第四节专项跟踪其中 39 种。关系库和分析库按完整能力验收。下列目标和代码现状分开记录。此前 WS-14、15、16、17 的隔离测试不计为新范围的端到端验收。

## 一、授权只保留四项

租户设置、账号与授权、单机和集群使用同一套四项勾选。沿用现有内部标识、角色和连接范围，不引入第五个执行权限。四项可以组合，审批独立于执行。

| 用户看到的选项 | 现有权限 | 默认角色 | 操作边界 |
|---|---|---|---|
| 只读 | WORKSPACE_READ | DATA_READER | 已授权目录、结构、脱敏详情、指标、受限查询、无副作用的消息定位 |
| 变更申请 | WORKSPACE_WRITE_SUBMIT | DATA_WRITER | 同范围读、草稿、预览、提交、撤回自己的待审申请、执行自己已获批的原计划 |
| 审批 | WORKSPACE_WRITE_APPROVE | CHANGE_APPROVER | 查阅范围内的审批材料、风险和必要脱敏差异，同意或驳回他人申请。单独授予时不开放任意查询 |
| 直接执行 | WORKSPACE_WRITE_DIRECT | DATA_EXECUTOR | 同范围读、预览和执行允许直写的操作。不能自动审批或跳过强制审批 |

同时有申请和直执时，普通操作提供两条路径。强制审批只提供申请路径，只有直执权的用户显示原因。审批人即使也有直执权，仍不能批准自己的申请。审批不会自动执行。撤权、连接改绑、策略变动、对象重建、版本条件变化均需复核。旧的 WORKSPACE_WRITE_EXECUTE 继续停用。

### 授权界面

1. 保留“租户全部资源”和“指定连接”两种范围、连接搜索和批量选择。每行仅四个选项，支持查看该用户的最终权限与来源。申请和直接执行自带同范围只读，界面显示继承来源，取消后重算。审批与直接执行保留敏感授权确认。
2. 默认选择连接即可。需要细化时，可限制库、Schema、表、集合、键前缀、Namespace、Topic、消费组、索引等。子范围只能收窄上层可访问集合。连接凭据、网络端点、CA 和账号管理仍由原管理菜单负责。
3. 连接级“数据可见范围”和“允许的操作”提供模板，避免给每位成员配置技术动作。正文、Key、Header、敏感字段、跨库和管理动作默认沿用原限制。标准只读足以查看授权范围内的目录和指标。允许正文后，范围内的只读账号即可看按策略脱敏的内容，不额外勾选消息权限。只授审批的账号仅看到审批证据。
4. 管理员默认可管理本租户策略，审计、文件下载、任务控制和连接管理不随四项授予。租户管理员不能通过选节点访问另一租户。原生账号有写权限不代表平台允许写。

### 升级决定（已确认）

保留旧授权范围，新能力由管理员按连接确认后开放。“全部连接”仍是资源范围，不能自动同意新增能力。原来不能浏览 MongoDB 的只读成员，升级后仍不能浏览。管理员只确认了 A 时，同产品的 B 继续保持原状。已存在的管理员管理入口与普通成员授权分别处理。

连接列表已提供“工作区开放范围”。后续由服务端生成升级前后能力差异，列出受影响的角色和成员、读取对象、暴露字段及变更风险。默认不选新增项。管理员确认范围后记录租户、连接 ID、连接修订、资源身份、能力标识和版本、授权策略版本、确认人及时间。不得以客户端传回的差异作为授权依据。

- 成员实际可用范围取当前角色、连接开放范围、对象策略、插件实现、底层账号能力的交集。任何一项拒绝都不得执行。已确认目录不含正文、写或运维。确认不能替代四项授权。
- 存量行为按旧版本实际可用范围保留。缺失记录、升级期间节点版本不一致、未知版本或新增连接，新增能力均关闭。改绑或能力语义扩大时重新确认，禁止静默继承。只读可见其他业务库的既有规则保持原样，跨库写仍走逐库授权。
- 单机持久化与集群一致性命令共用版本比较，保存、撤销及冲突都要审计。审批、执行、翻页、异步回调和下载重新检查当前权限。撤销后丢弃过期结果并停止后续采样。
- 验收覆盖全部连接、指定连接、同名跨租户、同产品两连接、撤销时在途请求及滚动升级。已实现管理员按连接确认和成员受限读取，原生 SQL 仍保留原有边界。受影响成员与授权来源已逐人展示。在途撤权和混合版本实测待完成。

### 动作与策略的交集

| 用户意图 | 统一动作类别 | 默认处置 | 典型操作 |
|---|---|---|---|
| 浏览与查询 | READ | 四项中的有效读取范围 | 列目录、SQL 查询、读取 TTL、分区 Lag、搜索 |
| 数据变更 | MUTATE | 申请或允许直执 | 行增删改、文档字段修改、键值变更、单条发布、文档条件更新 |
| 高影响变更 | GOVERNED | 默认禁用，明确开放后强制审批 | 重设位点、重放、批量过期、删表、删 Topic、清空队列、删除索引 |
| 连接与系统配置 | OUTSIDE | 走原有管理模块 | 改密钥、改 ACL、切换信任根、修改集群配置 |

动作类别是内部执行约束，无需新增用户角色。单条发布也需要连接明确允许。重放需同时校验来源读取和目标写入，跨资源操作不得拼接两条不同范围的授权。只读操作必须由受限执行器保证无业务副作用。不能把写操作仅在页面隐藏后继续允许原生直通。

示例：甲对连接 A 有申请权，对连接 B 有直接执行权。甲在 A 只能提申请。乙对 A 有审批权，仅能审阅必要证据。批准后甲可以执行原计划。甲在 B 的权限不能用于 A，也不能用普通直执权清空 B。若 B 的数据库账号只有 SELECT，则 B 只能浏览或预览，提交前明确显示失败原因。

## 二、代码现状与差距

| 层 | 已存在 | 实施时需解决 |
|---|---|---|
| 权限 | AccountGrants、TenantDirectory、AccessControl 已有四项。WorkspaceWrites 有分人审批、原申请人执行、状态与回执 | 将特定 SQL 路由的判断提取为可复用的决策，申请与执行使用同一份不可变计划。原有审批流不降级 |
| 普通成员 | ConnectionQueryProfiles.tenantPage 按连接检查 NativeQueryProfile，写入隐含读还依赖 WorkspaceWriter | 当前受限 JDBC 提供者与原生数据浏览不是同一路径。按行为选择受限读取实现，禁止给普通成员开放管理员原生 SQL |
| 原生入口 | ConsoleServer.tenantSqlAccess 要求 TENANT_ADMIN，MessageWorkspace 只返回元数据。前端 nativeWorkspace 也区分账号模式 | 增加授权后可用的普通成员目录与浏览路径。对消息、原生数据、SQL 分别选择读取器，不直接删掉管理员限制 |
| NoSQL | DataWorkspaceProvider、NativeSnapshotProvider、NativeDataWorkspace、DataWorkspaces，支持只读 JSON 查询、可选目录、探测、表格与树形预览 | Preview 使用字符串表格，不能无损表达 BSON、二进制键、版本、过期条件或异步回执。目录可用性、读取与变更能力需独立判定 |
| 扩展 | WorkspaceExtension 的浏览、来源、计划、估算和 ServiceLoader；JdbcWorkspaceWriteProvider 管理关系型写入 | Change 仅能表示按列序号的增删改，Statement 为 SQL 模板。消息发布、TTL 和文档补丁不能伪装成行更新 |
| 指标 | ConnectionMetrics、WorkspaceMetrics、HistoricalMetrics | 增加按对象采样、权限过滤、采样覆盖和节点租约，细节见[对象设计](resource-explorer.md) |

### 原生数据现状

| 产品 | 已有读取基础 | 已有变更基础 | 尚需实现 |
|---|---|---|---|
| Redis | 分页 SCAN、GET、类型、TTL、存在性和长度 | RedisWorkspaceChange 有字符串原值与绝对过期时间条件替换验证 | Hash、List、Set、ZSet、Stream 视图、类型保真、条件写入和回执 |
| MongoDB | 列集合、find、等值过滤、投影、规范 BSON JSON | MongoWorkspaceChange 为特定 ID 和版本字段做条件更新验证 | 真实 BSON ID、嵌套路径、版本策略、草稿、审批、删除与回执 |
| HBase | REST 列表与按行键读取，列和值使用 Base64 | 未接入工作区写入 | Namespace、列族、版本、受限扫描、逐行条件变更和冲突说明 |
| OpenSearch | 索引、Mapping、受限搜索和分页 | OpenSearchWorkspaceChange 验证序列号、主分片任期与逐项结果 | 路由与别名绑定、字段授权、审批、部分成功恢复 |
| Qdrant | 集合、别名、scroll、向量与载荷 | 未接入工作区写入 | 向量检索、过滤、维度校验、写入一致性、异步操作状态 |

已有的独立变更类不能当作已上线的 HTTP 保存接口。Redis 与 Redis Streams 共享连接相关逻辑时仍需各自声明键操作和消息操作。平台不从产品名推断是否允许执行。

## 三、抽象结构

```text
WorkspaceShell
  ConnectionPicker → ResourceTree → TabContext
    Overview | Structure | Relations | Data | Metrics | Changes
    SqlEditor | Grid | DocumentTree | KeyEditor | StreamViewer | VectorViewer
                     ↓
WorkspaceApplication
  WorkspaceAccess       身份、租户、连接与资源范围、四项授权
  CapabilityResolver    已安装实现、当前节点、角色、端点、对象能力
  WorkspacePolicy       可见字段、风险、强制审批、批次限制
  ReadCoordinator       目录、受限查询、游标、采样、配额、撤权
  ChangeCoordinator     预览、申请、审批、执行、取消、回执、核对
  ClusterRouter         选择可用执行节点、去重、租约、跨节点回查
                     ↓
Connector SPI
  Catalog / Inspector / Relations / MetricProvider
  Reader / Watch / QueryAssist / Explain / JobTracker
  MutationPlanner / ConditionalExecutor / ReceiptResolver
                     ↓
Product adapters
  JDBC | 分布式 SQL | OLAP | KV | 文档 | 宽列 | 向量 | 搜索 | 消息
  图 | 文件 | 时序 | 协议调用与接收 | 业务对象 | 设备遥测 | 日志与追踪
```

### 核心契约

| 结构 | 必要字段 | 设计约束 |
|---|---|---|
| AccessContext | tenant、actor、authorizationRevision、connectionId、revision、role、resource、policyRevision | 服务端生成，客户端仅提供引用。集群转发也重新判权 |
| Capability | id、version、resourceKinds、operations、inputSpec、viewSpec、executionSemantics | 按动作注册。逻辑权限、运行可用状态、真实资源能力分开 |
| ResourceRef | opaqueHandle、kind、displayName、generation | 真实 ID、路径和范围由服务端绑定，区分大小写、二进制和同名跨库 |
| TypedValue | logicalType、nativeType、encoding、value、presence、redacted、truncated | 区分缺失、NULL、DEFAULT、空字符串和二进制。保留十进制精度、时区、BSON 类型 |
| ReadPage | schema、items、next、partial、observedAt、consistency、warnings | 行、键值、文档、消息、向量共享分页。截断或脱敏字段不能用于盲覆盖 |
| ActionDescriptor | actionId、effect、risk、requiredConditions、inputSchema、supportsPreview | 受信的产品契约，不能由浏览器提交风险等级或原生地址 |
| Decision | visible、allowedPaths、denials、fieldRules、redactions、limits、expiresAt | 精确到动作，例如允许新增但禁止修改与删除。前端按结果展示，服务端执行时再判一次 |
| Preconditions | targetGeneration、schemaRevision、version、expectedValues、expiresAt、partition | 只保留产品需要的条件。无法证明目标或并发语义时限制写入 |
| ChangePlan | planId、owner、targets、operation、payloadRef、preconditions、preview、risk、semantics、revision、expiry | 服务端持有原始类型数据和不可变计划。审批内容脱敏显示，修改任意内容必须重新预览 |
| Receipt | requestId、planId、executor、nativeOperationId、status、items、affected、observedAt、evidence | 保存逐项状态和回查依据，不能只靠 HTTP 成功或影响行数判断所有产品 |

### 按产品类型组合

- SQL 表格复用 Lineage、Planner、JdbcWorkspaceWriteProvider。键、分布策略、标识符、事务和精确类型由方言提供。手写 SQL 另走受限读取或已审核变更路径。
- 键值以原始键字节、类型、原值条件和绝对过期时间定位。保留 TTL 是明确语义，重试不能延长寿命。扫描结果仅是游标视图。
- 文档以集合、原生 ID、版本、字段路径及补丁定位。缺失、删除与设为 NULL 分开，不用截断预览替换整份文档。
- 宽列以表、行键、列族、限定符和版本定位。逐行原子性不延伸为整批原子性。
- 搜索与向量以物理索引或集合、路由、ID、版本、向量名称和维度定位。异步提交保留操作 ID，逐项回查。
- 消息以原生对象和位置定位。发布计划绑定目标、键、Header、正文摘要和发送语义。消费组位点调整另行绑定前后位置、影响分区、成员状态。消息浏览不创建遗留订阅、不推进业务位点。
- 分析库显式声明同步事务、单条原子、逐项结果、异步作业或仅追加。没有安全逐行变更语义的表提供适用的追加、受审脚本或重写方案；保留原需求缺口，不把不适用标为通过。

### 状态与冲突

```text
草稿 → 预览 → 待审批 → 已批准 → 原申请人执行
          └→ 直接确认 → 执行
执行 → 已提交 | 处理中 → 成功 / 部分成功 / 失败 / 状态未知
待审批 → 驳回 / 撤回 / 失效
```

预览无业务写入。强制审批不能选择直执。执行前重新验证申请人、审批人、执行路径、连接修订、资源身份、策略和版本条件。超时后先核对原生回执。全事务允许报告回滚，逐项提交只报告实际状态。未知结果禁止自动重放。连接器报告不能核实时，保留人工核对入口。审批和执行记录集群共享，不将正文或凭据写入通用诊断日志。

## 四、39 种产品实施卡

以下全部纳入实现。每一行的方括号仅在功能、权限、真实产品验证、单机和集群回归均通过后勾选。原有 5 种编辑产品也按相同标准回归。仅安装驱动、提供示例、实现目录、编写离线用例或用相似数据库代测不能标为完成。

### 关系、图与分析 SQL 共 22 种

所有产品逐一验证以下八项，差异在产品适配器解决。数据库版本或表模型确实无法提供某种操作时，列出明确缺口、原因、原生替代流程和试验结果，不能静默跳过。优先交付这 22 种。

1. 连接及目录。源、目标、SQL 角色，默认库、多库、模式、对象搜索、列、主键与唯一键、索引、约束、分区、注释、视图和 DDL。
2. 普通成员受限只读。只授指定连接即可发现，支持过滤、排序、分页、参数化、取消和资源预算。不得转到管理员 SQL 通道。
3. 编辑器。方言标识符、关键字、函数、CTE、别名、表列补全、执行当前语句、格式化、收藏、历史、执行计划及诊断。执行计划默认不得实际执行原语句。
4. 结果编辑。核对来源、复合主键、非空唯一键、版本、分布键、生成列、默认值与精度。新增、双击编辑、删除、批量粘贴、撤销、整批 SQL 和参数预览、按行解释拒绝。
5. 变更治理。四项授权、原申请人执行、跨库限制、敏感确认、撤权、计划过期和冲突重查。手写 SQL 和结果表不得成为彼此的权限旁路。
6. 执行语义。提交、回滚、超时、断连、影响行数、异步作业、重复请求、逐项结果及最终回读。禁止用异步提交成功冒充数据已生效。
7. 指标。对象大小、估算或精确行数的来源、分区/副本、慢查询、锁等待、扫描量和作业状态。指标不可用不阻塞查询。
8. 验收。四角色及组合、同名跨库、跨租户拒绝、跨 Pod 操作、升级兼容、真实产品用例、只读连接凭据、故障注入、无残留测试数据。

| 进度 | 产品 | 首要差异及验证重点 |
|---|---|---|
| [x] | MariaDB | 单独识别驱动和存储引擎，重读主键、生成列、匹配行与实际变更行 |
| [x] | Percona Server | InnoDB 物理身份、排序规则、行锁、版本与权限可见性 |
| [ ] | OceanBase | 区分实际兼容模式与租户，按模式选择方言、唯一键与分区行为 |
| [x] | PolarDB | 本地兼容模拟通过，云端验收归 WS-50。 按部署引擎和读写端点选择方言与写能力，验证只读节点和切换 |
| [x] | TiDB | 分布式提交、重试语义、乐观冲突、键和异步 DDL 状态 |
| [ ] | DM | 模式大小写、标识符、精确数值、生成列及驱动元数据 |
| [ ] | GBase 8s | 库与所有者、序列、事务日志模式、类型绑定和变更行数 |
| [ ] | IBM Db2 | 当前 Schema、生成列、标识列、隔离与锁超时、真实 SQLSTATE |
| [ ] | Oracle | 服务与容器、Owner、同义词、NUMBER、空字符串、序列、LOB、DDL 隐式提交 |
| [ ] | GBase 8c | 分布方式、全局键与节点身份，验证分布键更新规则 |
| [ ] | Kingbase | 兼容模式、目录版本、大小写、数值和时间类型 |
| [ ] | H2 Database | 限定已保存连接、Schema、兼容模式、内存库和持久库的生命周期 |
| [ ] | SAP HANA | 行表、列表、Schema、计算视图和生成列；区分只读视图 |
| [x] | Apache AGE | 同时验证关系表与图查询，图实体不能按普通物理表行修改 |
| [ ] | Oscar | 以实际目录与驱动验证表身份、主键、引号、默认值、事务边界 |
| [ ] | Cloudberry | 分布策略、分区、唯一性覆盖和跨分片原子性 |
| [ ] | GBase 8a | 分布、复制、装载、删除与引擎支持的并发校验 |
| [ ] | Greenplum | 分布键、分区、存储格式、移动行的影响范围及回滚 |
| [ ] | Hive | Catalog、分区、实际表的事务模式、批作业、引擎与写入能力 |
| [ ] | ClickHouse | 表引擎、排序键与唯一性、Mutation、异步完成、分布式与本地表 |
| [ ] | Doris | 数据模型、键语义、部分更新、发布与导入作业回执 |
| [ ] | StarRocks | 数据模型、主键更新、导入任务、可见性及逐条错误 |

### 其余 17 种

| 进度 | 产品 | 实施与验收重点 |
|---|---|---|
| [ ] | Redis | 键浏览、TTL、类型编辑器、条件变更、过期冲突 |
| [ ] | MongoDB | 集合、BSON 查询与版本补丁、原生 ID 保真 |
| [ ] | HBase | 列族、行与版本、条件修改和逐项结果 |
| [ ] | OpenSearch | 索引、Mapping、DSL、别名、条件写与部分失败 |
| [ ] | Qdrant | 集合、向量、载荷、过滤和异步结果 |
| [ ] | Kafka | Topic、分区、ISR、Group、Lag、消息定位、受控发布 |
| [ ] | Pulsar | Tenant、Namespace、Topic、分区、订阅、流量、消息定位与受控发布 |
| [ ] | RabbitMQ | Vhost、交换机、队列、绑定与指标 |
| [ ] | RabbitMQ Queue | 可见队列、死信策略、消费者与投递情况 |
| [ ] | RabbitMQ Stream | 流、Super Stream、分区、副本、保留和追踪位点 |
| [x] | IBM MQ | 队列管理器、队列、通道、深度和状态 |
| [ ] | EMQX | 客户端、订阅、路由、QoS 和丢弃率 |
| [ ] | NATS JetStream | Account、Stream、Consumer、确认和重投 |
| [ ] | Redis Streams | Stream、消费组、消费者、PEL 和原生 lag |
| [ ] | RocketMQ | Broker、Topic、队列、消费组、重试与死信 |
| [ ] | ActiveMQ Artemis | 地址、队列、路由与分页状态 |
| [ ] | ActiveMQ Classic | 目的地、持久订阅和内存指标 |

每个消息产品同时按[消息工作区](resource-explorer.md)核对清单、详情、指标、受控发布、管理操作和读取副作用。操作按协议提供，未验证的动作保留明确状态。已安装的业务连接只做获准的读取，跨分片、变更和故障注入均使用隔离实例。

## 五、实施顺序和扩展边界

1. 复用四项权限，拆开操作策略、读取范围与目录展示。统一只读门面，保留旧接口，写入和管理默认沿用原边界。旧授权升级先比较能力差异，新增产品写入、消息正文或运维必须显式确认后生效。
2. 关系与分析优先。以真实 JDBC 和非 JDBC 各一套垂直用例打通八项能力，随后按上述 22 项逐一验收。MySQL、PostgreSQL、SQL Server、openGauss 和 GaussDB 是回归集合，不能直接代表兼容产品结果。
3. 与目录、面板、四项权限共用的消息、文档、搜索能力可独立推进。跨节点仅执行一次变更、撤权立刻终止新请求、查询结果与权限缓存绑定、审计不含凭据列为共同门槛。
4. 新增同类产品只增加连接器、声明、实现、文案和测试。只有新的数据形态、执行语义、权限边界或集群一致性需求才扩展公共契约。禁止按产品在路由、权限服务或通用界面内堆叠条件。

## 六、首批实施记录

应用包加部署驱动执行 `WorkspaceInventory --details`。此探针检查注册和路由，不连接业务数据库。44 种非文件产品中，原有 5 种注册了受限 SQL 和表格写入。新增 39 种按下表跟踪，各产品的完整验收仍以第四节为准。

| 数量 | 本轮可用范围 | 未完成边界 |
|---:|---|---|
| 2 | MariaDB 11.4 和 Percona Server 8.4 的受限 SQL 和 InnoDB 表格变更，需按连接分别确认 | 仅支持下文列出的主键、投影和字段类型 |
| 1 | TiDB 8.5 受限快照读取、悲观事务和表格变更 | 仅支持可核实创建任务的单列聚簇主键表，见 WS-37f |
| 19 | SQL 入口和对象浏览注册，管理员可从已返回的列勾选字段、复制方言转义的查询和行数查询，保留草稿 | 尚未接入这 19 种的成员受限 SQL 和表格保存，未逐库验证方言、事务与写入回执 |
| 5 | 原生数据读取适配器，修正原生数据入口识别。Redis、MongoDB、OpenSearch 有隔离测试 | HBase、Qdrant 本轮未实测。条件更新的隔离验证不能替代公开保存与审批 |
| 2 | MessageDirectory 可选接口，Kafka 非内部 Topic、分区、Leader、副本数、ISR 数、起止位点。Pulsar 租户、命名空间、持久主题、分区和订阅详情、收发速率、存储、积压、未确认、消费者数量、重投速率。每页最多 50 项，按需刷新，可填入定位示例 | Kafka 消费组 Lag、历史趋势、内容策略和发布未打通。分页限制响应条数，部分服务端列表仍需整体获取 |
| 2 | NATS JetStream、Redis Streams 复用连接目录的流名分页，隐藏 SQL 编辑器。Redis Streams 通过隔离 HTTP 测试 | NATS 未实测，尚无消费组面板或变更操作 |
| 8 | RabbitMQ 三类、IBM MQ、EMQX、RocketMQ、两类 ActiveMQ 保留原连接能力 | 缺工作区入口和对应管理接口适配，不能用生产或消费连接模拟目录 |

回归入口为 `tests/fixtures/workspace/` 下的 kafka.py、pulsar.py、streams.py、nosql.py、search.py 和 gauss-grid-offline.sh。仅使用隔离实例或离线测试。禁止用业务槽或业务表代替写入验收。

## 七、按连接开放成员读取

管理员进入「连接 → 工作区开放范围」，核对连接名、产品、开放内容后确认。关闭访问使用同一入口。确认不改连接的业务修订，连接测试保留开放记录。更新地址、账号、凭据、角色或归档导致原开放记录失效。需要新修订时重新确认。没有开放记录的旧连接不自动向成员提供新能力。

| 记录 | 限定行为 |
|---|---|
| DATA_V1 | 连接原生只读查询，单次至多 100 行。结果可能含业务数据，使用连接本身的账号范围 |
| MESSAGE_DIRECTORY_V1 | 浏览分页目录与可用统计，不提供按位置读取的入口 |
| MESSAGE_POSITION_V1 | 按位置读取消息元数据，不返回目录、正文，不指定消费组或变更订阅 |
| MESSAGE_METADATA_V1 | 仅读取旧记录，按提供者实际支持的目录和定位能力解释。新请求须分别确认 |
| STREAM_NAMES_V1 | 仅分页读取流名 |

服务端按连接的提供者计算开放内容。以连接 ID、租户或平台上下文、业务修订、能力标识、授权版本绑定，保存操作人和时间。更新时核对业务修订与旧授权版本。撤销也生成新版本，防止旧页面复用。单机使用原连接存储，Ratis 使用连接版本比较和已有授权检查。普通成员列表仅返回执行所需的版本及能力描述，不返回端点和连接凭据。

成员通过 POST `connections/{id}/query/native` 携带修订和开放版本。进入时和返回结果前复核当前身份、执行节点、读取范围、租户归属、信任材料权限及开放版本。查询、目录、定位均使用这一入口。只授审批不能查询。成员不能指定数据库、角色或将请求转交原生 SQL。原有受限 SQL 和文件预览继续走原路径。

回归脚本 `tests/fixtures/workspace/granted_read.py` 使用临时 Redis 和本地控制器，依次验证普通账号模式和迁移后的默认租户。消息目录的授权用例由 kafka.py 和 pulsar.py 调用 message_http.py。三节点并发更新、滚动升级和同名跨租户场景仍需实测。

### WS-29c · 管理员确认与影响范围

连接列表返回 `workspaceReadCapabilities`。管理员从下拉框选择一项，查看「受影响成员」中的账号、角色或直接授权、全部或指定连接，以及变更申请和直执继承的读取权限。审批本身不产生读取权。明细按需通过 `GET connections/{id}/workspace-impact?revision=…` 加载，按当前上下文校验管理权。仅显示本次授权涉及的启用成员，管理员自己的管理入口不在此列。

每次 PUT 只变更一个支持的能力。保留同一租户、同一业务修订下的其他已开放能力。旧记录按需解释，首次修改时以排序后的能力 ID 集合保存到原标量字段，逗号分隔。共享一次授权版本比较，避免两个弹窗互相覆盖。任何变更使该连接所有旧读取版本失效，成员重新加载目录即可获取新版本。认识授权字段的旧节点对不认识的能力组合不开放读取。未引入授权字段的节点读取集群格式时看不到独立授权。滚动升级实测另见 WS-29d。

2026-12-20 使用 JDK 23、隔离控制器与临时 PostgreSQL 17.12，设置 `RIVOMESH_TEST_MULTI_DATABASE_PORT` 后执行以下回归。Java 10 项、控制台 50 项通过。覆盖旧授权解析、序列化、单项关闭与恢复、管理员与成员边界、审批排除、失效版本、同产品不同连接和跨库读取。临时 PostgreSQL 容器已清理。

```sh
./build/maven -B -o -s build/settings.xml -pl :rivomesh-app -am -Dtest=WorkspaceReadAccessTest,WorkspaceReaderRolesTest -Dsurefire.failIfNoSpecifiedTests=false test
node --test --test-name-pattern='message|native|stream|workspace reader|topic|catalog|tenant workspace access' tests/ui/console.test.mjs
```

完整控制台回归 `node --test tests/ui/console.test.mjs` 通过 458 项。使用上述 Maven 命令的构建参数和 `-DskipTests package` 打包后，依次执行以下隔离测试。应用包 SHA-256 为 `5abe0157d1a2c8e0f7ccea48297ade80df06f52e1f0343a9633b900ab94f8ae0`。

```sh
for test in granted_read kafka pulsar; do
  python3 "tests/fixtures/workspace/$test.py" runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar || exit 1
done
```

Redis 7.4.2 验证平台和迁移后的默认租户、受影响成员名单权限、撤销和旧版本拒绝。Kafka 3.9.2 与 Pulsar 4.0.14 验证仅目录、追加定位、单独撤销目录后仍可定位。Kafka 验证组位点与成员，Pulsar 验证订阅、消费者与积压，前后保持一致。三个临时容器均已清理。上述结果未覆盖混合版本集群。

### WS-29d · 连接生命周期（部分验证）

2026-12-20 在 Redis 隔离夹具首次复现归档恢复前的空授权版本可再次提交，原响应 200。归档、恢复现在保留任务绑定修订并生成失效授权版本。重新打包执行 granted_read.py，通过旧请求 409、原读取 403、地址改绑、重新设置凭据和成员目录校验。仍须验证旧节点混跑和未结申请，保留待办。

### WS-31a · 有主键但缺少编辑入口

2026-12-20 通过模拟空表复现 UNVERIFIED_RESULT 被归入笼统的查询结构提示。分开显示来源未确认、投影不匹配、字段不完整、查询形态、字段类型、表结构和主键检查原因。保留权限、选库及产品能力判断。未对业务 GaussDB 执行写入，也未确认截图中具体表的驱动返回值。

受限 SQL 目录最多 32 列。服务端将投影上限统一为 32 并由查询配置返回 maxColumns，旧服务端仍回退到 12。生成器跳过不可查询字段，测试保留第 12 个可查询字段后面的 id。管理员 SELECT * 不经过此生成限制。超宽表仍受投影上限约束。

```sh
node --test --test-name-pattern='empty keyed|SQL workspace|GaussDB read-only workspace' tests/ui/console.test.mjs
./build/maven -B -s build/settings.xml -o -pl :rivomesh-app -am -Dtest=WorkspaceReadAccessTest,ConnectionQueryProfilesTest -Dsurefire.failIfNoSpecifiedTests=false test
```

控制台 8 项通过。Java 14 项通过，2 项需要 PostgreSQL TLS 环境。
使用 tests/postgres-query-tls.sh 和临时 PostgreSQL 17.12 补跑 TLS 用例，构建成功。

### WS-31b、c · 结果分页与草稿路径

结果表按每页 50 行浏览当前返回值。翻页既不重新运行 SQL，也不更改编辑器内容。切片只用于渲染，行引用仍按完整结果中的下标定位。截断标记随当前页转换成相对行号。结果比较、导出和草稿继续使用完整已加载结果。普通 SQL 的下一页只表示仍有已加载的行。

执行节点在绑定行引用时将当前账号的申请和直执范围与选中库的授权取交集。返回的 routeHints 只提供界面提示。预览重新核对连接版本、授权、结构及传输条件，操作按钮使用预览返回的 availableActions，提交继续执行原有校验。旧回执无提示时仍可使用预览核实。没有可验证的行身份时不显示执行路径。空表仅显示新增行。

回归用例覆盖 53 行结果第二页首行对应第 51 个行引用、裁剪标记、新增空表行、仅申请路径、翻页后保留 SQL。Java 定向执行 WorkspaceGridProtocolTest、WorkspacePlanAdmissionTest、WorkspacePlanRouteTest、WorkspaceExtensionsTest、WorkspaceResultReferencesTest，12 项通过。

2026-12-20 使用 JDK 23 构建应用包，以下回归通过。Node 共 481 项。隔离 MySQL 8.4 验证直执提示、混合增删改提交和冲突回滚，容器已清理。GaussDB 只做离线验证，未连接业务库。

```sh
node --test tests/ui/console.test.mjs tests/ui/workspace-writes.test.mjs
artifact=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
python3 tests/fixtures/workspace/mysql.py "$artifact"
sh tests/fixtures/workspace/gauss-grid-offline.sh "$artifact"
```


### WS-31b · 受限查询的服务端表浏览

支持 tablePageSize 的受限 SQL 连接可以从表结构点击“浏览表数据”。服务端按选库、模式和表重新读目录，只投影可查询的简单小写字段，最多 32 列。首个请求沿用受限查询的行数限制，最多 500 行。每页 50 行。totalLoaded 表示本次读取的行数，moreRows 表示查询上限之外仍有行，clipped 表示字段值被裁剪。编辑、导出和比较的范围限于本次收到的页。

分页令牌只引用当前节点内的一份查询结果，绑定会话、授权版本、租户、用户、连接和查询配置修订、库、模式及表。翻页重新校验访问权，不重新执行 SQL，不保留数据库事务。两分钟到期、缓存淘汰或切换节点后需要重新浏览。缓存最多 32 份且有总权重限制。原始 SQL 草稿不变。

用 bash tests/fixtures/workspace/table-pages.sh 在隔离 PostgreSQL 上验证 103 行跨库读取、末页、返回首页及跨库拒绝。WorkspaceTablePagesTest 验证租户和修订隔离、固定过期时间、投影及分页边界。console.test.mjs 的 GaussDB 只读工作区用模拟接口验证编辑器与翻页请求。

### WS-32a · 单元格回读

新增时省略字段表示交给数据库使用默认值，修改时省略字段保留原值。JSON null 表示 SQL NULL，空字符串保留为文本，文本 NULL 也不转换。脱敏、裁剪、列错位和未加载的数据不能签发行引用或作为完整草稿使用。表格原值只接受文本和 null，缺少原值不能套用新增行的默认值语义。

WorkspaceResultReferencesTest 验证受限查询投影和原值回读。workspace-writes.test.mjs 验证新增、撤销及 JSON 往返。复合键、自动生成列和逐产品并发写入仍需 WS-32b 验证。

### WS-32b · 按产品验证

- MySQL 8.4 通过 information_schema.statistics 的 PRIMARY 索引核对列。tests/fixtures/workspace/mysql.py 在隔离容器验证唯一索引、复合主键、生成列、自增、触发器、二进制、时间戳和高精度数值的保守拒绝，以及有并发修改时的回滚。驱动探针对复合键的验证不代表 UI 已经支持复合主键保存。
- PostgreSQL 17 通过 bash tests/fixtures/workspace/pg-origin.sh 加应用 JAR 路径执行。验证无主键、复合主键、唯一索引、生成列、标识列和不能无损回写的类型保持只读，验证过期更新影响零行。
- 分布式 GaussDB 仍要求 HASH 分布键与单列主键相同。额外唯一约束只接受已验证的、不可延迟的单列 varchar 全局唯一索引，核对 ubtree、text_ops、排序规则、索引状态、业务键列和四个内部列。只读目录查询在两张报告表上分别匹配 13 和 17 个字段。未读业务行。
- 序列默认值仅允许主键上的限定名 nextval，表格新增仍要求明确填写主键及全部字段。类型转换由 GaussDB 适配器根据 OID 和驱动列名确认。JSONB 参数保留原始数字文本，按库端规范化后的文本复核写入。NVARCHAR2 回读不一致时回滚。gauss-grid-offline.sh 覆盖模板、模拟成功与模拟回滚。真实 CN 写入仍需专用环境，未在现有业务库执行。

### WS-34a · 可选变更接口

WorkspaceMutation 以 mutation.plan v1 注册，保留现有 change.plan 和 Browser 的声明与加载方式。原始十进制、时间、二进制等编码由产品解释。Value 区分 VALUE、NULL、DEFAULT 和 MISSING，VALUE 可以为空字符串。不能无损归一的参数在预览前拒绝。原始参数仅在服务端使用，禁止把内部计划直接序列化给浏览器。

WorkspaceMutationPlans 绑定租户、申请人、授权修订、连接修订、产品、资源代次、结构修订、操作、每项版本及前后值。服务端对当前能力、可用路径、产品判定取交集，取较早的到期时间。重新编译时要求计划内容、预览及执行语义仍相同。产品接口不接收写入会话。

WorkspaceReviewPolicy 在 SQL 和新变更计划间共享身份检查。应用层必须传入重新鉴权的申请人与审批人，批准后由原申请人执行。回执按请求、计划、执行节点和逐项句柄校验，原子批次不允许混合结果。异步处理中必须有原生操作号。回查不能改变已确认项或切换操作号。

验证入口为 WorkspaceMutationPlansTest、WorkspaceExtensionsTest 和 WorkspacePlanAdmissionTest。新接口已接入 Redis 字符串条件替换，其他产品逐项验收。

### WS-34b 与 WS-35a · 审批边界与单节点声明

- 执行前校验申请人、审批人、审批授权版本和当前策略。强制审批时撤销直执路径。授权失败不会占用业务请求号。
- 单一执行节点的 WorkspaceMutationLedger 复用 WorkspaceWriteStore 的加密存储。先预留租户、用户、连接内的请求号，再写入计划声明。只有首次落盘成功才返回 dispatch=true。声明绑定计划摘要、操作路径、执行节点、租约与逐项结果。应用进程内由同一存储实例串行操作。超过 60 秒仍无回执标记未知，禁止重放。持久化原生操作号和逐项状态，迟到的旧回执不能覆盖已核实的结果。
- WorkspaceMutationLedgerTest 验证并发竞争、重启、过期、回执部分成功和旧证据拒绝。bash tests/fixtures/workspace/grid-ledger.sh 在本机 Docker PostgreSQL 17.12 验证 SQL 审批、直执、跨库授权、改绑拒绝以及数据库提交后连接中断时的真实数据。脚本需要已有应用 JAR、JDK 21 以上和支持 -addext 的 OpenSSL。
- Redis 字符串条件替换已通过隔离验证。单节点声明不提供跨进程锁或集群共识。

### WS-30c、34c、35a 与 36 · 隔离验证

- tests/ui/console.test.mjs 验证脱敏导出、公式前缀、长数字、固定结果及注销清理。旧按钮失效。跨租户和在途撤权见 WS-30 验收记录。
- tests/fixtures/workspace/grid-ledger.sh 在隔离 PostgreSQL 验证旧版密封申请、档案缺失和变化、重启审批及提交前后断连。旧申请仅使用原档案，不能降级到当前连接凭据。
- WorkspaceMutationLedgerTest 在三个 Ratis 节点竞争同一请求，关闭主节点后核对执行者和原生操作号。未确认结果不自动重发。业务审计关联仍待核对。
- WorkspaceMutationPlansTest 与 WorkspaceExtensionsTest 验证原子、逐项和异步回执、过期与插件替换。隔离提供者的结果不代表产品已接入。

### WS-29d · 集群连接兼容性

- 过渡版本将 workspaceAccess 直接写入连接，旧解码器拒绝读取。现由 WorkspaceClusterAccess 单独加密授权，连接和授权通过同一 Ratis 比较交换提交。授权绑定连接密文摘要。旧节点重新保存连接，即便业务修订未变，也会使原授权失效。连接改绑后按新修订重新确认。
- 隔离测试 bash tests/fixtures/workspace/legacy-connection-reader.sh 编译 cba695b3 的连接解码器，确认原始记录与新授权后的集群记录均可解码。RatisControlStoreTest.workspaceGrantIsSeparateFromLegacyConnection 覆盖列表与单条读取、过期确认及旧写入后的重新授权。过渡版本已经保存的内嵌授权需要新节点重新保存后才能由旧节点读取。单机保留内嵌格式。
- WorkspaceReaderRolesTest 经 HTTP 验证 Kafka 连接归档和恢复均清空成员目录，旧授权版本返回 409，重新授权再改绑后旧读取返回 CONNECTION_REVISION_CHANGED。完整混跑和未结申请联验仍待完成。

### WS-11、32、33 · 2026-12-21 实库回归

- GaussDB Kernel 505.2.1.SPC0800，3 CN 和 3 DN。仅使用获准 schema 中随机新建的 HASH(id) 表。tests/fixtures/workspace/gauss_grid_http.py 由调用方提供控制器和已授权连接。验证空表、混合增删改、重复键整批回滚、预览后并发修改保护、NVARCHAR2 中文、JSONB 长整数、全局唯一索引及回读。每张表删除后复查目录。未对既有业务表写入，未进行 CN 故障注入。
- 该版本修改全局索引分布键返回 42P10。适配器仅为通过检查的单列全局索引标记 insertOnly。草稿允许新增时填值，预览拒绝修改。写入事务加锁后再次读取目录，拒绝涉及该列的更新。同一表的普通字段修改及删除已通过。此限制不改变写入授权。
- tests/fixtures/workspace/mysql.py 与 sqlserver.py 分别在 MySQL 8.4 和 SQL Server 2025 Developer 运行。两者均完成源和目标角色、默认和显式数据库的空表检查，验证新增、删除、回读、并发冲突和混合保存。MySQL 在系统目录查询中保留二进制精确比较，同时增加可使用索引的等值条件。结果响应不再返回物理标识。

### WS-37a · MariaDB 驱动

python3 tests/fixtures/workspace/mariadb.py 后接应用 JAR。在临时 MariaDB 11.4.13 InnoDB 上验证 MySQL Connector/J 8.4.0、保留字引用、自增回执、生成列、并发冲突与事务回滚。相同值更新在 useAffectedRows=false 下返回 1，在 true 下返回 0。后续提供者须固定连接语义并回读，不能据此直接开放表格写入。


### WS-37b · MariaDB 11.4

- 管理员在连接的工作区开放范围先启用受限只读 SQL，再按需启用表格变更。两者均不改变角色权限。关闭只读 SQL 同时撤销表格变更。保存方案绑定连接、租户、库及开放版本，撤销后重新启用仍需生成新方案。
- MariaDB 适配器共用 MySQL 的语句生成和事务执行，单独核对版本、只读会话、默认值、服务器标识和 InnoDB 物理表编号。只支持当前库内的单表完整投影、单列有符号 BIGINT 主键、BIGINT 和最多 8192 字符的 utf8mb4 VARCHAR。排除生成列、自增、非空默认表达式、外键和触发器。缺少 PROCESS 或 TRIGGER 等元数据可见性时不允许提交。
- 隔离验证使用 tests/fixtures/workspace/mariadb.py 和打包应用。覆盖旧的全部连接只读授权、显式开放、写入拒绝、撤销与重新启用、源端与目标端空表、混合增删改、提交前逐行回读、重复键整批回滚。另以独立审批账号批准申请，确认批准时未落库，申请人执行后才落库。
- 设置 JAVA_HOME 后，在同一命令末尾追加 --cluster。三台临时 Ratis 控制器连接同一 MariaDB 容器。已验证跨节点授权同步、重复提交返回同一申请、撤销后旧审批拒绝执行、写入节点离线时无写入、重启保留审批和回执中断后跨节点核对提交。未模拟数据库自身主从切换。


### WS-37c · Percona Server 8.4

使用隔离容器 percona/percona-server:8.4，实测 8.4.13-13，Connector/J 8.4.0。要求服务器版本为 8.4 且版本说明匹配 Percona Server。仅支持普通 InnoDB 表。开放顺序、语句形态、字段限制和双人审批同 WS-37b。以 server_uuid、物理表编号和列指纹核对身份，写入后在同一事务内加锁回读，检查实际保存结果。

设置 JAVA_HOME，执行 python3 tests/fixtures/workspace/percona.py 后接打包应用 JAR，再追加 --cluster 运行三节点测试。单机与 WS-37b 共用 grid_optin.py，验证授权撤销、独立审批、空表、混合操作、重复键回滚、大小写冲突、同名表替换和元数据权限撤销。集群共用 grid_cluster.py，验证跨节点开放和撤销、旧审批失效、重复提交、写入节点离线和重启、回执中断后复查。测试为三个控制节点连接单个数据库实例，未验证数据库集群切换。

### WS-37d · OceanBase CE 4.4.2.1

- 仅覆盖 MySQL 模式普通租户。受限查询使用强一致只读事务。管理员按连接分别启用受限查询与表格变更，原角色不会自动获得新能力。
- 编辑要求当前数据库账号已具备全局 SELECT 和当前库 TRIGGER 的直接授权，分别用于识别跨库外键和触发器。两者均属于较大权限，应用不会代为授权。权限不满足时保留受限查询。数据库本身仍需允许相应 DML。
- 仅支持完整单表投影、单个有符号 BIGINT 主键、有符号 BIGINT 和长度不超过 8192 的 utf8mb4 VARCHAR。拒绝分区、二级索引、外键、触发器、生成列及非空默认值。用 DBA_OBJECTS 校验对象编号、数据对象编号、最近 DDL 时间，并绑定服务 UUID、租户 ID 和列指纹。DDL 时间精度为秒，不能据此推断完整 DDL 历史。
- 复测使用 python3 tests/fixtures/workspace/oceanbase.py 后接应用 JAR，追加 --cluster 可运行三控制节点测试。仅创建隔离测试租户中的样例表。未覆盖 Oracle 模式、OBProxy 和数据库故障切换。

### WS-37f · TiDB 8.5 验证边界

- 受限读取通过 [TiDB 只读快照事务](https://docs.pingcap.com/tidb/stable/as-of-timestamp/)执行。用事务时间戳生成快照，避免 SQL 节点本地时钟领先 PD。表结构和数据共用一个只读快照。此模式会读取稍早的版本。禁止用空操作兼容选项模拟只读。
- 表格变更要求 [元数据锁](https://docs.pingcap.com/tidb/stable/metadata-lock/)、完整可见的外键目录、可复核的建表记录及单列聚簇 BIGINT 主键。只适配非分区表，不接收二级索引、外键、自增、非空默认值或生成列。用 SQL 节点、建表任务、建表时间、最新任务及物理表编号绑定方案。匹配的 DDL 记录超过 64 条或有未同步的任务时拒绝编辑。切换 SQL 节点、DDL 历史不可见、目录信息不全时拒绝执行。禁止为开启编辑主动扩大业务账号数据库授权。
- 事务使用悲观模式，关闭事务自动重试、异步提交和一阶段提交，保留逐行原值比对和提交前回读。仅放行禁用预处理计划缓存产生的固定 1105 提示。其他警告仍触发回滚。
- 设置 JAVA_HOME，运行 python3 tests/fixtures/workspace/tidb.py 后接应用 JAR。默认使用临时 UniStore。追加 --tikv 使用独立 PD 和三个 TiKV 存储节点，追加 --cluster 使用三台 Ratis 控制器。两种参数可组合。所有容器由测试创建并在退出时清理。
- TiDB 8.5.4 的 UniStore 和三 TiKV 环境均已验证受限快照拒绝写入、成员权限、空表增删、独立审批、混合变更、重复键回滚和过期方案拒绝。复合主键、分区、二级索引、外键两端均保持只读。相同表名重建、增列后删列、仅大小写变化均阻止旧方案写入。早期回归遇到元数据查询超时，已拆出 DDL 和布局查询。TiKV 启动加载调试符号期间有过容器内存不足，测试调整为独立缓存和内存限额，等待加载完成后启动 SQL 服务。
- 三个 Ratis 控制节点通过一个 TiDB SQL 节点和一个 PD 访问三个 TiKV 存储节点。已通过跨节点开放及撤销、旧审批拒绝、重复提交、写入节点离线和重启、执行回执中断及跨节点核对。数据库端使用悲观事务，乐观冲突检查由原值谓词和表身份实现。未验证 PD、TiKV 或 SQL 节点切换，不承诺切换后旧方案仍可执行。

### WS-29d · 凭据轮换与未结申请

使用本地打包 JAR 运行 bash tests/fixtures/workspace/legacy-connection-reader.sh 和 python3 tests/fixtures/workspace/percona.py，两个命令均在脚本名后传入 JAR 路径。旧解码器可读取授权后的连接。Percona Server 8.4.13-13 测试在专用容器内创建待审批的单行插入，轮换数据库密码后通过连接接口更新凭据，检查修订已变更、原只读成员目录已清空、申请详情保留、旧审批返回 409、目标行数为零。原申请人自审返回 WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED。

### WS-11b · 跨 DN 事务

在获准的测试 schema 中运行 gauss_grid_http.py 的 cross_dn。随机 HASH(id) 测试表插入 24 行，通过 xc_node_id 确认分布在 3 个 DN，选两个不同 DN 上的行。预览后数据未变，执行回执影响 2 行，全表回读一致。第二次预览后另一个事务修改第二行，保存返回 ROLLED_BACK，24 行中仅保留并发修改。删除测试表后复查目录为空。此验证不涵盖专用库和 CN 断连。

### WS-33 · 工作区角色与变更回归

以下脚本位于 tests/fixtures/workspace，使用隔离实例和随机账号。四库均检查 SOURCE 和 SINK、默认和显式数据库、空结果新增和删除、混合保存、并发冲突回滚、独立审批、拒绝自审及执行后回读。另建仅授 SELECT 的数据库账号，平台成员仅授该连接 WORKSPACE_READ。断言目录可见、查询成功、DELETE 被拒、另一连接的原生 SQL 被拒。

| 产品与版本 | 入口 | 验证边界 |
| --- | --- | --- |
| MySQL 8.4 | mysql.py | InnoDB 保存账号用事务内零行读取保留元数据锁，无须授 LOCK TABLES。触发器、歧义键和有损字段拒绝编辑。 |
| SQL Server 2025 Developer | sqlserver.py | JDBC 13.2.1，Unicode、精确小数和空值。 |
| PostgreSQL 17.12 | pg_grid_matrix.py POSTGRESQL（产品参数置于 JAR 后） | 单表主键，只有 SELECT 时不返回可提交身份。 |
| openGauss 7.0.0-RC3 f08516a2 | pg_grid_matrix.py，JAR 后传 OPENGAUSS | PG 兼容模式，单表主键，只读凭据不能提交。 |
| GaussDB 505.2.1.SPC0800 | gauss-grid-offline.sh 和前述目录只读验证 | 离线验证只读草稿、提交结果未知和快照限制。实库写入见 WS-11。 |

### WS-38i · H2 驱动预检

使用 H2 2.2.224 运行 tests/fixtures/workspace/JdbcConflictProbe.java。内存库中验证模式限定的保留字表名、OFFSET/FETCH 参数、空值条件、精确小数绑定、READ_COMMITTED 下第二连接修改引起的零行冲突和整批回滚。此项只验证 JDBC 行为。工作区变更另见 H2 TCP 表格验证。

WS-33a 至 WS-33f 已通过。WS-32 的补充验证和回归范围见下文。

### WS-32b、WS-35b · 结构复核与提交边界

运行 python3 tests/fixtures/workspace/pg_grid_matrix.py 后接应用 JAR。在 PostgreSQL 17.12 和 openGauss 7.0.0-RC3 PG 兼容库中，按两个投影列排序并限定行数。生成修改计划后分别增加唯一索引和行触发器，均返回 ROLLED_BACK，完整回读未见覆盖。解析器只接受已验证投影中的列名及可选 ASC、DESC。表达式、列序号、未投影列和多语句不获得编辑身份。PostgreSQL 的估算器仍不接受带排序的查询。

pg_commit_fault.py 仅代理隔离 PostgreSQL 容器的本机回环流量。截断 INSERT 完成消息时，行未提交，回执为 ROLLED_BACK。截断 COMMIT 完成消息时，行已提交，回执为 OUTCOME_UNKNOWN。两种状态都通过独立连接检查业务表，核对变更审计和 SQL 详情，并从 write-intents 回查结果。同一计划再次提交均收到 HTTP 409。该用例未在共享 GaussDB 上执行。

### WS-30、34、35、36 · Redis 条件替换

bash tests/fixtures/workspace/redis-review.sh 后接打包 JAR。Redis 7.4.2 单机实例只暴露回环端口。通过 ServiceLoader 获取 mutation.plan v1，使用 WorkspaceMutationPlans 审批和 WorkspaceMutationLedger 执行声明。仅支持单个 UTF-8 字符串的条件替换。句柄绑定键，版本绑定 PEXPIRETIME。脚本原子比较类型、原值和绝对到期时间，使用 XX KEEPTTL 写入。预览与审批不写库。执行前撤权、换键、原值或到期时间变化均不能覆盖数据。

测试在真实脚本执行后注入响应丢失。缺失独立证据时保留 UNKNOWN，回查失败，重新打开存储后相同请求不再下发。此处未验证跨节点 HTTP 审批、浏览器入口、Redis Cluster 或异步分析作业。未给已有角色增加权限。

### WS-38 · 原生查询与事务预检

以下脚本均在 tests/fixtures/workspace 内。使用打包应用和临时数据库，服务只绑定回环地址。JdbcConflictProbe.java 由各自脚本调用，验证带引号的表名、空值参数、精确小数、分页绑定和 READ_COMMITTED。独立会话先改第二行，第一会话更新第一行后对第二行的原值比较影响零行，回滚后只保留并发修改。

| 产品 | 脚本与参数 | 结果 |
| --- | --- | --- |
| H2 2.2.224 | h2_matrix.py 应用JAR | JDBC 内存库和 TCP 控制器。源和目标均可省略或显式指定当前库。显式库名只用作断言，不能重写连接。其他库返回 409，历史查询按库隔离。 |
| KingbaseES V009R001C001B0025 | compatible_matrix.py 应用JAR KINGBASE | 双角色、默认和显式库、LIMIT/OFFSET、跨会话回滚和独立客户端回读通过。 |
| GBase 8c V6 S1.3.0B19 | compatible_matrix.py 应用JAR GBASE_8C | 双角色、默认和显式库、LIMIT/OFFSET、跨会话回滚和独立客户端回读通过。 |

三个产品均按字符串完整返回 9007199254740993.23。三个产品还共用 restricted_reader.py，通过保存连接的登录身份验证普通成员查询、参数绑定、行数上限、拒绝视图及写入、分层撤权和租户迁移。表格审批执行见后续三节点验收。

Kingbase 和 GBase 8c 在 pg-sql-compat 中共用受限查询实现。连接器提供驱动、端口、产品模式验证和普通表条件。使用保存的单节点默认库，拒绝 URL 附加参数和不支持的加密配置。会话确认数据库、登录身份和事务只读状态，查询仅由已校验的投影和等值参数编译，锁定表后复核列类型和 SELECT 权限。测试批次必须同时提供成员读取与原生增删改回读证据。

### WS-38b、38c · 单表结果变更

KingbaseES V009R001C001B0025 和 GBase 8c V6 S1.3.0B19 在隔离单节点运行 compatible_matrix.py。产品分别注册结果来源、计划和执行器。pg-sql-compat 共享驱动来源复核、参数模板和事务回执。仅验证默认库普通持久表、单整数主键、完整投影、整数与 text/varchar 字段。附加索引、默认表达式、触发器及非主键约束等复杂表保留原生 SQL 路径。分布式部署未验收。

两端空结果均可新增并删除。混合增删改后独立客户端回读，重复主键导致整批回滚。NULL 更新为中文后分别变更旧值和增加唯一索引，旧计划均回滚并保留并发写入。申请人自审被拒，另一账号审批后数据仍未写入，发起人执行后才可回读。SELECT 凭据无可用变更路径。此证据不覆盖跨节点恢复、组合键、指标和完整编辑器交互。

### WS-38e、38f · 目录与授权

- DM Database Server 64 V8，驱动 DmJdbcDriver18-8.1.3.140，tests/connection-catalog-dm-native.py。验证只读凭据的字典可见性、精确标识符、分页、不可见外键引用、视图和类型投影。原生查询 LIMIT 1 OFFSET 1 完整返回 9007199254740993。
- GBase8sV8.8_AEE_3.6.3_3X2_1_783c8d，驱动 gbasedbt-jdbc-3.6.3.32，tests/connection-catalog-gbase-native.py 的 --driver-8s 路径。通过 SQLI 登录、目录分页、身份绑定、列授权、受限索引、约束与视图定义。未将目录验证视为表格写入验收。

### WS-38d · Oscar 隔离实库验收

改用 shentongdata/shentongdb。默认标签 251217-825.2-linux64（amd64），也已验证 latest（arm64，清单摘要前缀 d012f717ad51）。先拉取镜像，再运行 python3 tests/fixtures/workspace/oscar_matrix.py <应用JAR> <oscarJDBC16.jar> [镜像]。新版使用 SHENTONG_PASSWORD 随机初始化，旧版 latest 需通过 OSCAR_FIXTURE_INITIAL_PASSWORD 提供镜像初始口令，脚本在容器内更换为随机口令。仅映射回环端口，不复用已有数据卷。

两个版本均通过 SQL 角色保存连接、建表、增删改和回读、默认库及显式 OSRDB 查询、精确小数和 LIMIT/OFFSET 分页。以应用返回值为准，维护服务启动不能代表 SQL 可用。测试容器内存上限设为 5 GiB。

共享验证脚本 JdbcDeliveryProbe.java 通过正式 JdbcSink 写入随机模式。第二笔事务故意在插入后制造重复主键，断言位点保持不变，后续写入和重启后复核剩余行。OSCAR 使用 sys_class 和 sys_constraint 复核触发器与外键。SAP HANA 通过 SYS.TRIGGERS 和 SYS.REFERENTIAL_CONSTRAINTS 进行复核。两个产品仅接受新表投递。

### 2026-12-21 · 字符串条件替换的验证范围

- 连接需同时启用 DATA_V1 和 SCALAR_REPLACE_V1。关闭数据访问会一并撤销替换能力。授权版本变化后，旧页面需要重新加载。只读成员的目录不返回替换预览入口。
- 在 tests/fixtures/workspace/granted_read.py 中，使用隔离 Redis 在租户迁移前后核对目录与 POST query/replacement-preview。仅有申请权限时返回 SUBMIT。额外参数、原值不全与过期授权均拒绝。预览不写入、不保存申请，不回显值。tests/ui/console.test.mjs 验证输入变化后清除结果。
- RedisReviewProbe 通过服务端扩展接口验证真实条件写入，WorkspaceMutationLedgerTest 验证审批状态跨节点持久化。两项分别验收。单机页面交互通过模拟 HTTP 测试，真实 HTTP 和 Redis 使用独立容器联验。集群转发、生产分析库提供者与 UI 仍待验收。

- 单机 POST write-scalar 按连接处理申请、审批、拒绝、撤销、执行与列表。输入只携带操作和预览编号。服务端在执行时复核申请人、审批人、连接授权版本和已保存凭据。列表按 20 项分页，每个账号最多保留 64 个交互计划，进程总上限 512。交互有效期不超过 10 分钟。重启后从加密索引还原已提交的有效申请，已执行计划不能重复派发。
- tests/fixtures/workspace/granted_read.py 在平台和迁移后的默认租户分别验证原值变化、拒绝自审、撤销、重复执行和撤权。平台审计按计划编号核验 EXECUTE_DIRECT_WORKSPACE_WRITE 与 APPLIED，不记录键名和新旧值。集群不回退到单机执行。

### 2026-12-21 · 单机恢复和 WS-36c 实库参考路径

使用同一个应用 JAR 运行 tests/fixtures/workspace 中的下列隔离用例。

- granted_read.py 在平台与默认租户分别于提交后、审批后、审批执行后及直接执行后重启控制器。只有已提交的变更参与恢复，复核账号、租户、连接修订、授权版本和资源句柄。决策从审批记录读取，回执从原执行声明读取。重启不触发自动写入。未取得回执的进行中声明按未知处理。
- pg_grid_matrix.py 加参数 POSTGRESQL，使用 PostgreSQL 17.12 验证独立审批、只读拒绝、索引与触发器变化、混合事务回滚、提交响应丢失和审计。
- clickhouse_async.py 使用无网络的临时 ClickHouse 25.3.14.14 和专用 MergeTree 表。ClickHouseAsyncProbe 仅用于隔离验收。暂停合并后提交单笔异步变更，重新打开声明存储并核对 PENDING。临时改名后证据不可见，状态为 UNKNOWN。恢复表名和合并后同一 mutation_id 变为 APPLIED。核对两行分别为 11 和 20，且只有一个作业。容器及临时卷在结束时删除。
- 测试表仅有一个写入者。生产环境不能通过最新一条 mutation 或排序键推断操作归属。本次不注册生产 ClickHouse 写入提供者。参考实现验收不扩大生产能力。

## WS-41

在隔离单机控制器运行下列脚本，参数为应用 JAR。每个脚本使用临时实例，查询前后比对消费状态。浏览器用例由环境变量 `RIVOMESH_TEST_CHROME` 指定 Chrome。此项覆盖消息目录及指标，不替代 WS-30 全部资源授权、WS-43 正文和变更、WS-49 跨节点验收。

| 产品 | tests/fixtures/workspace 下的验证入口 | 结果与边界 |
| --- | --- | --- |
| Kafka 3.9.2 | kafka.py | 51 分区分页，按已知组 ID 查位点，末端 2、提交 1、差值 1。未提交显示缺失。位点差不等同消息数。 |
| Pulsar 4.0.14 | pulsar.py | 按租户、命名空间、主题查订阅。验证积压 1，消费者 0。单独为统计接口注入 HTTP 403、504、404 后仍保留分区数，恢复后读取真实速率。 |
| Redis Streams 7.4.2 | streams.py、granted_read.py | 单实例 XINFO GROUPS，只读角色需另行开启进度。未投递、待确认从 1、0 变为 0、1，读取后核对最后投递 ID 和 entries-read。无计数时不估算。 |
| NATS JetStream 2.11.8 | jetstream.py | 持久拉取消费者未投递 1，待确认 0。确认连续位点、投递流序号及消费者序号均为 0，不触发消费。 |

`tests/ui/console.test.mjs` 的 message source workspaces 用例覆盖超大整数、过期提示、局部拒绝和超时、零值及两秒内增加三条的 1.50 条/秒速率。Kafka、Redis、JetStream 以相同页面两次采样的计数差计算，间隔 1 至 60 秒。计数回退时等待新样本。Pulsar 使用服务端速率。

## WS-34、WS-35 共享计划和故障验收

SQL 表格和 Redis 条件替换都通过 WorkspaceReviewPolicy.FrozenPlan 校验已预览的类型化内容、过期时间和允许路径，审批人与执行人身份检查共用 WorkspaceReviewPolicy。SQL 在连接检查与参数绑定后再次读取服务端计划并复查授权。Redis 重新生成计划比对目标、原值和新值。产品各自保留类型编码及事务处理。此验收针对共用契约及两个真实产品，不代表全部连接器支持写入。

- WorkspaceMutationPlansTest 和 WorkspaceMutationLedgerTest 共 12 项通过。覆盖参数和授权变化、过期、独立审批、并发唯一派发、回滚、部分成功、已受理、未知、已提交但回读失败，以及 Ratis 三节点切主后只回查不重放。
- 运行 tests/fixtures/workspace 下的 grid-ledger.sh、pg_grid_matrix.py（POSTGRESQL）验证 PostgreSQL 17.12。预览后新建唯一索引、触发器均拒绝写入。提交前断开得到 ROLLED_BACK，提交响应丢失得到 OUTCOME_UNKNOWN。分别核对业务行、持久回执、审计、SQL 详情和重复请求拒绝。
- redis-review.sh、granted_read.py 验证 Redis 7.4.2 条件替换，覆盖预览、审批、申请人执行、直接执行、原值冲突、重启、授权撤回及拒绝重放。前端 workspace-writes.test.mjs 共 22 项通过。

## WS-30

- PostgreSQL 17.12 的 pg_grid_matrix.py 在回环代理收到数据行时暂停转发。对 SOURCE 和 SINK 分别归档再恢复，原修订不变，旧响应均为 403，重新读取成功。对所有连接只读成员撤权后，旧请求和新请求均无结果，历史入口拒绝。默认库历史有记录，其他库读取为空。
- 受限历史使用 v2，按租户、账号身份、连接与查询修订、库选择分桶。旧的混合桶不能证明数据库归属，不回退读取。审计记录保留。旧路由使用经过成员校验的 ReaderAccess，带租户作用域的请求必须匹配。
- TenantMigrationTest.tenantApprovalAndDirectExecutionOnPostgres 在本地临时库 reporting 上验证全连接角色、独立审批、直接执行、审计详情和跨租户查询取消、历史隔离。第二租户不能通过同一资源路径获得访问权。
- WorkspaceTablePagesTest、WorkspaceResultReferencesTest 验证同名对象跨租户拒绝、字段投影、脱敏、行句柄和版本隔离。ConnectionQueryTest、WorkspaceReaderRolesTest 验证受限查询的列规则与旧授权。grid-ledger.sh 验证跨库写入和改绑。以现有连接授权和数据库权限为上限，不增加对象授权。
- tests/ui/console.test.mjs 的 north、south 同名 reports 用例覆盖迟到响应和历史切换。结合 SQL 编辑器、写入测试共 492 项通过。WS-36 再次通过 workspace-extension-install.py 插件装卸、ClickHouse 异步、Redis 和 PostgreSQL 参考路径。生产分析库写入仍按 WS-39 逐项验收。

### 2026-12-21 · WS-39a / WS-45

- WS-39a · ClickHouse 25.3.14.14 隔离实例，见 tests/fixtures/workspace/clickhouse_async.py 和 ClickHouseAsyncProbe.java。按 mutation ID 取消指定任务，保留并完成无关任务。单分区替换保留另一分区，Atomic 库交换整表后核对 UUID 及内容并交换回原表。生产写入口未开启，其余引擎和授权闭环待验收。
- WS-45b · CSV 可选插件，UTF-8 表头、字节数、SHA-256、分页和有界预览。替换临时样本后旧版本请求被拒绝，恢复旧文件后再次通过。CSV 字段为文本，不推断业务类型。
- WS-45c · Parquet 通过 DuckDB JDBC 读取顶层字段及嵌套 STRUCT 和列表类型、行组数、文件大小和 SHA-256。验证多行组、有界预览、文件暂时移走后恢复原版本。行组不视为业务分区。
- 两类文件均测试越界路径、符号链接和多语句拒绝。使用 JDK 21 执行 sh tests/fixtures/workspace/mounted-files.sh 应用包路径。只读路由见 tests/ui/console.test.mjs。尚未完成业务分区浏览和发布中断后的原子性验收。工作区没有覆盖文件的入口。

### 2026-12-21 · WS-45、WS-47、WS-51 验收

**WS-45** · 补齐上节遗留的分区与发布验证。挂载目录采用显式文件名约定 `数据集__part_分区`，只在连接目录的可见文件中分组，按成员名分页，不递归，不推测 Hive 目录。CSV 和 Parquet 均在 JDK 21 临时挂载中验证同组两页、其他组隔离、文件版本及旧内容。tests/fixtures/workspace/InterruptedPublication.java 在独立 JVM 使用两种发布器的实际硬链接操作，校验暂存版本后发布，在写回执前退出。父进程检查文件身份与摘要、拒绝冲突版本并复查源文件。仅支持不可覆盖的新文件发布。没有在工作区增加写文件权限。此测试覆盖本机文件系统，未模拟 NFS 故障或完整同步任务重启。

**WS-47** · 消息目录含指标的首屏可主动观察。复用原资源授权接口，每 10 秒单次拉取，8 秒超时，限制 50 项、每项 32 个原始字段。关闭、离线、隐藏、切换或返回错误后清理观察。样本按时间与资源去重，缺失、过期和部分页显式提示。无持久消费身份。可选观察 SPI 的租约绑定租户、用户、连接修订、授权版本、执行节点、资源、过滤器和时间窗。每批前后校验权限，单批并发为一，最多 500 个点、128 个序列、256 KiB、每点 16 个标签，租约上限 5 分钟，最近 1024 个事件 ID 去重。停止只关闭读取器，远端取消是独立操作，默认不支持。消息目录复用现有 HTTP 接口，无需创建服务端长连接。观察 SPI 的游标仅供服务端内部使用。

**WS-51** · 五个隔离模式共享 WorkspaceExtensions 的 observe.read 注册、授权判定和 ObservationLease。SERIES 验证左闭右开与迟到点。PAGE 验证分页及限流。RECORD 验证白名单和版本冲突。POINT 验证质量、受理、确认和未知回执。EVENTS 验证脱敏、重连、去重和缺口。各模式覆盖超预算、撤权、换租户及执行节点、超时回收和独立取消。五种视图共用纯文本渲染。测试服务无真实凭据，未将 69 个候选标为可用，未开放设备命令。

复现使用 JDK 21，在仓库根目录运行以下命令，将应用包路径替换为实际路径。

```sh
sh tests/fixtures/workspace/mounted-files.sh "$APP_JAR"
sh tests/fixtures/workspace/observation.sh "$APP_JAR"
node --test --test-name-pattern='mounted-file|Redis CLI shortcuts' tests/ui/console.test.mjs
```

### 2026-12-21 · WS-32、WS-33 和 WS-46

**WS-32** · tests/fixtures/workspace/mysql.py 在 MySQL 8.4 实例与专用三投票节点中验证审批后结构变化。由 A 提交、B 审批、C 请求执行。分别新增唯一索引和 INSERT 触发器，旧计划均回滚。A 回查回执与独立 SQL 读取原表一致。执行节点离线期间没有写入，恢复后中断返回通道，回查只出现一次提交。pg-origin.sh 验证复合键、生成列、timestamptz 等拒绝路径。pg_grid_matrix.py 验证 PostgreSQL 与 openGauss 上预览后索引、触发器变化。上文的独立 GaussDB 测试表和离线驱动证据覆盖 HASH 分布键、原值和类型。WS-11 的真实 GaussDB CN 断连仍待专用环境，控制器停机不充当 CN 断连证据。

**WS-33** · 复用上文五库验收矩阵。此次重新运行 MySQL、PostgreSQL 17.12、openGauss 7.0.0-RC3 以及 gauss-grid-offline.sh。SQL Server 沿用已有 2025 Developer 验收记录。PostgreSQL 同时验证了归档、恢复、撤权与提交回执丢失。只读身份和独立审批的验收范围保持不变。

**WS-46** · 在每个执行节点上，ConsoleServer 对原生 SQL、受限查询、查询目录、消息读取和挂载文件预览使用相同的租户及连接配额。单租户 4 并发，单连接 2 并发，平台访问独立计数，既有租户配额和产品更低限额仍生效。取消接口不排队。TenantInFlight 的许可随查询线程转移，关闭后回收。分页快照每连接最多 8 份、200 万权重，每租户最多 16 份、300 万权重，节点上限 32 份、400 万权重，120 秒过期。权重按每格 16 加文本长度估计。继续执行各通道的读取上限、超时与返回体限制，例如原生 JDBC 单条 10 秒、最多 200 行及 12 万文本预算。读取预算限制工作区读取的数据量，不控制服务端查询计划扫描的物理页数。连接与租户阈值按节点执行。

- ReadPressureProbe.java 使用 500 个超额请求验证配额回收、另一租户不受同名连接影响、分页淘汰与跨租户拒绝。JDK 21 用 javac -proc:none -cp "$APP_JAR" -d "$OUT" tests/fixtures/workspace/ReadPressureProbe.java 编译，以 java -ea -cp "$OUT:$APP_JAR" io.github.rivomesh.platform.ReadPressureProbe 执行。
- mysql.py 实测数据库会话 0 → 2 → 0，8 个超额查询在 49 ms 内被拒绝。取消两个运行中查询后可再次执行。
- pg_grid_matrix.py POSTGRESQL 使用临时实例中的两个独立逻辑槽。空闲槽 confirmed_flush_lsn 不变。活跃槽由同一个 pg_recvlogical 进程持续消费，压力前、压力中及取消后检查点行送达耗时分别为 116、118、111 ms，含容器调用和轮询。该数值是本次隔离样本，不是业务任务延迟承诺。
- 保留管理表查询。表格草稿和 SQL 确认提示传播、覆盖和断点风险。仅关联当前用户已加载的运行中任务，按连接匹配并提示核对表路由，未加载任务不作安全推断。

## WS-49 · 2026-12-21 三节点升级与回退证据

本机隔离测试使用两个开发制品。基线 SHA-256 为 `f4628a52c9cbd6399bd48af3f717fe0be19b264cbadab7994f16e3381dd42890`，候选为 `a1c51d6001e08e82ba4e4aa173bfa937748b305be97fc69fda68f3ca4384985b`。以下命令在仓库根目录执行。BASE、CANDIDATE、CSV 指向各自的 JAR 绝对路径。设置 JAVA_HOME，使用隔离容器与临时目录。

```sh
WS_UPGRADE_BASE="$BASE" python3 tests/fixtures/workspace/mysql.py "$CANDIDATE"
python3 tests/fixtures/workspace/tenant_voters.py "$CANDIDATE" "$CSV"
python3 tests/ratis-worker-recovery.py --workspace-baseline "$BASE" --artifact "$CANDIDATE" --runtime-memory 3g --runtime-processors 2
```

- MySQL 单机和三节点均验证权限与真实落库。依次升级 c、a、b，恢复停机备份后从基线重启，再次升级。未执行的审批保持原内容，执行节点离线时不提交，响应中断后按回执查询。审批审计仅有权主体可见。撤权后相同 Cookie 和账号令牌均无法再获取连接。
- 三投票节点显式服务 north 与 default。north 成员在 a 登录，同一 Cookie 依次读取三个节点的 north 连接目录，访问 default 被拒绝。另一组只在 a、b 装 CSV，分别验证 a 缺少挂载、c 缺少插件和 b 成功返回一行。缺少插件不切换到其他节点执行。
- MySQL 8.4.13 到 PostgreSQL 17.12 实际全量和增量后保存目标确认位置。依次升级 c、b、a，再逐个回退。每次重启后校验已有行、generation、stream_seq。每轮新插入一笔均验证 epoch 增加、generation 不变、stream_seq 增量为 1。此测试不覆盖应用升级后写入不兼容格式再直接降级。

## WS-50 · 单批次证据核对

`WorkspaceInventory --details` 的标准输出保存到 inventory.txt。对照 product-baseline.md 的 46 个 ID，按十类动作导出 CSV。未提供的证据一律显示为 UNVERIFIED。只有部署形态、版本和制品均对应的记录才适用于本批次。非适用项须填写 reason 并人工复核。CANDIDATE 指本批次清单对应制品，校验其 SHA-256，拒绝混用其他制品的证据。该清单不能代替功能验收。

```sh
python3 tests/fixtures/workspace/acceptance_gate.py inventory.txt --artifact "$CANDIDATE" --evidence docs/sdd/021-interactive-workspace/verification-20261221.csv > matrix.csv
```

12 月 21 日的增量开发测试包包含控制台资源和已编译的工作区适配器。Redis、MongoDB、HBase、RabbitMQ 和 PostgreSQL 使用该包复测。该包没有作为发布镜像推送。EMQX 缺入口、WS-11 缺专用库实测及未验收动作会阻止本批次通过。出现升级异常时停止变更提交，确认未知回执，保留现场卷，恢复同一停机时点备份与对应旧包，再核对审批及目标断点。

### WS-40e · Redis 7.4.2

Redis 键值连接统一使用 DATA_V1。租户管理员可在键详情选择「开放工作区」，核对受影响成员后确认。授权和执行命令分开确认，刷新目录后仍需手动生成变更草稿。已启用该授权的旧连接自动覆盖所有支持的键类型、逻辑库、指标和脱敏慢日志。已关闭、归档、修订失效的连接保持原限制。保留旧操作标识用于解析历史授权、区分变更计划和核对回执。申请、审批和直接执行仍按连接角色控制。其他逻辑库只读。Stream 通过 XRANGE 按消息 ID 分页读取字段，不创建消费组或提交位点。消息连接的消费组授权独立。

选择连接自动扫描首页，切换逻辑库后清空旧详情并重新扫描。按类型筛选时对单页键批量执行 TYPE，兼容不支持 SCAN TYPE 的服务。点击键名或输入完整键名打开详情，授权后可从右侧进入键管理。字符串或集合结果双击载入完整文本。二进制字符串可用 HEX 查看。列表删除仅接受唯一值，最后一个集合成员通过删除键处理。生命周期操作和列表更新依赖 Redis 的 MEMORY USAGE、DUMP、PEXPIRETIME 和 Lua，快照上限 256 KiB。跨槽重命名、目标已存在、快照过期或不匹配时不得覆盖。取消读取仅中断浏览器等待，服务端仍受原查询预算限制。

集群每次只扫描一个主节点的一页，保留非终止空页游标。控制器环境变量 RIVOMESH_REDIS_SCAN_NODES 可声明允许共用凭据的一组地址，例如 `redis://node-a:6379/0,redis://node-b:6379/0,redis://node-c:6379/0`。多组用分号分隔。组中须包含规范化后的入口和与 CLUSTER NODES 公告一致的同协议地址。只配置互信节点，所有执行节点保持一致。缺少授权或无法读取拓扑时结果可能不完整。刷新重新扫描。指标仅代表入口实例。隔离验证命令为 `python3 tests/fixtures/workspace/redis_cluster_scan.py <jar>`。

### WS-40e · 分析与批量变更

- 内存分析复用单键元数据，最多检查当前可见的前 20 个键。按字节降序显示，仅统计有读数的键。切换逻辑库或重新扫描时清空分析结果。
- 慢查询随连接授权开放。当前节点最多取最近 20 条，返回序号、时间、允许展示的命令名称和微秒耗时。其他命令归为 OTHER，不返回原始参数、键名、客户端地址和名称。不重置服务端日志。
- 批量管理仅限默认库，沿用连接变更权限。最多 20 个显式选中的键，可设置过期时间、移除过期时间或删除。按键生成独立条件计划。预览失败时整组选项不开放，全部预览成功后只提供所有计划共同允许的申请或直接执行路径。
- 变更申请与审批按连接列出当前有效申请，每页最多 20 项。核对申请人、键名、命令、变更内容与到期时间，可单项处理，或选中同一阶段的多项。申请人可撤回待审申请。独立审批人批准或拒绝，批准后须申请人在到期前另行执行。审批权限本身不授予目录读取权限。执行时重新验证连接修订、授权、参与者和键快照。
- 每项有独立回执。顺序处理时遇到失败或未知状态停止，已成功项不回滚。刷新列表核对实际结果，不自动重试。客户端中止不代表已发出的请求被取消。单机使用本地变更记录。启用托管授权及工作区写路由的 Ratis 集群通过加密控制存储共享预览、审批和执行记录。预览有效期十分钟，每个申请人最多 64 个有效计划，集群最多 512 个。审批不触发写入，原申请人执行时重新验证申请人、审批人、节点权限、连接修订和授权版本。多个节点竞争同一执行声明时仅允许一个派发。缺少多数派时不能取得新声明。

### 2026-12-22 复验与使用说明

JetStream 在流目录展开后可以填入当前位置查询。分区固定为 0，位置是流序号，0 从最早保留的消息开始，最多 25 条。读取使用管理接口，需具备流信息和消息查询权限。跳过已删除的序号，止于首次读取的末尾序号。只返回序号、时间、字节数及分区。此操作不创建订阅、不确认消息。可见范围沿用连接的工作区授权。

AGE 执行单跳关系示例后切换到关系视图。选择边类型过滤，再选择终点即可查看当前结果中的最短有向路径。切换中心或筛选不访问数据库，节点 ID 保留原始字符串。

发布复验使用 JDK 21、Python 3.11 以上和本机已有的测试镜像。在仓库根目录运行以下命令，输出目录必须不存在。可通过环境变量 RIVOMESH_DM_DRIVER 指定达梦 JDBC JAR，未指定时跳过 DM 用例。

```sh
python3 tests/fixtures/workspace/release_check.py <应用JAR路径> <新证据目录> [--greenplum]
```

inventory.txt 包含临时加载 CSV 示例扩展后的 46 种产品。evidence.csv 只记录本批测试覆盖的动作，results.csv 展开全部动作，门禁缺证据或前置任务未完成均返回非零。不要将其他构建的证据合并进本批。ClickHouse 的原生 SQL 用例与异步恢复测试分开记录。前者通过工作区接口回读，后者保留为模拟。

Redis Streams 使用 XRANGE，分区为 0，位置为完整消息 ID，从 0-0 开始。每条记录的字节数为所有字段名及值的原始字节数之和，包含重复字段，不含协议头。仅返回元数据，不执行 XREADGROUP 或 XACK。

传入 --greenplum 时额外使用 andruche/greenplum:6 本地镜像运行两个数据分段。2026-12-22 制品 c0c8f19d0d96e8371d992a3366ee1786bf875e231e77684f749fa5910c92d145 的十产品批次与同制品 Greenplum 单测记录合并后，14 项读取、14 项写入、1 项模拟、431 项本批未验证。未验证的格子包括尚未分类的不适用操作。全量发布仍阻断。

### WS-43b · Redis Streams 发布验收（2026-12-22）

从源连接的流节点填入名称，或展开「发布消息」。每次向已有流追加一个 UTF-8 文本字段，字段名默认为 message，正文上限为 6000 字节。预览展示目标、字段、正文和命令，修改输入后需要重新预览。审批人可以查看申请正文。连接范围内已有 WORKSPACE_WRITE_SUBMIT 或 WORKSPACE_WRITE_DIRECT 的账号分别可申请或直接执行，无须另开开关。申请人不能自审，审批后由申请人执行。只读账号不能发布。

需要 Redis 7 及相应脚本和流命令权限。预览用 EVAL_RO 读取流尾，执行用 EVAL 原子核对类型和最后生成的 ID，再用 XADD NOMKSTREAM 追加并保存消息 ID。流尾已变时需重新预览。删除重建后沿用相同流尾的情况无法可靠识别。结果未知时先核对流记录，不自动重发。此入口未提供消费位点调整或消息正文浏览。

隔离测试见 tests/fixtures/workspace/stream_publish.py 和 tests/workspace-stream-browser.py。前者覆盖权限、独立审批、取消、流尾冲突及重启后的重复执行，后者在 Chrome 中操作租户控制台并从 Redis 独立回读。

### WS-50 · 同制品复验（2026-12-22）

制品 0d778de7991028f5e102007d82b8d4dc9fe478d0b4d7e86dc2a6ed57a84a1298 使用 release_check.py 和 --greenplum 复验。H2、Kingbase、GBase 8c、Apache AGE、Redis Streams、NATS JetStream、Kafka、RabbitMQ、ClickHouse、DM、Greenplum 的本批用例通过。results.csv 的 460 个动作格中，实测读取 15、写入 20、模拟 1、本批未验证 424。模拟不计入实测。WS-11、37、38、39、42、43、44 仍有未完成项，发布检查返回 1。离线 GaussDB 事务模拟、普通 MySQL 身份拒绝以及 IBM MQ SDK 加载检查均不替代目标实例验收。

### WS-37、42、43、44、50 · 分批扩展复验

沿用 0d778de7 制品，按产品替换旧 AGE 记录后合并 18 种产品。本次增加 19 个有实测依据的动作格，累计 26 个读取类、28 个写入类、1 个模拟及 405 个本批未验证。发布检查仍返回 1。动作格包含预览和审批等流程步骤，不能据此推算业务写入次数。

- MariaDB 11.4、Percona Server 8.4 验证撤销唯一授权后目录与查询均被拒绝，再授权后可读。独立审批、申请人执行、混合操作和回滚均通过。两者不作为 PolarDB 证明。
- Pulsar 4.0.14 验证位置读取和统计，订阅、消费者数及积压保持不变。EMQX 5.8.8 验证订阅关系和指标。Classic 5.19.12、Artemis 2.57.0 和 RocketMQ 5.5.0 验证目录与详情、连接权限及旧版本拒绝。这些结果不证明消息发布或位点变更。
- PostgreSQL 16 + AGE 1.6.0 在同库运行图顶点增删改和关系表跨角色回读，覆盖高精度数、空值、过期条件删除，回查原图仍有两个 Person 和一条 Knows。未覆盖集群。
- acceptance_gate.py 支持重复传入 --evidence。各批须使用相同制品且产品与动作组合不能重复。重测产品时先移除其旧记录，保留原始报告。合并时复用同一份 inventory.txt，按制品 SHA-256 核对。

### WS-43b · NATS JetStream 文本发布

在源连接打开「发布消息」，填入已有流名、配置中明确列出的完整主题和最多 6000 字节的 UTF-8 正文。主题按点分段，仅接受字母、数字、下划线和短横线。通配订阅匹配到的主题、系统主题及关闭发布确认的流不可用。发布会触发实际订阅者，审批人可见正文。沿用连接级申请、审批和直接执行权限，无新增开关。已有写入授权的账号升级后即可使用。

TextStreamPublication 共用资源标识、文本校验、计划及绑定检查。Redis Streams 仍使用字段名，JetStream 由适配器声明主题输入。JetStream 预览记录创建时间和流尾，发送前复查，发送时附带期望流、期望尾序号和计划消息 ID。收到与流匹配、序号递增且非重复的确认后登记成功。重建时间检查与发送分两步完成，无法排除两步之间发生同名同序号重建。确认不明时需独立核对，不自动重发。此功能不修改消费位点。

隔离实例 nats:2.11.8-alpine 的 jetstream.py 使用独立协议连接核对正文、流序号和既有消费者投递、确认位置。覆盖独立审批、直接执行、重复请求、流尾冲突、空流首发、同名重建和未绑定主题拒绝。

制品 403971ab 在 18 种产品上复验，27 个读取类、32 个写入类、1 个模拟、400 个本批未验证。JetStream 相比上一批新增预览、申请、审批、直执及回读证据。控制台 464 项测试通过。发布检查仍返回 1，模拟及未验证合计 401 项。该结果不代表所有产品均具备或需要全部动作。

### WS-44d · Apache AGE 1.6.0 / PostgreSQL 16

制品 67764242 在隔离 AGE 容器、单机控制台和三个 Ratis 投票节点复验。运行 python3 tests/fixtures/workspace/age_graph.py 应用包路径 --cluster。三节点均使用同一个隔离数据库，覆盖控制节点重启，不代表数据库高可用切换。

- 连接级 WORKSPACE_READ 可读取已保存账号有权访问且通过 PG 关系检查的业务表和字段。升级后该权限涵盖 AGE 连接的普通关系表。限定 PostgreSQL 16，排除 ag_catalog 及已登记图的整个模式。测试在图模式中另建同结构普通表并确认拒绝访问。参数查询、排序、行数预算、撤权、管理员接口隔离均通过。该入口不执行自由 Cypher。
- 管理员原生 SQL 示例增加图标签统计。显示总字节数、pg_class.reltuples 估算值、顺序及索引扫描次数和最近分析时间。未知估算行数显示为空。未暴露内部图。图实体的查询结果不生成普通行编辑引用。
- 三节点验证只读成员参数查询、管理端跨节点写入及回读、重启后恢复、测试行清理。PostgreSQL 17 的查询、配置及审计测试共 42 项通过。

#### 2026-12-22 关系表与图的联合验收

在 PostgreSQL 16 + Apache AGE 1.6.0 隔离容器运行 `age_graph.py <jar> --cluster`。制品 5884c028 的两组三节点和单机测试均通过。另用 `search.py`、`vector.py` 复验 OpenSearch 与 Qdrant。以下记录区分产品实测和通用控制台测试。

| 范围 | 验证及边界 |
| --- | --- |
| 连接及目录 | 源和目标、默认和指定库、空表。控制台示例返回字段、注释、约束与索引定义、视图定义及分区边界，每次至多 100 行。图模式整体排除，图标签走独立目录。完整建表脚本可用 pg_dump --schema-only 获取。 |
| 成员查询 | 普通登录账号按连接授权、绑定参数、排序、行数上限、拒绝写入及撤权。需要读取 ag_catalog.ag_graph 才能核实模式，普通表查询无需主动加载扩展。 |
| 编辑器 | PostgreSQL 方言和补全由产品声明。估算计划未产生 actual time，拒绝 DML。控制台共用语句切分、格式化、历史和收藏。Cypher 由具备扩展加载条件的原生 SQL 账号使用。 |
| 结果表 | 空表新增、双击编辑、混合增删改、预览后并发更新和同名表重建。只开放可核实的普通堆表、单整数主键及支持的整数和文本列。复合键、仅唯一键、复杂默认值、继承和图实体等不签发表格写入引用。需要复杂操作时使用单独授权的原生 SQL。 |
| 变更 | 直执、独立审批、申请人执行、只读凭据拒绝、跨库复用预览拒绝。审批后增加唯一约束会阻止执行。受控通道不接受自由 SQL 或 DDL。 |
| 执行 | 混合批次失败后整批回滚，另开连接回读。三节点验证请求重放、执行节点重启、回执中断和提交结果。图顶点新增、修改、删除分别回读。 |
| 诊断 | 图和普通表各自提供大小、reltuples 估算及扫描次数。活动会话仅显示持续时间、等待事件及恢复状态，不返回 SQL 正文。同步执行不生成异步作业。 |
| 隔离与恢复 | 平台迁移至租户后重新验证成员及管理接口，三投票节点共用隔离数据库。用例结束销毁容器。跨版本滚动升级、数据库主备切换与全产品发布矩阵未由本用例覆盖，另见 WS-50。 |

制品 f90b72ec 已复跑 AGE 单机和两组三节点，另验产品接口返回 PostgreSQL 方言及函数提示。PostgreSQL TLS、查询与审计回归 42 项通过。

### WS-43b · Kafka 3.9.2 指定分区发布

在隔离 Broker 上运行 `python3 tests/fixtures/workspace/workspace_batch.py <jar> <新目录> --only KAFKA`。制品 85b4ae83 的单机平台及租户路径均通过。两个作用域分别审批执行和直接执行各一次，独立消费者核对分区 1 的四条正文，分区 0 仍为空。取消、重复执行、过期的末尾位点均未增加记录，原消费组不变。

- 复用源连接的认证和 TLS 设置，受连接范围内的申请、审批和直接执行权限约束。一次只允许一个已存在的非内部主题、一个分区和最多 6000 字节 UTF-8 正文。申请人不能自审。
- 预览记录集群、主题 ID、分区和末尾位点，发送前重查。Kafka 没有按期望位点追加的原子保证，复核后仍可能发生并发追加。测试 Broker 关闭了自动建主题。部署时应限制连接账号的建主题权限，避免主题在复核后被删除时触发自动重建。
- 使用幂等生产者和全部同步副本确认，回执保留分区与实际偏移。回执不明确时不由应用自动重发。此项未开放历史重放和消费组位点修改，也不覆盖多节点故障切换。

### WS-38i · H2 TCP 表格验证

使用 H2 2.2.224 运行 h2_matrix.py 并附加 --outbox。连接路径 grid 对应 JDBC 目录 GRID。写入时保留连接路径大小写，使用 IFEXISTS，拒绝切换到 OTHER。普通持久表要求单个 BIGINT 主键，完整投影，字段限 BIGINT 和 VARCHAR。带引号的普通大写名称及工作区自动加的 LIMIT 已覆盖。缺少主键投影、视图、自动编号、复合键和联表查询不发放编辑引用。

复用 JDBC 计划和事务执行组件，H2 提供元数据、双引号、精确旧值比较及类型绑定。序列化事务中复核库路径摘要、表对象编号、建表定义和主键。验证源和目标空表新增、批量增删改与重复键整批回滚、NULL 更新为中文、旧值和新增唯一索引冲突。独立审批后由申请人执行，SELECT 连接无可执行变更。未覆盖同名同构重建后对象编号复用、跨节点故障恢复、指标与完整浏览器交互。

### WS-38i · H2 2.2.224 普通成员查询

制品 1ffb0c286f21，运行 `python3 tests/fixtures/workspace/h2_matrix.py <jar>`。使用隔离 TCP 库，给数据库普通账号 reporter 显式授予一张表和一个视图的 SELECT，平台成员只获指定连接 WORKSPACE_READ。迁移至租户后重新验证。撤销数据库 SELECT 或工作区授权后再次查询均被拒绝。管理员原生 SQL 在独立路径验证精确小数、空值、条件更新和删除回读。

- 连接器仅接受已存在的 H2 TCP 库。按当前用户和 TABLE_PRIVILEGES 发现直接授权的表，管理员凭据可发现符合条件的普通表。未覆盖仅通过角色继承的授权。
- 使用控制台的类型化单表投影和等值参数，绑定条数上限。只识别常规大写存储的标识符及布尔、整数、长整数、变长文本字段。跳过生成列、触发器表、视图与系统模式。控制台不转发普通成员原始 SQL。
- 普通读者不可执行原生 SQL。独立审批成员在变更记录中审批，原申请人执行。受限读者不继承审批或直执权限。

### WS-50 · 按产品复验

`release_check.py <jar> <新输出目录> --only H2_DATABASE KAFKA NATS_JETSTREAM REDIS_STREAMS` 只限制实测脚本的执行范围。完整门禁仍核对 46 个产品全部动作。相同制品的独立批次使用 acceptance_gate.py 多次指定 --evidence 汇总，拒绝重叠动作和不同制品摘要。Kafka 需要同时出现审批执行及独立分区回读的通过标记。仅收到元数据读取成功不能计入发布证据。

制品 1ffb0c286f217830af8483a49f379597bf4db7ea8fd460651ef6bd44d2b2c8ef 分三批执行。第一批 H2、Kafka、NATS JetStream、Redis Streams，第二批 GBase 8c、Kingbase，第三批 ClickHouse 和 Greenplum。三份 evidence.csv 合并后，460 个动作格含 14 个读取、26 个写入类证据、1 个模拟和 419 个本批未验证。ClickHouse 模拟执行器恢复未计为真实恢复。门禁返回 1，发布仍受 WS-11、37、38、39、42、43 阻断。

WS-11 使用 gauss-grid-offline.sh 验证回滚、提交不确定性、预览和快照预算。tests/workspace-fixture-guards.py 另验错误库和不足两 DN 的实例在写入前被拒绝。WS-42e 运行 ibm_directory_check.py 应用包 IBM客户端包，复验 SDK 9.4.4.0 有无两种情形下的目录入口与 HTTP 提示。该脚本不连接队列管理器，不计入实库指标。

### WS-43b · Kafka 已有消费位点调整

制品 e53242991deb39f35f06acb603440a9d160b63c8c4477ba3a115b5381992874a。Kafka 3.9.2 隔离实例运行 kafka.py。平台和租户分别验证独立审批后由申请人回退、直接前移、活跃组、缺失组、无提交的分区、越界、未改变的位点和并发旧预览拒绝。控制器重启后拒绝重复执行，独立 Admin 回读提交位点和操作标记。原浏览组的成员与位点保持不变。

产品声明 GroupOffset 能力，使用 OPERATE 和 STREAM_OFFSET_V1，复用连接范围的工作区授权。保持位点为十进制文本，避免前端浮点取整。预览和执行前验证集群、主题 ID、分区、组状态、提交值、元数据和日志保留范围。一次提交一个分区。Broker 确认后回读失败与提交结果未知分开记录。现有提交元数据会被本次计划标识替换。检查和提交之间没有原子比较保证，需在停组期间排他执行。应用不自动重派不确定请求。通用计划及回执层 12 项测试覆盖回执中断和主节点失效，不代表对真实 Broker 注入了故障。

### WS-11、WS-37e · 专用环境证据

gauss_cn_fault.py 与 polardb_matrix.py 支持 --evidence-dir 指向一个新目录。仅在原有专用环境参数、实库检查、清理和制品一致性验证全部成功后生成产品报告与 evidence.csv。独立测试不记录口令或连接地址。仅凭脚本存在或保护测试通过不计入实库验收。

### WS-43b · Pulsar 持久主题发布

发布能力从产品的 Publication 声明发现，独立判断消费组位点操作。Pulsar 复用源端的服务地址、Admin 地址、认证、监听器和 CA 配置。连接必须启用源端角色，继续按连接验证申请、审批和直接执行权限。未授予位点变更权限。

预览使用完整持久主题名、分区数量、物理分区、集群和末尾 ledger/entry 生成指纹。执行前重新读取。无可验证账本、无法列举主题、分区不存在或末尾变化时不能按原计划发布。预检与发送之间存在并发窗口，生产环境应关闭自动建主题并限制建主题权限。Broker 确认后按消息 ID 回读原始字节，核对失败记为 COMMITTED_READBACK_FAILED。无确认时由执行记录保留未知结果，禁止自动重发。

隔离测试 pulsar.py 在关闭自动建主题的 Pulsar 4.0.14 上验证非分区主题及双分区主题。平台和租户各成功审批发布及直执一次，目标分区积压从 1 增至 5，另一分区仍为 1。原始浏览订阅无消费者，积压保持 1。

### WS-38、WS-39、WS-50 · 同制品复验

制品 ed3e5b48f6d7fc6cb899fd6ffbabfe1d24a5ab220ec55a73ee6f80c3a2062ced 运行 release_check.py --only H2_DATABASE CLICKHOUSE GBASE_8C KINGBASE。四个产品的查询、直执、回读均通过，ClickHouse 模拟恢复单列，不计入实库通过数。

同一制品另两批运行 PULSAR、KAFKA 及 MARIADB、PERCONA_SERVER、RABBITMQ、EMQX、ACTIVEMQ_CLASSIC、ACTIVEMQ_ARTEMIS、ROCKETMQ。Pulsar 按 ID 抽样另验证 5999、6000、6001 字节、元数据隐藏正文及回读期间撤权。三份 evidence.csv 由 acceptance_gate.py 重复传入 --evidence 合并，13 个产品共 48 项实测，未覆盖项继续保留。浏览器模拟控制台用例 467 项通过。

### WS-42e · IBM MQ 实例验收

IBM MQ Developer 9.4.5.1-r1（linux/amd64，镜像摘要 sha256:28cd7e9dc413eced83b21e02cd3683966f19ef22867bbc7ca8c1ed19d062f986），allclient 9.4.4.0。经用户确认许可后运行 tests/ibm-mq-jms-native.py --workspace-jar。独立临时队列管理器的 DEV.QUEUE.1 在生产后、同卷重启后、消费后的连续查询深度为 1、1、0。核对最大深度、输入输出句柄、无授权访问拒绝、错误口令和 TLS 对端拒绝。未对其他容器执行清理。工作区只执行指定队列的 MQINQ，不创建消费者。

### WS-43 · 按次脱敏抽样

Kafka、Pulsar、NATS JetStream、Redis Streams 共用按位点表单。未选择抽样时仍然仅返回四列元数据。显式选择后，请求顶层增加 sample=MASKED。服务端按连接复核读取权限，每次最多 25 条，每条最多 6000 字节。仅保留结构分隔符，其余连续字符替换成圆点，最多显示 256 个结构字符及省略号。二进制、空值分别标记。Redis Streams 按原顺序拼接字段和值的字节片段，不构造会丢失重复字段的映射。不得通过此接口索取未脱敏正文、消息键或头。

四种产品在现有目标上分别验证受控发布。重放与跳过仅对声明 GroupOffset 的 Kafka 停用消费组开放，其他产品不提供位点写入口。执行时复核原位点和范围，未知结果不自动重发。

### WS-11 · 本机单节点模拟

运行 `python3 tests/fixtures/workspace/gauss_local_fault.py <jar> tokenhub-dev-gaussdb:9508a5d903f5`。脚本仅向本次创建的回环端口和临时卷写入，使用 B 兼容库。测试进程借用 GaussGridProbe 模拟分布式拓扑和表目录，应用包中的 GaussDbGridWriter 不变。每次用独立连接核对三行增改删的最终状态。并发写者先修改原值时，前一条插入也回滚。代理分别丢弃 INSERT 和 COMMIT 的完成响应，验证丢弃次数、回执和实际行。未连接共享 CN，不产生真实分布式验收证据。

### WS-37 · PolarDB 开发验收与发布边界

按用户确认，开发验收使用 tests/fixtures/workspace/polardb_sim.py 和 --cluster 两次运行。临时制品仅替换内核版本标识变量，MySQL 8.0.46 单机实测受限查询、撤权、分人审批执行、空表新增、混合编辑、回滚、重建冲突与凭据轮换，三控制节点验证重放、执行节点重启及回执中断。正式制品通过 tests/workspace-polardb-identity.py 拒绝普通 MySQL。模拟不产生云端证据。WS-50 仍需专用主库运行 polardb_matrix.py 并验证实际主备切换、GTID 追平与目标回执恢复。

MariaDB 11.4.13、OceanBase CE 4.4.2.1 MySQL、TiDB 8.5.4 UniStore 各自运行同名脚本加 --outbox，验证全量、一事务多操作、断点续读、缺口停止。协议见部署手册。

### WS-38 · 同步路径与验收范围

测试使用本地隔离实例和随机回环端口。tests/fixtures/workspace/relational_modes.py 解析正式制品中的任务并核对配置可用性。九种源配 PostgreSQL，全量与全量加增量各一次。九种目标配 MySQL，全量与全量加增量各一次。目标端仍受产品的原有配对、布局、外部日志和事务约束限制。配置通过不等于完成实际投递。

| 产品 | 源端与验证 | 目标端与限制 |
|---|---|---|
| KINGBASE、GBASE_8C | compatible_matrix.py 加 --outbox。实测原生 JDBC 全量、增删改、续读、缺口停止 | 实库通过快照、增删改、重放、整笔回滚和重启位点复核 |
| DM | connection-workspace-dm-native.py 加 --outbox。DM8 实测同上 | 实库通过快照、增删改、重放、整笔回滚和重启位点复核 |
| GBASE_8S | connection-catalog-gbase-native.py 加 --outbox。8.8 实测同上，复核原生主键和变更表属主 | 单个带日志的 rm_delivery 库实测快照、增删改、重放、整笔回滚和重启位点复核 |
| H2_DATABASE | h2_matrix.py 加 --outbox。2.2.224 实测同上 | 实库通过快照、增删改、重放、整笔回滚和重启位点复核 |
| IBM_DB2 | Db2 LUW 的事务变更表路径已接入，配置验证通过，11.5.9.0 在 ARM64 模拟环境启动报 SQL1042C，实库增量待验 | 原有目标，配置验证通过 |
| SAP_HANA | HXE 2.00.089.06.1792503220 与 ngdbc 2.25.9 实库通过行存、列存 SQL 增删改查及精确小数分页，全量到 PostgreSQL 17.12、事务变更表增删改、重启及缺口拒绝 | 同一租户随机新模式中实测全量、增量、重放、回滚及重启回执。见 hana_matrix.py。单租户证据不覆盖分布式或工作区审批。 |
| OSCAR | 两个架构实测 SQL、主键快照、事务变更表、断点续读和缺口停止，见 WS-38d | 两个架构实测快照、重复投递、回滚、更新、删除和重启回执 |
| ORACLE | 保留既有 Flashback、LogMiner | 保留既有 Oracle 目标，双向配置验证通过，未重测实库 |

复验时，compatible_matrix.py、connection-workspace-dm-native.py、connection-catalog-gbase-native.py、h2_matrix.py 加 --outbox 后分别启动源端和目标端探针。目标探针通过正式 JdbcSink 接口投递构造的快照分片和 MySQL InnoDB 事务。这些独立目标测试使用构造数据。GBase 8s 的 rm_catalog 中故意存在结构不兼容的 rm_sink_job，不能用它承接投递。测试单独创建带日志的 rm_delivery 库，回执与业务表必须在同一库内。测试字符串长度为 40，其余产品为 80。

#### 跨产品投递复验

本机准备 postgres:17.12 镜像后，用 relational_roundtrip.py 包装原有源端测试命令。例如运行 H2 时使用以下命令。

```sh
python3 tests/fixtures/workspace/relational_roundtrip.py python3 tests/fixtures/workspace/h2_matrix.py runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --outbox
```

KINGBASE、GBASE_8C、OSCAR（AMD64）、DM、GBASE_8S 和 H2_DATABASE 均已通过本项验证。GBase 8s 在纯全量和增量模式下均使用原生主键目录校正主键列的可空性，保持目标结构校验不变。

包装器创建随机回环端口的临时 PostgreSQL，在子进程退出后销毁。未生成目标表时，即使内层命令成功也判失败。OutboxProbe 将实际源表结构、快照行和事务直接传给 JdbcSink。先核对快照，再在目标注入第二行主键冲突。检查第一行更新已回滚、位点仍为 0，移除冲突后重复投递并核对位点 1。重新打开源端和目标端，在新的租约下恢复表结构，投递删除并核对剩余行和位点 2。故障切换预检读取待恢复的首笔事务，后续缺口由流读取时逐笔检查。此用例未经过调度器和持久化日志，也未测吞吐。

事务变更表的生产约束见中英文部署手册。以上同步证据和普通成员受限读取、表格写入、审批及恢复分别验收。

### 七种连接器的同步边界

工作区的 SQL、键值编辑权限与同步方向独立。任务向导从源端声明读取 changeProtocol，后端按协议校验范围，任务身份包含协议。无协议的快照产品继续拒绝增量。OrderedChangeReader 只负责轮询、停止和异常传播，产品适配器负责位点、镜像和连续性校验。

| 产品 | 源端全量 | 源端增量 | 目标端 | 实测边界 |
|---|---|---|---|---|
| Percona Server for MySQL | InnoDB | GTID、ROW、FULL | JDBC 全量及增量 | 8.4.13-13 |
| PolarDB MySQL | InnoDB | GTID、ROW、FULL | 主节点全量及增量 | 8.0 本机兼容模拟，发布前验云端 |
| OceanBase MySQL、TiDB | JDBC | 单表事务变更表 | JDBC 全量及增量 | CE 4.4.2.1、8.5.4 UniStore |
| Greenplum、Apache Cloudberry | JDBC | 单表事务变更表 | JDBC 全量及增量 | Greenplum 6.25.3 增量已测，Cloudberry 增量待验 |
| Apache HBase | Stargate 停写快照 | 单 Region WAL 插件或单表应用事件 | PostgreSQL 全量、按主键版本增量 | 2.1.3 单版本无 TTL，缺失事件停止，目标使用专用表 |

事务变更表和 HBase 应用事件由业务方维护。HBase 另提供独立的 OrderedWalEndpoint 插件，经 serial peer 生成相同格式的事件。未写 WAL 的操作无法发现。HBase 目标在完成前逐行校验分片摘要、行数和模式。测试入口为 tests/fixtures/workspace 下的 sync_profiles.py、relational_modes.py、relational_roundtrip.py 和 hbase_workspace.py。配置通过不替代原生验收。

### 2026-12-22 · WS-38、WS-39、WS-50 隔离验收

服务端制品 SHA-256 为 `ce590ef5e7e0ae2f63e1a0891b3d6d7ffcdca1d6af7f78c7eb2b47004d57a97d`。配置 RIVOMESH_OSCAR_DRIVER 和 RIVOMESH_DM_DRIVER 指向本机驱动后，运行 tests/fixtures/workspace/release_check.py 应用JAR 新目录 --only H2_DATABASE KINGBASE GBASE_8C DM CLICKHOUSE OSCAR --greenplum。

| 实例 | 工作区实测动作 | 边界 |
| --- | --- | --- |
| H2 2.2.224、Kingbase V009R001C001B0025、GBase 8c V6 S1.3.0B19 | 各 6 项，查询、预览、申请、审批、直执、回读 | 只读拒写、独立审批、发起人执行、空表操作、旧行与索引变化均需通过 |
| Oscar 251217-825.2、达梦 20250924、Greenplum 6.25.3、ClickHouse 25.3 | 各 3 项，查询、直执、回读 | Oscar 和双分段 Greenplum 另测双会话分页和冲突回滚。ClickHouse 取消和恢复使用测试执行器，计入模拟 |

运行 tests/workspace-release-audit.py 应用JAR 证据目录，可附加同制品、同清单且动作不重复的批次。逐项核对本地 JSON 和 CSV，再执行发布检查。单批 460 项中 30 项有实测，2 项模拟，428 项本批未验。WS-38 和 WS-39 尚未满足逐产品八项验收。

编辑器变更单独运行 tests/ui/sql-editor.test.mjs 和 console.test.mjs。外层 SELECT 的 CTE 列建议来自本条语句的列清单、简单投影及 AS 别名。星号不展开，同名实体表不参与推断。此项未计入前述服务端制品实测。

### 2026-12-22 · 租户 SQL 编辑器与浏览器验收

连接器可在自身资源目录提供 `META-INF/rivomesh/sql-editor-v1/<产品标识>.properties`，声明 quote、keywords、functions 和可选 dialect。现有工作区和快照 SPI 返回的配置优先。租户连接列表和平台产品目录均传递补全配置。此配置只用于编辑器，不改变授权、SQL 执行或事务策略。

制品 `7a479e5d45b44eb936fda17dbe174686e7759e27d70bc3c493a2e7855ad4ba32` 接口返回九种关系库和七种分析库的有效配置。隔离环境运行 tests/fixtures/workspace/h2_matrix.py 应用JAR Chrome路径 以及 tests/fixtures/workspace/editor_browser.py 应用JAR Chrome路径。租户页面选择补全项后，H2VERSION() 返回 2.2.224，ClickHouse 的 toStartOfDay 传入日期时间后返回预期日期。其余十四种产品只验证配置交付，未据此认定函数在对应版本可执行。单机浏览器结果不合并至旧制品发布报告。

### 2026-12-22 · WS-38a 方言、绑定和冲突复核

本地开发验收允许缺少实例的产品使用兼容模拟。模拟标记为 SIMULATED，发布仍需对应引擎实测。JdbcConflictProbe 用两个连接在读已提交隔离下进行参数化分页、中文和空值绑定。第二会话修改第二行后，第一会话的旧值条件必须命中零行。回滚后复核第一行原金额及第二行并发版本。

| 产品 | 验证入口 | 结论 |
| --- | --- | --- |
| H2 2.2.224、Kingbase V009R001C001B0025、GBase 8c V6 S1.3.0B19 | h2_matrix.py、compatible_matrix.py | 三种实库通过 |
| Oscar 251217-825.2 | oscar_matrix.py | 实库通过 |
| DM 20250924 | tests/connection-workspace-dm-native.py --outbox | 实库通过，显式授权测试模式 |
| GBase 8s e5faf7135 | tests/connection-catalog-gbase-native.py --driver-8s 驱动 --outbox | 实库通过，使用独立日志库的当前所有者和 SKIP FIRST |
| Oracle、Db2、SAP HANA | relational_compat.py 应用JAR | 真实连接器生成行数约束，使用 H2 Oracle、DB2、常规模式执行。验证同名表模式定位及绑定，未模拟厂商锁协议。HANA 仅模拟通用 LIMIT 语义 |

### WS-38b、38c、38i 与 WS-50 · 控制节点和浏览器

应用 JAR c308b92bcf2e70e42af7bd20fc2c04ef1cad0b8bf4d6ae9fee86e11216842757。以上三个产品的开发验收范围是单机普通表和三节点控制面。数据库集群故障及其他表模型不能沿用此结论。

- 连接目录、普通成员、结果编辑和审批按上述产品范围复跑。复合键、生成列等无法安全变更的结果拒绝编辑，由有权限的管理员通过原生 SQL 和条件更新回读。原生 SQL 不提供表格审批令牌。
- 预估计划只接受限定模式的单表投影。使用 EXPLAIN，拒绝 ANALYZE、DML、函数和多语句。计划无行令牌。
- Chrome 验证租户函数补全、选择、执行、读回、统计和预估计划。加载结果按列计算空值、空串、不同显示值及最长字符数。排除脱敏列、截断值和草稿，不代表全表或服务端执行指标。ClickHouse 另通过补全和统计。
- compatible_matrix.py 应用JAR 产品 --cluster --browser Chrome路径。三个控制节点轮流发起、独立审批、执行，核对重复申请、执行节点停止后拒绝写入、重启后保留审批、回执中断后查证提交。
- h2_matrix.py 应用JAR、h2_matrix.py 应用JAR Chrome路径 和 h2_matrix.py 应用JAR --cluster 分别覆盖 HTTP、Chrome 和集群。集群用 WS_UPGRADE_BASE 指向基线 74a8b7c27b8726773704c1f2efb0131bec3e0e12b19fc699338ee337192aeb40，按 c、a、b 升级并恢复旧卷后复验会话、审批、审计和撤权。集群测试走 HTTP，不计入集群浏览器验收。

### WS-38 · 2026-12-22 新增六种 JDBC 表格适配器

开发验收采用本机隔离实库和获准的兼容模拟。WS-50 按实际版本重新核对发布制品，不能把模拟写成厂商认证，也不能引用另一产品的实库结果。

| 产品 | 入口与环境 | 本次验证 |
| --- | --- | --- |
| OSCAR | oscar_matrix.py，251217-825.2，oscarJDBC8 | 实库，SQL、源和目标角色，HTTP 批量增删改、重复主键整批回滚、独立审批、受限查询 |
| DM | tests/connection-workspace-dm-native.py --outbox，DM8 20250924 | 实库，DAMENG 默认库，HTTP 空表新增审批、成员查询和只读凭据拒写 |
| GBASE_8S | tests/connection-catalog-gbase-native.py --driver-8s 驱动 --outbox，8.8 e5faf7135 | 实库，独立日志库 rm_delivery，HTTP 申请、审批、发起人执行和成员查询 |
| IBM_DB2 | relational_compat.py，H2 DB2 模式 | 模拟 SYSCAT.TABLES 和 CURRENT SERVER，执行 FETCH FIRST、参数化变更和回滚 |
| ORACLE | relational_compat.py，H2 Oracle 模式 | 模拟 ALL_OBJECTS、SYS.DUAL 和容器名，执行 ROWNUM、参数化变更和回滚 |
| SAP_HANA | relational_compat.py，H2 常规模式 | 模拟 SYS.TABLES 和 SYS.M_DATABASE，执行 LIMIT、参数化变更和回滚。既有 HXE 原生 SQL 与同步证据不覆盖本次新增表格路径 |

#### 范围与复验

1. 产品模块定义地址、库身份、标识符折叠、目录和分页方言。JdbcTableWorkspace 共用来源识别、投影检查和绑定。JdbcGridPlan 生成预览与执行共用的 SQL，JdbcGridWriter 在事务前后重验对象，提交前复核授权。WorkspaceInventory --details 可检查九种产品的 restrictedSQL 和 grid 注册。
2. 新增路径限定连接默认库、属主范围和标准标识符。成员通过连接授权读取，支持整数、精度可确定的整数型小数及 VARCHAR、NVARCHAR，文本截断，绑定等值条件和行数限制。查询目录每次最多描述 100 张表。拒绝无法无损表达的连接参数。DM 使用 DAMENG，HANA 使用 HXE，GBase 8s 使用 gbase01 和 DELIMIDENT=Y，其他配置保留原生入口。
3. 表格仅接收完整单表投影、单列整数主键和全整数列，定点数要求 scale 为零且精度 1 到 18。拒绝自增、复合键、别名、表达式及缺列。GBase 8s 在日志库中使用当前属主、不加模式前缀的原生 SQL 和系统目录主键，成员查询仍写属主名。测试带属主的原生访问返回找不到表。其他五种使用模式限定名。复杂表可由具备权限的用户使用原生 SQL，不能用成员查询绕过审批。
4. JdbcTableProbe.java 通过 ServiceLoader 加载制品，创建临时表，核对主键、部分投影拒绝、提交、冲突导致前一行同步回滚、提交前撤权、绑定回读和删除。三个实库使用 grid_http.py 拒绝自审和普通成员 DML，审批本身不落库。三个模拟执行真实 JDBC 事务，未模拟厂商锁、驱动超时和原生权限字典，未验证其 HTTP 审批。
5. 编辑器、指标和控制节点沿用上文的共享验收。新增六种未注册会执行原语句或写计划表的预估操作，采用已验证的结果计时与行数统计。缺少厂商指标时不能把当前页行数标为全表统计。复杂表、触发器的额外副作用、厂商专用诊断与逐产品跨节点故障仍须在发布前按实际范围验证。

本次复验制品 SHA-256 为 `bc1729e96c6d9381b219a967d9f6c53bf2008e7f652d446ee1ca44f671981d3f`。上述四个测试入口均返回成功。relational_modes.py 验证九种产品双向共 36 个任务配置及 9 条目录能力。这是配置验证，实际数据投递范围见同步路径表。

### WS-39 · 2026-12-22 分析库开发验收

开发验收使用隔离实例和本地兼容模拟。下表的版本来自已有能力档案，新增路径单独注明证据。WS-50 仍须复验厂商版本、传输、权限与故障行为。制品中的 nativeProfiles 保留已实测模式，开发协议单列 changeProtocol 和 sinkChangeProtocol，不能据此推断原生 CDC 或所有表均可编辑。

| 产品和档案版本 | 源端全量与增量 | 目标端 | 工作区和新增证据 |
| --- | --- | --- | --- |
| ClickHouse 25.8.33.6 | MergeTree 全量，冻结基线加追加日志 | Atomic、单分片 Keeper 档案 | 25.3.14.14 实库验证成员过滤、裁页、撤权、拒绝 DML、快照、两行追加、恢复和缺口。异步探针区分待执行、成功和证据丢失 |
| Cloudberry 2.2.0 | 非分区普通表全量，单表事务变更表 | PostgreSQL 全量和增删改 | H2 模拟协调节点与目录，执行真实 JDBC 事务。分段路由和实际变更表续读待验 |
| Doris 4.1.3 | FE SQL 读取 OLAP 表，冻结基线加追加日志 | Stream Load 和持久回执 | 本地兼容模拟。聚合和重复键模型不提供通用单行身份 |
| GBase 8a 9.5.3.28.12 | EXPRESS 全量，冻结基线加追加日志 | 双节点投递和日志恢复 | 本地兼容模拟。镜像未通过厂商 SetSysEnv 检查，驱动、分布与提交可见性须复测 |
| Greenplum 6.25.3 | 普通表全量，单表事务变更表 | PostgreSQL 全量和增删改 | 双分段实库验证成员读、表格变更、审批、冲突回滚、增删改续读与缺口 |
| Hive 4.0.1 | HiveServer2 事务表全量，冻结基线加追加日志 | ACID ORC 和持久回执 | 本地兼容模拟。外部表不能假定具备事务能力，须复测 Metastore 和权限 |
| StarRocks 3.5.8 | FE SQL 内部 OLAP 表全量，冻结基线加追加日志 | PostgreSQL 全量后仅追加单表 INSERT | H2 模拟物理表，执行实际日志、行哈希、封存、进度中断重放、缺口和非插入拒绝。须复测 FE 可见性 |

#### 复验与边界

- 目录与读取由产品提供者限定地址和数据库。七种注册受限 SQL。两种 MPP 复用 JDBC，另五种只接收已授权的列、等值条件和行数上限。服务端复核元数据，拒绝越库及不匹配的参数。兼容模拟覆盖五种地址解析与共用 SQL、日志代码，未模拟各厂商网络协议。目录、排序、取消和驱动超时仍需在实库按支持范围复核。
- 编辑器复用原有关键词、函数与结果统计。未声明安全执行计划的产品不执行用户语句获取预估。缺少分区、锁或副本指标时不使用本页行数替代。
- MPP 表格限符合来源检查的普通表、单整数主键和受支持数值列。不能修改定位键。沿用只读、申请、审批、直接执行及事务内复核。其他五种没有统一可靠的行锁、主键和回滚保证，保留只读结果。替代路径为有权账号的原生操作或同步任务，后者不提供工作区逐行审批。异步探针不代表控制台已具备通用变更执行器。
- PUBLISHED_APPEND_V1 只能选一个库的一张表。冻结全量表作为序号 0。生产方先持久化 rm_feed_<表名>(epoch,seq,row_no,row_count,image_json)，再推进 rm_feed_head(table_name,epoch,last_seq) 的唯一水位。序号与行号从 1 连续递增。image_json 是按列顺序排列的字符串或允许为空的 null 数组。每批不超过任务上限或 1000 行中的较小值。禁止改写已发布批次，保留恢复窗口内的日志。更换 epoch、缺行、缺批或列结构不匹配时停止。未登记写入、更新、删除不被捕获。
- SEALED_APPEND_V1 通过序号绑定事务摘要，按稳定行号写入私有表，计数和摘要确认后才发布视图回执，最后推进日志。仅支持全量后增量。禁止对新模式宣称厂商实测通过。
- 在 tests/fixtures/workspace 下对同一应用 JAR 运行 sync_profiles.py、analytical_compat.py、analytical_reader.py、clickhouse_async.py 和 relational_modes.py。另运行 tests/connection-workspace-greenplum-native.py 应用JAR 临时结果路径 --outbox。发布前在 WS-50 补齐逐产品的真实凭据、同名跨库、跨租户与跨节点、升级和故障恢复证据。

[2026-12-22 验收与回退](release-20261222.md)覆盖 46 个产品，177 个实测动作，28 个模拟动作。发布检查仍未通过。

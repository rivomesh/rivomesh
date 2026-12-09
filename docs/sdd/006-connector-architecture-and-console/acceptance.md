# 验收

| 验收项 | 验收条件 | 状态 |
|---|---|---|
| AC-PE-01 | 单机和 Ratis 分别显示操作范围。运行、停止、暂停及故障任务提供合适的启动、停止、暂停与恢复按钮。保留恢复历史，按目标显示事务跳过能力及受阻原因。 | DONE |
| AC-PE-02 | 从已保存连接完成范围选择、同步方式、映射和权限预览。任务详情可发现配置、导出和新增目标，受阻时显示可采取的步骤及适用档案。 | DONE |
| AC-PE-03 | 定义源、目标、日志、转换和运行时操作的契约。任务 YAML 使用 V1，事件、位点、回执及 SPI 各自定义版本、身份和兼容规则。预览与执行共用转换计划。 | DONE |
| AC-PE-04 | 独立组装 PostgreSQL 双角色连接器。真实 MySQL 到 PostgreSQL 和 PostgreSQL 到 Kafka 跑通原位点恢复。H2 契约覆盖原子追加、订阅隔离及旧写入者围栏。 | DONE |
| AC-PE-05 | Controller、Agent、Worker 独立采集 JVM 和进程指标。节点与任务可查询启动尝试、就绪、退出和重启历史。故障接管不重复计数，离线和缺测有明确反馈。 | DONE |
| AC-PE-06 | 在单机和 Ratis 用三种账号角色检查全部入口。覆盖数据流、连接、节点、能力、查询、账号、审计、恢复和帮助。核对中英文、深浅色、窄屏、键盘与减少动画。 | DONE |
| AC-PE-07 | 集中制品路径并迁移至 runtime。核对 Maven、Docker、Linux、Helm、原生 Kubernetes、测试和文档。使用已存在任务验证启动和原断点续传。 | DONE |
| AC-PE-08 | 为已验收的路由变更、目标接入及恢复档案提供可发现的操作入口。按版本、角色和部署验证预检、审批、重启后回执及受限档案说明。 | DONE |
| AC-PE-09 | 核对产品、档案、角色和实测证据，记录当前源码树、制品摘要、配置指纹、原生位点、日志和目标回执的对照方法。 | DONE |
| AC-PE-10 | 同一注册表发现内置和外部消息目标。使用原 V1 配置、H2 日志和 NATS JetStream 原生回执验证内置迁移和重启续传，冻结通过验收的核心树及 JAR。 | DONE |
| AC-PE-11 | 以同一核心 JAR 验证有无外部 Provider。验证新产品、独有字段、同源 Logo、CLI 预检、托管连接绑定、独立 Worker、断线重启和缺失依赖行为。核心冻结后接入外部产品的 runtime 路径差异为空。 | DONE |
| AC-PE-12 | 内置 PostgreSQL 与独立 JDBC 兼容档案共用事务写入引擎，实现配置、只读目录、物理身份和类型映射的模块化。跨核心制品复验已有任务的指纹、日志及回执。外部档案使用同一核心 JAR 完成 CLI、控制台绑定和 Worker 续传，接入时 runtime 差异为空。 | DONE |
| AC-PE-13 | 将 NATS JetStream 消息源移入独立模块，经 ServiceLoader 装配，只在完整事务和原生位点持久化后确认。用旧 Worker 启动任务，再由新 Worker 使用原日志、消费组和目标接管，验证重投、历史过期诊断和控制台源连接。 | DONE |
| AC-PE-14 | 将 Doris 的连接探测、类型映射、批次提交和原生回执接入分析目标 Provider。跨制品使用原本地日志、快照、目标及回执续传，并验证目标中断、批次重放和可见性。 | DONE |
| AC-PE-15 | 用独立 ClickHouse Atomic 档案跑通 CLI 预检、托管绑定、原生写入和复用断点。使用同一核心 JAR 验证两种装配，接入模块前后 runtime 差异为空。 | DONE |
| AC-PE-16 | 通过独立日志存储角色装配外部 PostgreSQL。复验旧制品写入的日志，覆盖事务和位点原子落盘、旧租约围栏、独立订阅、回收及重启续传。 | DONE |
| AC-PE-17 | Redis 键值目标通过独立 Provider 执行预检、类型转换、写入与原生确认。跨制品复用 PostgreSQL 源的原位点、日志和 Redis 身份，覆盖全量、增量、删除、重放和旧租约围栏。 | DONE |
| AC-PE-18 | MongoDB 文档目标通过独立 Provider 执行预检、BSON 转换和事务写入。复验已限定副本集的原生文档身份、提交回执、结果未知、重试和跨制品恢复。 | DONE |
| AC-PE-19 | 通过 PostgreSQL 原生档案核对历史槽、事务起点与原日志复用，验证无法证明历史覆盖时拒绝启动。用原生故障位置和目标回执验证故障后的续传或重放。 | DONE |
| AC-PE-20 | 用独立 Controller、Agent 和 Worker 验证外部模块的节点资格、拒绝无模块或不兼容节点的任务进入执行，以及升级后原日志、目标物理身份和回执续传。记录同核心外置模块接入的 runtime 零差异。 | DONE |
| AC-PE-21 | 将 PostgreSQL 带主键的关系表全量写入本地 Parquet，保留列类型与空值。使用本地和 PostgreSQL 持久日志验证原子发布、失败后原文件续传和 SQL 工作区回读，并复验原文档档案。 | DONE |
| AC-PE-22 | 独立 CSV Provider 通过同一核心制品完成 PostgreSQL 双向全量、保存连接、只读文件查询和任务绑定。用本地与 PostgreSQL 日志验证空值与转义、可见性、提交结果未知和重启续传。核对缺插件行为和接入前后的 runtime 零差异。 | DONE |
| AC-PE-23 | 以公共源、目标和回执接口装配原生全量 Provider。CLI、托管绑定、目录、工作区和 Worker 使用同一注册表，保留既有 V1 配置及角色限定。核心继续管理日志、位点和租约。 | DONE |
| AC-PE-24 | 在 OpenSearch 2.19.3 与 PostgreSQL 17.12 实测双向全量、本地及 PostgreSQL 日志。使用相同 V1 任务和原日志跨制品恢复，核对文档 ID、采集快照、目标发布别名、原生回执及只读工作区。 | DONE |
| AC-PE-25 | 在 Qdrant 1.16.3 单节点与 PostgreSQL 17.12 实测双向全量、限定的 API Key 和两种日志。跨制品保留点 ID、向量和载荷、维度配置、发布别名和回执，核对同一集合的只读工作区。 | DONE |
| AC-PE-26 | 在 PostgreSQL 16 上的 Apache AGE 1.6.0 与 PostgreSQL 17.12 实测双向整图全量和两种日志。跨制品保留源图身份、顶点和边的端点映射及目标提交回执，核对只读 SQL 工作区。 | DONE |
| AC-PE-27 | 核对内置默认包和同一核心 JAR 的无外置、部分外置及完整外置三种启动。比对三种产品的源端和目标端旧 V1 YAML 指纹、目录能力、产品选项和同源 Logo。缺模块时保留既有任务并显示启动受阻，仍可脱敏读取已保存配置。装回后沿用原任务。记录扩展基线及 runtime 零差异。 | DONE |
| AC-PE-28 | 打包同一归并候选，验证默认和外置装配。用开发实例的原任务核对升级前后的配置、断点和回执，并记录发布制品。 | DONE |
| AC-PE-29 | 分别装配 ClickHouse 与 Doris，归并各自的原生接口。复验原有产品配置、读取目录、批次可见性、原生目标回执和跨制品重启。 | DONE |
| AC-PE-30 | 独立构建 Parquet Provider，在同一冻结核心上验证缺插件和加载后的行为。复验文档源、文档及带主键关系表目标、两种日志、工作区和文件发布后的回执恢复。记录产品接入时 runtime 零差异。 | DONE |
| AC-PE-31 | 将 MongoDB 快照和 Change Streams 迁入正式产品模块。验证原 V1 配置、BSON 身份、事务边界和原日志中的 resume token 跨制品续传。 | DONE |
| AC-PE-32 | 将 Redis 键值源端迁入正式产品模块。使用原 V1 配置核对二进制键值、过期时间、两种日志及跨制品快照恢复。 | DONE |
| AC-PE-33 | 在同一整合候选制品上核对装配、发布配置、浏览器和独立 Worker 续传，登记能力与验收边界。 | DONE |
| AC-PE-34 | 以有界分页校验大型 H2 审计链。开发环境升级和回退使用相同的就绪检查，核对实际 JAR、同一数据卷和原任务检查点。 | DONE |
| AC-PE-35 | 固定冻结树，验证仅新增产品模块且 runtime 和 connector-api 零差异。复验内置和外置装配、Agent 插件不匹配以及原日志和回执续传。 | DONE |
| AC-PE-36 | 将 StarRocks 的 JDBC 档案、目录和快照发布归入产品模块，复验双向全量、已保存连接、SQL 工作区、旧任务 V1 指纹及两种日志上的原生回执恢复。 | DONE |
| AC-PE-37 | 目录使用产品或文件格式名。更新 Maven 装配和文档路径，保留既有 Maven 坐标和产品 ID，清理旧分析模块的残余构建目录。 | DONE |
| AC-PE-38 | 由产品模块提供原生源端、结构和查询实现，经 Provider 装配已拆分的产品。对比旧 V1 指纹、原生位置、结构和回执，并复验外置核心装配。 | DONE |
| AC-PE-39 | 运行时通过连接器契约装配产品 JAR。用冻结的核心分别启动无产品包、原产品包和替换产品包，复验旧任务指纹、位点、日志与目标回执。 | DONE |
| AC-PE-40 | 各产品的原生协议、SQL 方言、准入和恢复规则由产品模块提供。冻结 runtime 与 connector-api 后，独立替换各产品模块并复验旧任务行为、配置指纹、检查点和回执。 | PARTIAL |
| AC-PE-41 | 三份独立扩展保留产品 ID、服务注册和 Logo，默认制品不包含可选档案。冻结核心后仅新增产品目录即可通过外置加载和续传验收。 | DONE |
| AC-PE-42 | 同一产品合并源、目标、工作区与日志用途。向导和运行时共享声明的配对约束，验收新增多角色关系库只改产品目录。 | DONE |
| AC-PE-43 | 将 MySQL 协议族和 Gauss 协议族的共享实现从产品依赖中分离，验证 OceanBase 和 openGauss 可随各自必要的协议组件独立构建和装配。 | DONE |
| AC-PE-44 | 保留旧配置、连接、位点和回执的读取契约，清理已被统一入口替代的重复逻辑，并对照旧发行制品验收。 | DONE |

## 实测记录

PE-09 的改造前树为 `66a8f73`，`runtime/` 树为 `31de6bb60bed1f8374b7d65cee07686f6d1ac8af`，已部署制品 SHA-256 为 `cdce2718d11809d314fa10bb82dd8a6717484447b56f3b035297a615067246bd`。已记录 9 条已有任务的确认序号和连接绑定。定向 Java 21 回归通过 123 项、跳过 1 项，控制台通过 315 项，原制品通过检查。SDD 检查已有失败为英文兼容档案缺少 `OSCAR`。

基线使用 Chrome 管理员会话检查当前单机开发容器。复现单机暂停文案误用共享范围，以及 SQL Server 目标缺少事务跳过的适用条件说明。

PE-01 在制品 `832281fa770a1277b8096c99071599a73e98985f19669b534d61fee08a47f9f2` 验收通过。Chrome 核对运行中的 MySQL → PostgreSQL 任务禁用重复启动。已停止的 SQL Server 任务仍有日志错误，页面突出修复后恢复，同时禁用启动和停止。单机范围和 SQL Server 跳过说明在中英文均显示。291 项 DOM 测试覆盖 Ratis 范围、待处理和维护状态、账号权限及目标选择。制品另外通过 14 项 Chrome 检查。开发容器更新验证了两个现有任务的断点和连接绑定。 [界面测试](../../../tests/ui/console.test.mjs) · [恢复用例](../../../tests/ui/recovery-cases.mjs) · [Chrome 夹具](../../../tests/ui/browser-smoke.mjs)

PE-02 使用制品 `587bfc40811aba2d94486fb87397500d0b73e36503b94f08e63a75439cb4c53e` 验收通过。292 项 DOM 测试覆盖连接用途筛选、分页、手动填写、向导内新增连接、结构选取、位点预检及审批限制。16 项真实 Chrome 检查验证了向导内保存两种用途的连接、建立含固定修订的停止任务、进入新增目标预检以及下载已保存的 V1 YAML。开发容器更新后，在现有 MySQL 和 PostgreSQL 上用已保存连接执行只读预览，显示两条映射结果和两项权限观察。原两条任务的断点与连接绑定通过更新核对。新增目标沿用现有离线预检和档案约束。 [DOM 测试](../../../tests/ui/console.test.mjs) · [Chrome 夹具](../../../tests/ui/browser-smoke.mjs) · [控制台手册](../../zh-CN/console-and-deployment.md)

PE-03 和 PE-04 在拆分制品 `27e4af67c1da03b7af97b0455adbfea057883db64c205e1c8de7cd6c6ce00ef2` 通过验收。JDK 21 共通过 83 项聚焦测试，覆盖接口、转换计划、日志、PostgreSQL 原生解码与运行时指标。在原 PE-02 制品和拆分制品之间比对位点、完整事务、消息及回执字节一致。旧制品写入的 H2 文件由新制品打开，保留日志代次与独立订阅，去重序号 2 后追加序号 3。H2 额外在位点更新失败时回滚事务行、回执与断点，并验证旧写入者围栏。PostgreSQL 模块提供 WAL 采集、快照、原生值、目标元数据与回执布局，事务写入使用运行时共享的 JDBC 引擎。[协议测试](../../../connector-api/src/test/java/io/github/rivomesh/api/ConnectorProtocolTest.java) · [日志测试](../../../tests/connectors/JournalTest.java)

实库 MySQL 8.4.13 → PostgreSQL 17.12 恢复原 GTID、日志代次和两个快照，目标回执续至序号 2。变更物理目标后拒绝恢复。PostgreSQL 17.12 → Kafka 4.1.2 在 Worker 强制退出后沿用原复制槽、时间线、日志代次和三个快照，WAL 从 `0/197d7e0` 至 `0/197d878`，Kafka 分区 offset 从 19 至 24。Broker 重启后继续投递积压。两条链路在拆分前后逐项复验，共 9 项实库检查。 [MySQL 恢复夹具](../../../tests/local-state-restore-native.py) · [PostgreSQL 源夹具](../../../tests/postgres-source-run.py)

PE-05 使用同一制品完成 JVM 与生命周期实测。30 项聚焦 Java 检查覆盖指标、真实子进程、权限以及三节点 Ratis 的当前与历史执行分配。隔离的 JDK 21 控制台重启后维持同一节点身份，历史保留 2 次启动、2 次就绪、1 次退出和 1 次重启。独立 Agent 在单机显示缺测。界面和中英文手册说明缺测、过期和强制终止的记录范围。 [生命周期用例](../../../runtime/src/test/java/io/github/rivomesh/platform/TaskServiceWorkspaceMetricsTest.java) · [运行手册](../../zh-CN/console-and-deployment.md)

PE-06 的 Chrome 工作台夹具通过单机和 Ratis、ADMIN/OPERATOR/VIEWER、中英文及深浅色的 12 种组合。覆盖数据流、连接、节点、能力、获准 SQL 查询、账号、审计、恢复、帮助入口。核对 320px 布局、键盘导航、弹窗焦点归还与减少动画。连接器版本及恢复说明随语言切换。39 项聚焦 DOM 检查和 12 项真实 HTTP 权限检查通过。实际制品 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3` 通过 Chrome 会话保持及退出撤销检查，覆盖浏览器和 Controller 重启。 [工作台夹具](../../../tests/ui/browser-workspace-accessibility.mjs) · [会话夹具](../../../tests/ui/browser-sessions.mjs)

PE-07 将运行应用目录迁移至 `runtime/`。Maven 制品坐标和容器入口保持兼容。JDK 21 构建、制品检查、Docker 源码构建、非 root 容器重启和 Linux 前台命令实测通过。制品解析器通过默认与两种外置 JDBC 档案检查。开发容器使用 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3`，比对原两条任务的断点与连接绑定。隔离 Kubernetes v1.31.0 使用 hostpath CSI，Helm 和原生清单各通过 5 项，包括同 PVC 的制品升级。两种安装方式均复用原卷和快照，租约从 2 推进至 3，PostgreSQL CDC 从原 LSN 继续，无需手动启动。 [制品解析器](../../../build/runtime_artifact.py) · [部署检查](../../../tests/deployment-check.py) · [CSI 升级夹具](../../../tests/kubernetes-csi-runtime.py)

PE-08 在制品 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3` 验证两类高级操作。PostgreSQL 17.12 跨库路由由 Chrome 通过三节点 Ratis 的纯投票节点进入。VIEWER 和 OPERATOR 可以打开任务，管理入口只对 ADMIN 展示。管理员查看签名预检，确认停写后提交。所属节点强制终止并重开后，浏览器从操作历史读取同一个提交回执，数据从原切点写入候选库。单机 Redis Streams 8.0.2 从任务详情新增目标，预检读取原起点 1。H2 提交后强制终止 Controller，重开后 Chrome 读取新增目标和唯一回执，相同请求重放保持一个操作，两条实际 Redis 流继续至序号 3。两个档案使用合成 MySQL GTID 和真实目标服务。其他产品的限制仍以各自兼容矩阵及离线手册为准。 [Chrome 路由与新增夹具](../../../tests/ui/browser-managed-route.mjs) · [跨库实测](../../../tests/postgres-cross-database-route.py) · [Redis 实测](../../../tests/local-redis-target-addition.py)

## 阶段 0 和 1 的验收

- **候选盘点**。只读核对工作簿 233 条、13 类，与控制台评估目录按工作簿序号对照，并汇入服务端逐角色档案。工作簿条目沿用评估状态，另记录 77 个已有能力或规划目录条目。脚本保留来源、名称差异和每个角色的证据。 [盘点脚本](../../../tests/connector-candidate-inventory.py)
- **内置兼容**。用改造前的 JAR 先运行真实 MySQL 8.4.13 → NATS JetStream 2.11.8 任务，再以新核心接手同一个 H2 日志和同一流。对照 V1 指纹、原生流身份、MySQL GTID、日志代次、订阅回执及 `NATS_V1` 进度。旧回执仍可读，确认序号从 1 续至 2。 [存量兼容夹具](../../../tests/message-connector-legacy.py)
- **外部纵向实测**。将独立 Provider 源码复制到仓库外，用公开 API 制品构建 JAR。用同一核心做有无插件启动、CLI 预检和运行、Chrome 创建连接并绑定任务、Logo 同源加载和独立 Worker。接收端持久化后丢失一次确认，Worker 用同一事件 ID 重试，重启后确认序号从 1 续至 2。移除模块后已保存任务保留，控制台和 Worker 报 `MESSAGE_CONNECTOR_NOT_INSTALLED`，装回后沿用序号 2。缺 SDK 报 `MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE`，缺 PNG 时 Chrome 显示通用图标。超出当前档案的仅全量模式在 CLI 预检和 Worker 都明确拒绝。 [外部验收夹具](../../../tests/message-connector-external.py) · [Chrome 夹具](../../../tests/ui/browser-message-provider.mjs) · [作者示例](../../../connectors/products/messaging/http-receipt/README.md)
- **执行节点装配**。Controller 载入 Provider，独立 Agent 先用同一核心但不加载 Provider。指定该 Agent 创建任务，其执行记录报告 `MESSAGE_CONNECTOR_NOT_INSTALLED`。让 Agent 加载相同 Provider 后重试创建，Agent 接受任务。通过 JDBC 共享控制模式实测。 [Agent 验收入口](../../../tests/message-connector-external.py)
- **回归**。Java 21 定向回归通过 127 项，缺独立数据库夹具的既有用例跳过 1 项。控制台 315 项通过。打包 JAR 通过制品检查，注册和配置测试覆盖重复产品 ID、SPI 不兼容及未知字段。SDD 006 的追踪关系和中英文任务、规格、验收行通过检查。全库 SDD 检查仍在原有兼容文档的英文 `OSCAR` 处失败。 [制品检查](../../../tests/verify-artifact.py) · [SDD 检查](../../../tests/sdd-check.py)

### runtime 零 diff 基线

以 `66a8f73` 为起点，在独立 Git 索引加入阶段 1 的核心改造。纳入根 `pom.xml`、`connector-api/`、`runtime/` 和内置 `connectors/nats-jetstream/`。核心树冻结为 `fab9f8df680fbb0feb90e71057e241fd157b5969`，外部模块目录在该树中不存在。重新冻结包含缺插件诊断修正。验收所用核心 JAR 的 SHA-256 为 `65eabb1ec2349cf75068f77a22f04459b22cd18175a0780f2d50d2b29c3eacbd`。

再从冻结树建立第二个索引，只加入 `connectors/examples/http-receipt-provider/` 并重新登记实际工作树的 `runtime/`。接入树为 `234c2785e160b80c1212b47da63eb73cb26bf1f9`，两棵树的 `runtime/` 子树均为 `4acefd43d3365e08ba2b5a57a5a136a3172a7c36`。下列命令返回 0 且没有差异输出。全树的差异只包含外部模块的 POM、Java 类、ServiceLoader 声明、Logo 和 README。

```sh
git diff --exit-code fab9f8df680fbb0feb90e71057e241fd157b5969 234c2785e160b80c1212b47da63eb73cb26bf1f9 -- runtime/
```

验收覆盖 MySQL 到外部 HTTP 确认接收器、本地 H2 日志和单控制端独立 Worker。外部档案中的 PostgreSQL 来源、其他消息产品、生产多副本、容器滚动升级和 Ratis 自动分配另行验收。

## 阶段 2 实测

- **PE-12 内置事务目标**。用阶段 1 JAR 跑 MySQL 8.4.13 → PostgreSQL 17.12，保留原任务配置、GTID、H2 日志代次及目标的快照和事务回执。换新核心后从原 GTID 补齐离线事务，配置指纹、快照回执和目标身份核对一致。恢复时更换目标库地址会拒绝启动。 [跨制品恢复夹具](../../../tests/local-state-restore-native.py)
- **PE-12 外部 JDBC 档案**。在仓库外独立构建 `RIVOMESH_PG_TEXT`。同一核心验证 CLI、Chrome 保存连接与固定修订绑定、同源 Logo、可见 Schema 目录、独立 Worker 和重启续传。专有选项 `textStorage` 在 CLI 分别预览 `TEXT` 和 `VARCHAR(50)`，实测目标原生类型为 `text`。旧 H2 日志和 PostgreSQL 回执从序号 1 续至 2，指纹和代次保持一致。改变物理选项报 `JOURNAL_IDENTITY_MISMATCH`，移除模块报 `JDBC_TARGET_PROVIDER_NOT_INSTALLED`，两种情况下原回执均保留。 [外部实测夹具](../../../tests/jdbc-target-provider.py) · [独立模块示例](../../../connectors/products/relational/postgresql/profiles/text/README.md)
- **PE-13 消息源**。NATS 2.11.8 的旧 Worker 先采集，新增 Worker 使用原 H2 日志、原持久消费者和原 PostgreSQL 目标接管。验证日志回调打开时 Broker 确认仍未推进，日志拒绝后重投保留原事务身份，持久化后确认，历史过期返回 `NATS_SOURCE_RETENTION_GAP`。保存源连接、探测、选流和配置导出实测通过。 [NATS 跨制品接管夹具](../../../tests/nats-ingress-run.py)
- **回归**。Java 21 定向 110 项、控制台 315 项和 JAR 制品检查通过。上一阶段的外部消息目标复验通过，包括缺插件、缺图、缺 SDK 和 Controller 与 Agent 的装配差异。SDD 006 追踪检查通过，全库 SDD 检查仍在阶段 1 已记录的英文 `OSCAR` 缺项退出。 [消息目标复验夹具](../../../tests/message-connector-external.py) · [制品检查](../../../tests/verify-artifact.py)

### 阶段 2 冻结基线

先完成 JDBC 目标与消息源的核心扩展，冻结基线提交 `25009efafb4cf8368d65c672c204ab2d831f4e7f`。隔离索引的核心树为 `50195b244905db5761405c80cae171aa81a144db`，只追加外部 JDBC 模块后的树为 `196d3a09cef1956d682af73c9674cf543696aade`。两棵树的 `runtime/` 子树均为 `0caebd7ac165f04a8fe3a2605336b364405836e3`。以下比较返回 0 且无输出。两种装配启动和跨版本验收的候选核心 JAR 均为 SHA-256 `c4a848ea3f06fa57664753c976546a210e7ca534ac0d00f22759cc85db968dd1`。

```sh
git diff --exit-code 50195b244905db5761405c80cae171aa81a144db 196d3a09cef1956d682af73c9674cf543696aade -- runtime/
```

外部 JDBC 实测范围为 MySQL 8.4.13 → PostgreSQL 17.12 UTF-8 主库、本地 H2 日志、全量接增量。PostgreSQL 来源、其他兼容引擎、生产多副本、早期原生回执布局、外置日志和 SQL 工作区须按独立档案验收。

## 阶段 3 实库验收

### 冻结基线与零差异比较

先在提交 `40afb07ca36865a572249ab6a31db70677bd9e71` 建成核心扩展点。从不含外部示例的独立检出打包核心，再在隔离索引只加入 `connectors/examples/clickhouse-atomic-provider/`，并将同一棵树保存为提交 `948813d`。核心树为 `53d2b5b1f7cc3c1aa2249740a8e1de5dcee64565`，加入模块后的树为 `9e7a25478a946c8377a31a17f350a346b54181c9`。两棵树的 `runtime/` 子树均为 `5b7cc140a7b37c8bb442167ad2f61b2fbcc75a81`。

```sh
git diff --exit-code 53d2b5b1f7cc3c1aa2249740a8e1de5dcee64565 9e7a25478a946c8377a31a17f350a346b54181c9 -- runtime/
```

比较返回 0 且无输出。两种启动使用同一核心 JAR（SHA-256 `1ffc6daac6c0a98814857156b8f7bce11942478887d91aded1552b35138dc272`）。外部 JAR 在仓库外独立构建，依赖匹配版本的公开 API 和分析 Transport。

### 验收入口

- 内置 Doris 使用旧 JAR 建立任务，再以冻结核心接管同一个 H2 日志。实库对照日志代次、快照 ID、原生回执及目标表物理身份。Stream Load 故障夹具丢弃已提交 COMMIT 回执的 HTTP 响应，并检查重放前后的稳定 ID 和哈希、业务行可见性及一次订阅确认。 [Doris 跨制品与丢响应夹具](../../../tests/doris-pipeline-run.sh)
- ClickHouse Atomic 使用同一个冻结 JAR。依次检查未安装模块、缺图的模块及正常模块。使用 Chrome 从向导保存连接、绑定任务并验证同源 PNG，随后用独立 Worker 验证 MySQL 全量与增量，核对目标 UUID 和原生回执。 [ClickHouse 验收夹具](../../../tests/analytical-target-provider.py) · [独立模块与作者示例](../../../connectors/products/analytical/clickhouse/profiles/atomic/README.md)
- 外部 PostgreSQL 日志以旧制品写入事务和两个订阅的游标。新制品对照只读连接检查、旧租约围栏、事务回滚、位点、去重及回收，再用原任务外部日志启动独立 Worker 验证续传。 [PostgreSQL 日志验收夹具](../../../tests/postgresql-journal-provider.py)

```sh
RIVOMESH_DORIS_ARTIFACT=/project/target/connector-stage3/final-core.jar \
RIVOMESH_DORIS_PREVIOUS_ARTIFACT=/project/target/connector-stage2/frozen-core.jar \
RIVOMESH_DORIS_RECEIPT_LOSS=1 bash tests/doris-pipeline-run.sh
```

Doris 的旧快照 ID、目标回执哈希和元数据 tablet 身份跨制品保留。ClickHouse 和外部 PostgreSQL 日志两条独立 Worker 链路的确认序号均由 1 续至 2。PostgreSQL 的连接检查验证主库及 Schema 可见性，写入能力由实际任务验证。

Java 21 的运行时测试统计为 1,067 项，跳过 31 项，0 失败。控制台 315 项 DOM 回归通过，最终核心 JAR 通过制品校验。SDD 006 追踪与状态核对通过。全库 SDD 脚本仍在既有的英文 `OSCAR` 兼容档案缺项退出。

首批范围为单机 Doris 4.1.3、ClickHouse Atomic 25.8.33.6 和 PostgreSQL 17.12 日志。文档、KV、代表性历史起点及滚动装配见下节。

## 阶段 3 后续批次验收

旧 Worker 使用 `ca4939e` 阶段 3 首批核心，JAR SHA-256 为 `1ffc6daac6c0a98814857156b8f7bce11942478887d91aded1552b35138dc272`。候选核心 SHA-256 为 `67d9b3c9de089b11a669c5d540d61aaa5a86e479d709e7b3d9cea1f0065b68d6`。滚动验收三种装配模式使用相同候选核心，正常装配加载现有独立 ClickHouse JAR，其 SHA-256 为 `5f8ea7a7d10f20efaab529925150be1aee2a9a47ce661ca827ac35f39d829d38`。

- **PE-17 Redis KV**。PostgreSQL 17.12 → Redis 7.4.2，旧 Worker 的确认从 1 续至 2，配置指纹、日志代次、快照和 Redis 原生身份保持一致。去除服务声明后的检查和 Worker 启动均拒绝执行，日志和目标确认点保持原样。另实测 AOF 强制重启、原生提交后丢失确认、重放、旧租约围栏和缺失回执阻断。同一候选制品复验 Redis Streams 8.0.2 的 TLS、ACL、AOF 和恢复。 [跨制品验收](../../../tests/redis-target-provider.py) · [Redis Streams TLS 夹具](../../../tests/redis-tls-run.py)
- **PE-18 MongoDB 文档**。PostgreSQL 17.12 → MongoDB 8.0.38，在原副本集成员重启并更换 Worker 后继续沿用 PostgreSQL 逻辑复制槽，目标确认从 1 到 2。BSON 文档 ID、集合 UUID、快照回执和日志代次均保留。原生测试覆盖提交后丢失确认、单次补确认、旧租约围栏、事务回滚、同名集合替换拒绝和暂停围栏。 [MongoDB 跨制品验收](../../../tests/mongodb-target-provider.py)
- **PE-19 历史起点与故障回执**。PostgreSQL 17.12 → Redis Streams 8.0.2 从原复制槽和日志续传，确认从 1 到 2，保留 5 条既有 Redis 记录和原指纹。候选制品也从新准备的合格历史槽启动。缺 Provider、谱系变化、起点过期及未确认位点被拒绝。ClickHouse 25.8.33.6 和 Doris 4.1.3 核对精确原生回执，拒绝不匹配的真实批次。删除目标原生提交回执后，核验与重开发布器均受阻，保留可见数据与订阅确认点。 [历史验收](../../../tests/postgresql-historical-start.py) · [原生故障回执验收](../../../tests/materialized-recovery-run.sh)
- **PE-20 多节点滚动装配**。通过 JDBC 共享控制面的独立 Controller、Agent 和 Worker 对接 MySQL 8.4.13 与 ClickHouse 25.8.33.6。无插件时，自动分配不生成任务记录，显式分配无 Worker 配置。已有任务在无插件与 SPI 不兼容时都保持原位点并释放 Worker 槽位，同一 Agent 的内置任务继续确认。装回兼容插件后复用原 Agent 及 H2 日志，目标确认从 1 到 3，租约代次从 1 到 2，原生目标 UUID、配置版本、原有 7 条回执和快照仍在。两种本地配置篡改均被拒绝。 [滚动验收](../../../tests/analytical-provider-rolling.py)

### 制品与范围

运行时代码冻结在 `24490f75c5ed71baebf798b6d1a115bea5be9a9e`。在隔离 Git 索引中加入或移除独立 ClickHouse 模块时，两侧 `runtime/` 树均为 `59dd27be9bcc6df9912a634a70cff36f45e70416`，仅示例模块的六个文件有差异。核心制品检查也确认示例 Provider 类位于外置 JAR。滚动验收使用同一已注册 JDBC Agent 和原 H2 数据目录。跨 Agent 迁移、Ratis 插件滚动、MongoDB 多成员选举、ClickHouse Keeper 及其他历史起点仍须按各自档案验收。

全库 SDD 检查通过。中英文源端兼容矩阵补齐 OSCAR、达梦和金仓，沿用原产品档案与验收状态。Java 21 `mvn verify` 通过，运行时 1,068 项测试中 31 项跳过，0 失败、0 错误。控制台 315 项测试及制品检查通过。使用同一候选还复验了 PostgreSQL 外部日志的连接检查、事务原子性、旧租约围栏和原 Worker 断点续传。 [外部日志复验](../../../tests/postgresql-journal-provider.py)

## PE-21 · 关系表全量写入 Parquet

Java 21 打包制品 SHA-256 为 `762ff04ff555a9fe14c9a6fb65979b4913d03d58e4575fdfc2b92bea87818823`。PostgreSQL 17.12 与 DuckDB 1.5.6 实测本地日志及独立 PostgreSQL 日志。全量导出并回读复合主键、UTF-8、空值、布尔、浮点、38 位定精度小数、日期、无时区时间戳、二进制和 JSON 文本。文件在最后一批到账前不可见。模拟文件发布后、回执写入前中断，重启沿用同一文件和摘要并补齐回执。SQL 工作区通过实际保存的 Parquet 连接读取两种日志档案的输出，核对 64 字符文件名和单文件查询约束。原文档源端、目标端与重启验收一并通过。 [原生验收](../../../tests/parquet-relational-native.py)

## 发布与扩展验收

阶段 3 源码合入 `main` 的 `dfa0803`。候选 JAR SHA-256 为 `67d9b3c9de089b11a669c5d540d61aaa5a86e479d709e7b3d9cea1f0065b68d6`。开发实例先在健康检查失败时回退到原镜像并复验 9 个任务的回执与连接绑定，重试成功后再次复验这 9 个任务。随后同样以 `762ff04ff555a9fe14c9a6fb65979b4913d03d58e4575fdfc2b92bea87818823` 部署 PE-21，并复验这 9 个任务。

- 独立 Controller、Agent 和 Worker 使用真实 MySQL 与 PostgreSQL，确认全量、增量和滚动重启续传。Chrome 158 使用打包界面通过 27 项检查。 [独立执行](../../../tests/global-control-pipeline.py) · [浏览器](../../../tests/ui/browser-smoke.mjs)
- ClickHouse 25.8.33.6 使用三数据副本和三 Keeper 投票节点。复验数据及 Keeper 多数派失联、原卷恢复、同一表 UUID、回执和 WAL 位点。 [ClickHouse 原生验收](../../../tests/postgres-source-run.py)
- MongoDB 8.0.38 的三成员副本集发生主节点切换。旧 Worker 的确认序号 1 由新 Worker 续至 2，保留集合身份和回执。三个成员使用同一个隔离容器内的独立 mongod 进程。 [MongoDB 原生验收](../../../tests/mongodb-target-provider.py)
- PostgreSQL 17.12 和 SQL Server 17.0.5065.9 复验历史起点、回放顺序、专用槽或数据库身份、不可用位点拒绝和原日志续传。SQL Server 使用单独装配的 13.2.1 JDBC 驱动。 [PostgreSQL](../../../tests/postgresql-historical-start.py) · [SQL Server](../../../tests/sqlserver-historical-start.py)
- 三个 Ratis 控制投票节点对接三副本日志。旧执行节点故障后，两次从独立日志恢复并更新目标围栏。失去数据多数派或候选超出 Worker 容量时，原任务归属和回执保持原位。 [Ratis 原生验收](../../../tests/ratis-worker-recovery.py)
- Ratis 控制面上的外部 PostgreSQL Text Provider 使用本地日志。滚动替换原执行节点时，缺少模块会保持位点和回执。装回相同插件后，存储配置的版本与文件摘要一致，原 Worker 日志继续投递。使用复制日志的自动接管验收采用内置 PostgreSQL 目标档案。 [Ratis Provider 验收](../../../tests/ratis-worker-recovery.py)
- PE-21 发布包也以同一 SHA-256 通过 Chrome 27 项检查、独立 Agent 原生 CDC 恢复和 29 个发行配置示例。

验收 PE-21 制品时，Docker 虚拟磁盘使用率达到 99%，隔离 Minikube 未能启动。该制品当时缺少原生和 Helm 两种 CSI 部署证据。后续 GaussDB 热修制品的完整验收见下节。商用数据库及消息系统的验收状态仍以对应 SDD 的档案范围为准。 [发行门禁](../../zh-CN/release-inventory.md#候选包功能验收)

### 2026-12-03 GaussDB 删列修复与 CSI 发布验收

候选 JAR SHA-256 为 `ba6537f50608877a29451267af2ece96259662d9d5e43b60b3e628236a3187e6`。开发实例验证了集中式 GaussDB 源端同一笔纯 DDL 事务对两张表各删除一列。自动处理从原日志断点重放到 PostgreSQL，目标结构和回执更新后继续增量同步，待应用事务归零。目标主键和原任务配置版本保留。Java 定向回归 12 项和控制台 315 项通过。

同一候选 JAR 在隔离的单节点 Minikube 上通过原生部署和 Helm 部署。两个部署均验证动态 CSI 卷、缩容后重挂原卷、配置滚动和 Secret 轮换。用上述候选和 PE-21 制品互换镜像，从原快照和 CDC 位点继续，无需手动启动。打包控制台的 Chrome 27 项检查、独立 Agent 原生 CDC 恢复和 29 个配置示例通过，同一候选的功能发行门禁通过。 [CSI 夹具](../../../tests/kubernetes-csi-runtime.py) · [候选包功能门禁](../../../tests/release-evidence-gate.py)

同一热修制品在 Kubernetes 1.31.0 双节点环境通过本地 CSI Worker 停机恢复。节点离线期间写入 PostgreSQL，节点恢复后沿用原 PVC 和快照，在新租约下继续采集并应用离线写入。独立 PostgreSQL 日志档案将日志库的 `idle_in_transaction_session_timeout` 设置为 10 秒。原 Worker 冻结后，另一节点从租约代次 1 接管到 2。原进程恢复后报告 `JOURNAL_LEASE_LOST`，新 Worker 继续应用同一复制槽的变更。NFS CSI 4.13.5 的 Helm 和原生部署均把同一个 RWO 卷迁到另一节点，沿用原快照，以新租约自动续传。 节点均在同一 Docker Desktop VM 内，独立宿主机和存储故障域仍待验收。 [双节点夹具](../../../tests/kubernetes-csi-runtime.py)

## PE-22 · 独立 CSV 全量连接器

Java 21 核心 JAR SHA-256 为 `2fa08fcfc13b60a37eb49511769b37cc6508e4bdd01bac739bfe02dd90c97b92`。首次验收时，CSV 位于 `connectors/examples/csv-file-provider/`。验收在仓库外用公开连接器 API 构建 Provider，JAR SHA-256 为 `25760dc8d5444e58a0a21f4b110430332db25bb7c267021125dc0c3ab6ba73ed`。核心包提供扩展契约，启动时从外部 JAR 发现 CSV 实现。CSV 现已归入正式产品目录。[CSV 模块](../../../connectors/products/lakehouse/csv/README.md)

- PostgreSQL 17.12 实测 CSV 双向全量。两种方向分别使用本地 H2 和独立 PostgreSQL 日志数据库，保存并绑定实际的源、目标和日志连接修订。四个任务均完成快照，回读 Unicode、分隔符、引号、换行、空字符串、NULL 和字面 `\N`。重复键在 CLI 预检时拒绝，目标 Schema 保持未创建。[原生验收夹具](../../../tests/csv-native.py)
- 受控中断发生在完整 CSV 文件可见后、日志回执落库前。第二个 JVM 从同一日志与快照续传，复用相同文件身份及 SHA-256，从 `BUILDING` 补记为 `COMPLETE`。本地与独立 PostgreSQL 日志各通过一次。[文件发布恢复夹具](../../../tests/csv/CsvPublicationNative.java)
- 同一核心以有无外部模块两种方式启动。缺插件时，源端与目标端预检都返回 `SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED`。装回模块后保留原生快照回执和文件指纹。连接器目录对源、目标、连接、SQL 工作区和日志能力均展示「已验证」。SQL 工作区按已绑定目录预览单文件，拒绝跨目录对象写法。[原生验收夹具](../../../tests/csv-native.py)
- 相同核心制品通过已有链路回归。PostgreSQL 17.12 → Redis Streams 8.0.2 从热修制品 `ba6537f5…` 升级后沿用原配置指纹、日志代次和复制槽，保留五条 Redis 原生记录，目标确认从 1 续至 2。原 Parquet 文档、关系表全量、两种日志和发布后恢复同样通过。[PostgreSQL 历史起点](../../../tests/postgresql-historical-start.py) · [Parquet 回归](../../../tests/parquet-relational-native.py)
- Chrome 158 从打包控制台创建 CSV 连接，加载同源 Logo，并在向导里分别保存导入和导出任务。SQL 工作区对选定文件执行有限行预览。[浏览器夹具](../../../tests/ui/browser-file-provider.mjs)

Java 21 全量回归 1,074 项，31 项按夹具条件跳过，0 失败、0 错误。控制台通过 315 项。将两份标注 CSV 已验证范围的操作指南装入 JAR 后，核对核心类和控制台代码与上述候选一致。更新后制品 SHA-256 为 `eafee57591a0ba183b8c5300d5468ff1258791b4735beb74151d30352c152258`，同一外部 Provider 复跑四条全量链路、发布恢复、Chrome 向导和工作区，29 个配置示例通过。
- 2026 年 12 月 4 日开发部署使用核心 SHA-256 `eafee57591a0ba183b8c5300d5468ff1258791b4735beb74151d30352c152258` 和上述独立 Provider。由已保存连接创建的 PostgreSQL → CSV 本地日志任务完成 3 行，CSV → PostgreSQL 外置 PostgreSQL 日志任务完成 6 行。Logo、挂载工作区与两端「已验证」标识通过核对。存量 GaussDB 任务保持运行，回执为 244，待应用事务为 0。验收任务和连接已归档。

### CSV 接入的 runtime 零差异

提交 `271925dbee785c5220ec898b0974584805ac2f84` 冻结通用挂载文件扩展点。接入提交 `4d4b67a7f40615d2992d3be6f8f2639b4e60e960` 只增加 `connectors/examples/csv-file-provider/` 下的 11 个文件。两棵 Git 树的 `runtime/` 均为 `d244c57d31ada0bd36fd9edfa22166acb40ac7e0`，`connector-api/` 均为 `6379d2e3b9124e40d75bc32ec689feb7eaad2a84`。以下命令返回 0 且无差异输出。

```sh
git diff --exit-code 271925dbee785c5220ec898b0974584805ac2f84 4d4b67a7f40615d2992d3be6f8f2639b4e60e960 -- runtime/ connector-api/
```

## 原生全量 Provider 迁移基线

旧核心制品 SHA-256 为 `2fa08fcfc13b60a37eb49511769b37cc6508e4bdd01bac739bfe02dd90c97b92`。对 OpenSearch、Qdrant 和 Apache AGE 的六个源端与目标端 V1 配置记录旧指纹。由旧控制台创建三份连接修订，读回六份脱敏任务配置，核对源与目标的「已验证」标识及同源品牌资源。以该持久目录和连接修订验收缺模块时的可见任务和配置查阅。[装配与兼容夹具](../../../tests/native-snapshot-providers.py)

### 原生全量 Provider 接入的 runtime 零差异

提交 `ef6fe44fa471dc02657fac0d2551a4249e296347` 冻结公共扩展点。该树使用 `-Drivomesh.nativeSnapshot.external=true` 构建适合外置装配的核心。接入提交 `838e2fb81d21d5499a5eba5920168f96915c331f` 仅增加 `connectors/` 下 OpenSearch、Qdrant 与 Apache AGE 三个正式 Provider 模块，共 21 个文件。两侧 `runtime/` 树均为 `5810898a5b877d4b8c484a07bb07d95aa647afdc`，`connector-api/` 树均为 `a66645c8addc60a7ffca8efec8a1d4b593892abd`。以下命令返回 0 且无差异输出。

```sh
git diff --exit-code ef6fe44fa471dc02657fac0d2551a4249e296347 838e2fb81d21d5499a5eba5920168f96915c331f -- runtime/ connector-api/
```

### 首次迁移的公共契约与外置装配验收

下列 Java 21 制品用于首次迁移验收。独立 Provider 通过 `ServiceLoader` 装载。

| 制品 | SHA-256 |
|---|---|
| 首次迁移外置核心 | `750030b1adc65fcaf0f322ece3419926aa8ff26cfca43ee1752a86994af64be8` |
| 首次迁移默认包 | `42f50e5c8a7df7bf584f158914909b62889fccf199e8772a570c758db677f4fa` |
| OpenSearch Provider | `ee7edef4a43a041d89b020826d530c325737696547daba73fb6678c1c050a2b9` |
| Qdrant Provider | `4c6493c9466b2eea36dce609a1af5646ed4fcf201c23f6a8a70b4def2f2b4508` |
| Apache AGE Provider | `aa6f21e37de49e4854027b2a055c3837116a9a98b72ae3dbdd06a44dbf24075e` |

- 首次迁移默认包与装齐三个模块的外置核心 均恢复旧制品登记的六个任务、三份连接修订和原指纹。原有源端、目标端及工作区能力、预检和目录类型、同源 Logo 摘要一致。Qdrant 的维度从 3 改为 4 后，旧制品和新制品生成一致的新指纹。
- 缺 Qdrant 时保留六个任务，两条 Qdrant 任务进入 `START_BLOCKED`。全部缺模块时，六个任务均保留并受阻。所缺角色在能力目录显示规划中，CLI 预检和 Worker 启动请求报告 `NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED`。直接读取受阻任务的配置返回原修订和脱敏 V1 文档，标为只读。既有任务和连接文件摘要保持一致。装回三个模块后恢复原任务和配置。[装配与兼容夹具](../../../tests/native-snapshot-providers.py)

目录调整前，首次迁移默认包对应的 Java 类与控制台资源已核对，Java 21 `mvn verify` 通过。运行时共 1,078 项，其中 31 项按夹具条件跳过，0 失败、0 错误。

### 原生版本与跨制品恢复

以下实测使用部署过的旧核心 `eafee57591a0ba183b8c5300d5468ff1258791b4735beb74151d30352c152258` 和首次迁移验收表中的外置核心及对应 Provider。

- **OpenSearch 2.19.3**。OpenSearch 与 PostgreSQL 17.12 在原生 ARM64 环境使用两种日志，验收双向全量。旧制品留下持久源快照、原生批次以及已封存的目标别名。新制品复用原日志、文档 ID、索引身份、目标别名及回执。发布前别名不可见。保存的 OpenSearch 连接通过限定索引的只读目录和 SQL 工作区。[OpenSearch 原生夹具](../../../tests/opensearch/verify-snapshot-provider.py)
- **Qdrant 1.16.3**。单节点稠密 Float32 Dot 集合与 PostgreSQL 17.12 在两种日志上完成双向全量。旧制品分别留下已持久化的源快照、目标批次回执和别名封存回执。新制品恢复这些边界，保留点 ID、向量、载荷、集合身份和别名。保存的 SOURCE 角色使用独立只读 Key，实际控制台校验集合目录以及带 UUID 游标的两页工作区查询。[Qdrant 原生夹具](../../../tests/qdrant-snapshot-provider.py)
- **Apache AGE 1.6.0**。PostgreSQL 16.10 上的 AGE 与 PostgreSQL 17.12 在两种日志上完成双向整图全量。接替旧制品时保留源图身份、顶点和边的端点映射。目标图已提交而日志回执未完成的场景中，从同一图及所有权回执补确认。保存的源端连接通过图目录和 SQL 工作区的只读 Cypher `SELECT`。[Apache AGE 原生夹具](../../../tests/apache-age-snapshot-provider.py)

验收覆盖以上版本在隔离环境中的全量快照和所列日志档案。

### 存量链路回归

首次迁移默认包从旧部署制品恢复 PostgreSQL 17.12 → Redis Streams 8.0.2 历史起点，保留原复制槽、配置指纹、日志代次和 5 条原生记录，目标确认从 1 续至 2。该默认包也通过 CSV 双向全量、两种日志、回执中断、Chrome 向导和 SQL 工作区。首次迁移外置核心通过 Parquet 文档及关系表全量、两种日志、文件发布恢复和只读工作区。[历史起点](../../../tests/postgresql-historical-start.py) · [CSV](../../../tests/csv-native.py) · [Parquet](../../../tests/parquet-relational-native.py)

### 正式目录装配复验

Java 21 从冻结 A 和接入 B 构建正式目录制品。Apache AGE 的服务声明为 `io.github.rivomesh.age.ApacheAgeSnapshotProvider`。三个产品的 V1 产品 ID 沿用原值。

| 制品 | SHA-256 |
|---|---|
| 正式目录外置核心 A | `5bc017e4c64b1dc528e780b4747422e5e9520e74c2073fd3c1c8e9d93f112c82` |
| 正式目录默认包 B | `a56eb5e64d87f1c73ef9b81c99119a65dc950c7336a9f418dddb56375f798da2` |
| OpenSearch Provider | `773360ee2099fc38eb822102de8cd289bafd823eed627389fcdb0e22dad8608a` |
| Qdrant Provider | `41a86b7d3c83036673e531e4edd12234717d72c64f8abb9598538abeb3fe224c` |
| Apache AGE Provider | `39be555dcdeca7708dd823b8b04b08160f79be7c5dc18d5ed903591091100f4c` |

默认包与装齐模块的外置核心保留六个旧任务、三份连接修订、原指纹、角色能力及同源 Logo。省去 Qdrant 模块时两条任务受阻，省去三个模块时六条受阻。受阻任务可见、脱敏配置可读，启动返回 `NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED`。装回模块后恢复原任务和连接。装配复验使用同一外置核心 JAR。外置核心和默认包各通过 29 个发布配置示例。正式目录外置核心通过 22 项 Java 21 定向回归，其中 1 项跳过，0 失败、0 错误。定向范围为原生全量注册、任务控制、连接注册和查询档案。[装配与兼容夹具](../../../tests/native-snapshot-providers.py) · [配置示例检查](../../../tests/release-evidence-gate.py)

目录调整前后的外置核心 32,584 个类、默认包 32,600 个同名类和两种装配的 326 项控制台资源逐字节一致。Apache AGE 的 9 个类在统一包名后也一致。正式目录默认包搭配原 CSV 示例 Provider，复验双向全量、两种日志、发布回执恢复、Chrome 向导和 SQL 工作区。[CSV 复验夹具](../../../tests/csv-native.py)

正式目录外置核心与三个独立 Provider 复跑了全部原生夹具。OpenSearch、Qdrant 和 Apache AGE 在本地 H2 与外置 PostgreSQL 日志上均通过双向全量，以及从旧制品持久快照和目标回执继续恢复。OpenSearch 的工作区、Qdrant 的原生目录与预览、Apache AGE 的保存连接目录与只读 Cypher 查询通过复验。[OpenSearch](../../../tests/opensearch/verify-snapshot-provider.py) · [Qdrant](../../../tests/qdrant-snapshot-provider.py) · [Apache AGE](../../../tests/apache-age-snapshot-provider.py)

### 产品目录归并复验

将九个模块归入 `connectors/products/` 后，从 Java 21 重新构建默认包、外置核心和可选 CSV JAR。逐字节比对默认包、外置核心和四个独立 Provider 的类文件、控制台资源、PNG 和服务注册。默认包和外置核心各通过 29 个发布配置示例。OpenSearch、Qdrant 和 Apache AGE 的六个存量任务保留原配置指纹，缺失模块时显示明确的阻断原因，装回后恢复。使用迁移后构建的 CSV JAR 通过 PostgreSQL 双向快照、两种日志、发布回执重启恢复、向导、同源 Logo 和 SQL 工作区实测。[装配与兼容夹具](../../../tests/native-snapshot-providers.py) · [配置示例检查](../../../tests/release-evidence-gate.py) · [CSV 原生夹具](../../../tests/csv-native.py)

Java 21 的 Maven 回归分两轮覆盖 178 个测试类，共计 1,084 项，其中运行时 1,078 项。31 项按夹具条件跳过，0 失败、0 错误。独立 CSV 模块通过 6 项单元测试。

### 契约边界

原生全量共用源端和目标端发现、连接、受限工作区、执行生命周期及重启接口。运行时管理同步日志、位点、回执存储和租约。OpenSearch 负责索引封存及别名发布，Qdrant 负责向量约束及集合别名，Apache AGE 负责图提交事务及边的端点映射。挂载 CSV 沿用 `SnapshotFileProvider`，由其管理文件封存与发布。

## 正式产品模块复验

PE-28 的目录归并候选 `cf1dacd5a2f2def92b503a932f4efed442ee89a697d559d93ca096a2abccf7d0` 通过 Chrome 和默认、外置装配检查。开发实例使用最终整合候选升级，沿用原数据卷，对照了 10 条存量任务的配置修订、连接绑定和目标回执。第一次升级时原有健康检查窗口短于 H2 审计链校验时间，回到原镜像并恢复就绪后，正式升级临时延长健康等待，保留完整审计校验。[开发部署入口](../../../deploy/development/refresh.sh)

PE-29 采用预拆分制品 `a6adb7bb8a59bc435f6be37c3af3042e03ccd54c609a3aef2a33ead37d9d2ac8` 和拆分后制品 `741f59488e5b0d50d4a5aedccb9a7c8189236089b53d561092e028b3a86353ec`。两个独立 JAR 分别注册分析目标，逐个装入和同时装入均通过。原 ClickHouse Atomic JAR 与重新构建的示例 JAR 均可加载。ClickHouse 25.8.33.6 验证 56 项原生流水线和 6 项目录及工作区检查。旧 Worker 建立的数据由新 Worker 沿用原日志代次、视图 UUID 和批次回执。Doris 4.1.3 验证旧制品接管、故障恢复、丢失 COMMIT 响应后的补确认和 5 项目录检查。ClickHouse 共享宿主机复跑将夹具等待上限从 90 秒延长到 240 秒。 [ClickHouse 流水线](../../../tests/clickhouse-pipeline-run.sh) · [Doris 流水线](../../../tests/doris-pipeline-run.sh) · [独立装配探针](../../../tests/analytics/AnalyticalModuleDiscovery.java)

PE-30 在单独构建的 Parquet Provider 上验证 PostgreSQL 17.12 文档导入、文档和带键关系表导出。默认包和外置核心分别验证本地 H2、外置 PostgreSQL 日志、已保存连接、独立 Worker 和受限 SQL 工作区。使用相同外置核心切换有无 Provider 与驱动时，缺失显示阻断，装回后保留原绑定和配置版本。跨制品恢复保留原位点、快照、所有权、文件摘要及两种日志中待确认的发布回执。原 CSV 独立 JAR 回归通过。 [Parquet 装配和发布恢复](../../../tests/parquet-relational-native.py) · [CSV 回归](../../../tests/csv-native.py)

整合候选的 Parquet 外置复验从不含 Parquet 模块的冻结树 `55aeaf817e4ff5329911e133dc1380a1d70bb47e` 构建核心 JAR `69e427820f545c0879cf38a044ae6c8bea9e74c692bdc2b9b5605c29ee734844`。在接入树 `9cb2871b9265307ec745134c6f3bfb4b9402ad35` 中，仅增加独立模块的文件。两个树的 `runtime/` 均为 `b571775f403b130701645cf8028b08109700534f`，`connector-api/` 均为 `4c73d9b745f642304f25f96c934366be99c83169`。缺插件与装回使用同一核心 JAR，独立 Provider 摘要为 `46bd95be6178cd453f3756a02b8dde4755da098f5cc553bd7ccdda808699f030`。

PE-31 在 MongoDB 8.0.38 单投票副本集和 PostgreSQL 17.12 上验证 MongoDB 源端。两种日志中的原任务各从序号 3 续至 5，保持 V1 指纹、日志代次、快照切点和集合身份，继续推进 resume token。实测两集合 80 次变更的原子事务及前后镜像。原 PostgreSQL 到 MongoDB 目标链路从 1 续至 2。 [MongoDB 跨制品夹具](../../../tests/mongodb-target-provider.py)

PE-32 在 Redis 7.4.2 与 PostgreSQL 17.12 上从旧制品生成的快照和日志恢复。本地 H2 和外置 PostgreSQL 各恢复 603 行和 7 个快照片段，核对二进制键值、过期时间、源切点、代次和回执。已保存的源端连接通过登录和 GET、SCAN 工作区。Redis KV 目标的 AOF 重启和 Redis Streams 的原消息位点接管均通过既有夹具。 [Redis KV 源端](../../../tests/redis-source-provider.py) · [Redis KV 目标](../../../tests/redis-target-provider.py)

PE-33 的整合源码提交为 `e4d4da58`，候选 JAR SHA-256 为 `4a2be22109bc75f3e5c297cda9aee5c96395733d18c5c35a46e9500493309363`。同一制品通过 29 个发布配置示例、Chrome 27 项、MySQL 8.4.13 独立 Agent 原生滚动续传 8 项，以及 Kubernetes v1.31.0 的 Helm、原生 YAML 各 4 项 CSI 验收。运行时整合回归覆盖 1,078 项，其中 31 项按夹具跳过。首次发现 1 项旧 Parquet 连接角色兼容问题，修复后最终源码通过 13 项连接角色和 52 项定向测试。原生 CDC 复验临时延长 MySQL 冷启动等待，并对特定 503 的只读查询重试。[发行门禁](../../../tests/release-evidence-gate.py) · [独立 Agent](../../../tests/global-control-pipeline.py) · [Kubernetes CSI](../../../tests/kubernetes-csi-runtime.py)

PE-34 在 JDK 21 上用同一份 460,255,232 字节、64,000 条记录的 H2 夹具交替测量。旧制品打开耗时 4.06 和 4.97 秒，候选制品耗时 2.33 和 1.97 秒，完整校验至原审计尾部。Docker 隔离数据卷装入 10,240 条审计记录和旧任务后，依次启动旧版、候选版、旧版。三次都通过 `/readyz`，保留同一审计库、原链哈希、任务配置修订和目标回执 1。4 项开发刷新回归覆盖候选制品校验失败后重新验证旧 JAR、数据卷和检查点。[刷新脚本](../../../deploy/development/refresh.sh) · [脚本测试](../../../deploy/development/test_runtime_artifact.py)

PE-35 的装配树为 `acfeb64648bfae5534c0f9befbf39546e9c6ae35`，对应 `2b12e187`。从该树移除 OpenSearch、Qdrant、Apache AGE 的三个模块目录可重建冻结树 `35c9bde4a8fd6a2ccdadd9ab144a6507506a799c`。两棵树的 `runtime/` 为 `e75a9bbc00f378df95f083dd1480938c71b769b5`，`connector-api/` 为 `4c73d9b745f642304f25f96c934366be99c83169`，差异仅为这三个目录的新文件。内置 JAR SHA-256 为 `9a4c04d5f9c22924a627adf1626ad2b3b2b41f63c7e28441fbaa43497d92b113`。外置测试使用同一无 Provider 的核心 JAR 验证缺装、部分装配、完整装配和恢复，核对 V1 指纹、同源 Logo 和缺模块状态。独立 Controller、Agent、Worker 使用 MySQL 和 ClickHouse 实库验证缺插件和 SPI 版本不兼容的节点拒绝，重新装配后保留原快照和日志，目标回执从 1 续到 3。[Provider 门禁](../../../tests/provider-release-gate.py)

PE-36 将 StarRocks 核心实现迁入 `connectors/products/analytical/starrocks/`，继续随运行时默认发行。使用 StarRocks 3.5.8-88ffb18 和 PostgreSQL 17.12 验证双向全量、角色连接测试、目录分页和 SQL 工作区。旧 JAR `4a2be22109bc75f3e5c297cda9aee5c96395733d18c5c35a46e9500493309363` 在写入原生分片后和写入原生发布完成回执后分别模拟日志更新中断。候选 JAR `df731c5b4e4e4412bc2979020db38bb6de35a23d3de6881007bc1fb24ad75379` 复用原 V1 指纹、日志身份、发布代次和快照 ID，在 H2 与 PostgreSQL 日志上均继续发布并保留两行合法的重复数据，旧租约被围栏拒绝。[StarRocks 模块](../../../connectors/products/analytical/starrocks/README.md) · [实库验收](../../../tests/starrocks-native.py)

整合复验在 PE-36 的同一候选 JAR `df731c5b4e4e4412bc2979020db38bb6de35a23d3de6881007bc1fb24ad75379` 上也通过 Provider 门禁。该轮以 `7922137c2bbf164b832022550853f94bafe5bdaf` 为冻结树，以 `3ff9e1dc30c3c32c80d8365c9e579b4c0dfe5bb4` 为装配树，运行时与 API 树分别保持 `06f9931f33b83fc7f9773ddf0b0415dac4687f42` 和 `4c73d9b745f642304f25f96c934366be99c83169`。差异仅包含三个模块目录下的 21 个新增文件。外置核心 SHA-256 为 `f4dc043ff62bef8881f6bf84052796f07a3c5f15eb6d49687170c392282bc5d5`。Java 21 运行时回归覆盖 1,081 项，其中 31 项按夹具跳过，失败和错误均为 0。29 个发行配置示例通过。

PE-37 统一了 7 个产品目录名，删除了退役的分析模块构建目录和 PostgreSQL 源码树里的空目录。保留 Maven 坐标、产品 ID 和 V1 YAML 字段。默认包和外置核心均完成干净构建，CSV 在新目录单独构建并通过 6 项测试。

PE-38 在候选 JAR `e607be24b2214c155a60fa77ca974673581c42cac07ba47825537feed5a8136e` 上核对 ClickHouse 和 Doris 的旧 V1 指纹、采集位置、快照行及目标结构，并复验 ClickHouse 原备份操作、丢回执恢复和替换保护。StarRocks 在 H2 与 PostgreSQL 任务日志上继续未完成的发布。PostgreSQL 验证了原逻辑槽、指纹、日志代次和 Redis Streams 回执，MongoDB 验证两种日志上的原任务续传、目录、工作区和任务结构，Redis KV 验证了原快照片段续传。CSV 和 Parquet 的实库文件链路，以及 29 个发行配置示例均通过。[分析库跨制品夹具](../../../tests/analytical-source-continuity.py) · [StarRocks 实库](../../../tests/starrocks-native.py) · [PostgreSQL 历史位点](../../../tests/postgresql-historical-start.py) · [MongoDB 续传](../../../tests/mongodb-target-provider.py)

冻结树 `800af39562df2b00ce3b198debccdbcf4a61dcd9` 与装配树 `ae07d2bc8efe477a995ed61ff7d147d5964a1e90` 仅相差 OpenSearch、Qdrant 和 Apache AGE 的产品模块文件。两树共用 runtime 树 `7d00f6f52b8a27ce36d444017e06e12c622f5865` 和 connector-api 树 `2cfbf5cf80f0398e754e23a98852c31645cae3a6`。外置核心 SHA-256 为 `c16c4bad8f0ec03763ed78be5c6dac2cba4dc2d8ec236029040c790927929718`。同一候选 JAR 通过缺插件和 SPI 不兼容的派发拒绝，以及原日志回执序号从 1 到 3 的恢复。[Provider 门禁](../../../tests/provider-release-gate.py)

运行时全量回归执行 1,081 项，31 项按夹具跳过。首次出现 1 项 Ratis 多节点历史指标故障，预期 HTTP 503，实际得到 HTTP 409。该用例在最终源码上单独复跑通过。最终源码另通过 62 项运行时定向测试和 4 项连接器契约测试。

## PE-39 产品模块独立装配与替换

使用不含产品实现 JAR 的构建依赖编译外置产品版核心，保留默认发行包。冻结核心 JAR 后，在独立构建目录为 12 个产品逐一重编 Provider，替换实现类名和各自的服务注册。冻结核心 SHA-256 为 `908d0c24dc9572312e2756023800ae50e59e781f7dc46e658bc001ea9ad8ecbd`，门禁记录的运行时和连接器 API 源码 SHA-256 为 `e041a8d780e2feff30f1f6a6e9b617a9843acd87b0c4fdceb85e89ce40cb885e`，默认包 SHA-256 为 `0c430aaee5109176b87be9cc5720723120c7bcf35ebe46ed663848d8cf8aa4ac`。比较的上版 JAR SHA-256 为 `e607be24b2214c155a60fa77ca974673581c42cac07ba47825537feed5a8136e`。

同一核心通过空产品、原始产品、逐个独立加载和完整替换产品四种装配。门禁确认核心 JAR 与源码摘要在验收前后一致，并逐一确认产品 JAR 中的类和服务注册未被打入外置核心。缺装角色显示规划中及对应的缺装码，装回后恢复原能力。10 份 V1 样例在上版、默认包及两种外置装配上的指纹、产品 ID、同步模式和日志标识一致。Java 21 运行时套件共 1081 项，31 项跳过，零失败。最终源码另通过 114 项聚焦 Java 测试、315 项控制台 DOM 测试、29 份发布配置及两种包的制品检查。 [装配门禁](../../../tests/product-bundle-isolation.py) · [装配说明](../../zh-CN/repository-layout.md)

PE-39 的零改动结论覆盖既有产品 ID 下的 JAR 装配与兼容替换。PE-39 验收时，核心仍执行 StarRocks 的任务准入和 SQL 工作区方言规则、Doris 的 V1 参数校验和基线编排，以及 PostgreSQL 的 JDBC 目标写入、日志事务、工作区权限检查和维护操作。这些职责的进一步迁移需要单独验收。 [任务配置](../../../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java) · [SQL 工作区](../../../runtime/src/main/java/io/github/rivomesh/platform/NativeSqlWorkspace.java) · [PostgreSQL 工作区写入](../../../connectors/products/relational/postgresql/src/main/java/io/github/rivomesh/PostgresWorkspaceWriteProvider.java)

外置核心的实库回归验证了 PostgreSQL 原逻辑槽、缺历史起点服务时的只读拒绝和原外部日志恢复，StarRocks 在两种日志上重放原分片和封存回执，ClickHouse 与 Doris 的目录、SQL 工作区、旧源位点及基线恢复，MongoDB 源端和目标端的全量与增量恢复，以及 Redis 键值源端的旧检查点和工作区。NATS JetStream 验证了控制台连接、源端 ACK 和 Worker 接管。默认包另通过 Redis 目标 AOF 恢复和 NATS 三节点目标回执验证。 [PostgreSQL 历史起点](../../../tests/postgresql-historical-start.py) · [StarRocks 回执](../../../tests/starrocks-native.py) · [ClickHouse 基线](../../../tests/clickhouse-existing-baseline-native.py) · [Doris 基线](../../../tests/doris-parquet-baseline-native.py) · [MongoDB](../../../tests/mongodb-target-provider.py) · [Redis](../../../tests/redis-source-provider.py) · [NATS](../../../tests/nats-ingress-run.py)

CSV 在同一外置核心上通过 CLI、控制台绑定、同源 Logo、独立 Worker、模块缺装和装回，并从中断的发布回执恢复。Parquet、OpenSearch、Qdrant 和 Apache AGE 在本地 H2 与外部 PostgreSQL 日志上通过双向快照和跨制品续传。实库范围为夹具所列版本和拓扑。 [CSV](../../../tests/csv-native.py) · [Parquet](../../../tests/parquet-relational-native.py) · [OpenSearch](../../../tests/opensearch/verify-snapshot-provider.py) · [Qdrant](../../../tests/qdrant-snapshot-provider.py) · [Apache AGE](../../../tests/apache-age-snapshot-provider.py)


## PE-40 现有产品的原生实现全部迁出核心

StarRocks、Doris、PostgreSQL 的工作区数据库枚举和连接准入查询由产品 Provider 提供。ClickHouse Provider 负责 HTTP 工作区的数据库查询及驱动错误分类。Doris 和 ClickHouse 的 V1 分析目标选项校验、基线限制与基线交付由 Provider 决定。任务范围的准入与草稿检查迁移覆盖 StarRocks、PostgreSQL、MongoDB、Redis、NATS JetStream 和 Parquet。PostgreSQL Provider 负责受限工作区原生会话、执行已授权写入、唯一约束恢复取证和目标写入见证。 [JDBC 工作区](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java) · [分析目标](../../../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalOperations.java) · [工作区写入](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceWriteProvider.java) · [JDBC 目标维护](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java)

全量迁移仍为部分完成。PostgreSQL 的通用 JDBC 写入器仍有原生类型、SQL 和形状检查分支。分阶段扩缩容、跨库路由、目标结构迁移和写入接管仍含产品原生操作。Redis Streams 的任务配置绑定和同步编排仍由核心负责，原生协议和目录读取由 Redis 产品模块负责。

首轮装配门禁使用核心 JAR SHA-256 `4ab994e580d4bfc15533c9c66202782a95f937545cefa42a4e89d58149e4d1bd`，验收期间的核心与连接器契约源码摘要为 `5c0ca1914ddffc500a328bd951c0c712a6906785972f502f70e80e4ed271848f`。核心通过无产品、原产品、逐个加载和完整替换 12 个产品的装配检查，10 份旧 V1 配置的任务标识和指纹一致。PostgreSQL 17.12 复验了原位点和回执续传、缺历史起点 Provider 时的只读拒绝、受限查询和授权工作区 DML 与 DDL。CSV 复验了 Logo、缺模块和装回，以及完整快照和中断恢复。 [装配门禁](../../../tests/product-bundle-isolation.py) · [PostgreSQL 位点](../../../tests/postgresql-historical-start.py) · [受限查询](../../../tests/connection-workspace-native.py) · [工作区写入](../../../tests/workspace-write-postgres-native.py) · [CSV](../../../tests/csv-native.py)

加入连接准入查询后的门禁复验仍通过 12 个产品和 10 份旧配置。最终外置核心 SHA-256 为 `67b17791fba9c899e2dffa6bd30e9ba8a59e72179979a3d45b4dba36c1f930ac`，核心与契约源码摘要为 `545bcb18623e99304dbfeea3532c2ceea682d722eddfc395cc190ebc8d782985`，默认包 SHA-256 为 `7653b72efe1c4fa49d1bbbb1da7b80804dc68e3b6f08d4b2653f4c02c47ed9a0`。该基线的全量 Java 回归记录 1,081 项，31 项按夹具条件跳过，零失败。最终改动复验 123 项，4 项按条件跳过，零失败。控制台 DOM 回归通过 351 项。

夹具复验覆盖 StarRocks 在 H2 和 PostgreSQL 日志上的原回执恢复、Doris Parquet 基线恢复、ClickHouse Backup 基线恢复、Redis 键值源端续传、MongoDB 双向恢复、Parquet 快照与 NATS JetStream Worker 接管。PostgreSQL 本机夹具另复验了见证随事务回滚和唯一约束证据读取。


本轮将 JetStream 保留路由的名称规则、认领键和探测时限交给 Provider。Ratis 继续提供原有的分布式认领事务，并使用兼容的认领键。PostgreSQL Provider 接管现有目标的接管目录检查、唯一约束安装和原生回执，以及 TRUNCATE 的外键检查、源端重置序列保护、目标位点证明和执行，以及普通哈希分区的创建、目录核验和布局回执。日志时钟、回执表检查、回执确认的空闲事务时限、日志对象盘点和重命名通过 PostgreSQL 日志 Provider 提供，兼容 PostgreSQL 目录的其他引擎共用对应实现。 [JetStream 验收](../../../tests/jetstream-ratis-target-addition.py) · [TRUNCATE 恢复](../../../tests/postgres-truncate-recovery.py) · [接管与唯一约束](../../../tests/nonempty-target-preview.py) · [日志迁移](../../../tests/postgres-hash-shards.py)

普通哈希分区迁移后的冻结核心 SHA-256 为 `660c1f5c20cbdee2f22b92d6aac7f1b2d02d7354082cda455250a062a732e12e`，runtime 与契约摘要为 `50a642f830ee22e289f57e3e8419072e60d7c544666e297633b8b59909d3bfa5`。12 个产品分别加载和整组替换通过，10 份旧 V1 配置的任务标识和配置指纹一致。Java 定向回归记录 111 项，1 项按夹具条件跳过，零失败。PostgreSQL 17.12 夹具验证了旧哈希布局改名和继续增量、外部日志对象迁移、唯一约束事务回执和 TRUNCATE 恢复。JetStream 2.11.8 夹具验证了 Ratis 保留路由认领和 Broker 重启续传。 [装配门禁](../../../tests/product-bundle-isolation.py) · [分区和日志迁移](../../../tests/postgres-hash-shards.py)

PostgreSQL Provider 进一步接管单事务分区扩缩容、分区换键，以及同库路由切换的加锁、物理移动、目录取证和重放回执。PostgreSQL 17.12 和 MySQL 8.0.42 验证跨 Schema 的六种分区数变化、占用保护、事务中途失败回滚、旧扩容回执以及 Worker 沿用原快照和位点。换键验证 PostgreSQL 重启后的提交回执重放和新分区键写入。外置核心加独立替换的 PostgreSQL JAR 也完成旧任务的正向和反向改名并继续增量。Java 定向回归通过 54 项，另一个 Ratis 快照用例首次遇到临时目录并发移除，单项复跑通过。 [分区维护实库入口](../../../tests/postgres-hash-shards.py)

本轮最终冻结核心 SHA-256 为 `7f73359089348776ca33d43cef4c4d539705066338fa949fea92c2bf8adfbb0a`，runtime 与连接器契约源码摘要为 `dbbd78364345206a08b2a6b36f9bbfaf96825bf0599d34a985c8f3fb8eccd9ae`。以这一份核心 JAR 验证无产品、原产品、逐个替换和整组替换。12 个产品通过发现与装配，10 份旧 V1 配置的任务标识和指纹一致。验收期间核心 JAR 和两处源码摘要均保持一致。 [装配门禁](../../../tests/product-bundle-isolation.py)

Redis Streams 的源端探测、消费组、位点解码、确认、写入、AOF 回执、保留断点上的目标引入标记和目录浏览均由 Redis 产品 Provider 提供。裸核心的 JAR 不含 Jedis 或 Redis Streams 原生类，缺模块时源端、目标端各自返回缺 Provider 错误。Redis 7.4.2 和 PostgreSQL 17.12 夹具用旧 Worker 写入原位点，并在 Redis 重启后由同一冻结核心加独立 Redis 和 PostgreSQL 产品 JAR 续传。验证包含目录选择、待确认记录重放、日志持久化后 ACK 和历史裁剪拒绝。Redis 8.0.2 与本地 H2 夹具由旧包留下原目标回执，用独立 Redis Provider 完成新增目标并通过进程中断、AOF 重启和原回执核对。 [源端接管验收](../../../tests/redis-ingress-run.py) · [目标回执和新增目标](../../../tests/local-redis-target-addition.py)

本轮冻结核心 SHA-256 为 `8b0e4895b2509924d0911c4b728daf71b3fc0c976c2d2e01439b7c4d317c4432`，runtime 与连接器契约源码摘要为 `63af26a7a1db22f8f835a5eab8783605abaebdef181675a0dfbf7cd50ed75663`。12 个产品逐个和整组替换通过，12 份旧 V1 配置的任务标识和指纹一致，覆盖 Redis Streams 源和目标。79 项定向 Java 回归通过。 [冻结核心门禁](../../../tests/product-bundle-isolation.py)

OpenSearch、Qdrant 和 Apache AGE 通过原生快照 Provider 声明源、目标各自的版本、拓扑、同步模式、验收状态和中英文说明。控制面采用同一规则生成能力目录。安装产品模块时，旧版与新版的能力说明、连接档案、Logo 和六份 V1 任务指纹一致。缺少产品 JAR 时保留任务和连接记录，能力显示为规划中，并撤下验收档案。恢复模块后原档案重新可用。 [快照产品装配验收](../../../tests/native-snapshot-providers.py)

OpenSearch 的验收档案还用同一个核心 JAR 比较了无 Provider、官方 Provider 和只更换档案标识的 Provider。能力 API 随产品 JAR 返回新的档案标识，核心 SHA-256 保持一致。MongoDB 和 NATS JetStream 的连接诊断下沉到各自模块，外置核心移除两种 SDK。NATS 实库复验源端和目标端认证拒绝及旧 Worker 位点接管。MongoDB 实库复验外置连接探测的正常登录、认证拒绝和连接超时，以及目标原回执续传。MongoDB 源端在本地 H2 和外部 PostgreSQL 日志上也通过旧 Worker 换版续传。 [NATS 实库入口](../../../tests/nats-ingress-run.py) · [MongoDB 实库入口](../../../tests/mongodb-target-provider.py)

本轮最终冻结核心 SHA-256 为 `011423a3d9871572de23b562d963d11a8184e80a02091f6650149d0f0188af6f`，runtime 与连接器契约源码摘要为 `6cf80753e39b77145e488ec9402b98ba8ad61e702e824946f6c19383828435de`。12 个产品逐个和整组替换通过，12 份旧 V1 任务的标识和指纹一致。定向 Java 回归 96 项中，95 项通过，1 项按夹具条件跳过。 [独立替换门禁](../../../tests/product-bundle-isolation.py)

OpenSearch、Qdrant 和 Apache AGE 共用原生全量的目标预检和回执进度语义。运行时按已安装 Provider 声明的错误前缀识别诊断码，Apache AGE 在产品校验中要求目标账号。控制台从能力目录读取原生全量的配对规则，并据此禁用不匹配的目标、增量模式和不支持的结构选项。旧 V1 产品 ID、Logo 路径和产品专属的表单与工作区提示仍用于兼容。 [快照产品装配验收](../../../tests/native-snapshot-providers.py) · [控制台回归](../../../tests/ui/console.test.mjs)

冻结核心 SHA-256 为 `b8cce7c4fb2002142c6a10c4365b19f8a345ab933bfb6ad65efde1a5b5f2a468`，runtime 与连接器契约源码摘要为 `0a6b40ebbfecef96de904e144f7ea9ba136210547443fc941578c92508c99ed4`。12 个模块逐个和整组替换通过，12 份旧 V1 任务指纹一致。OpenSearch 2.19.3、Qdrant 1.16.3 和 Apache AGE 1.6.0 与 PostgreSQL 17.12 的本地容器验收完成，使用独立产品 JAR 接管旧版保留的快照或原生回执。60 项 Java 定向测试和 352 项控制台测试通过。 [冻结核心门禁](../../../tests/product-bundle-isolation.py) · [OpenSearch](../../../tests/opensearch/verify-snapshot-provider.py) · [Qdrant](../../../tests/qdrant-snapshot-provider.py) · [Apache AGE](../../../tests/apache-age-snapshot-provider.py)

原生全量 Provider 可通过 `ConsoleHints` 提供连接地址示例、地址前缀、源对象选择方式、目标名称规则、工作区模板，以及中英文标签和诊断。控制台用统一的能力响应渲染向导、连接目录和工作区。诊断只接受该 Provider 错误前缀下的键，文案按纯文本渲染。未提供可选声明的旧模块使用通用提示。OpenSearch 和 Qdrant 向导的前缀检查与产品端共用规则，输入下划线时在提交前提示。 [快照装配入口](../../../tests/native-snapshot-providers.py) · [控制台回归](../../../tests/ui/console.test.mjs)

用冻结核心 `83d99ba6a6ca3fe179bf63da0702d7d90b555711ed46d0fd9a1b28c2f0047901` 在七种装配下验证原生全量控制台。工作树中 runtime 与契约源码摘要为 `1b28301c044afbfda8639b945357c26bd6b1a87e9f283836e0381ceb974dd53c`。只更换独立构建的 OpenSearch JAR 即可更新连接地址示例、英文端点标签和中文工作区提示，原能力档案、Logo 和六份 V1 任务保持一致。缺模块时能力接口移除对应的界面声明。12 个产品逐个和整组替换通过，12 份旧 V1 任务指纹一致。 [快照装配验收](../../../tests/native-snapshot-providers.py) · [冻结核心门禁](../../../tests/product-bundle-isolation.py)

60 项 Java 定向测试和 352 项控制台测试通过。OpenSearch、Qdrant 和 Apache AGE 通过本地容器的旧任务续传与原生回执复验。OpenSearch 首次启动超过夹具等待时间，延长本地夹具的就绪等待后复跑通过。 [OpenSearch](../../../tests/opensearch/verify-snapshot-provider.py) · [Qdrant](../../../tests/qdrant-snapshot-provider.py) · [Apache AGE](../../../tests/apache-age-snapshot-provider.py)

旧原生全量的三个逻辑产品 ID、旧 Logo 地址和历史字段格式由产品兼容目录描述。核心统一使用原生全量目标类型，并在导出、指纹和回执中保留原产品 ID。旧 Qdrant YAML 的 `qdrant.dimensions` 往返保持原结构，沿用 `vectorDimensions` 指纹字段。已安装 Provider 声明产品名称、分类、官网、Logo 及向导的整数参数，控制台从能力接口生成源端和目标端选项。Logo 从提供者所属的 JAR 加载，缺图时使用默认标记。独立评估目录作为数据资源发布，HTTP 路径保持兼容。核心测试使用通用夹具或动态产品列表，三种产品专属验证留在集成夹具中。 原生 JDBC 工作区从 Provider 取得驱动并初始化扩展，旧版模块可读取 V1 目录中的兼容驱动。任务建议保留连接所用的产品 ID，并按原生全量能力生成可选模式。 [V1 兼容目录](../../../connectors/products/search/opensearch/compatibility/META-INF/rivomesh/native-snapshot-v1.json) · [快照装配入口](../../../tests/native-snapshot-providers.py)

冻结核心 SHA-256 为 `7f64f084ddea9582e9c07784d3ceb06ec7e0d2ed3a4318b5df073e8b37e64b24`。runtime、连接器契约和兼容目录的源码摘要为 `9a94b6d17463d2d8911521a613637205678a2561b7705fa93b6853c956e49581`。12 个模块逐个和整组替换通过，12 份旧 V1 任务指纹一致。八种装配验证了旧配置、缺 Provider、缺 Logo 及恢复，独立替换 OpenSearch JAR 后名称、官网、连接示例、Logo 内容及其同源 URL 随产品 JAR 更新。60 项 Java 定向用例、5 项任务建议用例和 353 项控制台用例通过。搜索三个产品名在 `runtime/src/` 中均无匹配。 [冻结核心门禁](../../../tests/product-bundle-isolation.py) · [快照装配验收](../../../tests/native-snapshot-providers.py)

使用同一冻结核心替换三个产品 JAR，实库复验 OpenSearch、Qdrant 和 Apache AGE 源端全量、旧快照续传和目标原生回执恢复。Apache AGE 在移除旧枚举后也通过保存连接上的 Cypher 查询和图目录浏览。 [OpenSearch](../../../tests/opensearch/verify-snapshot-provider.py) · [Qdrant](../../../tests/qdrant-snapshot-provider.py) · [Apache AGE](../../../tests/apache-age-snapshot-provider.py)

CSV 的规划条目随连接器目录资源打包，现行能力、连接选项和 Logo 仍由 CSV Provider 提供。控制台筛选和排序测试通过。迁移前后包内 `adapter-roadmap.js` 逐字节一致，SHA-256 为 `007eaeb13fa2bae682d26abab1f1008b56d4ed373cef5bc2b701b8c20fd93fe2`。

Parquet 的 V1 产品 ID、连接浏览标识和旧图标路由由兼容目录维护。产品 Provider 提供角色验收信息、引导文案和同源 Logo。默认包与 SHA-256 为 `1caba9ef9c7a5fe789308976ae793f96048d93e5dd717a68dd2bc61e087de383` 的外置核心均通过 PostgreSQL 17.12 双向全量、本地 H2 和外部 PostgreSQL 日志、文件发布后回执恢复及只读工作区。两条旧任务在跨制品恢复后保留原指纹及发布身份。外置核心移除和恢复产品 JAR 时保留已存连接与版本，并分别显示缺模块和就绪状态。[原生复验](../../../tests/parquet-relational-native.py)

MongoDB 的 V1 标识、目录兼容和位点脱敏由兼容目录声明。能力、连接提示、同源 Logo、目标回执集合和工作区由产品模块提供。PostgreSQL 17.12 与 MongoDB 8.0.38 实测 CLI 预检完全一致，目标沿用原逻辑槽和持久日志，回执从 1 续至 2。源端分别在本地 H2 和外置 PostgreSQL 日志上跨制品恢复 Change Streams。外置装配通过单模块加载、整组替换和缺模块检查。此轮实库使用单成员副本集。[跨制品实库验收](../../../tests/mongodb-target-provider.py) · [装配门禁](../../../tests/product-bundle-isolation.py)

CSV 后续回归使用同一外置核心验证两向全量、本地及 PostgreSQL 日志、文件回执恢复、缺插件、Chrome 向导、同源 Logo 和工作区。Parquet 进一步核对 V1 预检仍显示原列类型，保留原任务的投影和指纹。[CSV 实库与 Chrome](../../../tests/csv-native.py) · [Parquet 原生夹具](../../../tests/parquet-relational-native.py)

JetStream 源任务的 V1 字段、位点身份字段、目录和发布能力由兼容目录和产品 Provider 声明。NATS 2.11.8 → PostgreSQL 17.12 验证连接探测与目录、日志持久化后 ACK、旧 Worker 接管和保留边界。三副本 TLS 夹具通过主节点更换、失去多数派时拒绝确认及恢复后的原事件确认。Ratis 保留流核对改为按产品档案调用，实测 Stream 与 Subject 认领、远程应用及 Broker 重启。本轮进一步将 V1 目标参数、回执复核和向导交给通用契约与连接器档案，旧协议字段留在兼容目录。Logo 由产品 JAR 提供，原同源地址继续可用。产品实库测试放在 tests，核心源码与核心测试不含 JetStream 产品引用。[源端接管](../../../tests/nats-ingress-run.py) · [三副本夹具](../../../tests/nats-cluster-run.py) · [Ratis 新增目标](../../../tests/jetstream-ratis-target-addition.py)

冻结核心 SHA-256 为 `96470bc2d5b5b308894d8071ea1e491a43ff8f0a6a21c599cc9f89f814eaa3b5`，验收前后 runtime、connector-api 与兼容目录的源码摘要为 `48589db72b3d971ee83a3f41bb8007b877932dc2aa2fd61ac7ae0349ccea4953`。原 Provider 与独立重编的 Provider 返回相同的 V1 源、目标指纹。控制器可读旧连接修订、写入新修订，旧版控制器可回读。无插件时任务给出缺 Provider 错误且能力降级为规划中。单独去除 Logo 后两端仍保持已验证，Logo 地址返回 404。外置 Worker 从原 H2 日志继续投递，将原原生确认序号从 1 推进至 2。回执复核、缺口通知和显式跳过保留各自的业务确认序号。PE-40 仍为部分完成。 [冻结核心门禁](../../../tests/jetstream-provider-boundary.py) · [旧任务接管](../../../tests/message-connector-legacy.py) · [回执及恢复](../../../tests/materialized-recovery-run.sh)

Redis 键值和 Streams 的能力档案、品牌资源、端点身份及工作区由 Redis 模块提供。Streams 使用通用 V1 消息配置、采集、回执复核和停机新增目标契约，站点保留原 V1 字段、选项和同源 Logo 地址。冻结核心 SHA-256 为 `b9671d1a22161ca9dba95a9d17c5ac19f80b0d53a928be4d13698b7516f551fa`，runtime、connector-api 和兼容目录的源码摘要为 `cbdf597de04613cdd6d627794953d7245c62b97db301c011e7514cb2fb2aa05e`。无 Redis JAR 时四个任务角色均给出缺 Provider 提示。原模块与独立重编模块的四份旧任务指纹一致，新模块在同一外置核心上完成源端接管和本地 H2 停机新增目标。键值全量、AOF 续传、GET 和 SCAN、Streams 回执复核、补发、跳过和 AOF 副本接管均通过。定向 Java 通过 105 项，控制台通过 355 项。[外置冻结门禁](../../../tests/redis-provider-boundary.py) · [键值采集](../../../tests/redis-source-provider.py) · [键值目标](../../../tests/redis-target-provider.py) · [Streams 采集](../../../tests/redis-ingress-run.py) · [停机新增目标](../../../tests/local-redis-target-addition.py) · [AOF 副本接管](../../../tests/redis-promotion-run.py)

StarRocks 的源、目标验收档案和 Logo 由产品模块提供。核心通过通用目录快照契约启动读取和写入、检查目标、列出结构以及校验投影名称。冻结核心 SHA-256 为 `91b8337dd2a6603f3392504e8e4eced9dfbb6da5870516757bd5e34ea575dec7`，源码摘要为 `c7b9b5f8cb3d6d5e442e9eff2b20ff9053dd8e8580b2aaf30c74b5b76d2bef13`。无模块时两个角色显示规划中且无 Logo。原模块和独立重编模块均显示已验证，并通过原同源 Logo 地址核对原图。外置核心配合独立重编的模块通过 StarRocks 3.5.8 实库测试，使用原 H2 和 PostgreSQL 日志恢复旧快照片段与封存回执，保存的源和目标连接通过目录及 SQL 工作区。Java 定向测试通过 93 项，最新控制台定向测试通过 4 项。V1 产品枚举、部分 JDBC 连接档案和向导规则仍待迁移。 [StarRocks 实库回归](../../../tests/starrocks-native.py)

StarRocks 的源端和目标端迁移已完成。产品模块提供连接档案、连接检查、工作区方言、目录与向导提示。历史 V1 产品 ID、连接档案和旧 Logo 地址保留在兼容目录。`runtime/` 源码、测试及构建配置搜索产品名均无匹配。冻结点取在上述扩展点和兼容处理完成后。核心 JAR 的 SHA-256 为 `2fc22fd56d1a457e812f8d278965888ad2c5308dc6a02f1ee4578cf6deb5f7a1`，runtime、connector-api 和兼容目录的源码摘要为 `9aec093b65dfc70b484299a9fb7b7ef55a2b4f7c6b658c3bf82f001a487bac31`。原模块、独立重编模块、缺模块及缺 Logo 四种装配复用同一核心，两项摘要均保持一致。两个旧 V1 任务保留配置指纹、任务修订和保存的连接修订。缺模块时任务可见且只读阻断。仅缺 Logo 时两种角色仍为已验证，同源 Logo 路径返回 404。 [产品模块](../../../connectors/products/analytical/starrocks/README.md) · [V1 兼容目录](../../../connectors/products/analytical/starrocks/compatibility/META-INF/rivomesh/catalog-snapshot-v1.json)

冻结核心加载独立重编的 StarRocks 和 PostgreSQL 产品 JAR，在 StarRocks 3.5.8 和 PostgreSQL 17.12 验证双向全量、CLI 预检、保存连接的角色检查、列目录分页与工作区 SQL。旧版留下的源快照基线、日志代次和目标分片与封存回执，在 H2 和 PostgreSQL 两种日志中均可继续使用。Java 21 下从控制台绑定源库、目标库和 PostgreSQL 外部日志，两个方向各由独立 Worker 完成 2 行全量。导出配置保留原绑定修订。控制台通过 321 项测试，连接与工作区通过 36 项独立测试。Java 21 完整构建报告 1,090 项运行时用例，其中 31 项按环境跳过，0 失败、0 错误。默认包和外置核心的制品门禁均通过。 [实库夹具](../../../tests/starrocks-native.py)

ClickHouse 的旧回执审阅命令和维护锁使用通用恢复代码及兼容目录。使用默认包 `617eecb518536d27aaa40bc3c9bd10050a8d3bb27f061b3b47e9ab9f50d2e557` 实测旧命令仍返回原错误码。ClickHouse 25.8.33.6 回归通过原生回执核验、跨批次拒绝和 COMMIT 回执缺失后的恢复阻断，保留原数据和确认位点。ClickHouse 的其余专属链路仍待迁移。 [恢复兼容目录](../../../connectors/products/analytical/clickhouse/compatibility/META-INF/rivomesh/target-recovery-v1.json) · [原生回执回归](../../../tests/materialized-recovery-run.sh)

Doris 与 ClickHouse 的旧产品 ID、参数组、Logo 地址和命令保存在兼容目录。产品模块提供源端连接和目录、SQL 工作区、目标参数与基线、品牌和向导。分析库恢复通过共享执行租约及回执契约调用原生步骤。两种产品名称在 `runtime/src` 与 `runtime/pom.xml` 中均无匹配。 [分析目标 V1 目录](../../../connectors/products/analytical/doris/compatibility/META-INF/rivomesh/analytical-target-v1.json) · [恢复命令目录](../../../connectors/products/analytical/clickhouse/compatibility/META-INF/rivomesh/target-recovery-v1.json)

在合并包 `5f71ca48e7fdc71c6ad2bb416aa8533e8dde834f0aee6a5dafbcc1fa068eacee` 上复验 ClickHouse 25.8.33.6 和 Doris 4.1.3。两种产品沿用原 V1 指纹、原生源位点、快照行及目标结构。ClickHouse 实库目录与 SQL 通过 7 项检查，Doris 通过 6 项。Doris Parquet 基线另通过 10 项，包括原生封存、两次重启、原回执续传及保留原表。ClickHouse 维护回归通过 11 项；基线夹具在独立叠加包上通过 13 项。 [ClickHouse 实库](../../../tests/connection-catalog-clickhouse-native.py) · [Doris 实库](../../../tests/connection-catalog-doris-native.py) · [Doris Parquet 基线](../../../tests/doris-parquet-baseline-native.py) · [ClickHouse Backup 基线](../../../tests/clickhouse-existing-baseline-native.py)

PostgreSQL 的 V1 采集配置、历史起点字段、目标产品 ID 和维护命令由兼容目录解析。产品 Provider 提供采集设置绑定、工作区、日志方言和事务锁、目标权限与 DDL、原生维护步骤。核心管理任务版本、切点、租约、授权和跨库提交顺序。PostgreSQL 17.12 与 Redis 8.0.2 实库使用上述合并包从旧日志续传，目标确认序号从 1 进至 2，保留原槽和 5 条 Redis 回执记录，缺历史起点服务时保留原槽。增量 TRUNCATE 与级联恢复通过 8 项回归，覆盖原 WAL、失败回滚及批准边界。工作区及控制台验证通过 358 项测试。 [采集 V1 目录](../../../connectors/products/relational/postgresql/compatibility/META-INF/rivomesh/database-source-v1.json) · [维护命令目录](../../../connectors/products/relational/postgresql/compatibility/META-INF/rivomesh/jdbc-maintenance-v1.json) · [历史起点实库](../../../tests/postgresql-historical-start.py) · [截断恢复实库](../../../tests/postgres-truncate-recovery.py)

Doris、ClickHouse 和 PostgreSQL 的替换验收从扩展点及 V1 兼容处理建成后冻结。同一次 Java 21 构建的外置核心 SHA-256 为 `4b18ccf0fe16154b4d17f19bc43d01095ec1f541f02d1f2b29796dd42f1d2e7d`，`runtime/`、`connector-api/` 和兼容目录的源码摘要为 `e944ea0aa98528ee5b149b9c5f78b1ef6d1357051361a2905e1981b581d75923`。用冻结后的 API 独立重编三个产品模块，更换各自的 ServiceLoader 实现类，再以原模块、替换模块、无模块、无 Logo 四种方式启动同一个核心。验收前后两项摘要一致。10 份旧 V1 配置的指纹、任务范围和回执标识一致，保留 7 份旧任务和 3 个保存连接的修订。缺模块时相应任务可见且禁止启动。只移除 Logo 时相应角色仍可用，原同源 Logo 地址返回 404。

默认与外置产品制品门禁均通过。定向 Java 回归 214 项通过，2 项依赖环境变量的用例跳过。控制台与工作区 359 项通过。最终默认包在 PostgreSQL 17.12 上通过 8 项截断与级联恢复检查。在迁移过程中另用实库核对事务隔离、跨库切换和目标回执。GaussDB 等数据库仍共用 PostgreSQL 协议原语和历史格式。 [制品门禁](../../../tests/verify-artifact.py) · [产品替换验证入口](../../../tests/product-bundle-isolation.py) · [跨库切换](../../../tests/postgres-cross-database-route-execution.py)

上述冻结核心加载独立重编的产品模块后，ClickHouse 25.8.33.6 和 Doris 4.1.3 实库分别通过 7 项和 6 项检查，保留旧版任务的 V1 指纹、源位点、快照行和目标结构。PostgreSQL 17.12 使用替换模块从原逻辑槽续传，目标确认序号从 1 进至 2，保留已有的 5 条 Redis 记录。最终默认包通过 PostgreSQL 跨库切换、两桶扩至四桶的原生故障恢复和 Ratis 执行节点接管，重启后四个订阅沿用原切点并确认至第 3 笔。控制面的 PostgreSQL 存储和 GaussDB、openGauss 共用的协议原语仍属于基础设施。 [ClickHouse 实库](../../../tests/connection-catalog-clickhouse-native.py) · [Doris 实库](../../../tests/connection-catalog-doris-native.py) · [PostgreSQL 续传](../../../tests/postgresql-historical-start.py) · [分桶扩容](../../../tests/postgres-bucket-exchange-native.py) · [Ratis 接管](../../../tests/postgres-bucket-expansion-ratis.py)

冻结核心搭配原 ClickHouse 模块通过 13 项原生 Backup 基线及恢复检查，最终默认包通过 Doris Parquet 基线的 10 项原生检查。PostgreSQL 两桶交换验证了部分提交后原回执和原切点的恢复，Worker 重启后继续消费 MySQL GTID。临时容器已清理。 [ClickHouse Backup](../../../tests/clickhouse-existing-baseline-native.py) · [Doris Parquet](../../../tests/doris-parquet-baseline-native.py) · [两桶交换](../../../tests/postgres-bucket-exchange-native.py)

## PostgreSQL 跨库切换存储契约

2026 年 12 月 4 日，本地 PostgreSQL 17.12 双库夹具先后在默认包和外置核心加独立 PostgreSQL 产品 JAR 上各通过 11 项检查。覆盖原切点、切换预留、目标回执、已准备事务围栏、中断后的提交与回滚，以及恢复后仅从候选库继续投递。外置核心 SHA-256 为 `e296eb5a24f10bfeea40ff723d1d1cd9598db97ea56bf7325235615476ebe209`。同一核心去掉产品 JAR 时找不到 PostgreSQL Provider，装入后从独立 JAR 加载 `CutoverStore`。81 项 Java 定向测试与 326 项控制台测试通过。 [跨库切换实测](../../../tests/postgres-cross-database-route-execution.py)

## JDBC 目标回执指纹迁移

PostgreSQL 17.12 实库通过同库双订阅路由及反向切换、跨库切换、分桶交换与四桶扩容、分阶段重分区、换键和新增目标。MySQL 8.4.13 夹具用上一制品建立同库切换的初始快照和回执，用本轮制品从原切点继续。新增目标分别通过单机预审和 PostgreSQL 回执更新，以及 Ratis 管理的 Kafka 追加与 Broker 重启。86 项 Java 定向测试通过，包括拒绝失效的指纹、世代、序号和租约代次，以及由调用方回滚目标回执。

外置核心 SHA-256 为 `5a8b43bd495be1b16df43d9b0b98794ea62e4035025b008d293c62f967a6da5f`。同一核心分别验证缺模块，以及从独立 PostgreSQL JAR 加载回执能力并通过 11 项跨库切换检查。 [同库及分区夹具](../../../tests/postgres-hash-shards.py) · [分桶夹具](../../../tests/postgres-bucket-exchange-native.py) · [跨库切换夹具](../../../tests/postgres-cross-database-route-execution.py) · [Kafka 新增目标](../../../tests/kafka-ratis-target-addition.py)

## JDBC 目标回执布局迁移

2026 年 12 月 5 日，回执表和归属表使用同一个 JDBC 布局契约。Provider 提供订阅回执、归属行、当前布局和写入围栏检查。运行时持有原日志租约与切点，核对参与订阅和回退凭证，并负责事务提交。PostgreSQL 产品使用原生布局实现，openGauss 使用共用的目录兼容实现。CLI 入口、原生回执标识及历史错误码继续兼容。

PostgreSQL 17.12 真库使用旧 Worker 生成兼容夹具。回执改名覆盖共享 Schema、活动租约拒绝、名称冲突回滚、表 OID 与依赖视图保持，以及两订阅沿原回执从序号 1 续至 2。归属表改名和回退使用外置核心及独立编译的 PostgreSQL 模块，保留表与索引 OID，并验证同伴单独推进后原回退凭证失效。openGauss 7.0.0-RC3 在已停止的夹具上重建旧物理布局，验证回执和归属表的迁移、回退、原对象身份及重启续传。 [PostgreSQL 迁移入口](../../../tests/local-journal-migration.py) · [openGauss 路由夹具](../../../tests/table-routing-native.py)

冻结的外置核心 SHA-256 为 `a27930365d00783867b53d3db41a0f8d4626150a1bc9659b6a5fc76accbcf930`。同一核心分别验证未装模块和装入重新编译的替换模块。外置 Worker 使用相同核心执行归属表迁移。独立编译前后的 `runtime/`、连接器 API 和兼容目录源码摘要均为 `00724f0bfdc1675d7a279308038dadb792d4fde4382ddd920d1a1a7f25eb0ff4`。默认包和外置核心制品门禁通过，Java 定向测试 82 项通过。PostgreSQL 17.12 跨库切换的 11 项回归覆盖物理身份、预备事务、两端重启和原切点续传。 [制品门禁](../../../tests/verify-artifact.py) · [跨库切换夹具](../../../tests/postgres-cross-database-route-execution.py)

## 离线新增目标与切点回执契约

2026 年 12 月 5 日，PostgreSQL 产品模块接管原目标事务与快照回执的查询、旧跳过回执列识别、应用时的行锁，以及外部日志订阅起点的列迁移。离线新增目标和跨库切换预检共用 `JdbcTargetMaintenance.CutReceipts`。运行时将租约、回执与快照核验、配置指纹更新及订阅登记保留在同一事务中，由调用方提交或回滚。CLI 命令、控制台入口、既有错误码与 H2 日志格式沿用原契约。 [切点回执契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java) · [订阅起点契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java)

PostgreSQL 17.12 单机实测覆盖无跳过列的旧回执、跳过列不完整时阻断、已有跳过记录时阻断，以及事务回执和快照回执被锁住时的只读预检。CLI 和控制台从同一个切点审阅。故意让目标指纹写入失败后，旧配置仍能读取原日志。成功新增后重试继续返回原切点。Kafka 4.1.2 在三成员 Ratis 下验证新增目标、原生投递回执和 Broker 重启。H2 和 Redis 8.0.2 分别用上一版制品和本版制品生成初始回执，实测 CLI 与控制台在提交前后中断、Redis 进程重启以及旧订阅由序号 1 续至 3。 [单机夹具](../../../tests/roles/TargetAdditionNative.java) · [Kafka 夹具](../../../tests/kafka-ratis-target-addition.py) · [H2 与 Redis 夹具](../../../tests/local-redis-target-addition.py)

以切点契约和运行时调用点建成后的外置核心为零差异基线。核心 JAR SHA-256 为 `3f1f59ccbd5b6fecba308d10170f0df63efdbe634988cc7ad70bd704bd721a84`，`runtime/`、`connector-api/` 与兼容目录的源码摘要为 `5159cc94e5a72e2343443633cb3b07d330d5d3237c3a244cc843c98668f88910`。使用该核心独立重编 PostgreSQL 产品，替换 JDBC 目标与外部日志两个 ServiceLoader 实现。裸核心缺少两个服务，装入替换 JAR 后，两项能力从同一个独立 JAR 加载。两项摘要复核一致。默认包和外置核心制品门禁通过，Java 定向测试 70 项通过。PostgreSQL 双库切换在默认包与外置组合上均通过 11 项实库检查，包括两端重启、预备事务、原切点续传和旧回执一致性。 同一个外置组合也通过 Kafka 新增目标、Ratis 审批提交及 Broker 重启。 [制品门禁](../../../tests/verify-artifact.py) · [跨库切换夹具](../../../tests/postgres-cross-database-route-execution.py)

## 跨库路由的目录与日志回执契约

2026 年 12 月 5 日，跨库路由预检、执行和恢复使用通用 `CrossDatabaseRoute` 编排。回执表名、归属表布局、物理对象和恢复见证的解析经 JDBC Provider 执行。外部日志 Provider 读取源事务回执，并在数据库内将可返回的规范化事务限制在 2 MiB。运行时校验事务投影、配置指纹、快照基线与持久切点，并协调原有两阶段提交和恢复。分桶交换和四桶扩容复用物理对象查询及归属布局。 [JDBC 路由契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcCrossDatabaseRoutes.java) · [日志回执契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java)

PostgreSQL 17.12 默认包通过 12 项双库切换检查。上一版 JAR 导出的 V1 计划由本版校验并用于执行和回退，保留原摘要、切点和回执。实库另验证旧归属表阻断、超过 2 MiB 的多字节事务、已回收事务只保留不可变回执，以及 Ratis 只读恢复观察。MySQL 8.4.13 作为真实源端，以独立 Worker 验证后续 UPDATE 和 DELETE 仅到达新目标。分桶交换和三节点 Ratis 四桶扩容均通过，Worker 重启后订阅由原切点继续。 [跨库切换夹具](../../../tests/postgres-cross-database-route-execution.py) · [恢复观察](../../../tests/postgres-cross-database-route-recovery.py) · [MySQL 实源切换](../../../tests/postgres-cross-database-route-mysql-native.py)

外置核心以契约和调用点改造完成后的工作树为零差异基线。核心 JAR SHA-256 为 `8cc5431d1f16acbbc8b4c6ac9ea70b56e6991155b1a4ea7bdda1a437d91b0e98`，`runtime/`、`connector-api/` 和兼容目录的源码摘要为 `fb00d80f11bc66d5a0a17d1715aeb745838282a7ed0d14b5898b4a8d19b043c0`。同一核心分别验证缺 PostgreSQL 模块以及装入独立重编的目标和日志 Provider，两项摘要在验收前后相同。外置组合通过 11 项双库切换、只读恢复观察及日志位于第二桶的四桶扩容。默认包和外置核心制品门禁通过，Java 定向回归通过 70 项。 [制品门禁](../../../tests/verify-artifact.py) · [分桶夹具](../../../tests/postgres-bucket-exchange-native.py) · [Ratis 扩容夹具](../../../tests/postgres-bucket-expansion-ratis.py)

## 同库路由与哈希布局契约

2026 年 12 月 5 日，同库的表和分区迁移通过 `JdbcRouteMaintenance` 查找占用对象、移动物理关系和返回限定名称。通过 JDBC 目标方言校验和创建归属表，并通过维护契约检查对象身份和外键。哈希分区改名、扩缩容、分阶段发布及换键共用 Provider 解析的布局回执。运行时负责停止与排空检查、订阅校验、指纹更新和原子提交，沿用已有的命令、错误码、回执位置和结果格式。 [路由维护契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcRouteMaintenance.java) · [目标方言契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetDialect.java)

PostgreSQL 17.12 和 MySQL 8.4.13 的实库夹具使用上一版 Worker 建立快照与双订阅回执，再用本版应用、重试和反向切换。验证了目标表占用、旧归属表、索引冲突和同伴订阅未排空时保留原切点。 两个叶分区同时移动时，第二个叶分区的索引冲突会回滚第一个叶分区和两处归属预留。该夹具使用同时移动父表与扩容的配置验证阻断，符合已支持原地改变分区数量的行为。哈希父表改名保留表、索引与约束 OID，分阶段扩容和换键在 PostgreSQL 重启后核对原回执，独立 Worker 从原快照继续处理 MySQL 事务。 [同库路由与哈希夹具](../../../tests/postgres-hash-shards.py)

同一外置核心分别以缺模块和加载独立 PostgreSQL JAR 启动。替换 JAR 重新编译目标和日志两个 ServiceLoader 实现。同库双订阅读取上一版 Worker 的快照与回执，三节点 Ratis 从 PostgreSQL 已提交但控制面尚未发布的状态恢复四分区布局，双库切换另通过 11 项回归。核心 JAR SHA-256 为 `0b560614633f6e88cc9ce0dde173007de733991882a321f670f1bc3ea36e7ed7`，`runtime/`、`connector-api/` 和兼容目录的源码摘要为 `aea908c771213c6af797c7e333e21be12a7b0e0b48a88d91a58cc0c17f63fec1`，验收前后两项摘要一致。默认包和外置核心制品门禁通过，81 项 Java 定向回归通过。 [跨库夹具](../../../tests/postgres-cross-database-route-execution.py) · [制品门禁](../../../tests/verify-artifact.py)

## 跨库分桶的行流与拓扑契约

2026 年 12 月 5 日，跨库分桶交换和四桶扩容共用 `JdbcBucketMaintenance`。PostgreSQL 产品模块检查物理系统与目录的配对关系，按键顺序读取原生行镜像，并在调用方事务内写回。运行时按字节和行数限制审阅数据，验证分桶余数、快照回执和审阅摘要，记录提交决定并让日志宿主最后提交。两条 CLI 命令的命名、原生预备事务前缀及恢复见证位置沿用原格式。 [分桶维护契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcBucketMaintenance.java)

使用 PostgreSQL 17.12 和 MySQL 8.4.13 验证默认包与外置核心加独立 PostgreSQL 模块。两种装配均用上一版 Worker 建立源快照和订阅回执，两版审阅命令为同一切点生成相同摘要。四桶扩容会拦截库名合法但物理系统配对错误的配置。两种装配均通过分桶交换、四桶扩容中断恢复及 Ratis 节点接管，四个订阅从原切点续至序号 3。另通过 12 项跨库路由检查和 81 项 Java 定向回归。 [实库分桶夹具](../../../tests/postgres-bucket-exchange-native.py) · [Ratis 扩容夹具](../../../tests/postgres-bucket-expansion-ratis.py) · [跨库路由夹具](../../../tests/postgres-cross-database-route-execution.py)

以改造后的外置核心为零差异基线。JAR SHA-256 为 `b6cfa765026a0fed7500d04721e28f3bab953c2fe7c01225b4bcf76b23fc3b17`，`runtime/`、`connector-api/` 和兼容目录的源码摘要为 `8b0c35556d26a5912947f57df08c63c92997ffd3270eecb46b86c4a0cb768c22`。同一核心分别验证缺模块和装入重新编译的目标与日志 Provider，接入和实库验收前后两项摘要一致，默认包与外置核心制品门禁通过。 [制品门禁](../../../tests/verify-artifact.py)

## PostgreSQL 的 DDL 恢复、目标初始化与连接会话

2026 年 12 月 5 日，MySQL、GaussDB 和 Oracle 到 PostgreSQL 的 DDL 恢复由目标 Provider 提供目标连接与会话，由日志 Provider 提供协调连接的会话、写入安全检查和物理回执探测。运行时保留审阅计划、日志围栏、原断点和提交顺序。普通 Worker 通过 `JdbcTargetDialect.Bootstrap` 创建 Schema、初始回执、业务表与索引，并复用目标方言的归属表初始化。回执迁移从 `JdbcReceiptLayout` 读取新旧名称、限定名和归属表改名规则。 `JdbcSessionProvider` 为 PostgreSQL 驱动提供会话初始化，裸核心与 GaussDB 兼容连接使用同一 PG 协议会话实现。外部日志的物理发布能力取自任务绑定的日志 Provider，V1 配置沿用原默认产品解析。 Kafka 新增目标验证了 Ratis 审批、原生回执和 Broker 重启。 [目标方言](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetDialect.java) · [日志 Provider](../../../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java) · [布局契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcReceiptLayout.java) · [会话契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcSessionProvider.java)

MySQL → PostgreSQL 通过同库 DDL、分库与重命名路由的 DDL 恢复，新旧切点与目标快照连续。Oracle Free 的归档 DDL 在两个 PostgreSQL 目标原子提交，注入提交故障后回滚，再以原 SCN、快照和回执继续。PostgreSQL 17.12 与 openGauss 7.0.0-RC3 接受上一版回退凭证，重新迁移生成相同摘要，保留原 OID，并续传至序号 2。实库另覆盖新目标启动、已有基线接管、旧归属表拒绝、会话时区和空字符串行为。GaussDB 商用环境的 DDL 重放实库验收继续待验证。 [MySQL DDL 夹具](../../../tests/mysql-schema-migration-run.py) · [Oracle 归档夹具](../../../tests/oracle-source-probe.py) · [回执迁移夹具](../../../tests/local-journal-migration.py) · [兼容路由夹具](../../../tests/table-routing-native.py)

冻结外置核心 SHA-256 为 `6684baea38a8a534b0ea2c3c86a69da33f4e327e08e1a82d49b198fbb32fd2b8`，`runtime/`、`connector-api/` 和兼容目录源码摘要为 `c92c7fc64e12be6dc033357adfa11e0388b5624b9ee0d0b93448c92f0ae1b5aa`。同一核心分别验证缺模块，在缺模块时实测 PG 协议兼容会话，以及装入独立重编的目标、日志与会话 ServiceLoader 实现。外置组合通过分库 DDL、目标端初始化、已有基线和 12 项跨库路由检查。独立装配前后两项摘要一致，默认包和外置核心制品门禁通过，107 项 Java 定向测试通过。 [制品门禁](../../../tests/verify-artifact.py) · [跨库切换夹具](../../../tests/postgres-cross-database-route-execution.py)

## PostgreSQL 的托管 Writer、控制库与连接目录

2026 年 12 月 5 日，共库和分库的托管 Writer 交接根据任务绑定的 `JournalStoreProvider` 核对连接、计算数据库时间、冻结旧 Worker 并接纳候选节点。省略 `journal.product` 的 V1 任务继续使用原默认档案，交接审批摘要、位点与回执格式沿用原规则。`JdbcControlDialect` 将 PostgreSQL 控制库的超时、持久表校验、时钟和启动锁委托给 ServiceLoader 实现。裸核心提供共享的 PG 协议兼容实现，沿用现有控制表和启动锁键。 [控制库契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcControlDialect.java) · [托管交接测试](../../../tests/connectors/ManagedWriterTransactionTest.java)

PostgreSQL 表和视图的定义、列注释、默认值和生成列表达式由 `JdbcWorkspaceProvider.RelationSql` 提供。核心继续检查连接授权、对象可见性和响应上限。`JdbcTargetProvider.jdbcDriver()` 供 CLI、保存连接、目录结构及独立 Worker 选择驱动，旧 Provider 沿用共享引擎驱动。外部目标端点由该产品校验，同任务内使用 Provider 提供的规范地址阻止目标路由重叠。 [工作区契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java) · [JDBC 目标契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java)

同一外置核心加载独立重编的 PostgreSQL 模块和外部 JDBC 模块。PostgreSQL 17.12 和 MySQL 8.4.13 实库通过自定义驱动及地址的 CLI 预检、Chrome 保存连接及绑定任务、同源 Logo、独立 Worker 和重启续传。原生目标和外部目标使用同一数据库及 Schema 时，预检拒绝重复映射。上一版核心生成的任务从原 H2 日志及 PostgreSQL 回执恢复，确认序号由 1 推进至 2，指纹和代次一致。移除外部目标模块后返回缺 Provider 错误，保留旧回执。工作区实库通过 26 项，含列级权限、生成列、原生目录和限制查询的 TLS。旧版、裸核心和加载产品模块三种装配读取同一 PostgreSQL 控制库，保留任务观测、节点 epoch、控制格式及锁键。 [外部目标夹具](../../../tests/jdbc-target-provider.py) · [工作区夹具](../../../tests/connection-workspace-native.py)

冻结点取在上述核心扩展点完成后、独立编译和接入产品 JAR 前。外置核心 SHA-256 为 `abfde8cd56fa4b61cc3b41eec2d94cb3b886f733532072a54228dfe47261dbeb`，`runtime/`、`connector-api/` 与兼容目录源码摘要为 `9d638b43a71857cd677380dcb09fd4790cb604968a6a0ea4cc6689c3d1c9b643`。缺 PostgreSQL 模块以及装入独立重编的目标、日志、会话、工作区和控制库实现均使用这一份核心。独立接入和实库验收前后两项摘要一致。

默认包与外置核心制品门禁均通过。Java 定向回归 136 项通过，含 PostgreSQL 共库回滚和分库重放。三节点 Ratis 分库交接实库通过 22 项，覆盖第二目标失败后的原切点保留、重启后继续审批、旧 Worker 围栏和两目标续传。 [Ratis 交接夹具](../../../tests/ratis-worker-recovery.py) · [制品门禁](../../../tests/verify-artifact.py)

V1 外部日志产品配置仍通过固定产品枚举解析。受限 SQL 工作区的 PostgreSQL 语句生成仍在核心。商用 GaussDB 的实库回归保持待验证。

## 受限 SQL 方言与外部日志库产品 ID

2026 年 12 月 5 日，PostgreSQL 模块通过 `RestrictedJdbcQueryProvider.Dialect` 生成受限 SQL 并核对原生列类型。宿主传递无参数值的类型化投影与过滤，继续执行绑定、访问检查、限额、取消和审计。PostgreSQL 17.12 的工作区通过 26 项实库检查，包含 Chrome、TLS、掩码、列类型、锁超时和权限撤回。MySQL 8.4.13 通过 6 项隔离实库检查。旧 PostgreSQL JAR 仍可加载，受限查询需要提供新方言的产品 JAR，否则返回 `PROFILE_UNAVAILABLE`。 [受限查询契约](../../../connector-api/src/main/java/io/github/rivomesh/api/RestrictedJdbcQueryProvider.java) · [PostgreSQL 实库夹具](../../../tests/connection-workspace-native.py)

V1 的 `journal.product` 现在支持注册的关系型日志产品 ID。新产品与稳定档案 ID 参与新任务指纹，V1 默认 PostgreSQL 档案沿用原指纹。控制台发现日志专用档案并沿用保存连接的 `SINK` 凭据引用，固定连接修订后用于任务预检与执行。新档案使用自定义 JDBC 驱动时，PostgreSQL CDC 仍核对实际数据库和系统标识。CLI 与 Worker 均拒绝与源库相同的日志连接。上一版 PostgreSQL 源端 JAR 缺少对已打开连接的身份校验时，两条入口也会阻断，测试确认日志 Schema 尚未创建。使用同一服务内另一数据库的连接通过预检。 [日志契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java)

冻结外置核心 SHA-256 为 `29913bb4f3eb9826a34895614956cde2aac4cb4eff47495cd38fba2d717a3df3`。`runtime/`、`connector-api/` 和兼容目录源码摘要为 `fdd60c58cccb5c381f78b68e9caa94596871ebfe8ece0bfd1016023c38161405`。基线取在本轮扩展点完成后、独立产品 JAR 编译和接入前。独立接入后两项摘要一致。

使用该核心及独立 PostgreSQL 目标模块，仓库测试夹具在 MySQL 8.4.13 和 PostgreSQL 17.12 上验证了新日志产品的 CLI、Chrome 保存与绑定、固定连接修订和独立 Worker。兼容替换 JAR 从原回执序号 1 续至 2，配置指纹与代次相同。缺模块以及同产品 ID 下更换档案 ID 分别返回缺 Provider 和日志身份不匹配错误，保留旧日志位点和回执。托管 Writer 的新产品准入、SQL Server 原生工作区及商用 GaussDB 实库保持待验证。 [独立日志产品夹具](../../../tests/journal-store-external.py) · [Chrome 夹具](../../../tests/ui/browser-journal-provider.mjs)

默认包和外置核心制品检查通过。Java 定向回归的 128 项用例中，125 项在构建中通过，另外 3 项在 PostgreSQL TLS 真库夹具中通过。控制台通过 328 项测试。旧版 Worker 生成的 PostgreSQL 日志保留了原指纹、代次和订阅回执，在本版从序号 1 续至 2，并通过租约围栏、提交回滚、订阅独立确认和回收检查。三节点 Ratis 分库交接通过 22 项。 [旧日志升级夹具](../../../tests/postgresql-journal-provider.py) · [Ratis 交接夹具](../../../tests/ratis-worker-recovery.py)

## 产品目标契约与外部日志库交接

2026 年 12 月 5 日，PostgreSQL 目标的列类型声明、日期和时间值 JDBC 读写、跨库比较投影由产品方言执行。PostgreSQL 17.12 实库验证数组、JSONB、二进制、时间精度、时区与负时长。原生 `24:00:00` 与午夜零点可以区分，跨库校验保留微秒精度。目标重开后从回执序号 1 续到 2，重复事务只确认一次。旧产品 JAR 的常规 DDL、DML 与重放仍通过共享兼容路径。 [列类型夹具](../../../tests/connectors/PostgresqlTargetColumnTypesAcceptance.java)

新增状态型目标使用启动发现的 `StatefulTargetProvider` 和可选的 `DataWorkspaceProvider`。控制台发现目标身份、同源 Logo、保存的连接和工作区。新任务持久化 `STATEFUL` 角色标识，旧任务的 V1 配置和指纹沿用原格式。独立 Redis 档案在 PostgreSQL 17.12 与 Redis 7.4.2 验证快照、增量、只读工作区和固定连接修订。移除模块后保留任务和原生回执，独立重编的模块从序号 1 续至 2，回执绑定和物理目标身份一致。另核对 MongoDB、Redis 键值和 Streams、Qdrant、Apache AGE、OpenSearch 与 Parquet 的 14 项既有角色能力记录。 [外部状态型目标夹具](../../../tests/stateful-target-external.py)

关系型日志库通过 `JournalStoreProvider.Feature.QUALIFIED_PLACEMENT` 声明带超时的只读探测。托管 Writer 核验自定义 JDBC 地址及事务方言，交接配置保留日志产品 ID。控制面状态由三节点 Ratis 提交。PG 日志与两个业务目标使用独立数据库。新日志档案打开独立 JAR 的自定义 JDBC 驱动，24 项实库检查通过。第二个目标的围栏写入失败时，任务保留原切点、原指纹和回执。接收节点带独立重编的日志 JAR 重启后继续原批准请求，在目标全部就绪后沿原日志代次续传，并阻止旧 Worker 重新采集。缺日志模块时，Writer 初始化在日志 Schema 创建前报告缺 Provider。 [Ratis 夹具](../../../tests/ratis-worker-recovery.py)

零差异基线取在本轮核心契约完成之后。外置核心 SHA-256 为 `b8e7f401cb91bd230ea89503421e0f3f456cd324c1cffbed6ea9e8aaf3b2570b`，`runtime/`、`connector-api/` 与兼容目录源码摘要为 `708de8f52f0909880ae5f2ec910ffe491ee1fc16b95c36f786b86af9de692dc8`。外置 PostgreSQL、状态型目标及日志库的独立装配与实库验收前后，两项摘要一致。

默认包与外置核心制品门禁通过。Java 定向回归 115 项和控制台测试 329 项通过。旧 Redis 键值与 MongoDB 任务从上一版回执序号 1 续至 2，Redis AOF 恢复与 MongoDB 提交结果未知的恢复检查通过。 [Redis 兼容夹具](../../../tests/redis-target-provider.py) · [MongoDB 兼容夹具](../../../tests/mongodb-target-provider.py)

## 外部分析引擎、目录快照角色和 JDBC 目标身份

2026 年 12 月 5 日，分析目标 Provider 可声明 `Engine.PROVIDER` 和独立引擎 ID。新档案的引擎 ID 参与指纹。已有 ClickHouse、Doris 与使用旧引擎枚举的外部档案沿用原指纹及预检字段。独立 PostgreSQL 分析目标在 MySQL 8.4.13 与 PostgreSQL 17.12 上验证了 CLI 预检、保存连接、任务绑定、全量与增量。更换兼容 JAR 后，从确认序号 1 续至 2，回执及物理身份保持。更换引擎 ID 导致身份校验失败，移除 JAR 保留原回执。 [独立分析引擎夹具](../../../tests/analytical-engine-external.py)

外部目录快照任务持久化 `CATALOG_SNAPSHOT` 角色标识。向导、任务绑定和 CLI 共享这一标识。标识可区分缺少源端 Provider 与缺少目标端 Provider，V1 已有目录产品沿用原格式。StarRocks 3.5.8 和 PostgreSQL 17.12 实库用独立 JAR 验证了双向全量、已保存目标连接推断产品、缺模块时保留任务和日志、替换模块后继续使用已完成日志且没有重复写入。既有 StarRocks 双向任务的指纹和标识格式与上一版一致。旧的手写外部目录快照 YAML 可以显式补充角色标识以获得这一缺模块诊断。 [目录快照夹具](../../../tests/catalog-snapshot-external.py)

PostgreSQL CDC 的外部 JDBC 目标需要核对实际数据库物理身份。CLI 和向导执行只读核对，执行端在打开实际目标连接后再次核对。因此预检成功但驱动改为连接源库的任务，也会在初始化和写入目标前阻断。实库覆盖同库地址别名、实际异库、旧版身份核验能力以及预检后重定向。既有 JDBC 任务的指纹和回执格式保持兼容。 [外部 JDBC 目标防反馈夹具](../../../tests/jdbc-target-feedback.py)

零差异基线取在本轮核心扩展点完成后、独立产品模块构建之前。外置核心 SHA-256 为 `39eedf7ef9e284e679f53a2d4b5cac980b97039f0ff32cc3c9923b82ab04e674`，`runtime/`、`connector-api/` 与兼容目录源码摘要为 `e090d992309156a183f51367a55485f8a15ea181d39b22e4e281dcc7f90b5151`。独立装入分析引擎、目录快照和 JDBC 目标前后，两项摘要一致。默认包与外置核心制品门禁通过。Java 定向回归 117 项、控制台测试 329 项通过。


## 外部消息源、原生数据库源与原生快照角色

2026 年 12 月 5 日，独立 Redis Streams 消息源使用新产品 ID、独有采集字段和 JAR 内的同源 Logo。Redis 7.4.2 到 PostgreSQL 17.12 的 CLI 预检、保存连接、目录浏览、绑定任务和独立 Worker 通过。临时移除插件后，任务报告 `MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED`。接入独立重编的无 Logo 插件后，从回执序号 1 续至 2，日志代次、指纹和消费组保持一致。引用 YAML 保留任务选项并剥离端点及凭据。 [独立消息源夹具](../../../tests/message-source-external.py)

独立 Redis 键值数据库源在相同版本的实际服务上验证保存连接、目录、只读工作区、任务结构、全量和 Worker 中断续传。新 Worker 读取原持久切点，使用同一快照 ID、源位点、指纹、代次及 PostgreSQL 回执。切点之后修改的源数据没有混入已持久化的快照。缺模块时返回 `DATABASE_SOURCE_PROVIDER_NOT_INSTALLED`。外部原生数据库的增量采集仍待实库验收。 [独立数据库源夹具](../../../tests/database-source-external.py)

独立原生快照档案验证源端和目标端的 `NATIVE_SNAPSHOT` 标识、固定目标连接推断、缺模块错误及保留任务修订。Apache AGE、OpenSearch、Qdrant 的六份 V1 配置和指纹保持兼容。此夹具覆盖配置和装配。 [原生快照标识夹具](../../../tests/native-snapshot-marker-external.py)

零差异基线取在本轮核心扩展点完成之后、独立产品 JAR 构建之前。外置核心 SHA-256 为 `b9979f9d1706e3cc73cc5bcbabca9e4793fc65e783bec93df78bec9e7a324cbf`，`runtime/`、`connector-api/` 和兼容目录的源码摘要为 `b9358644b3ddc24ad62d86cab93aa8671da8ca2d7f6c9a0d50d12a24152993a1`。独立模块接入、移除和替换前后，两项摘要一致。默认包与外置核心制品校验通过。Java 定向回归 118 项、控制台测试 330 项通过。

Redis Streams 与 NATS JetStream 的存量任务沿用 V1 指纹。从上一版独立应用包到本轮冻结核心及外置产品 JAR 的 Worker 接管均通过，覆盖 Broker 重启、原位点续传和历史保留检查。NATS 夹具使用 `--previous` 启动首个 Worker，并核对接管 Worker 使用当前核心与外部模块。 [Redis 接管夹具](../../../tests/redis-ingress-run.py) · [NATS 接管夹具](../../../tests/nats-ingress-run.py)


## 挂载文件连接器的数据库配对

2026 年 12 月 5 日，`SnapshotFileProvider.snapshotPeers` 统一控制器向导和运行时的配对声明。独立编译的文件、数据库源和 JDBC 目标 JAR 使用新产品 ID，在 PostgreSQL 17.12 实库通过两个方向的 CLI 预检、连接绑定和 Worker 全量任务。删除文件或对端模块后保留任务状态并返回相应缺插件错误，无 Logo 的替换模块仍可使用。数据库导出在文件实际发布、回执尚未提交时中断，重启沿用原文件及摘要。文件导入的 JDBC Worker 保留原快照切点和目标回执。 [外部配对夹具](../../../tests/file-peers-external.py)

CSV 和 Parquet 的四份 V1 配置与上一版保持相同的指纹及角色标识。CSV 实库覆盖 Chrome 双向向导、只读工作区、本地与外部 PostgreSQL 日志、发布中断恢复。Parquet 实库覆盖双向全量、两种日志和上版任务续传。新外部 JDBC 目标采用本地日志，验收范围为 PostgreSQL 引擎。 [CSV 实库夹具](../../../tests/csv-native.py) · [Parquet 实库夹具](../../../tests/parquet-relational-native.py)

零差异基线取在本轮扩展点完成后、独立模块构建前。核心 JAR SHA-256 为 `006cd19175877b3e66fbc5ff2b017165f699f40d91d5ca1fa8f74c8aae31f988`，`runtime/`、`connector-api/` 与兼容目录源码摘要为 `c7060a0da150c9813ae08f5b644a65c8c6563a31ee5c3ad0c17ec82fb75131a4`。接入、移除和替换模块后，两项摘要一致。

默认包和外置核心通过制品校验，Java 定向回归 119 项、控制台测试 331 项通过。


## 独立 JDBC 引擎、准入与恢复

2026 年 12 月 6 日，独立 H2 2.2.224 档案在未加载 PostgreSQL 产品 JAR 的冻结核心上，通过 MySQL 8.4.13 的 CLI 预检、连接保存和测试、表目录、权限核对、固定绑定、同源 Logo、独立 Worker 全量和增量。重启后从确认序号 1 续至 2，保持指纹与代次。移除 JDBC JAR 返回缺 Provider，换用不同引擎 ID 时拒绝加载原日志，两种情况下旧回执均保留。 [独立引擎夹具](../../../tests/jdbc-engine-external.py)

实际连接身份通过源端契约校验。PostgreSQL 17.12 复验覆盖 V1 源端和新产品 ID 源端、同库地址别名、预检后驱动重定向以及独立目标数据库。两份旧 JDBC 配置保留原指纹和角色标识。以前版核心编译的 PostgreSQL Text JAR 在新核心下通过连接、预检和确认序号 1 至 2 的续传。旧版 PostgreSQL 采集任务用相同逻辑槽、日志代次和 Redis 回执在新核心续传。 [身份夹具](../../../tests/jdbc-target-feedback.py) · [历史起点夹具](../../../tests/postgresql-historical-start.py)

零差异基线取在扩展点和目录调用完成之后、独立连接器构建之前。外置核心 SHA-256 为 `071d70db81ee4bcffcebd7eccc55258a9b2d6c522c514c06c141706d3e9e0aa9`，`runtime/`、`connector-api/` 和兼容目录源码摘要为 `a70b6c27d4b470d325a27160b8b9cabe55167b22c5dcf79f448f6c739eecf731`。模块接入、移除与替换后两项摘要一致。默认包和外置核心制品校验通过，Java 定向回归 119 项、控制台测试 331 项通过。独立引擎的仅增量基线、外部日志及高级维护待单独验收。


## PostgreSQL JDBC 连接、恢复准入与向导

PostgreSQL Provider 提供连接探测参数、目标关系依赖检查及外键动作。独立 H2 Provider 的目录夹具验证了驱动自己的查询超时，兼容夹具验证了旧 PostgreSQL JAR 的超时默认值和单字符外键动作。PostgreSQL V1 与 PostgreSQL Text V1 的配置指纹均与各自的上一版一致。旧 PostgreSQL Text JAR 通过 Chrome 保存连接并绑定任务，重启后从回执序号 1 续至 2。PostgreSQL 17.12 与 MySQL 8.4.13 上的独立 JDBC 基线档案验证了未声明能力时拒绝仅增量、数据不一致时不提交快照回执、修复后在原快照上继续以及跨重启保留指纹和代次。 [独立 JDBC 基线夹具](../../../tests/jdbc-incremental-baseline.py) · [独立 JDBC 引擎夹具](../../../tests/jdbc-engine-external.py)

回归覆盖 MySQL DDL 回滚及重放、PostgreSQL 外键级联重放、双库切换、分桶交换、Ratis 四桶扩容、旧 PostgreSQL 槽位续传和 H2 本地断点重建。浏览器测试核对 Provider 声明对发布、索引、历史起点、已有目标结构和按行分片的控制。商用 GaussDB 保留实库待验状态。 [MySQL DDL](../../../tests/mysql-schema-migration-run.py) · [跨库切换](../../../tests/postgres-cross-database-route-execution.py) · [四桶扩容](../../../tests/postgres-bucket-expansion-ratis.py) · [历史起点](../../../tests/postgresql-historical-start.py)

零差异基线取在 JDBC 扩展点和兼容档案改造完成后、独立产品 JAR 编译前。外置核心 SHA-256 为 `7855cc04f7a188015cc5287da42b9c1dbad25bff153f6f45a8307e31efe09145`，`runtime/`、`connector-api/` 和兼容目录源码摘要为 `cd9cccf749e6edc0f60a3a44020e52541dfe2f509d71bf58123e589e99438a94`。同一核心验证缺 PostgreSQL 模块和装入独立重编模块，装入 H2 及独立 JDBC 基线档案后再复核两项摘要。 [制品门禁](../../../tests/verify-artifact.py)

默认包和外置核心通过制品门禁。Java 定向回归 131 项、控制台与工作区测试 368 项通过。


## PostgreSQL 日志维护、对象范围、值规范化与驱动装配

日志库声明可参与的 JDBC 目标引擎和维护操作。同库路由、跨库切换、分桶交换与扩容、目标接管和唯一约束恢复使用这份声明。原 PostgreSQL 档案在 PostgreSQL 17.12 上通过 12 项跨库检查，包括上一版计划摘要和原切点复用。独立日志 JAR 用新产品 ID 在同一份外置核心上通过 11 项跨库检查，包括预备事务、崩溃后恢复和原回执续传。MySQL 8.4.13 到 PostgreSQL 的实库分桶交换通过。 [跨库切换](../../../tests/postgres-cross-database-route-execution.py) · [分桶交换](../../../tests/postgres-bucket-exchange-native.py)

向导按已安装 Provider 声明决定 Schema、表的选择和旧关系产品配对。外部 JDBC 的配对与同步模式沿用任务档案准入。前后两版 PostgreSQL 产品 JAR 发布兼容的对象范围和日志维护声明，两份 V1 配置的指纹分别与上一版一致。独立增量基线夹具验证行不一致时暂停、修正后沿原快照和回执续传。 [向导回归](../../../tests/ui/console.test.mjs) · [独立增量基线](../../../tests/jdbc-incremental-baseline.py)

时间值夹具比对了 `24:00:00`、午夜、负时长、微秒时间戳及原有持久字节。控制库夹具用上一版写入记录，裸核心和装入新 PostgreSQL 产品的核心都能读取该记录，并验证数据库时钟、UTC 会话和原 advisory lock 键。驱动及会话与控制库实现已归入 `connectors/jdbc/postgresql-driver/`。Owner 夹具原先的本地日志配置在前后两版均返回 `LOCAL_JOURNAL_MIGRATION_REQUIRED`。按现行外部日志条件调整验收夹具后，默认包通过任务创建、启动、检查、停止和重复请求回执。商用 GaussDB 的实库连接及复制验收仍待补验。 [时间值夹具](../../../tests/connectors/TemporalValuesAcceptance.java) · [控制库夹具](../../../tests/connectors/PostgresControlWireAcceptance.java)

默认包和外置核心通过制品检查。153 项 Java 回归和 368 项控制台与工作区测试通过。零差异基线取在核心扩展点建成后、独立数据库模块编译前。核心 JAR SHA-256 为 `13699af1417278d6849f35543989db192c82ffdc8861ca5aa0058ee51f44c995`，`runtime/`、`connector-api/` 和兼容目录源码摘要为 `959790eb0ffec8bc6dfb091e372eb6b9c2f5d4ff72bc6c6adf3e81780b2f1755`。替换 PostgreSQL 产品和接入新日志产品后，两项摘要一致。

### PostgreSQL 六项边界收口

迁移前在 `c8f717ac59d737788b5d29df8951b3ba858c2e61` 的现有工作树上记录源码摘要 `d21830643b7fe0ddcc3ad3bd601222d85b1da041b8595bb8919554c47f4537df`，保留已有未提交改动。旧制品沿用上一轮已封存的默认包和独立 PostgreSQL 模块。迁移后的零差异基线取在核心扩展点建成之后、重新编译独立模块之前。外置核心 JAR SHA-256 为 `e3a89208ac077df7cf8786e2446bbd9dc5e64df76e25c3ceb9172466566bd14f`。冻结源码摘要为 `e52c50142a9f7eac2b32f7f7ab0411fdbd69df0e9ee2da2f3fdb3c186adf4743`，覆盖根 Maven 装配、`runtime/`、`connector-api/`、兼容目录和 JDBC 共享模块。独立模块在仓库外编译，完成后重新核对该核心 JAR 和冻结源码，摘要一致。

默认包和外置核心通过制品门禁。裸核心未注册 PostgreSQL 产品 Provider。加入重新构建的替代模块后恢复注册，上一轮已经编译的 PostgreSQL 模块也能在相同核心加载。移除外部 JDBC 模块的 Logo 后，产品保持可用，能力响应中的 Logo URL 为空。定向 Java 回归 166 项、控制台与工作区回归 368 项通过。SDD 文档检查通过。

PostgreSQL 17.12 实库使用上一轮默认包写入日志、位点和目标回执，本轮默认包从序号 1 续至 2，原配置指纹和执行世代一致。实库夹具覆盖原 WAL 上多表 TRUNCATE 审阅、回滚和重启续传。独立 PostgreSQL 模块验证目录表分页和列顺序。openGauss 实库覆盖快照精度、空值及重复无键行，重启后从原位点继续，复制槽缺失时阻断。商用 GaussDB 集中式、CN 和直连 DN 的实库复制及 DDL 重放继续标记为待验证。 [日志续传夹具](../../../tests/postgresql-journal-provider.py) · [TRUNCATE 夹具](../../../tests/postgres-truncate-recovery.py) · [openGauss 夹具](../../../tests/opengauss-source-native.py)

同一冻结核心进一步加载独立原生 H2 JDBC 产品，验证 CLI、连接目录、独立 Worker、插件缺失、同一产品的引擎身份变更以及重启后的回执连续性。加载 PostgreSQL 模块与独立 PostgreSQL Text 档案后，Chrome 创建连接并绑定任务，加载同源 Logo，CLI 预检与 Worker 通过。PostgreSQL Text 的回执从 1 续至 2，配置指纹与执行世代保持一致。单独加载这个 V1 档案会在预检返回 `JDBC_TARGET_ENGINE_PROVIDER_NOT_INSTALLED`。缺失目标档案则沿用 `JDBC_TARGET_PROVIDER_NOT_INSTALLED`。裸核心和带 PostgreSQL 模块的核心均能读取旧控制库。冻结核心另通过 36 项 GaussDB 档案与日志定向回归。 [原生 JDBC 夹具](../../../tests/jdbc-engine-external.py) · [PostgreSQL Text 夹具](../../../tests/jdbc-target-provider.py) · [控制库夹具](../../../tests/connectors/PostgresControlWireAcceptance.java)

### PostgreSQL 共享运行入口验收

保留迁移前工作树基线 `e52c50142a9f7eac2b32f7f7ab0411fdbd69df0e9ee2da2f3fdb3c186adf4743`。扩展与兼容规则建成后冻结源码摘要 `bfb2a6488a1ac24d90de0a09dba0a54f2aaaece29d1aa2b32571d8f7f6df07c1`，外置核心 JAR SHA-256 为 `41c7f0e1331435db6eb8dd4ed5e79180a9f650c8dabba7678743f9d8f5159c54`。同一核心分别以裸核心、上一版 PostgreSQL 模块、本轮独立重编模块和全新 H2 JDBC 产品运行。新增制品不进入核心工作树，源码和制品摘要复核一致。独立 H2 产品完成 CLI、连接目录、Worker 重启续传以及缺 Provider 和引擎身份变更校验。 [独立 JDBC 夹具](../../../tests/jdbc-engine-external.py)

默认包和外置核心通过制品门禁。157 项 Java 定向回归与 368 项控制台回归通过。PostgreSQL 17.12 的工作区在 Chrome 验证目录对象、分页、列级授权、原生读写、TLS 与限时，共 27 项。旧制品写入日志、位点和目标回执后，本轮制品从序号 1 续至 2，保留指纹和世代。 [工作区实库](../../../tests/connection-workspace-native.py) · [日志库升级](../../../tests/postgresql-journal-provider.py)

真实 PostgreSQL 实例验证重分片读者准入、重启围栏、提交不确定时暂缓恢复、按原回执恢复读权限。三节点 Ratis 分别验证原执行节点重启和数据目录丢失后的接管。两种场景均提交一次切换、发布候选任务配置，并沿原切点将回执从 1 推进至 2。 [重分片准入](../../../tests/postgres-rekey-admission.py) · [Ratis 跨库切换](../../../tests/postgres-cross-database-route.py)

openGauss 7.0.0-RC3 实库在停止测试 Worker 后，将已写入的回执和所有权对象建模为旧物理命名。迁移与回滚保留原对象 ID、视图和回执；恢复后沿原日志把序号从 3 推进至 4。活动租约、行级安全、重名冲突和过期回滚凭证均拒绝操作。原历史测试镜像无法读取现在的表路由配置，复验入口使用 `--model-opengauss-legacy-receipts`。另外，托管重分片档案的 4 项定向测试通过。商用 GaussDB、Kingbase 和 GBase 8c 本轮保留原有身份检查，未运行对应商用实库验收。 [openGauss 表路由和回执迁移](../../../tests/table-routing-native.py)

## NoSQL 产品目录收拢

MongoDB、Redis 和 HBase 的 V1 声明、兼容品牌及控制台档案归各自产品目录。默认包和外置核心的聚合资源与迁移前部署制品的声明内容一致。七份旧任务的配置指纹、源目标标识和日志配置保持一致。同一个外置核心在缺 Provider 时将七个已有角色显示为规划中并报告缺失，装回产品 JAR 后显示为已验证。Redis KV 和 Streams 的四个配置档案通过独立重编替换。PostgreSQL 到 Redis KV 实库从原确认序号 1 续至 2，沿用日志代次、快照及 Redis 原生身份，AOF 重启恢复通过。

## 消息连接器兼容收尾

消息产品的 V1 指纹、拒绝错误码及任务资源描述和上一版制品逐项比对。RabbitMQ 4.3.8、PostgreSQL 17.12 和三服务 Ratis 实测通过离线新增目标。提交前 Broker 故障使用同一命令重试，提交后 Broker 故障可核对已提交回执。测试验证回执流选主、恢复原 Classic 队列卷后继续投递，以及两个副本确认至偏移量 2。 [独立装配验收](../../../tests/broker-message-provider-v1.py) · [三节点实库夹具](../../../tests/rabbit-offline-vhost-native.py)

将迁移前默认包 SHA-256 `32cc0d7dd8c40bad6bfffcde879f4b977e658ba3cb2cfca522b506fea73ee173` 作为基线。本轮默认包和外置核心的制品校验通过。对比 19 份有效旧配置和 6 个拒绝码，任务指纹、消费者资源、连接目录和能力标记一致。拆下产品 JAR 后返回缺 Provider 提示，再装回时外置核心 SHA-256 保持 `56432478e13ef8577f53301b038701293e770b188acec090dbd4da635e012a8b`。MySQL 8.4.13 到 NATS JetStream 2.11.8 的旧任务在外置核心从回执 1 续至 2，保持原世代和配置指纹。143 项运行时定向测试及 374 项控制台测试通过。Chrome 定向比对了源端、主目标和额外目标选项、顺序及默认值。完整 Chrome 冒烟的能力目录断言在迁移前后均失败。 [独立装配验收](../../../tests/broker-message-provider-v1.py) · [NATS 续传夹具](../../../tests/message-connector-legacy.py)

## 分析库产品模块回归

分析库验收以迁移前的默认发行 JAR 为基线。兼容夹具对比七个产品的 18 份 V1 配置，包括各产品的源端和目标端、Hive HDFS 基线、GBase 8a 导出基线、Greenplum 和 Cloudberry 外部日志。默认发行与同一个外置核心加载产品模块均保持旧指纹和 14 个源端与目标端角色的档案状态。移除分析库模块后，配置预检给出缺少 Provider 的错误，核心 JAR 摘要保持一致。Hive JDBC 客户端独立于核心类加载器。 [兼容测试入口](../../../tests/analytical-product-v1.py) · [制品门禁](../../../tests/verify-artifact.py)

本次外置核心的 SHA-256 为 `42a86f90f99ba9e4bcaaad972c09c6d90e883c104c831ae17a834ca37d9eaab6`。这组验收还通过了 115 项 JVM 回归和 374 项控制台测试。

HiveServer2 4.0.1 原生连接目录通过 6 项测试，涵盖 SASL、目录分页、字段元数据、授权、SQL 查询与写入。MySQL 到 Hive 的长流程夹具在等待首轮全量时超出 600 秒，增量和重启续传保留为本轮待复验。

### 分析库兼容层收敛

本轮以默认 JAR `c95854114c1b48b3d76cad75b45bca5b6f01103b29f597cadd8b231b5ddb669b` 为基线。18 份 V1 任务的配置指纹及导出的分析库参数一致。14 个源端和目标端角色保留原有能力状态，缺少模块时预检明确阻断。外置核心装卸模块使用同一 JAR，SHA-256 为 `94b84488c9a4782c0ce11440e2814a65385375c8c9f243c1066f1495a262854e`。

115 项 JVM、374 项控制台测试及 29 份发行配置均通过。HiveServer2 的 6 项实库目录与 SQL 工作区测试通过，包括权限拒绝、分页和写入持久化。本轮实库范围止于连接、目录和 SQL 工作区，完整增量续传未纳入复验。

### 分析库产品标识、资源与旧模块兼容

以默认 JAR `1d8a9afe4f1fb10992e59dbd51d8612a71b271479afc0d099dc83fe90e27c04f` 为基线。最终默认发行 `b20ba5bcc63236da7bacece0c3dc6794b25791891a4d9c064ac337cd3fbc6aa6` 和外置发行通过制品检查。外置核心 SHA-256 为 `3a340dee71b046b38eae34cffe31fe8495f8f0bf5246377a32e013dacec8bff2`，装卸分析库模块保持同一核心。使用本轮构建的七个产品模块和从旧发行制品提取已编译类的七个模块分别验证，18 份 V1 配置的指纹与导出参数一致，14 个源端和目标端角色的能力状态一致。缺少模块时预检明确阻断。三处历史 Logo 与两份 Hive 手册在两种发行下都可同源读取，响应内容与基线一致。 [兼容夹具](../../../tests/analytical-product-v1.py) · [制品校验](../../../tests/verify-artifact.py)

118 项定向 JVM 测试、374 项控制台回归、1 项分析库向导定向测试及 29 份发行配置通过。HiveServer2 4.0.1 通过六项原生目录和 SQL 工作区检查，覆盖权限、分页、元数据和持久写入。Hive 手册在中文和英文控制台各显示一个链接。Greenplum 和 Cloudberry 的旧产品枚举仍用于 JDBC 任务与日志序列化，版本及原生行为由产品档案提供。

ClickHouse 25.8.33.6 和 Doris 4.1.3 的实库目录对比保留了旧任务指纹、采集位置、快照行及目标结构。GBase 8a 9.5.3.28.12509af275af 验证了使用原切点恢复、核对原生回执及拒绝同名异身份的历史表。Linux 测试容器清理完成。结构和回执实测后，发行包仅重装了向导资源，Java 类文件逐项一致。StarRocks 的原生链路、Greenplum、Cloudberry 的实库写入和日志故障恢复、Hive 的完整增量续传未在本轮复验。 [ClickHouse 夹具](../../../tests/connection-catalog-clickhouse-native.py) · [Doris 夹具](../../../tests/connection-catalog-doris-native.py) · [GBase 8a 夹具](../../../tests/gbase8a-export-baseline-native.py)

### MPP 与消息系统的三轮迁移回归

基线默认制品 SHA-256 为 `b20ba5bcc63236da7bacece0c3dc6794b25791891a4d9c064ac337cd3fbc6aa6`。最终默认制品 SHA-256 为 `d3147de7ee8a9377ec95213d6107c68a53a9177165255cf2638f84788f887ae4`，外置核心为 `a26b7eda1d43ef9a9b4b2bc93e3e9d838dcaabbf46a13dd85a7daceadd46a1e0`。对比 18 份分析库配置和 14 个源端与目标端角色，保留旧配置指纹、参数和角色状态。对比 19 份消息配置和 6 个拒绝码，保留指纹、任务资源描述、独占资源声明、回执及离线追加准入。两种发行通过制品校验。外置核心装卸产品模块时摘要一致，缺模块可定位至源端或目标端 Provider。 [分析库夹具](../../../tests/analytical-product-v1.py) · [消息夹具](../../../tests/broker-message-provider-v1.py)

115 项 JVM 定向测试、375 项控制台测试及 29 份发行配置通过。RocketMQ 5.5.0 连 PostgreSQL 17.12 的离线追加实测验证了中断后继续发布、回执及原快照保留和确认推进到 3。 [RocketMQ 实库](../../../tests/rocketmq-target-addition.py)

同一候选制品也通过 RocketMQ 的 Ratis 托管离线追加，覆盖别名资源隔离、重复调度拒绝和控制面提交间隙恢复。ActiveMQ Artemis、ActiveMQ Classic 与 RabbitMQ 通过原生回执复核、错批次拒绝和缺口通知重放。Artemis 容器的默认数据卷达到磁盘使用保护阈值，使用验收夹具的 tmpfs 选项后通过。Greenplum 与 Cloudberry 的原生写入和外部日志重启本轮未复验。 [消息回执夹具](../../../tests/materialized-recovery-run.sh)


### 分析库验收归位与消息原生准入

沿用上一轮默认制品 `d3147de7ee8a9377ec95213d6107c68a53a9177165255cf2638f84788f887ae4` 作为兼容基线。本轮默认制品 SHA-256 为 `3a0b1731cce1e848eb5f7fe0e564888c69b7866af912edaba0cb984c264fcfa4`，外置核心为 `49648a3481fbfbab05adf29c908b888b8a39aaae019308b94612576a90603824`。对比确认 18 份分析库配置、14 个源端和目标端角色、19 份消息配置和 6 个拒绝码保持兼容。消费者资源、占用声明和恢复准入保持一致，缺少模块时仍返回对应角色的错误。分析库产品专属测试归入验收夹具，`runtime/src/` 不再含七个分析库产品名。 [分析库夹具](../../../tests/analytical-product-v1.py) · [消息夹具](../../../tests/broker-message-provider-v1.py)

154 项 JVM 定向测试、375 项控制台测试、两种制品和 29 份发行配置均通过。RabbitMQ 预置 vhost 的三个 CLI 审阅场景与旧制品输出一致。原生预置准入由 RabbitMQ Provider 实现，外置 RabbitMQ JAR 需与本轮核心一并更新。历史命令、任务配置、审批记录和回执字段继续沿用。消息连接设置和核心控制流程仍有部分 V1 产品标识。Kafka 4.1.2 使用固定 Topic 和三服务 Ratis 验证准入、原生回执、拒绝替换后同名 Topic 及 Broker 重启后继续，源事件使用模拟的 MySQL GTID。本轮未新增分析库实库全链路验收。 [Kafka 固定 Topic 实库夹具](../../../tests/kafka-ratis-target-addition.py)

RabbitMQ 4.3.8、PostgreSQL 17.12 和三服务 Ratis 的独立夹具验证了提交前 Broker 故障后用同一命令继续、提交后回执核对、回执流选主，以及恢复原 Classic 队列卷后将两个副本推进到偏移量 2。本机 PostgreSQL 夹具的两次尝试分别遇到 Broker 就绪超时和所有者审阅超时，改用隔离的 PostgreSQL 17.12 容器后全流程通过，同一候选 JAR 的 SHA-256 未变。 [RabbitMQ 实库夹具](../../../tests/rabbit-offline-vhost-native.py)

### 消息产品迁移后的复扫

以默认制品 `3a0b1731cce1e848eb5f7fe0e564888c69b7866af912edaba0cb984c264fcfa4` 为基线。复扫迁出了 Kafka Topic 浏览的产品约束、消息连接准入、源端与目标端向导、Kafka 原生通知发布和回执核对，以及控制台里的 Kafka 恢复与固定 Topic 预检。测试夹具从 `runtime/` 移入 `tests/messaging/` 并保持原测试入口。核心继续兼容已保存的配置和连接字段、Ratis 命令、日志表、审批和回执格式。使用外置 Kafka JAR 执行通知发布或事务跳过时，应与核心同步更新。

最终默认制品 SHA-256 为 `9c45a7c5da56c9027de2d2354ab57afd86bbe4f9bbb84c4bc3f49ff7d89456a3`，外置核心为 `d6fc1c483ca9fc0db1e22facf07874f7f8c4ad9f203993b4f9cb6274812fb40c`。控制台资源重新打包前后，默认包的 86,325 个 Java 类及外置核心的 19,396 个 Java 类逐项一致。默认包注册 11 个消息源角色和 11 个目标角色，裸外置核心的两个角色列表均为空。旧配置兼容夹具使用同一个外置核心装卸产品模块，比较 19 份配置的指纹及 6 个拒绝码，并核对消费者资源、占用声明、恢复准入和缺少 Provider 的行为。 [兼容测试](../../../tests/broker-message-provider-v1.py)

Kafka 4.1.2 三 Broker 实库验证了在两个控制节点重复查询时只发布一次通知、日志回滚及 Agent 重启后重放原回执、跳过后从原生断点发送下一笔事务，以及拒绝被同名替换的控制 Topic。本机夹具使用 Corretto 23，修正了旧夹具调用目标打开入口时缺少确认序号的问题。NATS JetStream 2.11.8 接收的 MySQL 8.4.13 旧任务，在外置核心加 NATS Provider 和 jnats 后，从回执 1 续至 2，保留原日志世代和任务指纹。其他消息产品通过配置、角色、界面及制品回归，本轮未重跑每个产品的实库全链路。 [Kafka 实库夹具](../../../tests/kafka-notice-writer-run.py) · [NATS 续传夹具](../../../tests/message-connector-legacy.py)

### 消息连接绑定与恢复准入复扫

移除连接注册中的产品分派和专属角色参数解析。保存连接的投影、参数默认值、更新规则和拒绝码、Kafka 固定 Topic 的追加准入、RabbitMQ 预置 vhost 的审阅条件和回执规则由产品档案提供。核心继续持久化 V1 字段并协调任务授权、租约、Ratis 资源占用和日志提交。历史 Kafka 恢复命令、审批与日志表仍有核心侧兼容逻辑。

以默认制品 `9c45a7c5da56c9027de2d2354ab57afd86bbe4f9bbb84c4bc3f49ff7d89456a3` 为基线。最终默认制品为 `3d2f2a52c555a87c481f29002992df459e755810c74b0244fc3ee600665e239f`，外置核心为 `9d14585a5a150133540b2f84e0c056113c75805400a76a3b13cda040833df949`。默认发行与外置核心加模块均通过 21 份旧配置的指纹、6 个拒绝码、8 份加密连接记录的双向互读，以及消费者资源、占用声明、恢复准入、能力目录和缺插件行为核对。174 项 JVM 定向测试、375 项控制台测试、两种制品检查和 29 份发行配置通过。 [兼容夹具](../../../tests/broker-message-provider-v1.py)

Kafka 4.1.2 与三服务 Ratis 实库复验通过，覆盖固定 Topic 准入、回执、同名替换拒绝和 Broker 重启。源位点使用模拟的 MySQL GTID。RabbitMQ 4.3.8 的预置 vhost 原生 CLI 审阅已执行，三节点 Ratis 完整链路未通过复验。首次出现 Broker 权威核对失败，一次重试在两个控制入口比较签名切点时失败，最后一次重试的 Broker 未在就绪时限内启动。 [Kafka 实库夹具](../../../tests/kafka-ratis-target-addition.py) · [RabbitMQ 实库夹具](../../../tests/rabbit-offline-vhost-native.py)

### 消息产品实现与历史控制面的分界

消息产品的控制台文案、表单字段、协议分组、Logo 及恢复按钮归入产品目录。复扫覆盖产品名、旧小写配置组、Logo 路径和调用点。控制台资源及 JVM 测试已无这些产品引用，产品用例继续在 `tests/messaging/` 运行。源诊断端点、固定 Topic 资源键、专用 Worker 授权变量及离线追加提示由产品档案提供。

Kafka 的旧恢复 API、SQL 和 Ratis 的审批与派发、Worker 原生回执采样以及证据存储等 19 个宿主适配类归入 Kafka 的 `host-compatibility/`。这部分随默认和外置核心构建以兼容 V1。消息原生 Provider 独立装配。运行时仍有 V1 配置模型和命令类型，部分任务恢复、日志提交及离线目标追加入口仍直接调用消息兼容适配器。已有日志和审批记录继续使用原名及原编码。

基线默认 JAR SHA-256 为 `3d2f2a52c555a87c481f29002992df459e755810c74b0244fc3ee600665e239f`。最终默认 JAR 为 `85a4906cfb08ce01dcd706efd89290a3b1f62be9675953ecdfcc1933921935b9`，外置核心为 `d2acf977cd5cb74819c49152271dc7c7332f39fa0b055593704617b7c4d28b22`。最终构建通过 194 项 JVM 回归及 375 项控制台测试。 [消息兼容夹具](../../../tests/broker-message-provider-v1.py)

同一外置核心装卸消息 Provider 后，21 份旧任务指纹、6 个拒绝码、8 份加密连接记录双向互读、消费者资源、占用声明、恢复准入和缺模块诊断均通过。默认包、外置部署和兼容基线的 5 个旧恢复 API 请求校验及 8 个同源 Logo 内容匹配。两种制品检查及 29 份发行配置通过。

最终包的 Kafka 4.1.2 实库通过两条 Ratis 链路。固定 Topic 追加复验覆盖首笔回执、同名替换拒绝和 Broker 重启。三 Broker 缺口通知复验覆盖双控制端确认审批和重读回执、日志回滚与 Agent 重启后保留回执、恢复后继续发布及拒绝同名 Topic 替换。首次派发等待 18 秒未收到成功回执，本地夹具使用 Corretto 23 并将观察窗口调到 50 秒后通过。源事务使用模拟的 MySQL GTID。 [追加夹具](../../../tests/kafka-ratis-target-addition.py) · [通知夹具](../../../tests/kafka-notice-writer-run.py)

最终包通过 RabbitMQ 4.3.8 专用 vhost 权限、发布方独占和 Broker 重启后的原生标记读取。三 Broker 集群离线追加曾在中间包 `29820bd13cd78803c9f301a13907e0de0de95347c631c1093f6fb7b778391e1f` 上覆盖 Broker 故障、回执主副本切换和从原队列卷续传。最终包第一次集群复跑在故障注入后等待 PostgreSQL 提交超时，第二次停在执行节点的追加计划审阅 `TARGET_ADDITION_OWNER_REVIEW_UNAVAILABLE`。单节点追加尝试返回 `RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED`。最终包的离线追加仍待验证。 [RabbitMQ 夹具](../../../tests/rabbit-offline-vhost-native.py)

### 消息产品全量复扫

进一步迁出了旧 Source 与 Target 字段、RabbitMQ 的队列默认值、Super Stream 指纹字段和离线追加错误码。Kafka 的 Worker 授权及任务准入放在产品宿主适配层，旧命令名、签名输入和原生回执类型由产品 V1 兼容层维护。Redis Streams 与 Redis 键值角色同包。运行时的消息分派和事务入口继续服务于所有 Provider。

兼容夹具检查 `runtime/src/` 的产品名称、旧字段及资源名，并和迁移前的制品逐项比较 13 份旧 JSON 记录。用于命令、部署摘要和跳过计划的内容按原字节比较，旧目标字段按 JSON 内容比较。 [消息兼容夹具](../../../tests/broker-message-provider-v1.py)

复扫基线为 `85a4906cfb08ce01dcd706efd89290a3b1f62be9675953ecdfcc1933921935b9`。本次默认包为 `a6a15e777bfafb778687552ca22769b2323b791274256aa10f268bb3b139c083`，外置核心为 `1b18603cee675ddc61b81a197991d06019e6612423c5c3cc37eb9c2a872322e8`。最终包通过 85 项 JVM 回归、375 项控制台测试及 29 份发行配置。21 份旧任务指纹、8 份加密连接双向读取、5 个恢复端点和 8 个同源 Logo 验证通过。外置核心以同一 SHA-256 分别验证有无消息 Provider、加载迁移前的 Kafka Provider，以及替换 NATS JetStream 和 Redis Streams Provider。

最终包的 RocketMQ 和 Pulsar 实库复跑分别停在 Broker 发现超时和管理端口拒绝连接。RabbitMQ 通过日志持久化后确认与原生消息重投，完整接管夹具在停止 PostgreSQL 后等待任务状态命令超时。Kafka 固定 Topic 追加的独立复跑在 Ratis 控制台创建受管任务时收到 `CONTROL_STORE_UNAVAILABLE`。独立的三 Broker 通知派发夹具在 KRaft 控制节点反复切换期间未能创建审核用的 SCRAM 账号。这两条 Kafka 实库链路仍待验证。

### 同一制品的实库补验

使用 SHA-256 `a6a15e777bfafb778687552ca22769b2323b791274256aa10f268bb3b139c083` 的默认包串行补验。RabbitMQ 4.1.4 Queue 到 PostgreSQL 17.12 通过落盘后确认、原生重投、PostgreSQL 停机后保留采集进度、Broker 重启后的 Worker 接管和目标去重。RabbitMQ 4.3.8 也通过专用 vhost 权限、发布独占及重启后原生标记读取。Pulsar 4.0.14 到 PostgreSQL 17.12 通过原生消息重投和持久确认、Broker 重启后的 Worker 接管。夹具按 Java 21 编译，Pulsar 在管理端口通过健康检查后才创建对象，RabbitMQ 轮询采集位点时允许单次状态查询超时后重试。

同一制品通过 RabbitMQ 4.3.8 三 Broker 和三节点 Ratis 的离线追加。提交前故障使用同一命令恢复，提交后故障由原执行节点核对。回执主副本切换后继续使用原队列卷。三个回执副本都提交到原生偏移 2，保留原全量快照。 [RabbitMQ 验收夹具](../../../tests/rabbit-offline-vhost-native.py)

RocketMQ 5.5.0 到 PostgreSQL 17.12 通过源端连接绑定、落盘后推进原生消费者位点、PostgreSQL 停机期间采集和 Broker 重启后的 Worker 接管。第一次复跑在 Docker 虚拟磁盘使用率 98% 时触发 Broker 磁盘保护。复跑使用独立的宿主机临时目录持久化同一 Broker 的数据，保留 Broker 重启与原生位点断言。 [RocketMQ 验收夹具](../../../tests/rocketmq-ingress-run.py)

Kafka 4.1.2 固定 Topic 追加通过三节点 Ratis 准入、跨 Broker 地址的资源占用检查、首笔原生回执及 Broker 冷重启续传，并拒绝同名替换 Topic 和已有历史的偏移。三 Broker 审批派发通过双控制端读取同一原生回执、日志回滚与 Agent 重启后仅推进一次确认、随后发布下一笔事务，以及拒绝同名替换的通知 Topic。Kafka 的源事务位点使用模拟 MySQL GTID。临时 Broker 数据放在独立的宿主机目录，启动期 SCRAM 用户创建允许有限重试。夹具已改用迁移后的 Worker 授权字段，审批派发等待到期会显示最后的状态和错误码。 [固定 Topic 夹具](../../../tests/kafka-ratis-target-addition.py) · [审批派发夹具](../../../tests/kafka-notice-writer-run.py)

## 产品目录装配与首个关系库切片

- 迁移前基线提交为 `c8f717ac59d737788b5d29df8951b3ba858c2e61`。默认包 SHA-256 为 `a6a15e777bfafb778687552ca22769b2323b791274256aa10f268bb3b139c083`，外置产品版核心为 `1b18603cee675ddc61b81a197991d06019e6612423c5c3cc37eb9c2a872322e8`。工作树中的既有改动保留在基线中。
- 产品装配门禁复制 Git 跟踪及未忽略的源码，先构建并冻结外置核心，然后仅添加两个产品目录。可执行产品走 CLI 预检、浏览器建连接及绑定任务、同源 Logo、独立 Worker、丢失确认后的重放及重启续传。缺模块的存量任务保持只读和阻断状态。缺图显示类别图标。纯目录条目和图片随默认包装配。门禁同时核对原源码清单和外置核心摘要。[验收入口](../../../tests/product-directory-assembly.py)
- 隔离验收冻结 2,851 个源码文件，摘要为 `724e685bb0b614866daeab6b2524c370afec76cae237963b3c1086d1f22bb346`。只在两个产品目录新增 7 个文件，目录之外零差异。未安装和安装消息 Provider 共用核心 SHA-256 `83349ffc7224a50b65321852f9863d41c6c6816dad44d2f9be46174faec59eec`。包含两项新增产品的默认包为 `86dbef895fefa044a7738df78d664c4ec149f7d4b1846dc7229d088a5edf27c5`。默认包启动后发布了新目标能力和纯评估条目的图标，评估条目未进入可绑定连接。
- 迁移前后的 233 条评估、48 条路线图、253 个旧图标路径、10 份 V1 资源逐项比较通过。对比运行时返回的 85 条角色能力和 44 种连接产品，已有条目一致。MySQL 8.4.13 到 NATS JetStream 的旧任务保留配置指纹、日志代次和原生回执，在新包中从确认 1 续到 2。[旧任务验收](../../../tests/message-connector-legacy.py)
- Oscar 的端点、原生驱动名、实例身份约束、SQL 角色与向导提示由产品声明提供。回归覆盖连接保存和重载、端点校验及 SQL 角色。Oscar 实库、其余关系库的原生迁移、控制台角色与展示目录统一、宿主兼容源码复制移除继续待验收。
- 默认包 `f7bc1ef888bcb67549f7e483fc70a069893eca9f48922f7864275a74c7a34e44` 通过制品检查、29 个配置示例、旧 NATS 任务续传和 Temurin 21 容器启动。62 项 Java 专项用例、目录迁移后的 339 项控制台测试及 Oscar 切换后的 60 项控制台专项通过。
- Docker 从源码重新构建发布镜像成功，镜像内 JAR 的 SHA-256 为 `c31350a79b9afe6dc5bf110534f4742c65723101860f17e7ed9b9360af296faa`，制品检查通过。默认写入层因 Docker 磁盘已满而无法创建日志目录，改用临时内存文件系统挂载数据目录后通过启动和健康检查。

## SAP HANA 关系库切片

- 全量采集、租户校验、库表目录、SQL 工作区、向导和诊断随产品模块装配。保留 V1 的 `jdbc` 配置和原有角色状态。原生驱动仍由部署环境提供。 [SAP HANA 模块](../../../connectors/products/relational/sap-hana/)
- 使用同一套 JDBC 夹具对比旧包和两个新装配方式。任务指纹 `fbaf2547b9b6cd67c9ab2482dcd854da5dbb02ea2396d19ea26e9e766c31e0a4`、源身份和位置、表 ID、快照行及库表工作区查询一致。夹具覆盖租户错配、临时表排除和缺 Provider 时的诊断。
- 冻结外置核心后，仅在 JVM 类路径增减产品 JAR。两个启动场景的核心 SHA-256 均为 `879b71ac3813cfa5b3c96b86ff59c76a83099528b9cd3fb5cfaa8016a7bfbe6f`。默认包为 `5c4279f7f39b9d74cd0062fc5c4ce8e87a06c04d694c8b7411fd51787ca5bb3a`，迁移前对照包为 `c31350a79b9afe6dc5bf110534f4742c65723101860f17e7ed9b9360af296faa`。 [兼容验收入口](../../../connectors/products/relational/sap-hana/tests/verify.py)
- 62 项 Java 专项、340 项控制台测试、29 个发布配置示例和两种装配制品检查通过。JDBC 夹具由 H2 提供。SAP HANA 原生驱动和实库仍待补验。

## 金仓关系库切片

- 金仓驱动依赖、全量源、目标连接与回执策略、同步日志、库表目录、SQL 工作区、连接向导、品牌和提示由产品目录提供。运行时复用事务和租约、共享 PostgreSQL 协议及 JDBC 连接校验接口。保留 V1 的 `KINGBASE` 和 `jdbc` 字段、原有回执及日志命名。外置 JDBC 发行档案由产品 POM 处理。运行时仍包含历史目标枚举。 [金仓模块](../../../connectors/products/relational/kingbase/)
- 迁移前制品 SHA-256 为 `5c4279f7f39b9d74cd0062fc5c4ce8e87a06c04d694c8b7411fd51787ca5bb3a`，本轮默认包为 `95fcf69386ae8acdf3afc9edeb32adcfed7d1078a14d450d33f33f710c802aab`。外置核心冻结为 `2c2036c82da454feb04148593dba0cbe95320896df6b0247dee5843317e08fc1`，安装前后摘要相同。缺模块时返回 `DATABASE_SOURCE_PROVIDER_NOT_INSTALLED`。安装产品及原生 JDBC 后，同一实库夹具的任务指纹、源位置、表 ID、快照行、库表、工作区和日志库连接结果与旧包一致。指纹为 `2750ef50228b663e33234c55fa7b12f2be614ae3bf895001e55f4c2cb6e9b6aa`。 [兼容门禁](../../../connectors/products/relational/kingbase/tests/verify.py)
- 默认包实际运行 MySQL 8.4.13 到 KingbaseES V009R001C001B0025 PG／UTF8 及 PostgreSQL 17.12。通过全量与 CDC、无主键更新删除、事务和回执原子性、目标停机后追平、Worker 强制终止后续传、日志重开和过期写入者隔离。66 项 Java 回归、340 项控制台测试、29 个发布配置示例以及默认包和外置核心制品检查通过。外置驱动发行包验证通过，金仓产品类随包交付，驱动由部署提供。其他兼容模式及集群拓扑待验收。 [实库流水线入口](../../../tests/kingbase-pipeline-run.sh)
- 产品目录门禁复验冻结 2,883 个源码文件，只在新可执行产品和新评估条目的目录新增 7 个文件。目录之外零差异。安装前后外置核心 SHA-256 均为 `364ceb883aa319e4814478d5c535923739e109568fb013386283b9f5ab7bf000`。CLI、Chrome 保存连接和绑定任务、同源 Logo、缺图、缺模块、缺 SDK 和独立 Worker 检查通过，重启确认从 1 续到 2。 [产品目录门禁](../../../tests/product-directory-assembly.py)

## 金仓历史 ID 与关系库原生全量迁移

金仓和 GBase 8c 通过各自的兼容声明对外保留 `KINGBASE` 和 `GBASE_8C`。配置及 JDBC 回执设置沿用旧产品 ID。GBase 8c 的全量采集、目标连接与回执策略、日志库、目录、工作区和向导已归入产品模块。金仓和 GBase 8c 共享 PostgreSQL 兼容的目录与快照代码，产品模块分别提供各自的原生行为。核心保留 JDBC 事务、持久日志和租约的通用协调。

GBase 8s、达梦和 Db2 的原生全量采集与物理 JDBC 连接档案已迁入产品模块。GBase 8s 和达梦复用目录快照流程，分别提供原生 SQL 和实例身份。三者的目标方言、目录、SQL 工作区及历史回执兼容仍由宿主管理。达梦与 Db2 的日志方言也仍在宿主。Db2 实库及其他关系库的迁移继续由 T-PE-40 跟踪。

以金仓切片的默认包 `95fcf69386ae8acdf3afc9edeb32adcfed7d1078a14d450d33f33f710c802aab` 为基线，对比五个产品的 10 份历史任务配置，检查指纹、源目标产品 ID、驱动和日志配置。全量验收对比同一实库的源位置、表结构和数据。外置验收装卸产品 JAR 后复核同一个核心 JAR 摘要，并检查缺模块时的诊断。 [配置兼容夹具](../../../tests/relational-provider-v1.py) · [原生快照兼容夹具](../../../tests/relational-snapshot-v1.py)

默认包 SHA-256 为 `79c801144a4e4e34887d91f1afd52feaea39ba3dabcf81cf49f7ef2164c530b2`，裸核心为 `8ddb87093cb605d5e024f6df1ea1805f6a1d951ca97a373633a2e6fd5151fcc1`。两种制品检查、77 项 Java 专项、340 项控制台测试、最后一次资源调整后的 3 项控制台专项和 29 个发行配置示例通过。GBase 8c、GBase 8s 和达梦在原生数据库上通过旧包、默认包和外置加载的快照对照。GBase 8c 的库表目录、SQL 查询和日志库探测结果也一致。金仓原生流水线覆盖全量、CDC、回执、故障恢复和重启。GBase 8c 使用基线 Worker 写入全量和原生回执，再切换到新版 Worker，从原日志代次继续增量。快照 ID 保持一致，目标回执序号与持久日志的确认序号一致。数据库停机追平、SQL 失败回滚和修复后继续均通过。 [GBase 8c 原生流水线](../../../tests/gbase8c-pipeline-run.sh) · [金仓原生流水线](../../../tests/kingbase-pipeline-run.sh)

外置 JDBC 发行包的 SHA-256 为 `05a134cd7cf837c7ba154ce2bd157fd66d5fe9b2dffde4d2f276194068ea8942`，制品检查确认 GBase 8c 和金仓的产品类仍随包交付，驱动由部署环境提供。配置与角色绑定的跨产品回归归入连接器验收夹具，`runtime/src/` 与 `runtime/pom.xml` 复扫无金仓和 GBase 8c 产品标识。

## GBase 8s、达梦、Db2 目录与日志方言

原生库表查询、字段及约束详情、分页、对象权限和工作区 SQL 规则由产品模块提供。宿主保留连接凭据、请求边界、超时和响应大小限制。达梦和 Db2 的日志 SQL 方言由独立 SPI 加载。日志身份、事务写入顺序、租约、确认和清理继续由宿主管理。达梦和 Db2 的驱动依赖归入产品装配，裸核心可以只安装使用的驱动及模块。GBase 8s 的 SQLI 会话错误转换保留原诊断。

基线默认包为 `79c801144a4e4e34887d91f1afd52feaea39ba3dabcf81cf49f7ef2164c530b2`。候选默认包为 `c10408910c82c87c2300c3ce7bed0edfb8f97e7812fcc30e279cf2b78fa0488e`，外置核心为 `7d1ef153dd456c6dc582a4e2b567fba7b5d876f80030c625e216ca0e991e6410`。89 项宿主测试、1 项产品测试、6 项控制台专项和 29 份发行示例通过。10 份 V1 任务中的源、目标及日志设置与基线一致。默认包和裸核心通过制品检查。 [V1 配置对照](../../../tests/relational-provider-v1.py)

达梦 8 的受限账号通过目录分页、精确名称、授权边界、列元数据以及 PostgreSQL 预览映射检查。基线制品写入日志并确认到 1 后，候选制品复用原日志代次拒绝旧 Worker，按相同事务 ID 幂等处理，并将断点和确认继续推进到 2。基线制品能重新打开推进后的日志。裸核心缺模块时返回 `JOURNAL_STORE_PROVIDER_NOT_INSTALLED`，加装达梦模块和 JDBC 后能用同一核心复核原位点。 [原生日志夹具](../../../tests/RelationalJournalV1.java) · [达梦目录夹具](../../../tests/connection-catalog-dm-native.py)

GBase 8s V8.8 AEE 3.6.3 的候选包通过了目录分页、列权限、约束索引、PostgreSQL 映射及系统回执表隐藏检查。旧包的实库对照请求遇到连接失败，因此本轮记录候选包实库通过和配置兼容通过。Db2 实库、这三个产品的剩余写入和回执实现，以及其余关系库的迁移仍由 T-PE-40 跟踪。

外置 JDBC 发行包 SHA-256 为 `5be5fa4d08fdb9a3c7cb7885a99ae1a17e94beab378e1bc68bfea47d9cf96c3f`，制品检查通过。

## 原生目标回执、Oracle 归档与 SQL Server CDC

Db2、达梦、GBase 8s、Oracle、SQL Server 的原生目标方言和历史回执校验分别归入产品模块。Oracle 和 SQL Server 也提供各自的 CDC 源、JDBC 探测、库表目录和 SQL 工作区查询。核心协调事务、持久日志和租约。85 条角色能力记录逐字段对照一致。15 份 V1 任务的序列化、配置指纹、驱动和日志绑定与上一基线一致，包含 SQL Server LSN 和 Oracle SCN。Java 专项 154 项中通过 150 项，4 项依赖外部服务而跳过。 [V1 配置对照](../../../tests/relational-provider-v1.py)

原生 GBase 8s 验证了当前和历史回执布局、对象身份与续写。达梦验证了从旧版本的第 1 笔回执推进到第 2 笔。Oracle Free 23.26.4 验证了日志代次双向兼容、目标回执及 Worker 重启续写，源端使用 LogMiner 和 Flashback 验证了键表和无键表快照、延迟提交、重启续传、DDL 原位点诊断和双目标原子恢复。Oracle 源端验收制品为 `519dfb1c3b0a435a9a7fa7068978b84cd9f325f62d86dec3bea905b91458fe23`。Db2、SQL Server 的实库验收仍待完成。 [Oracle 源端验收](../../../tests/oracle-source-probe.py)

产品目录门禁冻结 3,014 个文件，只在两个新产品的目录新增 7 个文件。对比新增前后的源码，产品目录以外零差异。CLI 和 Chrome 验证保存连接与任务绑定、同源 Logo、缺图回退、缺插件与缺 SDK。外置核心安装前后 SHA-256 均为 `6e6e6aeb9deb0ed88f56a15eca2a56ab6b86e772933dba60a7c9f84b61f7f3bd`，独立 Worker 重启后确认位置从 1 推进到 2。 [产品目录门禁](../../../tests/product-directory-assembly.py)

## 关系库采集、目录与回执复扫

MySQL binlog、GaussDB 集中式及分布式采集、openGauss 发布订阅由产品模块通过源端契约装配。GaussDB 的槽探测、创建校验、表结构目录以及历史回执读法归入产品目录。Oracle 和 SQL Server 保留原 V1 产品 ID，由 JDBC 档案选择具体实现。Oracle 的归档 DDL 审批、MySQL 兼容目标的列转换和排序规则、两种源库的连接就绪说明由产品提供。MySQL 外部日志与目标回执的改名 SQL 和物理校验也归入产品模块。宿主继续负责任务授权、连接凭据、租约与事务提交。

MySQL 8.4.13 原生目标验收覆盖旧回执与所有权表的迁移、回退、原代次续传和旧回退凭据失效。外部 MySQL 日志验收从已停止任务构造历史物理表名，验证中断的索引改名、回退和从原 GTID 将确认序号从 1 推进到 2。Oracle Free 23.26.4 的 18 项原生源端检查覆盖 LogMiner、Flashback、独立 Worker 重启、原 SCN 诊断、DDL 提交失败回滚和双订阅续传。最新 V1 对照通过 15 份，发行示例通过 29 份，控制台通过 340 项。Java 21 全量执行 1,071 项，31 项外部依赖用例跳过。3 项 Ratis 路由读取超时，隔离重跑通过。 [MySQL 物理迁移夹具](../../../tests/local-journal-migration.py) · [Oracle 原生源端夹具](../../../tests/oracle-source-probe.py)

产品目录验收的一次复跑冻结了 3,074 个文件。仅两个新增产品目录增加 7 个文件。核心 JAR 的 SHA-256 为 `0cd36b2c9ba360850a1c27bba26efb3c614e46deb8c0a077401264a359608df3`。用同一个 JAR 完成无插件与加载插件启动，验证 CLI、Chrome、绑定任务、同源及缺失 Logo、缺 SDK、独立 Worker 和重启确认 1 至 2。 [产品目录门禁](../../../tests/product-directory-assembly.py)

使用 `python3 tests/product-runtime-residue.py --output /tmp/rivomesh-runtime-residue.json` 复扫 308 个产品目录，报告生产 Java、控制台资源、测试及构建注入的产品源码。精确执行 `grep -i oracle -r runtime/src/` 复核 Oracle 命中。消息产品在 `runtime/src/` 的名称复扫为零，Kafka 有 22 个产品目录下的宿主兼容 Java 文件仍随核心编译。关系库仍命中向导、历史动作和诊断协议，以及部分恢复流程。T-PE-40 继续跟踪 MySQL、GaussDB、达梦和 PostgreSQL 宿主恢复逻辑、Oracle 与 SQL Server 的旧控制接口及商用实库验收。 [产品复扫工具](../../../tests/product-runtime-residue.py)

本批候选包 SHA-256 为 `4f2b59a417a7872b04d0285673dbf8d2c760424b0d8845138d6e2993b01d9fc2`。104 项宿主专项、4 项达梦产品专项、15 份历史配置对照和 29 份发行示例通过。MySQL Worker 从旧包的原日志代次、原快照和回执继续处理增量，重新启动后继续处理删除。达梦原生新布局在两个独立 JVM 中从序号 1 续写至 2，并验证混合归属、缺少快照回执和丢失目标元数据时拒绝初始化。该次达梦夹具的数据库进程保持在线。相同候选包在 Oracle Free 23.26.4 上完成 7 项目标端原生检查，覆盖旧布局迁移与回退、对象 ID 和原回执保留、Worker 重启以及提交失败回滚。

Oracle 名称精确搜索命中 309 行，其中生产 Java 34 行、控制台资源 208 行、测试 67 行。Oracle 与 SQL Server 的目标产品枚举已由 V1 兼容档案替代。Oracle 的旧审批动作、保存的审批摘要、前端向导和测试仍可检索。分析库及 NoSQL 在生产 Java 的产品名复扫为零。该数字记录源码中的字面引用，产品装配验收单独核对构建注入与真实运行行为。

## MySQL 兼容关系库

PolarDB、MariaDB、Percona Server 和 TiDB 通过产品目录声明实例识别、全量读取、增量准入、连接检查和向导信息。四者共用 MySQL 协议的快照、连接和工作区实现。宿主用通用 JDBC 运行类型分派，V1 配置、任务指纹、目标回执和日志继续使用各自原有产品 ID。SQL Server 的保留窗口证据和 GaussDB 的快照 CSN 证据改由产品档案声明，宿主按字段规则验证并输出。 [V1 兼容验证](../../../tests/relational-provider-v1.py)

旧包与候选包对照了 21 份 V1 配置。MariaDB 11.4.13 和 TiDB 8.5.4 实库对照通过，快照位点、表结构和行一致。两库分别使用旧包写入外部日志及目标回执，再以候选包运行同一任务，已写入行、任务断点、表快照回执和日志确认记录一致。PolarDB 实库、Percona 原生增量和 OceanBase 实库仍待补验。 [实库快照对照](../../../tests/relational-snapshot-v1.py)

用 `rg -i` 复扫 `runtime/src/`。四个 MySQL 兼容产品以及 GBase 8c、GBase 8s、金仓和 Db2 均无名称命中。覆盖各产品的契约测试仍纳入 Maven 回归，源码移至 `tests/connectors/`。其余关系库引用继续由 T-PE-40 跟踪。 [全产品复扫](../../../tests/product-runtime-residue.py)

## 达梦回执维护和兼容配置

达梦目录负责回执迁移的原生对象身份、依赖核对、改名语句和意向记录，以及时间值比较、约束目录、产品档案和向导。宿主的共用流程负责校验原断点、锁定同步日志、逐步重验，并在证书落盘后释放维护锁。原有产品 ID、YAML 选项、错误码、CLI 和运维文档地址继续生效。 [JDBC 回执迁移契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcReceiptMigration.java)

22 份旧版配置对照通过，包括 Oracle 到达梦任务。控制台 349 项通过。达梦 8.1.4.80 实库验证了新回执初始化、普通 Schema 所有者写入、Worker 重启续传，以及已有回执或归属丢失时阻止重建。只在产品目录增加外部连接器的验收仍通过，宿主零改动。 [配置对照](../../../tests/relational-provider-v1.py) · [新回执实库夹具](../../../tests/dm/DmTargetFreshLayoutNative.java)

以 PostgreSQL 17 和达梦 8.1.4.80 在隔离容器中验证旧回执迁移。使用上轮 Worker 写入快照和首笔增量，再将夹具置为旧表名布局。候选包在八个持久阶段中断后沿用原计划恢复，达梦重启后识别已改名对象。切换完成后增量确认从 1 前进到 2，快照 ID 保持一致，旧包和候选包的回执审阅 JSON 完全一致。 [原生维护夹具](../../../tests/dm/dm-target-layout-execution.py)

`rg -i` 复扫 `runtime/src/` 的达梦产品名、产品专属错误码、驱动与维护命令均为零命中。T-PE-40 继续跟踪其他关系库。 [全产品复扫](../../../tests/product-runtime-residue.py)


## 关系库的产品声明、权限与恢复入口

SQL Server、OceanBase 和 Oracle 的产品名及别名在 `runtime/src/` 的复扫结果为零。V1 产品 ID、连接选项和旧请求名由产品提供。以本次迁移前的核心包为对照，23 份配置的任务指纹、产品 ID、JDBC 档案和源端设置一致。使用两份部署草稿核对了 SQL 查询信任配置为空或已设置时的签名输入。DDL 回归验证原控制请求名、审计名和待执行审批哈希字段。 [配置兼容验收](../../../tests/relational-provider-v1.py) · [DDL 协议回归](../../../tests/connectors/SourceDdlRoutesTest.java)

MySQL 8.4.13 原生验证了源表授权和目标 DML 计划。PostgreSQL 17.12 原生验证了发布范围、复制槽身份、历史起点、占用和 WAL 丢失，预检保留原槽位。独立日志升级验证了原租约隔离、两订阅独立游标、去重和 Worker 从序号 1 续传到 2。MySQL 和 PostgreSQL 的控制库用旧包写入控制记录，候选包读回相同记录及协议版本，并核对原生启动锁。PostgreSQL 授权夹具使用了本地容器启动方式，验收断言沿用既有脚本。控制台 349 项回归通过。openGauss 7.0.0-RC3 已验证全量快照、原源库和 Worker 重启续传，以及槽位缺失时保留断点。PG 和 A 兼容模式的权限检查通过，B 模式维持未确认。用于模拟商用目标的夹具预期额外的 JSON 审阅结果，迁移前后的制品均直接拒绝引擎不匹配。 [MySQL 授权验收](../../../tests/mysql-permission-review-native.py) · [PostgreSQL 授权验收](../../../tests/postgresql-permission-review-native.py) · [日志升级验收](../../../tests/postgresql-journal-provider.py)

产品目录装配验收在新的临时工作树中完成。冻结改造后的核心，再只新增产品目录文件，使用同一核心验证外部消息 Provider 的加载和 Worker 续传。该结果覆盖新增产品的扩展契约。T-PE-40 保持进行中，MySQL、PostgreSQL、openGauss 和 GaussDB 的行为迁移仍需按上述清单逐项复验。 [产品目录装配验收](../../../tests/product-directory-assembly.py) · [全产品复扫](../../../tests/product-runtime-residue.py)

OceanBase 原生夹具因 Docker 存储可用 3 GiB、引擎配置要求 11 GiB 而未启动。SQL Server Developer 夹具需要显式接受镜像许可。商业 GaussDB 的集中式、分布式 CN 和直连 DN 实库本轮未验收。

## MySQL、PostgreSQL、openGauss 和 GaussDB 的采集与维护边界

- MySQL 产品接管原版扁平源端配置、GTID 历史起点、受限 SQL 查询、保留事务边界、DDL 语法和目录核验、原始日志归档以及离线日志布局迁移。旧写入兼容档案的 InnoDB 表存储和时间精度检查也使用产品实现。宿主持有租约、签发归档回执并核对持久断点。 [MySQL DDL 回归](../../../tests/mysql-schema-migration-run.py) · [MySQL 受限查询回归](../../../tests/connection-query-mysql-native.py)
- PostgreSQL 产品声明 V1 源端选项的字段和默认值。兼容目录的表结构检查复用 PostgreSQL 协议模块。openGauss 产品提供 JDBC 探测、回执档案、历史目标 ID 与指纹别名。通过产品描述读取旧 `OPENGAUSS` 目标，指纹延续旧 `GAUSS` 取值。 [V1 配置对照](../../../tests/relational-provider-v1.py)
- GaussDB 产品提供专用槽配置、切点与快照校验、CN 核对和经确认的 CSN 跳过计划。提交跳过回执前，宿主仍核对租约、故障代次与持久断点。超时字段保留在任务配置中，原指纹规则沿用。 [GaussDB 采集回归](../../../tests/connectors/GaussDbCdcSourceTest.java)

31 份 V1 配置与改造前包对照通过，包含 MySQL 历史 GTID、openGauss 源端与目标端，以及 GaussDB 集中式、CN 和直连 DN。Java 回归 269 项，其中 265 项通过、4 项跳过。MySQL 8.4.13 实库验证了历史重放、主节点切换、Worker 重启、DDL 回执和受限 SQL。MySQL 日志升级夹具先用候选包生成任务，再回滚到历史对象名，验证双任务迁移、回执、回滚和断点续传。PostgreSQL 17.12 复用了旧包的持久断点和投递回执。openGauss 7.0.0-RC3 验证全量、向 PostgreSQL／MySQL／openGauss 扇出、断点续传和槽缺失保护。 [MySQL 历史 GTID](../../../tests/mysql-group-failover-native.py) · [PostgreSQL 历史起点](../../../tests/postgresql-historical-start.py) · [openGauss 原生夹具](../../../tests/opengauss-source-native.py)

控制台 356 项通过，覆盖 GTID 字段装配、GaussDB 诊断和 SQL 工作区。产品目录装配验收从冻结后的工作树只增加消息 Provider 与目录资源。外部模块加载前后使用同一核心 JAR，`runtime/` 源码摘要相同，独立 Worker 从确认序号 1 续传到 2。 [产品目录装配](../../../tests/product-directory-assembly.py)

`rg -i opengauss runtime/src/` 无命中。MySQL、PostgreSQL 和 GaussDB 仍有宿主关联，分别涉及旧 JDBC 写入方言、高级维护的控制面和 GaussDB DDL 应用编排及旧版向导。商业 GaussDB 的集中式、CN 和直连 DN 实库验收继续保留为待验证。T-PE-40 保持进行中。 [产品复扫工具](../../../tests/product-runtime-residue.py)

## MySQL 写入、PostgreSQL 托管维护与 GaussDB 旧任务兼容

- MySQL 目标物理类型声明、排序规则、时间精度、流式读取、InnoDB 管理表校验和连接驱动由 JDBC 写入服务提供。保存的组复制成员、TLS 和任务连接身份由源端档案检查，核心保留凭据授权。元数据锁、事务提交和回执仍由同一 JDBC 写入事务处理。 [MySQL 写入契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcLegacyWriter.java)
- 托管换键通过维护档案核对目标及日志库账号与连接地址，控制面继续读写历史请求名。SQL 环境变量授权在宿主复核。维护与权限检查的中英文文案由产品提供。 [目标维护契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java)
- GaussDB 产品从 V1 配置构造快照与采集档案，声明旧目标收据布局，并将解码的索引和表列生命周期事件映射到 JDBC 目标变更。旧 Gauss 别名继续支持经校验的物理回执。共享宿主持有事务和恢复围栏。 [源端契约](../../../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java) · [目标结构变更契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetSchemaChanges.java)
- 31 份配置的指纹及目标档案与改造前包一致。Java 回归 285 项，其中 281 项通过、4 项跳过。控制台回归 356 项通过。MySQL 8.4.13 到 PostgreSQL 17.12 实库复验 DDL 原子提交和回滚、原回执重用与 Worker 续传。PostgreSQL 17.12 复用旧包持久断点、复制槽和消息回执。Gauss 别名以 PostgreSQL 17.12 为兼容目标，使用旧包写入的快照和原生回执，校验对象身份后从确认序号 1 续传到 2。夹具显式使用同一日志命名空间，并在恢复前执行已有本地日志布局迁移。 [配置兼容](../../../tests/relational-provider-v1.py) · [MySQL DDL 验收](../../../tests/mysql-schema-migration-run.py) · [PostgreSQL 历史起点](../../../tests/postgresql-historical-start.py) · [Gauss 兼容布局夹具](../../../tests/gauss/legacy-layout-native.py)

PostgreSQL 17.12 换键夹具验证控制器中断、数据库重启及按原生回执恢复访问权限。外部连接器验收使用冻结后的同一核心包，仅增加产品目录，Worker 确认序号从 1 续传到 2。 [换键恢复夹具](../../../tests/postgres-rekey-admission.py) · [独立装配验收](../../../tests/product-directory-assembly.py)

用 `rg -i` 对 `runtime/src/` 分产品复扫。MySQL 938 行、PostgreSQL 224 行、GaussDB 605 行，包含生产代码、资源和测试。仍有 MySQL 历史事务复核与连接目录、PostgreSQL 维护编排和 GaussDB DDL 恢复状态机及向导。T-PE-40 保持进行中。商业 GaussDB 集中式、分布式 CN 和直连 DN 保持待验证。 [产品复扫工具](../../../tests/product-runtime-residue.py)

## MySQL、PostgreSQL 和 GaussDB 的 DDL、采集恢复及连接预检

- MySQL 与 GaussDB 的 V1 DDL 工作流由产品注册。注册项声明 CLI 命令、管理动作、证据和自动重放行为。共享 JDBC 执行器继续锁定切点、校验订阅确认序号，并在同一事务提交结构与回执。MySQL 原始归档的认证格式与文件名保持兼容。MySQL 产品也负责既有表基线检查、主键扫描锁和恢复会话的锁等待上限。 [DDL 工作流契约](../../../runtime/src/main/java/io/github/rivomesh/cdc/SourceSchemaWorkflows.java) · [MySQL 原生验收](../../../tests/mysql-schema-migration-run.py)
- PostgreSQL 的原生换键档案负责源端与分区形态准入。宿主保留新旧配置、目标关系、日志和审批的一致性检查。PostgreSQL 17.12 与 MySQL 8.4.13 的实库夹具验证了换键前中断、数据库重启、恢复原访问权限、按原生回执确认提交，以及 Worker 沿用原快照继续投递。旧包写入的 PostgreSQL 历史断点、复制槽和消息回执通过内置制品及外置 PostgreSQL 产品 JAR 两种装配复验。 [换键契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcHashRekey.java) · [原生换键](../../../tests/postgres-hash-shards.py) · [历史起点](../../../tests/postgresql-historical-start.py)
- GaussDB 产品负责历史采集配对、槽位探测与创建、CN 风险审批和 DDL 恢复，以及目标分布与索引预检。保存的连接修订、管理员权限和日志租约继续由宿主校验。旧 HTTP 路径、配置字段与证据字段保持兼容。分布式目录模型复核了权限、分区、投影和引擎拒绝。该模型运行在 PostgreSQL 17.12，商用 GaussDB 集中式、分布式 CN 和直连 DN 保持待验证。 [采集恢复契约](../../../runtime/src/main/java/io/github/rivomesh/SourceCaptureRecovery.java) · [分布式目录模型](../../../tests/gauss/distributed-catalog-model.py)

本次用改造前核心包对照了 31 份 V1 配置。MySQL 到 PostgreSQL 实库通过 DDL 回执复用、回滚、恢复备份、后续增量和 Worker 重启续传。MySQL 8.4.13 目标通过基线差异隔离、主键范围加锁和原快照续传。Java 回归 303 项，其中 299 项通过、4 项跳过。控制台回归 356 项通过。冻结核心后的外部 Provider 装配保留核心 JAR 和源码摘要，独立 Worker 从确认序号 1 续传到 2。分别对生产 Java、控制台资源和测试执行 `rg -i`，MySQL 命中 407／202／149 行，PostgreSQL 52／50／101 行，GaussDB 21／351／27 行。统计包含旧协议字段和集成测试，也包含尚未迁出的连接与配置行为。新扩展点仍包含随宿主编译的 V1 兼容源码。T-PE-40 保持进行中。 [V1 配置对照](../../../tests/relational-provider-v1.py) · [产品复扫工具](../../../tests/product-runtime-residue.py)

## MySQL 日志与浏览、PostgreSQL 维护入口、GaussDB 恢复向导

- MySQL 产品提供历史同步日志目录、InnoDB 校验、数据库时钟、归档迁移表清单和日志库预检。浏览库表的字节序、列权限过滤、标量预览、库表详情 SQL、PostgreSQL 结构投影的命名空间和只读会话也由产品提供。原厂及兼容产品沿用原有连接校验。宿主保持事务围栏和提交顺序。MySQL 8.4.13 实库夹具以两条带原生回执的已停止任务构造历史物理表名，复验共享切点、迁移回滚和分别续传。目标确认序号由 1 到 2，停机期间的变更成功写入。 [日志库契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java) · [JDBC 写入契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcLegacyWriter.java)
- PostgreSQL 产品解析换键和分阶段分区调整的 V1 CLI 参数，并提供已有基线接管计划的档案标识。原 CLI 命令、错误码和审批摘要字段继续兼容。MySQL 8.4.13 到 PostgreSQL 17.12 实库复验换键前中断、数据库重启、按原生回执恢复，以及沿用原快照继续投递。分阶段调整的临时夹具将 200,257 行初始快照的等待上限由 100 秒增至 300 秒，随后通过中断恢复、四个分区的发布和 Worker 续传。 [维护契约](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java) · [分区与换键夹具](../../../tests/postgres-hash-shards.py)
- GaussDB 产品声明 DN 核对风险审批、诊断字段、V1 JDBC 驱动及回执布局要求，也负责历史目标的字段类型匹配、索引读取和外键校验。专用槽、LSN／CSN、DDL 策略表单由产品安装，CN 新基线和无主键风险恢复操作由产品提供。GaussDB 产品也负责解释并生成 CSN 跳过和无主键风险回执，以及校验审批位点。共享日志层在一个事务中更新断点并提交审批回执。旧动作名、任务配置字段和回执继续兼容。分布式目录模型复验权限、目录、分区和日志与回执的原子回滚。商用集中式、分布式 CN 和直连 DN 仍待实库验收。 [采集恢复契约](../../../runtime/src/main/java/io/github/rivomesh/SourceCaptureRecovery.java) · [GaussDB 向导](../../../connectors/products/relational/gaussdb/compatibility/console/adapter-roadmap.js) · [分布式模型](../../../tests/gauss/distributed-catalog-model.py)

T-PE-40 保持进行中。复扫同时记录物理 SQL、产品关联的控制流、历史协议以及测试。MySQL、PostgreSQL 和 GaussDB 的 DDL 审阅内容由各产品解析和渲染。宿主保留审批授权和请求签名。宿主还有 MySQL 的连接准入和 DDL 切点流程，PostgreSQL 的高级维护编排和部分兼容回执分派，以及 GaussDB 的连接探测和旧向导入口。独立产品装配验证的是扩展点建好以后，仅增加新产品目录仍能使用同一份冻结核心 JAR。已有产品历史路径的解耦继续单独验收。 [残留扫描](../../../tests/product-runtime-residue.py) · [独立装配](../../../tests/product-directory-assembly.py)

本次回归中，Java 334 项通过、4 项按环境条件跳过，控制台 356 项通过。对照改造前制品验证 31 份 V1 配置的指纹和连接驱动。PostgreSQL 历史起点夹具复用原断点、复制槽和 Redis 回执，验证缺少历史服务时拒绝采集。MySQL 原生库表浏览验证了详情 SQL 和投影。对生产 Java、控制台资源和测试分别执行 `rg -i`，MySQL 命中 295／153／148 行，PostgreSQL 49／40／101 行，GaussDB 4／70／27 行。 [配置对照](../../../tests/relational-provider-v1.py) · [PostgreSQL 历史起点](../../../tests/postgresql-historical-start.py) · [MySQL 目录验收](../../../tests/connection-catalog-mysql-native.py)

GaussDB Developer B 独立容器使用旧制品写入原生回执，再用候选制品恢复。原事务确认序号从 1 到 2，原有快照和关系身份保留，混用布局和所有权身份变化仍被拒绝。夹具通过旧制品自身的驱动查找方法取得驱动，按当前档案校验独立实例的写入准入。 [历史布局实库夹具](../../../tests/gauss/legacy-layout-native.py)

### 关系库连接、目录、维护准入和恢复记录

MySQL 及兼容库通过 JDBC 契约提供只读探测、主节点校验、日志库准入、目录浏览、SQL 工作区会话、旧任务连接绑定和全量快照。MySQL 目标和日志库提供原生所有权、事务性表和索引初始化。OceanBase 通过 JDBC 会话写入契约提供原生回执选择、基线加锁和复用校验。宿主继续负责事务与租约。PostgreSQL 的分片版本检查、DDL 目标校验和历史回执布局通过目标契约分派。采用已有目标、恢复唯一性、离线新增目标、路由切换、分片变更与写入节点分配的源端准入由产品声明。

GaussDB 产品 JAR 提供专用槽探测和创建、主 DN 诊断、源位点与无主键风险回执。宿主提供绑定既有连接修订的 JDBC 访问、有界执行与授权，以及校验租约和提交事务的日志栅栏。控制台通过产品视图获得任务向导的配对规则、模式和计划摘要，以及诊断标题、恢复面板和风险确认。

目录装配验收冻结核心 JAR 和源码摘要，新增外部验证产品和仅目录产品的文件均位于 `connectors/products/`。外部产品以同一核心完成预检、控制台配置、Logo、缺插件和缺图处理，以及独立 Worker 从确认序号 1 续传到 2。关系库内部验证覆盖已有日志和目标回执，新增产品装配与历史实现的独立打包分别验收。 [目录装配](../../../tests/product-directory-assembly.py) · [V1 配置对照](../../../tests/relational-provider-v1.py)

干净工作树打包通过。Java 回归 382 项，其中 375 项通过、7 项跳过。控制台回归 356 项通过，31 份 V1 配置的指纹与改造前一致。目录装配的核心 SHA-256 为 `2cf99c96c8bf3344f553dbdf876bfe04d9f9aeed757786bac7e7826eca6d8294`，新增外部产品前后的冻结核心摘要一致。

对生产 Java、控制台资源和测试分别用 `rg -i` 复扫。MySQL 命中 104／149／148 行，PostgreSQL 命中 45／38／101 行，GaussDB 命中 4／24／27 行。Oracle、SQL Server、OceanBase、openGauss、金仓、GBase 8c／8s、Db2、MariaDB、Percona、PolarDB 和 TiDB 的上述名称复扫为零。关系库产品目录仍有 9 个宿主兼容 Java 文件，其中 GaussDB 7 个、MySQL 2 个。

同一候选包在 MySQL 8.4.13 到 PostgreSQL 17.12 的双目标和独立日志环境中通过 DDL 重放、第二个目标中断后的恢复，以及索引拆分、改名和删除。MySQL 实库目录和类型投影通过。GaussDB Developer Edition 507.0.T1 的历史 GAUSS 目标与 PostgreSQL 17.12 对照均从旧确认序号 1 续传到 2，并保留原快照。OceanBase CE 4.3.5.6 的隔离租户通过加锁、基线不一致回滚和重启续传。较早的同轮候选包完成了扩展 Java 回归，1070 项中 1039 项通过、31 项跳过。 [DDL 实库回归](../../../tests/mysql-schema-migration-run.py) · [Gauss 历史回执回归](../../../tests/gauss/legacy-layout-native.py) · [OceanBase 基线回归](../../../tests/oceanbase-target-layout-native.py)

T-PE-40 继续记录按现有宿主接口编译的关系库兼容层。GaussDB 的编排桥涉及 DDL 事务重放、旧配置转换、采集恢复入口和目标索引审阅。MySQL 的 DDL 审阅和原始事务重放仍通过宿主接口接入。复扫同时保留历史字段、公开错误码、协议名和集成测试命中。商业 GaussDB 集中式、分布式 CN 和直连 DN 实库验收保持待验证。 [全产品复扫](../../../tests/product-runtime-residue.py)

## MySQL 产品迁移复验

MySQL 的 DDL 命令、审阅、重放、分库提交意图、回执和原始事务归档随产品 JAR 加载。宿主通过源端迁移契约管理日志锁和目标事务，通过归档契约校验交接证据。连接向导、候选节点和诊断提示由产品声明。MySQL 的 `host-compatibility` 已清空。 [DDL 契约](../../../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java) · [归档契约](../../../connector-api/src/main/java/io/github/rivomesh/api/RetainedCaptureArchive.java) · [MySQL 产品模块](../../../connectors/products/relational/mysql/pom.xml)

用改造前制品对照 31 份 V1 配置，配置指纹、产品 ID 和驱动一致。MySQL 8.4.13 与 PostgreSQL 17.12 的分库夹具沿用同一核心 JAR，缺 MySQL 模块时返回 `SOURCE_ADAPTER_UNAVAILABLE`，加载产品后完成全量、增量及跨目标 DDL。旧版写入迁移意图并提交首个目标，新版从同一切点继续，旧版随后读取新版回执。双方生成的 DDL 计划摘要一致。内置装配复验共库回滚、备份恢复和重启，独立目录及有界 SQL 工作区通过 MySQL 实库验收。 [V1 对照](../../../tests/relational-provider-v1.py) · [DDL 实库回归](../../../tests/mysql-schema-migration-run.py) · [目录](../../../tests/connection-catalog-mysql-native.py) · [SQL 工作区](../../../tests/connection-query-mysql-native.py)

用 `rg -i mysql` 按生产 Java、控制台资源和测试清点，分别命中 60、42 和 152 行。V1 默认产品、公开错误码、旧字段、共享 MySQL 协议配置和跨产品测试仍使用历史名称。本次实库覆盖 MySQL 8.4.13，其他 MySQL 版本与商业 GaussDB 档案沿用各自已有的验收记录。 [产品复扫工具](../../../tests/product-runtime-residue.py)

Java 回归 290 项，285 项通过、5 项按环境条件跳过。控制台回归 356 项通过。MySQL 缺插件测试在隔离构建中仅从核心 JAR 排除了 MySQL 产品，随后用相同核心 JAR 复验外部装配。新增产品回归在冻结核心后仅添加两个产品目录，校验所有已有源码及核心 JAR 摘要，验证控制台创建绑定、Logo 缺失回退和独立 Worker 从确认序号 1 续传到 2。 [产品目录装配验收](../../../tests/product-directory-assembly.py)

## MySQL 核心引用清理

MySQL 的 V1 默认源、旧引擎标识和复制组字段由产品兼容档案声明。核心按事务目录族和会话写入契约选择行为。连接目录、标识符引用、默认端口和查询超时由相应连接器声明，浏览器兼容旧版返回的目录样式。34 个涉及原生连接器的测试和夹具归入 `tests/connectors`，测试类和断言继续参加原回归入口。 [JDBC 兼容档案](../../../connectors/products/relational/mysql/compatibility/META-INF/rivomesh/legacy-jdbc-families-v1.json)

`rg -i mysql runtime/src/` 在生产 Java、控制台资源和测试中均无命中。`tests/product-runtime-residue.py --require-clean relational/mysql` 同时检查宿主编译目录。已有的 Maven 外置 JDBC 驱动档案继续用于发行打包。 [产品复扫工具](../../../tests/product-runtime-residue.py)

迁移前后的 32 份 V1 配置保留原指纹、产品 ID 和驱动，其中包含省略 `source.type` 的任务。两个版本可双向读取对方写入的加密复制组连接。Java 255 项通过、4 项按环境条件跳过，控制台 356 项通过。MySQL 8.4.13 到 PostgreSQL 17.12 的外置产品实库回归通过 8 项，同一个核心 JAR 验证缺插件拒绝、原断点续传、分库 DDL 恢复和旧回执兼容。目录浏览及 SQL 工作区通过实库复验。冻结核心后仅增加产品目录的装配测试通过，并验证独立 Worker 续传。 [V1 配置对照](../../../tests/relational-provider-v1.py) · [DDL 实库回归](../../../tests/mysql-schema-migration-run.py) · [产品目录装配](../../../tests/product-directory-assembly.py)

## Gauss 系列与 PostgreSQL 产品边界

GaussDB 的采集恢复、DDL 自动重放、结构审阅、分布与索引检查通过产品 Provider 加载。宿主提供任务、日志切点、目标事务和授权接口。GaussDB、openGauss 和历史 GAUSS 的 V1 产品 ID、档案、断点、审批记录和回执格式保持兼容。产品的向导、Worker 事件和诊断字段通过声明加载。 [采集恢复契约](../../../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java) · [结构迁移契约](../../../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java) · [目标预检契约](../../../connector-api/src/main/java/io/github/rivomesh/api/TargetPreflightAdvisor.java)

PostgreSQL 的 V1 维护命令、Ratis 换键协议、配置字段、历史槽向导和回执错误映射移入产品声明。通用宿主处理任务状态、运行授权、围栏、提交和故障恢复。PostgreSQL 兼容协议仍用于多个产品的目录、时间类型、JDBC 地址和原生 SQL 投影。 [PostgreSQL 兼容声明](../../../connectors/products/relational/postgresql/compatibility/META-INF/rivomesh/jdbc-operations-v1.json) · [产品残留扫描](../../../tests/product-runtime-residue.py)

使用 `rg -i` 复扫 `runtime/src/`。Gauss、openGauss、GaussDB 和 mppdb_decoding 零命中。PostgreSQL 相关命中包括共享协议类型、界面投影名称和历史公开错误码。22 个跨产品测试和夹具迁入 `tests/connectors`，原有 Java 回归入口继续执行。商业 GaussDB 集中式、分布式 CN 和直连 DN 的真实日志采集与自动 DDL 回放沿用待验证状态。

33 份 V1 配置对照保留历史字段、驱动、产品 ID 和配置指纹。样例包含 GaussDB 人工审阅策略与 PostgreSQL 已有外键，并双向读取加密连接注册表。固定核心 JAR 在缺产品 JAR 时不加载对应执行能力，加入后加载 GaussDB 的恢复、DDL 和目标检查，以及 PostgreSQL 目标。PostgreSQL 17.12 的历史槽、Redis 回执、外置日志库和 Ratis 换键均通过实库续传测试。历史 GAUSS 布局从旧版回执续传到序号 2，保留原快照。PostgreSQL 兼容环境和 GaussDB Developer Edition 507.0.T1 均通过该回执测试。openGauss 7.0.0-RC3 通过旧回执与归属名称迁移、回滚、原断点续传和目标 CDC。GaussDB Developer Edition 和 openGauss 测试使用隔离容器，本地磁盘空间不足时改用临时内存盘。商业部署仍需实库补验。 [V1 配置对照](../../../tests/relational-provider-v1.py) · [历史槽与 Redis 回执](../../../tests/postgresql-historical-start.py) · [外置日志库](../../../tests/postgresql-journal-provider.py) · [Ratis 换键](../../../tests/postgres-hash-shards.py) · [GAUSS 历史回执](../../../tests/gauss/legacy-layout-native.py)

Runtime Java 回归 1,070 项，1,039 项通过，31 项按环境条件跳过。另通过具体产品诊断事件的历史读取和脱敏回归。控制台 376 项全部通过，SDD 检查通过。PostgreSQL 相关文本复扫在生产 Java 命中 57 行，在控制台资源命中 28 行，在 runtime 测试命中零行。


## Gauss 系列与 PostgreSQL 零命中验收

通过 JDBC URL 协议契约加载端口、数据库名和探查参数。共享协议模块提供协调节点快照、关系目录检查及时间值绑定，控制面根据能力选择行为。历史错误码、计划文件名、维护提示和目录投影字段由产品档案提供。新增兼容数据库可复用这些契约。 [JDBC URL 协议](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcUrlProtocol.java) · [PostgreSQL V1 声明](../../../connectors/products/relational/postgresql/compatibility/META-INF/rivomesh/jdbc-operations-v1.json)

执行 `rg -i 'gauss|mppdb_decoding|postgres|pgoutput|pg.?jdbc' runtime/src/`，生产 Java、控制台资源和测试全部零命中。产品残留扫描同时确认 GAUSS、GaussDB、openGauss 和 PostgreSQL 的产品目录均无由宿主编译的 Java 文件。 [残留扫描](../../../tests/product-runtime-residue.py)

33 份关系库 V1 配置和 18 份分析库 V1 配置对照通过，包含历史 DDL 策略、外键设置和协调节点配置。固定核心 JAR 有无产品模块两种启动通过。Java 定向回归 179 项通过、1 项按环境条件跳过，控制台 376 项全部通过。PostgreSQL 17.12 的历史槽、Redis 回执和外置日志库通过重启续传。Greenplum 和 Cloudberry 的协调节点快照在 PostgreSQL 实库模型上核对了选表、位点和分区拒绝。 [V1 配置对照](../../../tests/relational-provider-v1.py) · [分析库 V1 夹具](../../../tests/analytical-product-v1.py)

最终制品通过 GaussDB Developer Edition 507.0.T1 的旧回执续传，以及 openGauss 7.0.0-RC3 的旧回执和归属迁移、回滚、原断点续传及后续 CDC。时间值原始字节在完整包和缺产品 JAR 的核心包均验证通过。发行包检查已修正对生产内部类的误判。商业 GaussDB 集中式、分布式 CN 和直连 DN 的原生采集及自动 DDL 回放继续待实库验收。

H2 2.2.224 TCP 实库验收覆盖 CLI 预检、连接角色预检、目录与 SQL、同源 Logo、H2 到 H2 的全量、MySQL 到 H2 的全量与增量、独立 H2 外部日志和 Worker 重启续传。Kafka 通知、物理回执和首次发送意图从宿主编译路径迁入产品 wire 模块。原表名、签名及提交顺序保持兼容，物理回执已通过 PostgreSQL 17.12 和 MySQL 8.4.13 实库日志验证。源码扫描在 `runtime/src/` 中未命中 Kafka，仍有 19 个旧版宿主适配器。 [H2 实库验收](../../../tests/h2-product-native.py)

复核 GBase 8a 省略端口及显式填写 5258 的目标资源标识一致，其他显式端口保持独立。Kafka 的发布观察、通知写入权限和物理回执内容校验迁入 wire 模块，核心通过服务发现调用已围栏的回执操作。核对 21 份 V1 任务指纹和 6 项准入错误码，使用 Kafka 3.9.2 验证通知权限与物理发布回执，并在 PostgreSQL 17.12 和 MySQL 8.4.13 日志库完成回执验收。目前仍有 16 个兼容宿主适配器。H2 2.2.224 验证了 H2 到 PostgreSQL 全量、PostgreSQL 与 MySQL 到 H2 的增量和重启续传。外部 H2 日志保存原指纹、代次和回执。H2 全量实测保留 JSON、TIME 微秒和按 UTC 转换的有时区时间戳。 [H2 实库验收](../../../tests/h2-product-native.py)

### 自选发行包、PG 共享依赖及 Kafka V1 回执

默认包、自选的五产品组合、PostgreSQL 单产品包、只带 PG 控制库客户端的核心和外置驱动的核心均通过构建。MySQL、GaussDB、openGauss、OceanBase、H2 Database 和 PostgreSQL 的模块分别通过 Maven reactor 独立构建。核对 JAR 的 Provider 注册和类清单，两个无产品核心均保留 H2 本地存储，不含 PG 逻辑解码。现有 openGauss 依赖 GaussDB，OceanBase 依赖 MySQL。

PostgreSQL 17.12 实库验证了两个核心从默认包写入的同一控制库续读，包括 UTC 会话、数据库时钟和 advisory lock。外置驱动核心加入独立 PostgreSQL 产品和所需依赖后完成 CLI 预检、快照和增量。停止后换成 PostgreSQL 单产品包，使用同一复制槽恢复，并完成停机期间的 UPDATE 和 DELETE。

Kafka 的 V1 回执观察格式、恢复 CLI 名称、Worker 授权校验和首次发送签名协议已拆出直接绑定。回执、恢复通知和既有授权的自动化回归通过。旧任务控制面仍有 15 个宿主兼容适配器随核心编译。

### Kafka 和 H2 的原生实现外置

H2 本地存储、H2 TCP 连接器、Kafka 传输及 Kafka 物理恢复四个 Maven 模块通过独立构建。标准包和省略两个实现的核心通过构建。JAR 清单确认外置核心不含 H2 JDBC 驱动、本地或 TCP Provider、Kafka 客户端、物理回执 Provider 及 JDBC 通知台账。Kafka 的宿主源码生成入口已撤除。

使用上一版发行包写入 H2 快照、检查点及目标回执。同一个核心 JAR 在缺模块时返回明确错误，挂载独立 Provider 后从确认序号 1 续传到 3，保持原快照和代际。错配备份及校验和异常均被拒绝。H2 TCP 实库通过控制台连接、源端、目标端、外部日志及重启验证。旧嵌入式目标的任务导入限制通过回归。

Kafka 的独立恢复 Provider 缺失和装回均通过校验，旧通知预留和路由目录序列化及哈希逐字节一致。PostgreSQL 17.12 到 Kafka 4.1.2 通过快照、跨表事务、原 LSN、停机重启和 Broker 离线恢复验收。运行时定向回归通过 180 项，Kafka 产品模块通过 2 项。

## Kafka 恢复契约与 JDBC 控制库拆分

`rg -i kafka runtime/src/` 和产品残留检查均为零命中。Kafka 通知计划的 V1 JSON、原生 ID、审批摘要、消息摘要和首次发送历史签名保持兼容。相同精简核心 JAR 装配产品前后摘要一致。无模块时返回缺 Provider 错误，装入产品与依赖后通过 SPI 加载 Kafka 恢复，以及 PostgreSQL 源、目标、日志库和 SQL 工作区。专用通知 writer 的配置校验要求同时安装 Kafka 恢复模块。 [产品残留检查](../../../tests/product-runtime-residue.py) · [Kafka 通知兼容](../../../tests/messaging/KafkaNoticePlanningTest.java)

标准发行包和独立产品构建通过。33 份关系库配置指纹一致，双方均可读取对方保存的连接配置。固定核心的消息兼容检查覆盖 21 份配置、6 个拒绝码、8 份双向可读的加密连接、历史回执、占用声明、能力目录、同源 Logo 与缺插件行为。PostgreSQL 17.12 控制库由旧版写入记录，新版标准包及精简核心外配 JDBC 驱动都读回原记录，并核对 UTC 会话、数据库时钟与旧锁键。 [关系库兼容](../../../tests/relational-provider-v1.py) · [消息兼容](../../../tests/broker-message-provider-v1.py) · [控制库验收](../../../tests/connectors/PostgresControlWireAcceptance.java)

运行时定向回归 216 项通过，1 项按环境条件跳过。PostgreSQL 17.12 到 Kafka 4.1.2 实库覆盖全量、跨 Schema 事务和故障后的原断点续传。Kafka 三 Broker 的通知发送在托管控制面和 Ratis 控制面均通过，覆盖审批、幂等回执、Worker 重启、日志回滚和同名 Topic 替换保护。PostgreSQL 外置日志库通过旧租约围栏、独立订阅游标和控制台预检。旧 Worker 写入的任务由新 Worker 接续，目标回执从序号 1 推进到 2，保留原指纹与日志代次。商业 GaussDB 原生环境留待实库验收。 [WAL 与 Kafka 续传](../../../tests/postgres-source-run.py) · [Kafka 原生通知](../../../tests/kafka-notice-writer-run.py) · [PostgreSQL 外置日志升级](../../../tests/postgresql-journal-provider.py)

## 排除 Kafka、H2 和 PostgreSQL 产品源码的构建验收

从隔离副本排除三个产品目录后，使用 `rivomesh.products.include=none` 和本地存储、消息恢复、控制库驱动的外置参数构建精简核心。制品含独立的消息恢复 V1 兼容协议和时间值编解码，产品 Provider 与其 JDBC/Broker 客户端均可单独装配。使用同一核心 JAR 验证缺失错误和重新发现，前后摘要一致。Kafka 的产品专用 writer 审阅与历史登记仍由恢复模块提供。 [共享协议模块](../../../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java) · [持久时间值](../../../connector-api/src/main/java/io/github/rivomesh/cdc/TemporalValues.java)

将 10 个包含本地存储产品直接引用的 Java 测试移入 `tests/connectors/` 后，仍从原 Maven 测试入口执行。向导显示本地持久卷，由存储 Provider 提供本地日志的监听默认值。标准发行包构建通过，237 项运行时定向测试与 341 项控制台测试全部通过。新旧发行比对 33 份关系库配置指纹一致。PostgreSQL 17.12 控制库通过新标准包和外配 JDBC 驱动的精简核心双轨读回验收。

H2 实库通过 TCP 源端、目标端、控制台、外置日志和重启续传。Kafka 4.1.2 三 Broker 通过通知审批、回执重放、日志回滚和 Worker 重启。PostgreSQL 外置日志旧任务从回执序号 1 续传到 2，另在 PostgreSQL 与 MySQL 目标验证微秒、时区、失败重放、强制终止后原位点续传及无限时间戳拒绝整笔事务。 [H2 实库](../../../tests/h2-product-native.py) · [Kafka 原生通知](../../../tests/kafka-notice-writer-run.py) · [PostgreSQL 外置日志](../../../tests/postgresql-journal-provider.py) · [PostgreSQL 时间戳](../../../tests/postgres-source-run.py)

## 核心、连接器契约与 Kafka V1 实现分离

Runtime 管理任务、日志事务、授权审批和持久消息恢复观察记录。`connector-api` 定义授权范围、Worker 授权、物理回执及通知的通用契约。Kafka 的 V1 授权包、通知编解码和签名由产品 `wire/` 提供，真实 Broker 操作与回执核验分别由 `protocol/` 和 `recovery/` 提供。外置安装升级时将核心和 Kafka 制品一同更新。

物理移除 Kafka 产品目录后，核心构建成功并可启动和读取任务列表。用同一核心 JAR 验证缺失错误和外置 Provider 发现，核心摘要一致。旧版写出的 Worker 授权可以在新版原字节重编码，旧回执可以通过原签名验证。21 份消息配置、6 个拒绝码、8 份加密连接和历史 V1 序列化兼容检查通过，110 项运行时定向测试通过。 [连接器契约](../../../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java) · [V1 验收](../../../tests/broker-message-provider-v1.py)

Kafka 4.1.2 三 Broker 实库在普通托管和 Ratis 两种控制面通过通知审批、原回执复核、日志回滚、Worker 重启续传及同名 Topic 替换保护。 [原生 Kafka 验收](../../../tests/kafka-notice-writer-run.py)

## PE-41 至 PE-44 产品目录与兼容性验收

- **PE-41**。HTTP Receipt、PostgreSQL Text、ClickHouse Atomic 保留独立 Maven 制品、原产品 ID、服务声明和 Logo。三个制品均单独打包，默认应用 JAR 未包含它们的实现类。
- **PE-42**。隔离工作树冻结源码摘要 `bcbf9d04caf1eb46f2d2a1f0733fad3177e3a9ddc771bada929da188099f8fcd` 与核心 JAR SHA-256 `f5aa47b58cd372daf2b6a351e338c5daf7a6512d039a8b8dea4eb73b8d9f5338`。之后只在 `connectors/products/` 新增 18 个文件，公共源码逐文件匹配。消息目标通过 CLI、Chrome、缺模块和缺图诊断、独立 Agent/Worker 续传，接收端回执从 1 到 2。新关系库独立注册源、目标、SQL 工作区和 Journal，CLI 接受声明的配对并拒绝未声明的日志产品，验证了同源 Logo、连接绑定、全量投递和外部日志。前端回归覆盖动态 JDBC 源的 Schema 字段、目标模式和日志选项。 [冻结装配夹具](../../../tests/product-directory-assembly.py) · [关系库角色夹具](../../../tests/product-directory-relational.py)
- **PE-43**。仅选择 OceanBase 与 openGauss 的成品 SHA-256 为 `7faed383604034963160c374970b9dff8593512cf245fa11f919394a770438c0`。确认两者的实现和共享协议类位于 JAR，未装入 MySQL 或 GaussDB 产品 Provider。独立 Maven 反应堆也成功构建这两个产品及其共享模块。
- **PE-44**。本次应用 JAR SHA-256 为 `57fbf5c78b4f92d3076df6429a52ff6a96265faa54557710bcb1f884e4870004`。33 组关系库 V1 配置对照通过，覆盖保存的连接及 MySQL 组复制成员。以旧制品创建 MySQL 和 PostgreSQL 到 H2 的任务，关闭后用新制品接续，同一指纹和代次的目标回执各前进一笔，核对了更新和删除。

Java 定向回归 161 项，其中 158 项通过、3 项跳过。控制台 374 项通过，新增 JDBC 声明回归单独通过。商用 GaussDB 的实库范围维持待验证。

分析库外置装配对照通过 18 组 V1 指纹和 14 个角色，并验证缺少产品 JAR 时的诊断。openGauss 使用临时宿主数据目录完成从旧制品到新制品的原槽续传，快照 ID、回执指纹和代次保持一致，回执序号推进。移除测试复制槽后，采集按预期停止。 [分析库对照](../../../tests/analytical-product-v1.py) · [openGauss 跨版本续传](../../../tests/opengauss-source-native.py)

OceanBase CE 4.3.5.6 在临时宿主数据目录通过原生目标基线验收，覆盖业务锁、内容不匹配时回滚和原基线续传。 [OceanBase 基线夹具](../../../tests/oceanbase-target-layout-native.py)

消息 V1 对照通过 21 组指纹、6 个校验错误码和 8 条保存连接的新旧双向读取。另核对了资源认领、恢复命令、同源 Logo 与缺少模块的诊断。 [消息 V1 对照](../../../tests/broker-message-provider-v1.py)

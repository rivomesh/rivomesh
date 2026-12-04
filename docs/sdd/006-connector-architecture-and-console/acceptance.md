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

## 实测记录

PE-09 的改造前树为 `66a8f73`，`runtime/` 树为 `31de6bb60bed1f8374b7d65cee07686f6d1ac8af`，已部署制品 SHA-256 为 `cdce2718d11809d314fa10bb82dd8a6717484447b56f3b035297a615067246bd`。已记录 9 条已有任务的确认序号和连接绑定。定向 Java 21 回归通过 123 项、跳过 1 项，控制台通过 315 项，原制品通过检查。SDD 检查已有失败为英文兼容档案缺少 `OSCAR`。

基线使用 Chrome 管理员会话检查当前单机开发容器。复现单机暂停文案误用共享范围，以及 SQL Server 目标缺少事务跳过的适用条件说明。

PE-01 在制品 `832281fa770a1277b8096c99071599a73e98985f19669b534d61fee08a47f9f2` 验收通过。Chrome 核对运行中的 MySQL → PostgreSQL 任务禁用重复启动。已停止的 SQL Server 任务仍有日志错误，页面突出修复后恢复，同时禁用启动和停止。单机范围和 SQL Server 跳过说明在中英文均显示。291 项 DOM 测试覆盖 Ratis 范围、待处理和维护状态、账号权限及目标选择。制品另外通过 14 项 Chrome 检查。开发容器更新验证了两个现有任务的断点和连接绑定。 [界面测试](../../../tests/ui/console.test.mjs) · [恢复用例](../../../tests/ui/recovery-cases.mjs) · [Chrome 夹具](../../../tests/ui/browser-smoke.mjs)

PE-02 使用制品 `587bfc40811aba2d94486fb87397500d0b73e36503b94f08e63a75439cb4c53e` 验收通过。292 项 DOM 测试覆盖连接用途筛选、分页、手动填写、向导内新增连接、结构选取、位点预检及审批限制。16 项真实 Chrome 检查验证了向导内保存两种用途的连接、建立含固定修订的停止任务、进入新增目标预检以及下载已保存的 V1 YAML。开发容器更新后，在现有 MySQL 和 PostgreSQL 上用已保存连接执行只读预览，显示两条映射结果和两项权限观察。原两条任务的断点与连接绑定通过更新核对。新增目标沿用现有离线预检和档案约束。 [DOM 测试](../../../tests/ui/console.test.mjs) · [Chrome 夹具](../../../tests/ui/browser-smoke.mjs) · [控制台手册](../../zh-CN/console-and-deployment.md)

PE-03 和 PE-04 在拆分制品 `27e4af67c1da03b7af97b0455adbfea057883db64c205e1c8de7cd6c6ce00ef2` 通过验收。JDK 21 共通过 83 项聚焦测试，覆盖接口、转换计划、日志、PostgreSQL 原生解码与运行时指标。在原 PE-02 制品和拆分制品之间比对位点、完整事务、消息及回执字节一致。旧制品写入的 H2 文件由新制品打开，保留日志代次与独立订阅，去重序号 2 后追加序号 3。H2 额外在位点更新失败时回滚事务行、回执与断点，并验证旧写入者围栏。PostgreSQL 模块提供 WAL 采集、快照、原生值、目标元数据与回执布局，事务写入使用运行时共享的 JDBC 引擎。[协议测试](../../../connector-api/src/test/java/io/github/rivomesh/api/ConnectorProtocolTest.java) · [日志测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/JournalTest.java)

实库 MySQL 8.4.13 → PostgreSQL 17.12 恢复原 GTID、日志代次和两个快照，目标回执续至序号 2。变更物理目标后拒绝恢复。PostgreSQL 17.12 → Kafka 4.1.2 在 Worker 强制退出后沿用原复制槽、时间线、日志代次和三个快照，WAL 从 `0/197d7e0` 至 `0/197d878`，Kafka 分区 offset 从 19 至 24。Broker 重启后继续投递积压。两条链路在拆分前后逐项复验，共 9 项实库检查。 [MySQL 恢复夹具](../../../tests/local-state-restore-native.py) · [PostgreSQL 源夹具](../../../tests/postgres-source-run.py)

PE-05 使用同一制品完成 JVM 与生命周期实测。30 项聚焦 Java 检查覆盖指标、真实子进程、权限以及三节点 Ratis 的当前与历史执行分配。隔离的 JDK 21 控制台重启后维持同一节点身份，历史保留 2 次启动、2 次就绪、1 次退出和 1 次重启。独立 Agent 在单机显示缺测。界面和中英文手册说明缺测、过期和强制终止的记录范围。 [生命周期用例](../../../runtime/src/test/java/io/github/rivomesh/platform/TaskServiceWorkspaceMetricsTest.java) · [运行手册](../../zh-CN/console-and-deployment.md)

PE-06 的 Chrome 工作台夹具通过单机和 Ratis、ADMIN/OPERATOR/VIEWER、中英文及深浅色的 12 种组合。覆盖数据流、连接、节点、能力、获准 SQL 查询、账号、审计、恢复、帮助入口。核对 320px 布局、键盘导航、弹窗焦点归还与减少动画。连接器版本及恢复说明随语言切换。39 项聚焦 DOM 检查和 12 项真实 HTTP 权限检查通过。实际制品 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3` 通过 Chrome 会话保持及退出撤销检查，覆盖浏览器和 Controller 重启。 [工作台夹具](../../../tests/ui/browser-workspace-accessibility.mjs) · [会话夹具](../../../tests/ui/browser-sessions.mjs)

PE-07 将运行应用目录迁移至 `runtime/`。Maven 制品坐标和容器入口保持兼容。JDK 21 构建、制品检查、Docker 源码构建、非 root 容器重启和 Linux 前台命令实测通过。制品解析器通过默认与两种外置 JDBC 档案检查。开发容器使用 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3`，比对原两条任务的断点与连接绑定。隔离 Kubernetes v1.31.0 使用 hostpath CSI，Helm 和原生清单各通过 5 项，包括同 PVC 的制品升级。两种安装方式均复用原卷和快照，租约从 2 推进至 3，PostgreSQL CDC 从原 LSN 继续，无需手动启动。 [制品解析器](../../../build/runtime_artifact.py) · [部署检查](../../../tests/deployment-check.py) · [CSI 升级夹具](../../../tests/kubernetes-csi-runtime.py)

PE-08 在制品 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3` 验证两类高级操作。PostgreSQL 17.12 跨库路由由 Chrome 通过三节点 Ratis 的纯投票节点进入。VIEWER 和 OPERATOR 可以打开任务，管理入口只对 ADMIN 展示。管理员查看签名预检，确认停写后提交。所属节点强制终止并重开后，浏览器从操作历史读取同一个提交回执，数据从原切点写入候选库。单机 Redis Streams 8.0.2 从任务详情新增目标，预检读取原起点 1。H2 提交后强制终止 Controller，重开后 Chrome 读取新增目标和唯一回执，相同请求重放保持一个操作，两条实际 Redis 流继续至序号 3。两个档案使用合成 MySQL GTID 和真实目标服务。其他产品的限制仍以各自兼容矩阵及离线手册为准。 [Chrome 路由与新增夹具](../../../tests/ui/browser-managed-route.mjs) · [跨库实测](../../../tests/postgres-cross-database-route.py) · [Redis 实测](../../../tests/local-redis-target-addition.py)

## 阶段 0 和 1 的验收

- **候选盘点**。只读核对工作簿 233 条、13 类，与控制台评估目录按工作簿序号对照，并汇入服务端逐角色档案。工作簿条目沿用评估状态，另记录 77 个已有能力或规划目录条目。脚本保留来源、名称差异和每个角色的证据。 [盘点脚本](../../../tests/connector-candidate-inventory.py)
- **内置兼容**。用改造前的 JAR 先运行真实 MySQL 8.4.13 → NATS JetStream 2.11.8 任务，再以新核心接手同一个 H2 日志和同一流。对照 V1 指纹、原生流身份、MySQL GTID、日志代次、订阅回执及 `NATS_V1` 进度。旧回执仍可读，确认序号从 1 续至 2。 [存量兼容夹具](../../../tests/message-connector-legacy.py)
- **外部纵向实测**。将独立 Provider 源码复制到仓库外，用公开 API 制品构建 JAR。用同一核心做有无插件启动、CLI 预检和运行、Chrome 创建连接并绑定任务、Logo 同源加载和独立 Worker。接收端持久化后丢失一次确认，Worker 用同一事件 ID 重试，重启后确认序号从 1 续至 2。移除模块后已保存任务保留，控制台和 Worker 报 `MESSAGE_CONNECTOR_NOT_INSTALLED`，装回后沿用序号 2。缺 SDK 报 `MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE`，缺 PNG 时 Chrome 显示通用图标。超出当前档案的仅全量模式在 CLI 预检和 Worker 都明确拒绝。 [外部验收夹具](../../../tests/message-connector-external.py) · [Chrome 夹具](../../../tests/ui/browser-message-provider.mjs) · [作者示例](../../../connectors/examples/http-receipt-provider/README.md)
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
- **PE-12 外部 JDBC 档案**。在仓库外独立构建 `RIVOMESH_PG_TEXT`。同一核心验证 CLI、Chrome 保存连接与固定修订绑定、同源 Logo、可见 Schema 目录、独立 Worker 和重启续传。专有选项 `textStorage` 在 CLI 分别预览 `TEXT` 和 `VARCHAR(50)`，实测目标原生类型为 `text`。旧 H2 日志和 PostgreSQL 回执从序号 1 续至 2，指纹和代次保持一致。改变物理选项报 `JOURNAL_IDENTITY_MISMATCH`，移除模块报 `JDBC_TARGET_PROVIDER_NOT_INSTALLED`，两种情况下原回执均保留。 [外部实测夹具](../../../tests/jdbc-target-provider.py) · [独立模块示例](../../../connectors/examples/postgres-text-provider/README.md)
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
- ClickHouse Atomic 使用同一个冻结 JAR。依次检查未安装模块、缺图的模块及正常模块。使用 Chrome 从向导保存连接、绑定任务并验证同源 PNG，随后用独立 Worker 验证 MySQL 全量与增量，核对目标 UUID 和原生回执。 [ClickHouse 验收夹具](../../../tests/analytical-target-provider.py) · [独立模块与作者示例](../../../connectors/examples/clickhouse-atomic-provider/README.md)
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

Java 21 核心 JAR SHA-256 为 `2fa08fcfc13b60a37eb49511769b37cc6508e4bdd01bac739bfe02dd90c97b92`。首次验收时，CSV 位于 `connectors/examples/csv-file-provider/`。验收在仓库外用公开连接器 API 构建 Provider，JAR SHA-256 为 `25760dc8d5444e58a0a21f4b110430332db25bb7c267021125dc0c3ab6ba73ed`。核心包提供扩展契约，启动时从外部 JAR 发现 CSV 实现。CSV 现已归入正式产品目录。[CSV 模块](../../../connectors/products/csv/README.md)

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

PE-36 将 StarRocks 核心实现迁入 `connectors/products/starrocks/`，继续随运行时默认发行。使用 StarRocks 3.5.8-88ffb18 和 PostgreSQL 17.12 验证双向全量、角色连接测试、目录分页和 SQL 工作区。旧 JAR `4a2be22109bc75f3e5c297cda9aee5c96395733d18c5c35a46e9500493309363` 在写入原生分片后和写入原生发布完成回执后分别模拟日志更新中断。候选 JAR `df731c5b4e4e4412bc2979020db38bb6de35a23d3de6881007bc1fb24ad75379` 复用原 V1 指纹、日志身份、发布代次和快照 ID，在 H2 与 PostgreSQL 日志上均继续发布并保留两行合法的重复数据，旧租约被围栏拒绝。[StarRocks 模块](../../../connectors/products/starrocks/README.md) · [实库验收](../../../tests/starrocks-native.py)

整合复验在 PE-36 的同一候选 JAR `df731c5b4e4e4412bc2979020db38bb6de35a23d3de6881007bc1fb24ad75379` 上也通过 Provider 门禁。该轮以 `7922137c2bbf164b832022550853f94bafe5bdaf` 为冻结树，以 `3ff9e1dc30c3c32c80d8365c9e579b4c0dfe5bb4` 为装配树，运行时与 API 树分别保持 `06f9931f33b83fc7f9773ddf0b0415dac4687f42` 和 `4c73d9b745f642304f25f96c934366be99c83169`。差异仅包含三个模块目录下的 21 个新增文件。外置核心 SHA-256 为 `f4dc043ff62bef8881f6bf84052796f07a3c5f15eb6d49687170c392282bc5d5`。Java 21 运行时回归覆盖 1,081 项，其中 31 项按夹具跳过，失败和错误均为 0。29 个发行配置示例通过。

PE-37 统一了 7 个产品目录名，删除了退役的分析模块构建目录和 PostgreSQL 源码树里的空目录。保留 Maven 坐标、产品 ID 和 V1 YAML 字段。默认包和外置核心均完成干净构建，CSV 在新目录单独构建并通过 6 项测试。

PE-38 在候选 JAR `e607be24b2214c155a60fa77ca974673581c42cac07ba47825537feed5a8136e` 上核对 ClickHouse 和 Doris 的旧 V1 指纹、采集位置、快照行及目标结构，并复验 ClickHouse 原备份操作、丢回执恢复和替换保护。StarRocks 在 H2 与 PostgreSQL 任务日志上继续未完成的发布。PostgreSQL 验证了原逻辑槽、指纹、日志代次和 Redis Streams 回执，MongoDB 验证两种日志上的原任务续传、目录、工作区和任务结构，Redis KV 验证了原快照片段续传。CSV 和 Parquet 的实库文件链路，以及 29 个发行配置示例均通过。[分析库跨制品夹具](../../../tests/analytical-source-continuity.py) · [StarRocks 实库](../../../tests/starrocks-native.py) · [PostgreSQL 历史位点](../../../tests/postgresql-historical-start.py) · [MongoDB 续传](../../../tests/mongodb-target-provider.py)

冻结树 `800af39562df2b00ce3b198debccdbcf4a61dcd9` 与装配树 `ae07d2bc8efe477a995ed61ff7d147d5964a1e90` 仅相差 OpenSearch、Qdrant 和 Apache AGE 的产品模块文件。两树共用 runtime 树 `7d00f6f52b8a27ce36d444017e06e12c622f5865` 和 connector-api 树 `2cfbf5cf80f0398e754e23a98852c31645cae3a6`。外置核心 SHA-256 为 `c16c4bad8f0ec03763ed78be5c6dac2cba4dc2d8ec236029040c790927929718`。同一候选 JAR 通过缺插件和 SPI 不兼容的派发拒绝，以及原日志回执序号从 1 到 3 的恢复。[Provider 门禁](../../../tests/provider-release-gate.py)

运行时全量回归执行 1,081 项，31 项按夹具跳过。首次出现 1 项 Ratis 多节点历史指标故障，预期 HTTP 503，实际得到 HTTP 409。该用例在最终源码上单独复跑通过。最终源码另通过 62 项运行时定向测试和 4 项连接器契约测试。

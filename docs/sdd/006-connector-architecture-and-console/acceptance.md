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

本批范围为单机 Doris 4.1.3、ClickHouse Atomic 25.8.33.6 和 PostgreSQL 17.12 日志。文档与 KV、其他历史起点、ClickHouse Keeper 及生产多节点滚动装配仍按后续批次验证。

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

## 实测记录

基线使用 Chrome 管理员会话检查当前单机开发容器。复现单机暂停文案误用共享范围，以及 SQL Server 目标缺少事务跳过的适用条件说明。

PE-01 在制品 `832281fa770a1277b8096c99071599a73e98985f19669b534d61fee08a47f9f2` 验收通过。Chrome 核对运行中的 MySQL → PostgreSQL 任务禁用重复启动。已停止的 SQL Server 任务仍有日志错误，页面突出修复后恢复，同时禁用启动和停止。单机范围和 SQL Server 跳过说明在中英文均显示。291 项 DOM 测试覆盖 Ratis 范围、待处理和维护状态、账号权限及目标选择。制品另外通过 14 项 Chrome 检查。开发容器更新验证了两个现有任务的断点和连接绑定。 [界面测试](../../../tests/ui/console.test.mjs) · [恢复用例](../../../tests/ui/recovery-cases.mjs) · [Chrome 夹具](../../../tests/ui/browser-smoke.mjs)

PE-02 使用制品 `587bfc40811aba2d94486fb87397500d0b73e36503b94f08e63a75439cb4c53e` 验收通过。292 项 DOM 测试覆盖连接用途筛选、分页、手动填写、向导内新增连接、结构选取、位点预检及审批限制。16 项真实 Chrome 检查验证了向导内保存两种用途的连接、建立含固定修订的停止任务、进入新增目标预检以及下载已保存的 V1 YAML。开发容器更新后，在现有 MySQL 和 PostgreSQL 上用已保存连接执行只读预览，显示两条映射结果和两项权限观察。原两条任务的断点与连接绑定通过更新核对。新增目标沿用现有离线预检和档案约束。 [DOM 测试](../../../tests/ui/console.test.mjs) · [Chrome 夹具](../../../tests/ui/browser-smoke.mjs) · [控制台手册](../../zh-CN/console-and-deployment.md)

PE-03 和 PE-04 在拆分制品 `27e4af67c1da03b7af97b0455adbfea057883db64c205e1c8de7cd6c6ce00ef2` 通过验收。JDK 21 共通过 83 项聚焦测试，覆盖接口、转换计划、日志、PostgreSQL 原生解码与运行时指标。在原 PE-02 制品和拆分制品之间比对位点、完整事务、消息及回执字节一致。旧制品写入的 H2 文件由新制品打开，保留日志代次与独立订阅，去重序号 2 后追加序号 3。H2 额外在位点更新失败时回滚事务行、回执与断点，并验证旧写入者围栏。PostgreSQL 模块提供 WAL 采集、快照、原生值、目标元数据与回执布局，事务写入使用运行时共享的 JDBC 引擎。[协议测试](../../../connector-api/src/test/java/io/github/rivomesh/api/ConnectorProtocolTest.java) · [日志测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/JournalTest.java)

实库 MySQL 8.4.13 → PostgreSQL 17.12 恢复原 GTID、日志代次和两个快照，目标回执续至序号 2。变更物理目标后拒绝恢复。PostgreSQL 17.12 → Kafka 4.1.2 在 Worker 强制退出后沿用原复制槽、时间线、日志代次和三个快照，WAL 从 `0/197d7e0` 至 `0/197d878`，Kafka 分区 offset 从 19 至 24。Broker 重启后继续投递积压。两条链路在拆分前后逐项复验，共 9 项实库检查。 [MySQL 恢复夹具](../../../tests/local-state-restore-native.py) · [PostgreSQL 源夹具](../../../tests/postgres-source-run.py)

PE-05 使用同一制品完成 JVM 与生命周期实测。30 项聚焦 Java 检查覆盖指标、真实子进程、权限以及三节点 Ratis 的当前与历史执行分配。隔离的 JDK 21 控制台重启后维持同一节点身份，历史保留 2 次启动、2 次就绪、1 次退出和 1 次重启。独立 Agent 在单机显示缺测。界面和中英文手册说明缺测、过期和强制终止的记录范围。 [生命周期用例](../../../runtime/src/test/java/io/github/rivomesh/platform/TaskServiceWorkspaceMetricsTest.java) · [运行手册](../../zh-CN/console-and-deployment.md)

PE-06 的 Chrome 工作台夹具通过单机和 Ratis、ADMIN/OPERATOR/VIEWER、中英文及深浅色的 12 种组合。覆盖数据流、连接、节点、能力、获准 SQL 查询、账号、审计、恢复、帮助入口。核对 320px 布局、键盘导航、弹窗焦点归还与减少动画。连接器版本及恢复说明随语言切换。39 项聚焦 DOM 检查和 12 项真实 HTTP 权限检查通过。实际制品 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3` 通过 Chrome 会话保持及退出撤销检查，覆盖浏览器和 Controller 重启。 [工作台夹具](../../../tests/ui/browser-workspace-accessibility.mjs) · [会话夹具](../../../tests/ui/browser-sessions.mjs)

PE-07 将运行应用目录迁移至 `runtime/`。Maven 制品坐标和容器入口保持兼容。JDK 21 构建、制品检查、Docker 源码构建、非 root 容器重启和 Linux 前台命令实测通过。制品解析器通过默认与两种外置 JDBC 档案检查。开发容器使用 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3`，比对原两条任务的断点与连接绑定。隔离 Kubernetes v1.31.0 使用 hostpath CSI，Helm 和原生清单各通过 5 项，包括同 PVC 的制品升级。两种安装方式均复用原卷和快照，租约从 2 推进至 3，PostgreSQL CDC 从原 LSN 继续，无需手动启动。 [制品解析器](../../../build/runtime_artifact.py) · [部署检查](../../../tests/deployment-check.py) · [CSI 升级夹具](../../../tests/kubernetes-csi-runtime.py)

PE-08 在制品 `9f61e02fb3c5d8966be09d546cb646d07a733dcb35506f004a9b542c9c6168f3` 验证两类高级操作。PostgreSQL 17.12 跨库路由由 Chrome 通过三节点 Ratis 的纯投票节点进入。VIEWER 和 OPERATOR 可以打开任务，管理入口只对 ADMIN 展示。管理员查看签名预检，确认停写后提交。所属节点强制终止并重开后，浏览器从操作历史读取同一个提交回执，数据从原切点写入候选库。单机 Redis Streams 8.0.2 从任务详情新增目标，预检读取原起点 1。H2 提交后强制终止 Controller，重开后 Chrome 读取新增目标和唯一回执，相同请求重放保持一个操作，两条实际 Redis 流继续至序号 3。两个档案使用合成 MySQL GTID 和真实目标服务。其他产品的限制仍以各自兼容矩阵及离线手册为准。 [Chrome 路由与新增夹具](../../../tests/ui/browser-managed-route.mjs) · [跨库实测](../../../tests/postgres-cross-database-route.py) · [Redis 实测](../../../tests/local-redis-target-addition.py)

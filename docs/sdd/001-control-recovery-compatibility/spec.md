# Rivomesh SDD需求基线与未完成事项

RM-SDD-001 · v0.68 · 2026-11-22 · 限定档案已验收

48 项需求已按各自限定范围验收。实际部署的产品版本和故障场景见验收矩阵。

[基线和决策](plan.md) · [任务](tasks.md) · [验收矩阵](acceptance.md) · [English](spec.en.md)

## 多节点统一控制

| ID | 优先级/状态 | 需求 | 尚缺内容 |
|---|---|---|---|
| CP-01 | P0 / DONE | 统一节点注册与状态 | 共享节点目录已通过PostgreSQL/MySQL双节点、kill/重开及控制库中断验收；任务权威/远端命令仍属CP-02/03。 |
| CP-02 | P0 / DONE | 全局任务、配置与操作权威状态 | PostgreSQL 与 MySQL 双控制库实测跨入口任务修订一致、全局任务 ID 唯一、两个独立源及配置隔离，和单机原任务强杀续传。 |
| CP-03 | P0 / DONE | 跨节点持久命令路由 | PostgreSQL 与 MySQL 各通过七项实库验收，包括跨入口启停、原请求去重、离线 202、撤权拒绝及跨 Agent 代次的未知结果。既有实库档案覆盖目标重试和校验修复。 |
| CP-04 | P0 / DONE | 故障接管、隔离与资源调度 | 已验收节点故障隔离、原目录恢复、按资格调度和排空接管。MySQL 与 PostgreSQL 源的 AUTO 任务按 Java 21、实际组件、外部 MySQL 或 PostgreSQL 日志的可达性与容量选 Agent。两个管理入口保存一个归属。独立 MySQL 日志断网保留控制租约和两个目标位点，复联后自动追平。没有预冻结的 Agent 突发失联标记 UNKNOWN，原目录返回后先执行待办 STOP，再授权启动原断点。已冻结的同库 PostgreSQL 档案可经审批迁移，保留归档、双目标原快照及原生围栏。独立控制库和日志库的正向写入转移由 LG-05 跟踪。 |
| CP-05 | P0 / DONE | 共享权限、审计和密钥引用 | PostgreSQL 和 MySQL 控制库实测跨入口撤权、按请求/任务/Agent/计划追踪及真实浏览器脱敏。执行 Agent 启用任务凭据授权后，Worker 仅得到所需且授权的引用。 |
| CP-06 | P1 / DONE | 全局日志、指标与诊断界面 | 实测双入口按节点、任务、目标诊断和分页、Agent 重启及限流。PostgreSQL 与 MySQL 8.4 直写提供已验证提交延迟，其余不可测时间明确显示未知。 |
| CP-07 | P0 / DONE | 控制面HA及控制/数据面解耦 | 协议4分离档案已通过PG/MySQL控制库、管理全停/命令恢复、控制库中断、原Worker持续及非root验收；默认组合模式仍耦合，自动接管和其他存储/适配器档案另行追踪。 |

## 登录状态保持

| ID | 优先级/状态 | 需求 | 尚缺内容 |
|---|---|---|---|
| SE-01 | P0 / DONE | 刷新后恢复登录态 | 已完成单控制器刷新/新页面恢复；跨控制器连续性仍属SE-04。 |
| SE-02 | P0 / DONE | 会话期限、退出和撤销 | 已完成期限、退出、目录修订撤销及可配置记住浏览器；当前内存存储重启失效。 |
| SE-03 | P0 / DONE | 安全会话传输和CSRF防护 | 已完成受保护Cookie、Origin/CSRF及TLS代理实测；生产TLS由代理终止。 |
| SE-04 | P0 / DONE | 跨控制节点的会话连续性 | 已通过PostgreSQL/MySQL共享会话双节点、HTTPS、撤销、kill/重开及存储中断恢复验收；全局任务控制仍属CP-02/03。 |
| SE-05 | P1 / DONE | CLI/API兼容及身份冲突规则 | 已完成Bearer兼容、不回退/身份冲突规则、权限重验、退出竞态及自身轮换。 |

## 人工恢复、跳过与补数据

| ID | 优先级/状态 | 需求 | 尚缺内容 |
|---|---|---|---|
| RC-01 | P0 / DONE | 按采集阶段区分故障 | MySQL 源与首批 SQL 目标的阶段诊断已验收。源范围排除由 RC-04 跟踪。 |
| RC-02 | P0 / DONE | 失败事务检查与原始证据留存 | 已验收MySQL8.4、固定原Agent/LOCAL日志、PG/MySQL控制库的ADMIN完整事务审阅及持久证据：位置/历史列/镜像、授权分页、重启及日志GC后可读。自动证据目录管理、其他档案、跨Agent迁移与执行语义另行追踪。 |
| RC-03 | P0 / DONE | 目标应用阶段按完整事务跳过 | 协议7首批限定档案已验收：Java8、MySQL8.4双库源、原Agent/LOCAL日志、PostgreSQL业务目标、PG/MySQL控制库；完整跨库事务跳过、原生提交后源ACK失败、Agent强杀重开与跨入口确认均通过。其他目标/完整矩阵由RC-10/LG-01继续追踪。 |
| RC-04 | P0 / DONE | 采集/解码阶段的受控缺口恢复 | MySQL 8.4 单笔完整 binlog 行事务档案通过。已支持受影响目标确认、原始证据留存、显式批准排除、持久缺口与原位续传。无主键、其他协议和无法重验的范围需恢复原日志或审阅重建方案。 |
| RC-05 | P0 / DONE | 不确定提交与断点核对 | 协议6原Agent/LOCAL日志、PG/MySQL控制库限定档案已验收：全任务暂停、新证据、原生围栏、管理员跨入口确认、ACK/回执原子提交及幂等重试，保持原暂停。跳过、补偿和其他完整矩阵另行追踪。 |
| RC-06 | P0 / DONE | 失败事务前镜像补偿 | 首批 SQL 档案通过。管理员跨入口审阅表范围及增删数量，按原事务前镜像恢复目标，随后显式恢复并重放。真实 CDC 验证 PostgreSQL 补偿，MySQL 通过原生合同。其他目标由 RC-10 追踪。 |
| RC-07 | P0 / DONE | 界面手工补数据与修正 | 首批 SQL 档案通过。逐行录入和 JSON 导入支持管理员审阅前后值、精确行定位、原子批次和原事务恢复。PostgreSQL 通过真实 CDC，MySQL 通过原生检查。其他目标由 RC-10 跟踪。 |
| RC-08 | P0 / DONE | 一致性缺口台账与真实水位 | 首批SQL档案已验收：持久缺口、审阅计划、跨入口审批/取消、全表重扫、原子凭据及安全覆盖/连续应用水位。核验不改写SKIP、不推进原应用前缀、不自动恢复；其他目标协议由RC-10/LG-03/LG-04继续追踪。 |
| RC-09 | P0 / DONE | 补偿作业的跨节点持久化和恢复 | 首批 SQL 档案通过跨节点计划、审批、取消与原请求恢复。真实提交边界测试以 PostgreSQL 17 为恢复目标。 |
| RC-10 | P1 / DONE | 多目标恢复语义和回收保护 | 已验收适配器能力与前序回执。Kafka 物理 UUID 通知通过双管理入口、三 Broker 发送和提交中断恢复。ClickHouse、Doris、Hive 和七款非 Kafka 消息目标通过精确原生前序回执及旧批次拒绝。RabbitMQ 使用新任务可选的回执流，业务 ACK 后可核对。H2、PostgreSQL 和 MySQL 日志通过重启后证据保留与回收检查，真实 MySQL 源与外部 PostgreSQL 日志通过配额背压。更广的产品与集群组合由 LG-03、LG-04、LG-05 跟踪。 |

## 源数据库兼容

| ID | 优先级/状态 | 需求 | 尚缺内容 |
|---|---|---|---|
| SO-01 | P0 / DONE | 多源协议与能力配置 | V3 管理界面已按能力提供 MySQL、PostgreSQL、Oracle 源类型、映射和版本表单。按各自身份和坐标预检，明确拒绝其他源类型的专用配置。 |
| SO-02 | P1 / DONE | MySQL 5.7 完整支持档案 | 5.7.44 Java 8 V3 单机、GTID 主从、MGR 和未采集 binlog 缺失已实测。 |
| SO-03 | P1 / DONE | MySQL 8.0 当前V3能力补验 | MySQL 8.0.46 的当前 V3 单机、GTID 主从、单主组复制以及跨节点补偿和修正已验收。Java 21 其余组合由 JV-02 跟踪。 |
| SO-04 | P1 / DONE | MySQL 8.2 新增兼容与验收 | MySQL 8.2.0 的 Java 8 V3 单机、GTID 主从与单主组复制档案已验收。Java 21 其余组合由 JV-02 跟踪。 |
| SO-05 | P1 / DONE | MySQL 8.4 扩展兼容与回归 | MySQL 8.4.13 的 V3 三种拓扑、GTID/ROW/FULL 及拒绝档案已验收。其他目标组合由对应矩阵跟踪。 |
| SO-06 | P1 / DONE | PostgreSQL 源适配器 | Temurin 21 下已验收 PostgreSQL 17.12 和 18.7。两个版本均验证原生 pgoutput、切主时使用原同步逻辑槽、所需 WAL 丢失时拒绝推进及原断点重启。18.7 验证存储型生成列、拒绝旧时间线与原逻辑槽丢失。17.12 在当前已实现目标产品的文档适用范围内通过精确类型、无主键增量、全量及重启验证。历史 DDL 执行和新增商业或分布式档案由 LG-08、LG-01、LG-03 和 LG-04 跟踪。 |
| SO-07 | P1 / DONE | Oracle 源适配器 | 按本机实测与文档模型范围验收。Oracle Free 单 PDB 到 18 种已实现目标通过全量、归档增量和原 SCN 续传。双线程归档模型与单实例双入口实测通过。受控应用写入将 BasicFiles、SecureFiles、OSON 完整前后镜像记入同事务的 RAW 日志，并经 Worker 重启按原断点投递。实际 RAC、Data Guard 的角色切换和直接 LOB/OSON 采集另行验收。 [验收记录](../../verification/README.md#oracle-local-source-acceptance-and-managed-full-images) |

## Java运行时兼容

| ID | 优先级/状态 | 需求 | 尚缺内容 |
|---|---|---|---|
| JV-01 | P0 / DONE | Temurin 21 首版运行基线 | 现行候选使用 Java 21 字节码。已实测两个 Controller、Agent、Worker 及 MySQL 双目标同步。后续连接器与部署组合由 JV-02 至 JV-04 跟踪。 |
| JV-02 | P1 / DONE | Java 21 源、目标及恢复组合 | 固定 Temurin 21 的批准源档案已验收。MySQL 5.7.44、8.0.46、8.2.0、8.4.13 验证单机、异步 GTID 切主和三节点单主组复制。PostgreSQL 17.12/18.7 和 Oracle 26ai Free 单 PDB 验证全量、增量、原断点重启和内容。最新发布包实测 OceanBase MySQL 租户及 GBase 8c PG 模式的 MySQL 增量、JSON、无主键、目标/Worker 重启与独立 SQL 修复。中英文矩阵登记目标驱动、消息 SDK、TLS、数据类型、拓扑和恢复。其他版本和集群由各产品事项跟踪。 |
| JV-03 | P1 / DONE | 驱动隔离、依赖与安全协议兼容 | Temurin 21 限定档案已验收。五个外置驱动通过服务加载、类来源、URL 匹配和基础字节码核对。缺类、不可访问构造器、依赖断链和 Java 版本不兼容会返回稳定诊断。当前发行候选实测 MySQL 外置 JDBC TLS 1.3、PostgreSQL pgoutput TLS 与证书检查，以及金仓外置 JDBC 认证、精度和原回执续传。达梦和 Pulsar 的既有实库档案补充产品证据。未验厂商 TLS 与生产集群拓扑按产品档案追踪。 |
| JV-04 | P1 / DONE | Java 21 部署及滚动替换 | Temurin 21 已通过手动 Linux 启动、非 root Docker 实库、Helm 和原生 Kubernetes 部署。同一构建通过发布证据门禁，滚动替换和原目录续传也有实库记录。 |

## 完整文档

| ID | 优先级/状态 | 需求 | 尚缺内容 |
|---|---|---|---|
| DO-01 | P0 / DONE | 双语SDD基线与范围可追踪 | 48 项需求、任务和验收用稳定 ID 对齐。证据档案、双语验收文本与进度计数由门禁核对。 |
| DO-02 | P1 / DONE | 四类部署与多节点运维文档 | 四种单机与集群部署路径、存储、会话、节点维护和备份升级已形成双语操作说明。跨节点卷和自动接管按对应实机需求继续验收。 |
| DO-03 | P1 / DONE | 恢复场景和FAQ完整手册 | 中英文故障手册覆盖切主、日志丢失、SQL/确认错误、节点、存储、会话、人工恢复与交接，按已有产品档案给出操作和边界。 |
| DO-04 | P1 / DONE | 配置/API/兼容性与升级文档 | 配置、API、权限、坐标、一致性、升级和实际跨 JDK 档案已整理为中英文索引。各未验收组合继续由对应兼容事项跟踪。 |
| DO-05 | P1 / DONE | 文档和证据发布门禁 | 门禁核对候选包 SHA、25 份示例、双语文档和真实 Chrome、独立 Agent 原生恢复、两类实机 Kubernetes 证据。不同候选包的清单已验证会被拒绝。 |

## 历史范围合并保留

| ID | 优先级/状态 | 需求 | 尚缺内容 |
|---|---|---|---|
| LG-01 | P1 / DONE | 国产事务库兼容矩阵 | 本机档案和文档模型已验收。openGauss A/B/C/PG、达梦、金仓、GBase 8c、OceanBase MySQL 模式及 GaussDB 开发版保留限定实库证据。新增 GBase 8s V8.8 SQLI 的 MySQL 8.4 全量、增量、原存储重启和原事务回滚重试。商业 GaussDB CN/DN 及真实 GSI 仍需实机，OceanBase Oracle 模式和 GBase 8a 仅有 SQL 模型。 |
| LG-02 | P1 / DONE | 非空接管、约束恢复、切换回切 | 限定档案已验收。冻结 MySQL 的同一非空 PostgreSQL 单表完成差异审阅、原切点接管、恢复已审批的 BIGINT UNIQUE、业务切换及首次提交写入前回切，并复用原快照继续 CDC。另一个同切点档案验证了二进制排序、NO PAD 的 VARCHAR UNIQUE(email)，保留原普通索引并继续 CDC。更广产品及写后逆向迁移分别跟踪。 |
| LG-03 | P1 / DONE | ClickHouse/Doris/Hive生产档案 | 已验收三个固定版本的原生首版档案。逐项核对查询可见结果和去重、原卷重启、非空旧备份拒绝、原生多成员故障恢复及精确 COMMIT 回执缺失保护。原生集群运行于同一物理宿主机。更广的生产拓扑、独立宿主机容量和内部加密组合仍需按部署验收。 [验收记录](../../verification/README.md#lg-03-native-analytical-profiles) |
| LG-04 | P1 / DONE | 全部消息目标的集群与恢复协议 | 按用户选定的本机多容器集群验收通过。Kafka、Pulsar、RabbitMQ、RocketMQ、ActiveMQ Classic、Artemis、Redis Streams 和 NATS JetStream 均有原生选主或主备提升、确认中断、回执、资源丢失、消费确认和缺口跳过档案。RabbitMQ 三节点回执流修复后从原位自动续传，仍拒绝缺失或同名替换回执；Classic 原生复验保留清空及旧备份拒绝。跨物理主机、独立存储、其他 TLS 配置和持续容量按实际站点验收。 [验收记录](../../verification/README.md#lg-04-local-message-cluster-acceptance) |
| LG-05 | P0 / DONE | 可选存储和跨节点数据可达性 | 可选存储档案已验收。本地日志保留原目录和持久卷。独立 PostgreSQL 控制库和日志库可经审批完成排空交接。实测日志停驻后控制事务回滚，候选重启并沿用同一审批；Worker 准入时再次回滚控制事务，候选按原源位点、快照及 MySQL 和 PostgreSQL 双目标回执续传。默认独立日志支持核验和暂存。同库冻结及离线接管保留原生围栏。其他产品的写入隔离在对应产品档案评估。 |
| LG-06 | P1 / DONE | 真实K8s/CSI与节点故障验收 | 双节点 ARM64 实测通过 Helm 和原生 YAML 的镜像升级、RWO CSI 原卷迁移及自动续传。另实测物理 Worker 故障恢复、Secret 轮换、外部日志接管及旧 Worker 写入隔离。 |
| LG-07 | P1 / DONE | 海量对象、大事务和硬件性能标准 | Temurin 21 限定资源档案已验收。含 12 轮硬件实测、256 库、超过 8 MiB 的单笔事务、独立日志限额下的慢目标背压和强杀追平。硬件手册记录测量口径及实际资源。 |
| LG-08 | P1 / DONE | 历史DDL、类型、索引与状态迁移 | 已验收。保留 MySQL 原 binlog、PostgreSQL 原关系和 WAL、Oracle 原归档及版本化结构。实库验证支持范围内的 DDL 审批、原快照续传、完整回滚、同切点状态恢复和损坏拒绝。Gauss 业务唯一索引降级及身份键保护通过已记录的原生与模拟档案。商用分布式实机归 LG-01。其他 DDL 保持暂停，按产品文档处理。 |
| LG-09 | P1 / DONE | 报告目录、保留清理与真实浏览器验收 | 双入口历史报告/回执、审批、键盘分页、归档和恢复已实测。限定档案回收经停止、保留期、摘要和报告锁检查后只移除已安全归档的重复行文件。 |
| LG-10 | P2 / DONE | 外部身份、不可变审计与Apache准备 | 已按用户选定的本机范围验收。当前候选草稿在实际 APISIX、Keycloak 和 Chrome 中通过双 Controller 登录、授权、撤销和主动退出。PostgreSQL 与外置 MySQL JDBC 的共享控制库均通过。回环 MinIO 验证完整审计、版本锁和离线验签。发行打包保留依赖原声明，草稿由分发门禁拒绝。正式发布仍独立审核源码权属、包级声明及依赖分发条件。 |

## 现状证据索引

| ID | 本地证据/实现位置（不代表本项完成） |
|---|---|
| CP-01 | [TaskService.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/TaskService.java) / [TaskWorker.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/TaskWorker.java) |
| CP-02 | P0 / DONE | 全局任务、配置与操作权威状态 | PostgreSQL 与 MySQL 双控制库实测跨入口任务修订一致、全局任务 ID 唯一、两个独立源及配置隔离，和单机原任务强杀续传。 |
| CP-03 | P0 / DONE | 跨节点持久命令路由 | PostgreSQL 与 MySQL 各通过七项实库验收，包括跨入口启停、原请求去重、离线 202、撤权拒绝及跨 Agent 代次的未知结果。既有实库档案覆盖目标重试和校验修复。 |
| CP-04 | [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) / [TaskService.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/TaskService.java) |
| CP-05 | P0 / DONE | 共享权限、审计和密钥引用 | PostgreSQL 和 MySQL 控制库实测跨入口撤权、按请求/任务/Agent/计划追踪及真实浏览器脱敏。执行 Agent 启用任务凭据授权后，Worker 仅得到所需且授权的引用。 |
| CP-06 | P1 / DONE | 全局日志、指标与诊断界面 | 实测双入口按节点、任务、目标诊断和分页、Agent 重启及限流。PostgreSQL 与 MySQL 8.4 直写提供已验证提交延迟，其余不可测时间明确显示未知。 |
| CP-07 | [README.md](../../../docs/verification/README.md) / [OwnerRuntime.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/OwnerRuntime.java) |
| SE-01 | [app.js](../../../sync-app/src/main/resources/console/app.js) |
| SE-02 | [app.js](../../../sync-app/src/main/resources/console/app.js) / [account-management.md](../../../docs/zh-CN/account-management.md) |
| SE-03 | [app.js](../../../sync-app/src/main/resources/console/app.js) / [ConsoleServer.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/ConsoleServer.java) |
| SE-04 | [README.md](../../../docs/verification/README.md) / [browser-sessions.md](../../../docs/zh-CN/browser-sessions.md) |
| SE-05 | [app.js](../../../sync-app/src/main/resources/console/app.js) / [AccessControl.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/AccessControl.java) |
| RC-01 | [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) / [FanoutDispatcher.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/FanoutDispatcher.java) |
| RC-02 | [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) / [managed-validation.md](../../../docs/zh-CN/managed-validation.md) |
| RC-03 | [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) / [JdbcSink.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcSink.java) |
| RC-04 | [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) / [reconciliation-workflow.md](../../../docs/zh-CN/reconciliation-workflow.md) |
| RC-05 | [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) / [FanoutDispatcher.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/FanoutDispatcher.java) / [README.md](../../../docs/verification/README.md) |
| RC-06 | [transaction-compensation.md](../../../docs/zh-CN/transaction-compensation.md) / [TransactionCompensation.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/TransactionCompensation.java) |
| RC-07 | [manual-correction.md](../../../docs/zh-CN/manual-correction.md) / [CorrectionBatch.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/CorrectionBatch.java) |
| RC-08 | [gap-verification.md](../../../docs/zh-CN/gap-verification.md) / [README.md](../../../docs/verification/README.md) |
| RC-09 | [TaskService.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/TaskService.java) / [README.md](../../../docs/verification/README.md) |
| RC-10 | [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) / [messaging-v3.md](../../../docs/zh-CN/messaging-v3.md) |
| SO-01 | [AdapterCatalog.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) / [SourceAdapter.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java) |
| SO-02 | [validation.md](../../../docs/validation.md) / [matrix.sh](../../../tests/matrix.sh) |
| SO-03 | P1 / DONE | MySQL 8.0 当前V3能力补验 | MySQL 8.0.46 的当前 V3 单机、GTID 主从、单主组复制以及跨节点补偿和修正已验收。Java 21 其余组合由 JV-02 跟踪。 |
| SO-04 | P1 / DONE | MySQL 8.2 新增兼容与验收 | MySQL 8.2.0 的 Java 8 V3 单机、GTID 主从与单主组复制档案已验收。Java 21 其余组合由 JV-02 跟踪。 |
| SO-05 | P1 / DONE | MySQL 8.4 扩展兼容与回归 | MySQL 8.4.13 的 V3 三种拓扑、GTID/ROW/FULL 及拒绝档案已验收。其他目标组合由对应矩阵跟踪。 |
| SO-06 | [AdapterCatalog.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) / [SourceAdapter.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java) PostgreSQL 17.12 到 GBase 8c PG/UTF8 模式已验证双 schema、精确类型、无主键记录和原 WAL 槽续传。 PostgreSQL 17.12 到 Kafka 4.1.2 已验证跨 schema 事务、原 WAL 槽续传和单 Broker 停机恢复。 PostgreSQL 17.12 到三节点 JetStream 通过原 WAL 槽续传、流主节点强杀选主及无多数派恢复。 |
| SO-07 | [AdapterCatalog.java](../../../sync-app/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java) Oracle 到 OceanBase CE 4.3.5.6 MySQL 模式已验证精确 NUMBER、DATE、文本及 RAW 主键、无主键记录和原 SCN 续传。 Oracle 到 openGauss 7.0.0-RC3 A 模式已通过精确类型、文本和 RAW 主键变更、无主键记录及原 SCN 续传。 Oracle 到 Kafka 4.1.2 和 Redis Streams 的同任务实库验收核对了 SCN、XID、精确 RAW 镜像及重启前的原消息位置。 Oracle 到 GBase 8c B19 PG/UTF8 通过精确类型、主键变更、无主键记录和原 SCN 恢复。 Oracle 到单节点 JetStream 2.11.8 已验证 SCN、XID、精确 RAW 镜像及 Broker 原卷和 Worker 重启后的原流序号。 Oracle Free 26ai 实库通过两个物理列求和后乘整数的虚拟 NUMBER 场景，覆盖有主键及无主键表、负数、SQL NULL 和原快照重启。 |
| JV-01 | [performance.md](../../../docs/zh-CN/performance.md) / [baseline.json](../../../docs/verification/baseline.json) |
| JV-02 | [performance.md](../../../docs/zh-CN/performance.md) |
| JV-03 | [verify-artifact.py](../../../tests/verify-artifact.py) / [performance.md](../../../docs/zh-CN/performance.md) |
| JV-04 | [performance.md](../../../docs/zh-CN/performance.md) / [values.yaml](../../../deploy/helm/rivomesh/values.yaml) |
| DO-01 | [requirements-and-decisions.md](../../../docs/zh-CN/requirements-and-decisions.md) / [implementation-status.md](../../../docs/zh-CN/implementation-status.md) |
| DO-02 | [rivomesh](../../../deploy/helm/rivomesh) / [kubernetes](../../../deploy/kubernetes) / [console-and-deployment.md](../../../docs/zh-CN/console-and-deployment.md) |
| DO-03 | [managed-repair.md](../../../docs/zh-CN/managed-repair.md) / [recovery.md](../../../docs/recovery.md) |
| DO-04 | [pipeline-v3.md](../../../docs/zh-CN/pipeline-v3.md) / [validation.md](../../../docs/en/validation.md) |
| DO-05 | [release-evidence-gate.py](../../../tests/release-evidence-gate.py) / [README.md](../../../docs/verification/README.md) |
| LG-01 | [implementation-status.md](../../../docs/zh-CN/implementation-status.md) / [gaussdb-index-policy.md](../../../docs/zh-CN/gaussdb-index-policy.md) OceanBase MySQL 租户也已通过 Oracle 全量、归档增量和原 SCN 续传，包含默认小写存表名的档案。 openGauss A 模式的 Oracle 源全量、归档增量及强制重启保留了原快照。 GBase 8c V6 S1.3.0B19 PG/UTF8 已验收 PostgreSQL 源全量、增量和原快照恢复。 GBase 8c B19 PG/UTF8 也已验收 Oracle 全量、归档增量及原快照续传。 |
| LG-02 | [platform-design.md](../../../docs/zh-CN/platform-design.md) / [gaussdb-index-policy.md](../../../docs/zh-CN/gaussdb-index-policy.md) |
| LG-03 | [clickhouse-v3.md](../../../docs/zh-CN/clickhouse-v3.md) / [doris-v3.md](../../../docs/zh-CN/doris-v3.md) / [hive-v3.md](../../../docs/zh-CN/hive-v3.md) ClickHouse 25.8.33.6 同机实测 Keeper 客户端、Raft 和副本部件传输 TLS，九个端点通过独立探针。Doris 4.1.3 通过 APISIX HTTPS 写入、证书拒绝和原快照重启。三款分析库的两档容量各完成三轮。 |
| LG-04 | [消息目标档案](../../zh-CN/messaging-v3.md) · [验收记录](../../verification/README.md#lg-04-local-message-cluster-acceptance) |
| LG-05 | [pipeline-v3.md](../../../docs/zh-CN/pipeline-v3.md) / [JdbcJournal.java](../../../sync-app/src/main/java/io/github/rivomesh/cdc/JdbcJournal.java) |
| LG-06 | [rivomesh](../../../deploy/helm/rivomesh) / [kubernetes](../../../deploy/kubernetes) |
| LG-07 | [performance.md](../../../docs/zh-CN/performance.md) / [benchmark.py](../../../tests/benchmark.py) |
| LG-08 | [pipeline-v3.md](../../../docs/zh-CN/pipeline-v3.md) / [rename-migration.md](../../../docs/zh-CN/rename-migration.md) PostgreSQL 原始 TRUNCATE 消息的表 OID、清表选项和事务 LSN 已持久化并通过控制台展示。实库验证证据损坏时原源断点和双目标回执维持，停机 LOCAL 日志备份恢复后可核对同一证据。 PostgreSQL 17.12 和 18.7 管理界面可审阅并审批保留的单表 TRUNCATE，按原 WAL 重放，两订阅独立提交。实库 API 校验 Viewer 拒绝、审批幂等、显式恢复及写入失败整笔回滚。 Oracle Free 26ai 实测旧 DML 在可空列新增后用当前字典解码返回状态 2。变更前写入归档的字典和 DDL 跟踪可重复解码两种表结构。 |
| LG-09 | [README.md](../../../docs/verification/README.md) / [managed-validation.md](../../../docs/zh-CN/managed-validation.md) |
| LG-10 | [account-management.md](../../../docs/zh-CN/account-management.md) / [security-audit.md](../../../docs/zh-CN/security-audit.md) 含管理端 PostgreSQL DDL 审批的外置厂商驱动包通过 25 份配置、五个驱动排除及 145 个上游材料的核验。 刷新后的外置厂商驱动包通过 25 个配置样例、五个驱动排除及 145 个上游组件材料核验。两个 NOTICE 与依赖文件冲突，需使用审阅后的发行包文档。 |

# SDD任务清单

RM-SDD-001 · 2026-11-17

48 项需求已按各自限定档案验收。候选包和验收边界见[验证基线](../../verification/README.md)。

## 多节点统一控制

- [x] T-CP-01 · 统一节点注册与状态 · P0 · 依赖：无
  交付：部署两个节点后，任一管理入口均显示相同节点ID、角色、版本/JDK/架构、容量、心跳时间和任务归属；失联显示过期/未知，不能伪装成健康。
  验收：AC-CP-01
- [x] T-CP-02 · 全局任务、配置与操作权威状态 · P0 · 依赖：CP-01
  交付：同一集群中从A创建/修改任务后B读到同一全局修订；全局taskId唯一，独立任务与源配置仍隔离；单机模式保留可运行配置。
  验收：AC-CP-02
- [x] T-CP-03 · 跨节点持久命令路由 · P0 · 依赖：CP-02
  交付：任一入口可控制B的任务：创建、检查、启停、暂停/恢复、重试、校验/修复；命令含全局请求ID/修订/owner代次，重复投递只生效一次，202仅表示接受，返回已执行/拒绝/未知结果。
  验收：AC-CP-03
- [x] T-CP-04 · 故障接管、隔离与资源调度 · P0 · 依赖：CP-03, JV-01, LG-05
  交付：节点断电/网络分区/旧节点恢复时同一任务无双写；未确认停机可标记未知并隔离；按JDK、连接器、存储可达性和配额调度；排空迁移保留断点。
  验收：AC-CP-04
  - [x] 同库归属切换、目标隔离和候选 Worker 按原断点向双目标续传。
  - [x] 交接面板显示核验受阻原因，并支持授权变化后的重新审批。
  - [x] 已审批的同库排空交接在受理 Controller 退出后自动续办，候选核对双目标回执并保持停止。
  - [x] 原 Agent 强制终止后，双入口显示失联和未知状态，原盘重启先完成离线 STOP，显式续传隔离旧代次。
  - [x] 同库控制路径非对称分区时旧 Worker 停止，原进程重连先办 STOP，显式启动后双目标续传并隔离旧代次。
  - [x] 实库在途事务经断网隔离和 STOP 后续传。MySQL 原回执不动，PostgreSQL 补交，两个目标原生日志各写入一次。
  - [x] 双 SQL 目标都经过已提交、ACK 中断及原 Agent 原位续传验证。两轮各 15 项实库检查。
  - [x] 原 Agent 失联时，双入口只读核对历史切点、报告/回执及缺少的持久禁写与完全归档。
  - [x] 同库结案回执档案实测持久禁写，原 Agent 强杀及原盘返场后拒绝普通启动。显式解冻保留原归属和停止状态。
  - [x] 已冻结的同库结案回执档案完成离线归属提交、两路目标围栏、原快照续传及旧目录返场验收。
  - [x] 外部 PostgreSQL 日志的限定 AUTO 档案先核验 JDK、组件和日志连通。无可达节点保持无归属，连通后两入口只提交一次，并可执行原生全量及增量。
  - [x] PostgreSQL 17.12 源通过同一 AUTO 档案。不可达时零创建，启动前零复制槽，启动后双 SQL 目标完成全量及同槽增量。
  - [x] 已验独立 MySQL 日志选址和断网恢复，两种源在无预冻结的原 Agent 突发失联后保留归属，原目录返回续传。同库排空迁移保留原断点。跨库正向写入接管由 LG-05 跟踪。
- [x] T-CP-05 · 共享权限、审计和密钥引用 · P0 · 依赖：CP-02
  交付：从A撤销权限后B拒绝新命令；同一远端操作可按请求ID/任务/节点/计划追踪；界面不返回密钥，节点仅获得授权任务必需的密钥引用。
  验收：AC-CP-05
- [x] T-CP-06 · 全局日志、指标与诊断界面 · P1 · 依赖：CP-01, CP-03, CP-05
  交付：界面按节点/任务/目标过滤状态、延迟、积压、日志和错误；注明采集时间及失联范围；远端日志分页/限流且不泄露业务值或凭据。
  验收：AC-CP-06
- [x] T-CP-07 · 控制面HA及控制/数据面解耦 · P0 · 依赖：CP-03, CP-05, SE-04
  交付：管理实例故障后其他入口可继续查询/控制；接收但未完成的命令可恢复；按明确策略已有Worker可继续安全同步；仅部署多个replica或共享目录不能算通过。
  验收：AC-CP-07
## 登录状态保持

- [x] T-SE-01 · 刷新后恢复登录态 · P0 · 依赖：无
  交付：登录后刷新、重新打开同一站点页面可恢复未过期会话和原权限，不需再次输入令牌；过期则回到登录页且不误发操作。
  验收：AC-SE-01
- [x] T-SE-02 · 会话期限、退出和撤销 · P0 · 依赖：SE-01
  交付：可配置空闲/绝对有效期；退出、账号停用、令牌轮换或权限撤销按策略失效；多标签页一致；浏览器关闭后的持久记住登录为单独可配置策略。
  验收：AC-SE-02
- [x] T-SE-03 · 安全会话传输和CSRF防护 · P0 · 依赖：SE-01
  交付：浏览器端不保存可读的长期认证令牌；会话标识采用受保护cookie/等效方案，生产HTTPS及HttpOnly/SameSite策略可验证；cookie鉴权写操作具备CSRF/Origin检查；会话不进URL或日志。
  验收：AC-SE-03
- [x] T-SE-04 · 跨控制节点的会话连续性 · P0 · 依赖：SE-02, SE-03, CP-01
  交付：登录A后请求落到B仍合法；重启/切换控制实例按有效期恢复；集群撤销即时按规定传播，不以粘性会话掩盖状态缺失。
  验收：AC-SE-04
- [x] T-SE-05 · CLI/API兼容及身份冲突规则 · P1 · 依赖：SE-03, CP-05
  交付：既有CLI/API令牌可继续使用；cookie与Authorization身份冲突有明确拒绝/优先规则；会话恢复重验权限，晚到响应不能复活退出会话，双语提示一致。
  验收：AC-SE-05
## 人工恢复、跳过与补数据

实施契约：[失败事务恢复](design-failed-transactions.md)。只读检查不是执行凭证；原生凭据、缺口与格式升级完成前不开放跳过。

- [x] T-RC-01 · 按采集阶段区分故障 · P0 · 依赖：无
  交付：分别展示源连接/读取、解码、DDL/规范化、目标应用、确认及日志存储错误；UI给出该阶段可用的重试、补偿、事务跳过或缺口恢复路径，不能把所有binlog故障当目标SQL错误。
  验收：AC-RC-01
- [x] T-RC-02 · 失败事务检查与原始证据留存 · P0 · 依赖：RC-01, CP-05
  交付：显示源身份、完整事务ID、事件范围、表/目标、原始及规范化摘要、前后镜像可用性和当前断点；原始值仅授权角色可读并分页限额；执行前保留可恢复证据。
  验收：AC-RC-02
- [x] T-RC-03 · 目标应用阶段按完整事务跳过 · P0 · 依赖：RC-02, RC-05, RC-08
  交付：对已知边界的下一失败事务，管理员选择目标、原因并审阅后跳过；同一源事务跨表事件不可拆半；目标原生SKIP凭据与安全进度同本地事务，崩溃重放不重复/误跳其他事务。
  验收：AC-RC-03
  已验收：[RC-03限定档案](../../verification/README.md)，其他产品与完整矩阵继续追踪。
- [x] T-RC-04 · 采集/解码阶段的受控缺口恢复 · P0 · 依赖：RC-01, RC-02, RC-08, SO-01
  交付：单独设计已验证事务/源范围的隔离与排除计划，列出所有受影响订阅并保留原日志；边界或内容无法证明时拒绝执行，提供恢复日志、切换合格源或新基线方案；不能伪造普通应用成功。
  验收：AC-RC-04
- [x] T-RC-05 · 不确定提交与断点核对 · P0 · 依赖：RC-02
  交付：若目标已提交但ACK未落盘，先验证事务内容并恢复确认，禁止再次补偿/伪记为未应用跳过；来源、世代、epoch、错误版本、配置、原事务摘要或断点不符必须拒绝。
  验收：AC-RC-05
  已验收：协议6管理员跨入口确认、原生提交核对、全任务暂停/围栏、ACK/回执、重试，限定档案见[证据](../../verification/README.md)。事务跳过、补偿及缺口台账继续由其他需求追踪。
- [x] T-RC-06 · 失败事务前镜像补偿 · P0 · 依赖：RC-02, RC-05
  交付：重建首个受影响身份的事务前状态，正确处理同键多次变更、主键移动、插入后删除、无主键重复行/ROW_ID、JSON与生成值；只修补审阅范围；数据与补偿凭据原子提交，原事务和GTID不改写。
  验收：AC-RC-06
- [x] T-RC-07 · 界面手工补数据与修正 · P0 · 依赖：RC-02, RC-05, RC-06
  交付：界面提供类型化新增/修改/删除和导入预览；校验精度、NULL、键和内部行身份，禁止无主键误批量修改；计划显示前后值、范围和行数，目标漂移拒绝；不自动修改源库，不绕过外键/触发器保护。
  验收：AC-RC-07
- [x] T-RC-08 · 一致性缺口台账与真实水位 · P0 · 依赖：RC-02
  交付：记录每次跳过的事务/范围、目标、原因、操作者、摘要和原事件位置；界面/API区分已应用、安全覆盖及有缺口继续运行；对账/补偿证据才可验证关闭缺口，接受丢失不能伪装成数据一致。
  验收：AC-RC-08
  已验收首批SQL档案：核验、跨入口命令、取消及真实水位，详见[设计](design-gap-verification.md)和[验证基线](../../verification/README.md)。其他目标协议继续由RC-10跟踪。
- [x] T-RC-09 · 补偿作业的跨节点持久化和恢复 · P0 · 依赖：CP-03, RC-03, RC-06, RC-07
  交付：远端目标的计划、批准、取消、凭据和原始数据位置可追踪；控制/执行节点强杀后以同一请求恢复；已提交不重复、未提交回滚；跳过后不自动宣称业务接管完成。
  验收：AC-RC-09
- [x] T-RC-10 · 多目标恢复语义和回收保护 · P1 · 依赖：RC-08, LG-03, LG-04
  交付：为每个目标声明跳过/补偿能力；SQL用本地事务，分析/消息目标用可验证回执/缺口通知；其他目标不被隐式跳过；未修复缺口与待审原事件不被静默GC，配额满时背压告警。
  验收：AC-RC-10
  - [x] 已验收独立 Kafka 写入身份的原生有效权限预检。
  - [x] 有界目录内核验生效及可回退配置的当前物理 Topic，并应用 Agent 当前凭据授权。
  - [x] 持久记录受阻条件审批，双入口复核精确范围、授权及审计锚，Topic 与消费位点保持原值。
  - [x] 真实 Kafka 首个新 COMMIT 保存签名 Topic 回执、Agent 成员租约和日志 UTC；实测 PostgreSQL、MySQL、H2 日志。
  - [x] 双入口在真实 TLS/SCRAM Kafka 查询同一签名回执，替换 Topic UUID 时由管理界面提示缺证。
  - [x] 真实 MySQL 到双 Kafka 已验首发 UNKNOWN、单订阅失败隔离、目标恢复、Agent 重启和原 Worker 撤租。
  - [x] 双入口独立报告按审批的物理 UUID 发送这一前置条件。三 Broker 验证同名控制 Topic 重建和旧配置拒绝，原位点与两路 ACK 保持。
  - [x] Kafka 4.1.2 独立夹具完成 v13 事务和读回。替换同名 Topic 时，已退役 UUID 的原生请求返回 UNKNOWN_TOPIC_ID，替换位点保持零。
  - [x] 应用包内独立 UUID 事务发送组件通过三 Broker Kafka 4.1.2。提交响应丢失时找回原回执，同名重建拒绝重放，并保全源事务和两路 ACK。
  - [x] 新建绑定物理 Topic 的任务经双入口审批后实发一条 RF3 Kafka 缺口通知，精确查询回执并拒绝旧标识、越权和同名重建。
  - [x] 三节点 Kafka 已验收提交响应丢失读回与提交前中断。在 Broker 确认原事务中止后只重试一次，原两路 ACK 保持。
  - [x] 通过三种分析目标及全部消息目标的原生回执档案。RabbitMQ 可选回执流在业务 ACK 后可核对。H2、PostgreSQL、MySQL 日志通过重启及回收保护，真实源加外部日志通过配额背压。
## 源数据库兼容

- [x] T-SO-01 · 多源协议与能力配置 · P0 · 依赖：无
  交付：每任务显式source.type、逻辑源身份、命名空间和版本配置；MySQL GTID、PG LSN、Oracle SCN不能互相比较；向导/预检按实际能力启用，未支持配置明确拒绝。
  验收：AC-SO-01
- [x] T-SO-02 · MySQL 5.7 完整支持档案 · P1 · 依赖：SO-01
  交付：固定补丁、驱动、日志配置后验证全量转增量、JSON/无主键/生成列能力、重启/切主/日志缺失、所支持DDL和恢复；不支持项预检拒绝并形成独立证据。
  验收：AC-SO-02
- [x] T-SO-03 · MySQL 8.0 当前V3能力补验 · P1 · 依赖：SO-01
  交付：对本次发布包补验多库多目标、类型/生成列、事务、主备/MGR、失败恢复与人工操作；按拓扑和小版本注明范围。
  验收：AC-SO-03
- [x] T-SO-04 · MySQL 8.2 新增兼容与验收 · P1 · 依赖：SO-01
  交付：提供可复现8.2夹具/真实环境、版本探测、连接认证、状态命令、binlog事件和首个完整同步/恢复矩阵；不能只增加版本字符串或通过JDBC连接。
  验收：AC-SO-04
- [x] T-SO-05 · MySQL 8.4 扩展兼容与回归 · P1 · 依赖：SO-01
  交付：在当前发布包复验已支持档案，列明未标记/带标记GTID、匿名事务、行镜像、压缩/部分JSON等能力支持或拒绝，不把版本名称等同所有特性完成。
  验收：AC-SO-05
- [x] T-SO-06 · PostgreSQL 源适配器 · P1 · 依赖：SO-01
  交付：完成一致性快照与LSN衔接、逻辑复制槽/发布、事务顺序/重复去重、Replica Identity前镜像、类型/DDL及故障恢复；槽/WAL丢失和切主按确切版本验证；GUI/CLI/文档可用。
  验收：AC-SO-06
  - [x] PostgreSQL 分别投递 ActiveMQ Classic 和 Pulsar，核对持久化消息、双 schema 事务、原逻辑槽重启及 Broker 停机时 SQL 继续投递。
  - [x] PostgreSQL 到三节点 JetStream 的双 schema 全量、原 LSN、原槽续传、选主与失去多数派后的追平。
  - [x] PostgreSQL 到 Kafka 4.1.2 的双 schema 全量、跨 schema WAL 事务、原槽续传和 Broker 停机追平。
  - [x] PostgreSQL 到 GBase 8c PG/UTF8 模式的双 schema 全量、增量及原 WAL 槽恢复。
  - [x] PostgreSQL 到 OceanBase CE 4.3.5.6 MySQL 租户的全量、增量及原 WAL 槽恢复。
  - [x] PostgreSQL 到达梦的 JSON 文本、原生 BLOB、增量及原槽恢复。
  - [x] PostgreSQL 到金仓 PG 模式的实库全量、增量及原槽恢复。
  - [x] PostgreSQL 到 Hive 4.0.1 的实库全量、增量及原槽恢复。
  - [x] PostgreSQL 到 Doris 的全量、增量和原槽恢复。
  - [x] PostgreSQL 到 ClickHouse、Redis Streams 与 PostgreSQL 并发全量、增量与原槽重启。
  - [x] PostgreSQL 二级索引到 openGauss 的普通索引、业务 UNIQUE 降级和初始状态恢复。
  - [x] PostgreSQL 17.12 在文档限定档案内完成全部已实现目标产品的实库验证，包含 Artemis 和 RocketMQ。
  - [x] PostgreSQL 18.7 切主后沿用原同步槽和生成列快照，拒绝旧主和原槽丢失。17.12 和 18.7 均验证所需 WAL 被回收时保留原持久 LSN。
  - [x] PostgreSQL 17.12 扩展 NUMERIC 标度双目标同步，保留 65 位精度和无主键重数，NaN 使整笔停在原断点。
  - [x] REAL 和 DOUBLE PRECISION 双目标复制、无主键重复、原快照恢复和非有限值整笔拒绝通过。
  - [x] PostgreSQL 17.12 同一 WAL 切点对账 PostgreSQL 和 MySQL。保留双目标回执、已完成报告、原槽和快照，强杀重启后继续。
- [x] T-SO-07 · Oracle 源适配器 · P1 · 依赖：SO-01
  交付：确定并记录LogMiner/XStream等路线、版本/权限/驱动分发条件；实现SCN一致性快照、提交/回滚、redo/归档、DBID/incarnation识别、断点与重复恢复，逐项验证LOB、字符集、PDB/RAC等范围。
  验收：AC-SO-07
  - [x] Oracle Free 26ai 实库验证双物理整数列相乘、负数和 SQL NULL、无主键重复行、归档前后镜像及原快照重启。 [证据](../../verification/README.md#oracle-products-of-two-integer-columns)
  - [x] Oracle Free 26ai 实库通过两个物理列求和后乘整数的虚拟 NUMBER 场景，覆盖有主键及无主键表、负数、SQL NULL 和原快照重启。
  - [x] Oracle 实例中止后在原监听自动续传，保留原 DBID、PDB incarnation 和目标快照。
  - [x] Oracle 单 PDB 归档 CDC 覆盖已实现的八类消息目标。Pulsar 和 Artemis 分别实测强制重启后原生位点、RAW 和原 SCN 保留。
  - [x] Oracle 到 RocketMQ 5.5.0 在 Broker 和 Worker 重启后保留原 SCN、XID、精确 RAW、队列和 CommitLog 偏移。
  - [x] Oracle 到 ActiveMQ Classic KahaDB 在重启后保留原 SCN、XID、RAW、JMS ID、消息字节及快照。
  - [x] Oracle 到文件型 JetStream 的 SCN、XID 和 RAW 镜像已实测。Broker 与 Worker 重启后保留原快照和消息序号。
  - [x] Oracle 到 GBase 8c PG/UTF8 的精确 NUMBER、DATE、RAW、无主键重数和原 SCN 恢复。
  - [x] Oracle 到 OceanBase CE 4.3.5.6 MySQL 模式的精确类型、主键变更、无主键重数及原 SCN 续传。
  - [x] Oracle 到 openGauss 7.0.0-RC3 A 模式的二进制文本主键、RAW、精确 NUMBER、DATE 和原 SCN 续传。
  - [x] Oracle 到 Hive 4.0.1 内置目录的全量、归档增量、原 SCN 和原生回执恢复。
  - [x] Oracle 到 Doris 4.1.3 精确类型、主键变更、无主键重数和原 SCN 恢复。
  - [x] Oracle 到达梦原生模式 0 的 DATE、精确 NUMBER、文本与 RAW 主键变更及原 SCN 续传。
  - [x] Oracle 到金仓 PG 模式的原生 DATE、RAW 主键及原 SCN 续传。
  - [x] Oracle 到 MySQL 的原生 DATE、RAW、文本主键和原 SCN 恢复。
  - [x] Oracle RAW 和无主键数据到 ClickHouse 的实库续传。
  - [x] Oracle RAW 到 PostgreSQL 和 Redis Streams 的全量、归档增量及原 SCN 重启。
  - [x] Oracle 到 Kafka 4.1.2 和 Redis Streams 的同源实库回归，核对 SCN、XID、RAW 镜像及原消息位置。
  - [x] 有界整数虚拟列的乘法与双物理列加减法，实库验证 Flashback、归档重放和原快照重启。
  - [x] BasicFiles 与 SecureFiles 的 BLOB/CLOB 实库证据、受限账号分型预检和独立迁移说明。
  - [x] 嵌套保存点和回滚在实库归档中已核对。两路 PostgreSQL 订阅在进程强杀后沿用原快照和 SCN，提交行与同 SCN 的 Flashback 一致。
  - [x] 原生二进制 JSON 的受限预检、LogMiner 无镜像证据和 JDBC Flashback 诊断通过。
  - [x] AL32UTF8 和 AL16UTF16 实库诊断已核对 40 个变更及 60 个镜像。声明不超过 4000 字节的 CHAR、NCHAR 和 NVARCHAR2 已通过两路 PostgreSQL 重启验收，保留原 SCN 和填充空格。
  - [x] 双 redo 线程归档模型及 Oracle Free 双 JDBC 入口切换通过，保留原 SCN 与快照。[验收记录](../../verification/README.md#oracle-archive-thread-coverage-and-jdbc-route-failover)
  - [x] 受控写入档案验证 BasicFiles、SecureFiles 和 OSON 完整镜像，涵盖局部写入、回滚及原 SCN 续传。[验收记录](../../verification/README.md#oracle-local-source-acceptance-and-managed-full-images)
  - 站点验收单列真实 RAC、Data Guard 角色切换和直接 LOB/OSON 采集。
  - [x] 定点小数虚拟列的加、减、乘和组合表达式通过原生全量、归档前后镜像、无主键重数和重启续传验收。[验收记录](../../verification/README.md#oracle-exact-decimal-virtual-columns)
## Java运行时兼容

- [x] T-JV-01 · Temurin 21 首版运行基线 · P0 · 依赖：无
  交付：同一 Temurin 21 候选包的 Controller、Agent 和 Worker 须实际运行并完成全量与增量。记录 JVM 版本、架构、包 SHA、主类版本和依赖检查。
  验收：AC-JV-01
- [x] T-JV-02 · Java 21 源、目标及恢复组合 · P1 · 依赖：JV-01, SO-02, SO-03, SO-04, SO-05, SO-06, SO-07
  交付：各批准源档案在 Java 21 核对全量、增量、重启和数据内容。分产品登记目标驱动、消息 SDK、TLS、JSON、无主键、集群与修复场景。
  验收：AC-JV-02
  - [x] Temurin 21 实库覆盖四个 MySQL 版本的单机、异步 GTID 切主及单主组复制。四个组复制档案在快照中途停主后重新选主，两个 SQL 目标追平。
  - [x] 已验收 Temurin 21 源档案、逐产品驱动与恢复矩阵，以及 OceanBase 和 GBase 8c 全量、增量、重启与 SQL 修复。
- [x] T-JV-03 · 驱动隔离、依赖与安全协议兼容 · P1 · 依赖：JV-01
  交付：验证服务加载、反射/模块限制、认证/TLS/证书、连接重建、精度和厂商驱动最低JDK；不可兼容组合在预检和矩阵明确拒绝，不能只靠编译通过。
  验收：AC-JV-03
- [x] T-JV-04 · Java 21 部署及滚动替换 · P1 · 依赖：CP-04, JV-02, JV-03, LG-08
  交付：核验 Java 21 的 Linux、Docker 和 Kubernetes 部署路径。滚动更换应保留管理入口、原有命令和已验证的同步断点，说明备份恢复与回退边界。
  验收：AC-JV-04
## 完整文档

- [x] T-DO-01 · 双语SDD基线与范围可追踪 · P0 · 依赖：无
  交付：每项需求有稳定ID、现状、未完成点、依赖、优先级、验收和任务；中英文ID一致；规格变化有记录，旧验收不可冒充新范围通过。
  验收：AC-DO-01
- [x] T-DO-02 · 四类部署与多节点运维文档 · P1 · 依赖：CP-07, SE-04, JV-04, LG-05, LG-06
  交付：提供单机及多节点四类可运行示例，说明控制/日志/会话/报告存储、Secret/TLS、节点注册排空、备份恢复升级和无独立存储边界；K8s实机另有证据。
  验收：AC-DO-02
- [x] T-DO-03 · 恢复场景和FAQ完整手册 · P1 · 依赖：RC-09, RC-10, SE-05
  交付：逐场景描述现象、原因、界面/API操作、执行前后断点、缺口、幂等/撤销边界；覆盖源切主、日志丢失、SQL错误、确认丢失、节点/存储故障、会话撤销和人工恢复。
  验收：AC-DO-03
- [x] T-DO-04 · 配置/API/兼容性与升级文档 · P1 · 依赖：SO-01, JV-02, CP-03
  交付：配置字段、权限、状态码、请求/命令/计划版本、Source坐标、目标一致性及源×目标×JDK矩阵都有对应样例和实测状态；增加或改字段同时更新双语文档。
  验收：AC-DO-04
- [x] T-DO-05 · 文档和证据发布门禁 · P1 · 依赖：DO-01, DO-02, DO-03, DO-04, LG-09
  交付：链接/配置示例/API/中英文覆盖检查通过；每个完成项关联候选包SHA及真实环境证据；DOM不代替视觉，静态YAML不代替实机，构建通过不代替适配器验收。
  验收：AC-DO-05
## 历史范围合并保留

- [x] T-LG-01 · 国产事务库兼容矩阵 · P1 · 依赖：JV-01
  交付：按产品/版本/模式/分布键/索引/驱动/JDK记录完整同步恢复及补偿/跳过能力；商业分布式实机单独验收，不能以PG协议连通替代。
  验收：AC-LG-01
  - [x] GBase 8s 社区镜像和外置 JDBC 通过实库事务和原存储重启。GBase 8a 分布键、OceanBase Oracle SQL 模型通过。[验收记录](../../verification/README.md#local-vendor-images-and-sql-models)
  - [x] GBase 8s V8.8 原生 SQLI 适配使用 Java 21 和外置 JDBC。已验证 MySQL 8.4 自动建表、业务 UNIQUE 降级、无主键重数、目标及 Worker 重启、SQL 错误回滚和原事务重试。 [验收记录](../../verification/README.md#lg-01-local-domestic-database-acceptance)
  - [x] GaussDB 开发版新增两个真实 JDBC 连接验证业务行和回执原子提交、回滚、重复主键保护和重开读回。分布模型验证普通邮箱索引与原复合身份在提交和回滚后保持正确。[验收记录](../../verification/README.md#gaussdb-native-receipt-atomicity-and-distribution-model-updates)
  - [x] 华为 GaussDB 开发版 507.0.T1 B 模式通过 12 项原生检查。自动建 schema 后识别本地 UB-tree，目标重启和双 TCP 入口断开均沿原断点续传。建模业务 GSI 实际创建普通索引，两类身份 GSI 在业务 DDL 前被拒绝。
  - [x] 依据华为文档验证分布键、业务邮箱索引和独立分布查找路径。PostgreSQL 17.12 模型保留复合主键，普通索引访问两个分区，独立分布查找访问一个。
  - [x] openGauss B 模式通过原生数据精度和索引列顺序验收，Worker 重启保留原槽和快照，目标新增 UNIQUE 时独立暂停。
  - [x] openGauss C 模式通过 PostgreSQL 原 WAL 槽恢复，保留全量快照和索引。
  - [x] openGauss PG 模式通过 PostgreSQL 索引策略、空字符串和原 WAL 槽续传。
  - [x] GBase 8c B19 PG/UTF8 通过 Oracle 的 Flashback、归档增量与原快照续传。
  - [x] GBase 8c V6 S1.3.0B19 已通过 PostgreSQL 源精确类型、主键变更、无主键重数和原快照恢复。
  - [x] OceanBase MySQL 模式通过 Oracle 源全量、归档增量和默认小写物理表名下的原快照续传。
  - [x] openGauss A 模式通过 Oracle 源全量、归档增量及强制重启后的原快照续传。
  - [x] openGauss 7.0.0-RC3 A 模式验证普通索引转换、业务/回执主键和目标重启后的原断点续传。
  - [x] 中英文矩阵记录已验收模式的索引、分布约束、原事务重试及受控跳过和补偿范围。

  部署前实机验收仍需覆盖商用 GaussDB 多 CN/DN 与真实 GSI、GBase 8s 厂商主备、OceanBase Oracle 模式的写入器和原生租户、GBase 8a 的 MPP 批次和回执写入。

- [x] T-LG-02 · 非空接管、约束恢复、切换回切 · P1 · 依赖：RC-09, SO-01
  交付：实现非空目标差异计划/校验、UNIQUE等约束重建、最终源屏障、业务写入交接及回切条件；双写/双向复制单独定义，不隐含承诺无冲突。
  验收：AC-LG-02
- [x] T-LG-03 · ClickHouse/Doris/Hive生产档案 · P1 · 依赖：JV-01
  交付：各产品按真实可见水位、去重/批次回执验证重启、旧备份、集群故障和缺口；不能承诺普通SQL跨表事务语义。
  验收：AC-LG-03
  - [x] ClickHouse 25.8.33.6、Doris 4.1.3 和 Hive 4.0.1 均实测删除精确的原生 COMMIT 回执后拒绝回执审阅与写入器重开，业务可见行、原事务摘要、故障订阅与健康订阅的确认位置均保留。
  - [x] ClickHouse 25.8.33.6 同机实测 Keeper 客户端、Raft 和副本部件传输 TLS，九个端点通过独立探针。Doris 4.1.3 通过 APISIX HTTPS 写入、证书拒绝和原快照重启。三款分析库的两档容量各完成三轮。
  - [x] 同机完成 18 轮分析库重复实测，核对逐行内容及原生回执。容量手册记录中位数和范围。
  - [x] Hive 4.0.1 实测双 Thrift Metastore TLS，强杀首个节点后在原目录和回执上续传，Worker 重启保留原快照。
  - [x] HiveServer2 强杀后在原 TLS 地址更换进程。PostgreSQL 订阅在故障期间继续，Hive 使用原 Metastore、仓库和回执追平，Worker 重启后保留四批凭据。
  - [x] ClickHouse、Doris 和 Hive 在同一台宿主机分别完成 128 和 512 行的容量样本，两档均逐行回读比对并核对增量回执。
  - [x] Hive QJM 已实测活动 NameNode 强杀和单 JournalNode 不可用，原仓库块和回执保留，旧主以备用身份返回。
  - [x] Hive 外置目录的同步物理备库提升已实测，原 HiveServer2、Metastore、表身份和回执继续使用。
  - [x] Hive 4.0.1 的首个 Metastore 强杀后，原 HiveServer2 和 PostgreSQL 目录保持运行，原表和回执不变，Worker 续传。
  - [x] ClickHouse 三数据副本与三节点 Keeper 通过两种多数派丢失和稳定入口故障切换，保持表 UUID 及原回执。
  - [x] 三 FE 原生选主及写入 BE 故障验证稳定 SQL/Stream Load 入口切换，保留此前回执并自动补投。
  - [x] 单个 Doris FE 强杀后在原元数据卷和入口更换容器，同一 Worker 保留回执并自动追平。
  - [x] Doris 三个 BE 副本通过多数派确认、少数派保留回执、按错误代次恢复和原 tablet 副本追平。
  - [x] ClickHouse 强杀后由替代进程使用原卷及原 HTTP 入口接管，核对同一 UUID 和已有回执，续传积压 WAL。
  - [x] Hive 4.0.1 外置 PostgreSQL Metastore 与旧仓库备份实测。目标恢复至较早的非空数据后拒绝续写，较新的日志回执保持原值。
  - [x] 最新候选包通过 ClickHouse 25.8.33.6 和 Doris 4.1.3 的原卷重启与旧非空备份拒绝复验。
  - [x] Hive 外置目录和双 DataNode HDFS 实测。丢失一个 DataNode 后原块可读，Worker 续传保留原回执，原卷返回后逐块确认两份副本。
  - [x] ClickHouse Keeper HTTPS 验证私有 CA、主机名及 TLS 握手中断后的同 Worker 续传。
  - [x] HiveServer2 二进制 TLS 实测证书校验和原回执续传，覆盖 Hive、Worker 重启。
- [x] T-LG-04 · 全部消息目标的集群与恢复协议 · P1 · 依赖：JV-01
  交付：每个目标验证确认丢失、Broker选主、持久回执、资源丢失、消费者去重/积压以及新跳过缺口协议，明确至少一次及消费完成边界。
  验收：AC-LG-04
  - [x] RabbitMQ 4.1.4 对 400 行原生积压完成 1 和 2 vCPU 恢复测试，同时核对事务字节、消费重投和 ACK。 [证据](../../verification/README.md#rabbitmq-recovery-under-cpu-quotas)
  - [x] Pulsar 4.0.14 实测 ZooKeeper 节点和客户端双向 TLS、BookKeeper 账本 TLS，拒绝未获授权或明文写入。容器强杀、重新选主和原积压也通过。 [证据](../../verification/README.md#pulsar-authenticated-internal-links)
  - [x] Pulsar 安全集群实测原生回执、同名同绑定空 Topic 拒绝、ZooKeeper 选主后续传，以及消费积压按 ID 去重。 [证据](../../verification/README.md#pulsar-original-topic-and-native-receipt-verification)
  - [x] PostgreSQL 同投 Pulsar 和 SQL 的实库档案中，删除原 Topic 后保持 Pulsar 原 ACK 和故障代次。Worker 重启后 SQL 沿原逻辑槽继续，原 Pulsar Topic 保持缺失。 [证据](../../verification/README.md#pulsar-original-topic-and-native-receipt-verification)
  - [x] Artemis 2.57.0 在接管后的备节点上拒绝丢失的已初始化队列，保留原回执并保持队列缺失。 [证据](../../verification/README.md#artemis-promoted-backup-queue-loss)
  - [x] RabbitMQ 4.1.4 三节点实测 Erlang 双向 TLS、主节点宕机、少数派拒绝、积压恢复和队列丢失。 [证据](../../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)
  - [x] 真实 MySQL 8.4.13 到 Redis 的管理端跳过通过，Viewer 审批被拒绝。Kafka 4.1.2 双 Controller 可按原生 Topic UUID 核验发送前拒绝证据，三副本控制通知通过。
  - [x] 七款非 Kafka Broker 实测审批跳过发送前超限的完整事务。跳过回执独立保存，保留实际业务回执和健康目标断点。Redis 验证 Broker 确认后日志提交中断，同一事件重试与下一笔正常投递。
  - [x] 七款非 Kafka Broker 重开业务发布器前复核跳过通知。Redis 删除原生记录后即使旧重复通知仍存在也拒绝推进，整个通知流丢失同样拒绝，恢复原流后续传。
  - [x] Kafka 4.1.2 三副本专用 Topic 实测审批跳过。日志库提交失败后 Agent 重启复用同一原生记录，只推进故障订阅逻辑断点；发布器重开后复核回执并处理下一笔事务。
  - [x] Kafka 4.1.2 三节点以独立证书建立 Broker 和 KRaft Controller 双向 TLS，拒绝未提供客户端证书的内部连接。通过同一套跳过与恢复测试。
  - [x] Artemis 非破坏性游标验证已确认通知可重读并按 ID 去重。RocketMQ 实测确认独立消费组的下一偏移并重新打开。消息超限检查扩展到事务首尾控制消息，超限时原业务断点保留。
  - [x] 七款非 Kafka 目标均验证 Broker 确认后日志提交中断，重试使用同一通知 ID，原生消息体逐字节一致。Redis、RabbitMQ、JetStream、Classic、Pulsar 另核验消费确认。
  - [x] 七款非 Kafka 目标均通过审批缺口观察、原生确认与重试回执核验，业务断点保持原位。Redis 实测回执入库中断后的重复通知去重和消费组确认。
  - [x] RabbitMQ 4.1.4 回执流被删除或同名重建时阻止新发布，保留原 ACK 和回执。
  - [x] Redis 最新已确认 COMMIT 丢失时，暂停投递并在发布器重启后保留原回执。Redis 8.0.2 限权 ACL 实测通过 XRANGE。
  - [x] JetStream 已确认消息丢失时保留原回执和错误代次，Worker 重启后 SQL 同级目标继续投递。运行中发现流删除或同名替换时拒绝发布。
  - [x] NATS 三节点使用独立路由证书和私有 CA 建立双向 TLS，拒绝第四个不受信节点，原多数派和回执恢复保持。
  - [x] Oracle 到 Pulsar 和 Artemis 分别从原 Broker 存储恢复，保留原消息位置和字节。
  - [x] PostgreSQL 到 Artemis 和 RocketMQ 单 Broker 强杀后用原存储追平，SQL 同时继续同步，既有位置及字节保留。
  - [x] ActiveMQ Classic 用原 KahaDB 恢复 PostgreSQL 和 Oracle 增量。单节点 Pulsar 用原存储恢复 PostgreSQL 增量并保留 ledger、entry 和字节摘要。
  - [x] PostgreSQL → 三节点 JetStream 通过流主节点强杀、少数派确认停滞、SQL 目标继续以及原卷恢复追平。
  - [x] PostgreSQL → RabbitMQ 三副本通过选主、少数派暂停确认、Worker 原逻辑槽重启、原卷恢复及 AMQP 字节核验和手动 ACK。
  - [x] RabbitMQ 已初始化队列丢失后暂停发布，保留原回执，SQL 目标仍应用保留的 PostgreSQL WAL。
  - [x] Oracle → RabbitMQ 单 Broker 保留 SCN、XID、RAW 及消息 ID。原存储重启后 Worker 从原 SCN 补发离线归档。
  - [x] Kafka 4.1.2 单 Broker 停机期间 PostgreSQL 订阅继续，同一 Broker 恢复后保留原消息位置并追平。
  - [x] Oracle 到单 Broker Kafka 4.1.2 的全量、原归档 SCN 续传及原分区位置核对。
  - [x] Pulsar 单 Broker 的私有 CA、Token、错误证书拒绝和原消息重启恢复。
  - [x] Pulsar 双 Broker、三 BookKeeper 下核验 Topic 归属重建、低于确认数时未确认、原卷恢复和稳定事件重试。
  - [x] Pulsar 两 Broker 私有 TLS/Token 与三节点 ZooKeeper 选主后元数据写入原生验收。
  - [x] Artemis 共享卷主备经强制终止后，在同一入口保留 Broker/队列身份和原确认。
  - [x] ActiveMQ Classic 5.19.12 已实测同一 KahaDB 卷的主备切换。固定 OpenWire 和 Jolokia 入口切换后，发行包发布器核验原归属和回执，确认同一重试事件。旧主重启保持备用。
  - [x] RocketMQ 5.5.0 可选发布器实测原回执续传、真实选主、低于两同步副本时保持原回执。
  - [x] RocketMQ 真实 MySQL CDC Worker 强杀后按原日志续传，副本不足保留积压，原备用节点恢复后自动补发。
  - [x] 三个 Controller 的主节点强杀后重新选主，同一 Worker 在原 Broker 路由和写入任期下继续投递。
  - [x] RocketMQ Controller 仅剩主节点时保留源事务和两个 Broker 原回执，使用原卷恢复多数派后同一 Worker 自动补发。
  - [x] RocketMQ 原生消费断点重开，去重三条相同事件，避免重复业务提交。
  - [x] RocketMQ Topic 在两个在线副本丢失后原回执保持不变，Worker 重启仍可采集源事务。
  - [x] RabbitMQ 4.1.4 三节点业务队列和回执流通过原断点选主及多数派恢复实测。缺失回执流和同名替换仍拒绝续传。[验收记录](../../verification/README.md#lg-04-local-message-cluster-acceptance)
  - [x] 八种本机原生拓扑覆盖选主或提升、回执与资源丢失、持久消费和经审批的事务跳过。ActiveMQ Classic 拒绝归属记录清空和旧非空备份。[验收记录](../../verification/README.md#lg-04-local-message-cluster-acceptance)
  - 站点验收覆盖独立主机与存储故障域、其他内部 TLS 配置、持续容量和实际业务消费确认。
  - [x] Redis 7.4.2 私有 CA 双向 TLS、原副本提升、AOF 双份确认和消费组续传实测。
- [x] T-LG-05 · 可选存储和跨节点数据可达性 · P0 · 依赖：CP-02
  交付：无独立存储时明确持久卷/节点绑定与磁盘丢失边界；外部/共享存储按能力验收；跨节点迁移前验证日志、原事件、报告和密钥可达，不可只搬游标；不强制所有部署新增独立日志服务。
  验收：AC-LG-05
  - [x] 原报告和已办结回执接收，以及 MySQL 原始采集 ZIP 的私有暂存和离线核验。
  - [x] 明确审批交接后，候选 Agent 可查询原始 MySQL ZIP 的只读历史。重启及共享和暂存离线已实测。
  - [x] 明确审批同库交接后，候选 Agent 接收原签名故障证据和已办结回执，重启后经双入口查询只读摘要。
  - [x] 单次审批接收原始采集和故障证据，两类暂存四种缺损均拒绝。候选重启后双入口核验共同摘要和回执。
  - [x] 独立日志链路断开时原生核验拒绝，恢复可只读暂存，跨库归属被双入口拒绝，原 Agent 继续续传。
  - [x] 候选 Agent 从私有密封副本复核完整结案回执，共享归档丢失后可复核，篡改副本被拒绝。
  - [x] 原 Agent 和共享归档失联后，候选用私有回执完成同库写入切换。
  - [x] PostgreSQL 分库交接档案经审批停驻写入者。两次控制库回滚和候选重启后复用同一审批和原生断点，MySQL 和 PostgreSQL 各写入一次。
- [x] T-LG-06 · 真实K8s/CSI与节点故障验收 · P1 · 依赖：CP-04, CP-07, LG-05
  交付：在真实集群验证升级、扩缩、Pod/节点故障、RWO/CSI挂载重连、Secret轮换及旧owner隔离，发布实际配置和证据。
  验收：AC-LG-06
- [x] T-LG-07 · 海量对象、大事务和硬件性能标准 · P1 · 依赖：JV-02, LG-05
  交付：限制内存/磁盘并处理大事务、海量表和慢目标；记录CPU/内存/磁盘/网络/负载与多轮结果，不线性外推，不以行数一致替代数据一致。
  验收：AC-LG-07
- [x] T-LG-08 · 历史DDL、类型、索引与状态迁移 · P1 · 依赖：SO-01
  交付：对象变化保留源schema历史和审阅计划，身份键不降级；首版状态结构直接创建，不兼容旧开发候选；验证当前状态的备份恢复、损坏拒绝及各产品限制。
  验收：AC-LG-08
  - [x] Oracle 可空 NUMBER 列新增已通过原归档审批。两路 PostgreSQL 表结构、源结构版本、闭合 SCN 和回执原子提交。实库回滚、审批重试及原快照续传通过。归档内仍有已选表 DML 待投递时拒绝执行。
  - [x] Oracle Free 26ai 实测旧 DML 在可空列新增后用当前字典解码返回状态 2。变更前写入归档的字典和 DDL 跟踪可重复解码两种表结构。
  - [x] PostgreSQL 17.12 和 18.7 实测源 CASCADE 按审批表清单使用显式 RESTRICT 重放。审批范围外的外键、已审阅外键物理身份变化均会阻断。源 RESTART IDENTITY 按 WAL 投递实际生成的值，目标有附属序列时拒绝该档案。
  - [x] PostgreSQL 17.12 和 18.7 实测同一 WAL Truncate 消息清空两张独立有主键表。Chrome 审批逐表展示受影响订阅。目标出错后两表及普通写入整笔回滚，另一订阅独立提交。
  - [x] PostgreSQL 17.12 和 18.7 管理界面可审阅并审批保留的单表 TRUNCATE，按原 WAL 重放，两订阅独立提交。实库 API 校验 Viewer 拒绝、审批幂等、显式恢复及写入失败整笔回滚。
  - [x] MySQL 5.7 和 8.4 实测审批次级索引改名，分库恢复保留原生索引身份并拒绝同定义替代。PostgreSQL 17 和 18 实测审批保留的单表 TRUNCATE，重放原 WAL 混合事务，目标 SQL 出错整笔回滚。
  - [x] MySQL 5.7.44 和 8.4.13 通过审批新增可空 BIGINT UNSIGNED。两个 PostgreSQL 目标使用 NUMERIC(20,0) 精确保留 UINT64 最大值，并沿原快照续传。
  - [x] MySQL 分库审批删除二级索引已实测，恢复时复核原索引，保留两个目标主键和快照。
  - [x] 分库 PostgreSQL 已验证持久审批、拒绝普通恢复、部分提交续作、意图损坏拒绝、索引定义复核和原快照续传。
  - [x] MySQL 5.7.44 和 8.4.13 已实测审批添加可空 DECIMAL(65,30)，两 PostgreSQL 订阅保留原快照并精确续传。
  - [x] openGauss 原生目录读取保证 B 模式按真实列顺序核验普通索引和主键，A、C、PG 模式复验通过。
  - [x] MySQL 5.7.44 和 8.4.13 通过实库偏移和解码 SQL 摘要核对原 binlog Query 事件。Agent 重启和后续 DDL 保留原始证据及断点。
  - [x] openGauss PG 模式在 Worker 重启前后通过实库目录核验普通索引和保留的主键。
  - [x] PostgreSQL 原始 Relation、类型修饰符、持久断点与当前目录复核。
  - [x] 实库区分原始发布结构一致、后续列变化、原表改名、移出发布和同名替换。目录不可用或进程重启时仍能查看同一条原始消息。
  - [x] 显式全局主键和身份 GSI 在业务建表前要求分布方案，包含定位列换序。
  - [x] MySQL 到 Gauss 的控制台和 CLI 预检返回同一写入策略、完整统计与有界详情。
  - [x] PostgreSQL 17.12 实测只读审阅 TIMESTAMP 原生声明变化，源 LSN、快照及目标行均保留原值。
  - [x] 当前包复验 PostgreSQL 17.12 的完整清表事务暂停、双目标原位点和快照、同切点备份恢复，以及 openGauss 无主键 JSON 重数和重启。
  - [x] PostgreSQL 原始 TRUNCATE 消息持久化并展示表 OID、清表选项及事务 LSN。证据损坏时拒绝展示，恢复停机 LOCAL 日志后核对原证据、源断点和双目标回执。
  - [x] PostgreSQL TRUNCATE 审阅可区分当前目录中的改名、同名替换及移出发布，原消息和源目标断点保持，界面展示当前目录。
  - [x] MySQL 四个版本验证 INT、BIGINT、JSON 审批加列及四代结构续传、双 PostgreSQL 目标原子提交、回执重试及备份恢复和原断点续传。
  - [x] 双入口和 Chrome 审批原 binlog DDL，Agent 离线后的原命令和回执可恢复，沿原快照续传。
  - [x] MySQL 新增 UNIQUE 可按各 PostgreSQL 目标策略保留或降级，原生目录验证索引和原断点续传。
  - [x] Oracle 26ai 实库管理端复查原归档，即使后续已发生 DDL 和 DML，仍核对原可空 NUMBER 列新增。
  - [x] Oracle Free 26ai 固定历史字典通过混合归档的 18 项实库检查。审批前按旧结构重放，审批后重启从已核实 DDL 提交 SCN 继续同一归档，两路 PostgreSQL 保留原快照。
  - [x] Oracle 可空 DATE 和 RAW 加列各通过 18 项实库检查，保留原结构、精确值、回滚和续传。当前包再次通过 LOCAL 同切点恢复。 [证据](../../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)
- [x] T-LG-09 · 报告目录、保留清理与真实浏览器验收 · P1 · 依赖：CP-06, SE-05, RC-09
  交付：提供授权报告/凭据检索、保留与活动文件保护；真实浏览器验证跨节点、刷新登录、计划确认、错误恢复和大表分页，补齐可访问性检查。
  验收：AC-LG-09
- [x] T-LG-10 · 外部身份、不可变审计与Apache准备 · P2 · 依赖：CP-05, SE-05
  交付：核验外部身份映射/撤销、外部审计留存和依赖分发条件，补齐许可证NOTICE/SBOM/贡献文档；Rivomesh不自称已获Apache身份或商标权。
  验收：AC-LG-10
  - [x] 重新打包含 Oracle 双列相乘与 Pulsar 回执保护的外置 JDBC 候选包，25 个配置样例、五类驱动排除通过。已生成同哈希 145 项待审清单。 [证据](../../verification/README.md#current-external-jdbc-package-and-distribution-review)
  - [x] 生成与精确发行包绑定的审阅模板，列出 145 个待审组件。空表单由分发验收拒绝。 [证据](../../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)
  - [x] 刷新后的外置厂商驱动包通过 25 个样例、五个驱动排除及 145 个上游组件材料核验。
  - [x] 含管理端 PostgreSQL DDL 审批的外置厂商驱动包通过 25 份配置、五个驱动排除及 145 个上游材料的核验。
  - [x] 已为包内 145 个第三方组件汇集上游署名和许可材料，保留原生 JAR、父 POM 来源和摘要，供正式发行审阅。
  - [x] 刷新后的外置厂商驱动候选包通过制品、25 份配置和五个驱动排除检查，正式分发文档和权属仍待审。
  - [x] 当前外置驱动候选包的精确清单、25 个配置样例以及五个 JDBC 驱动排除检查通过。
  - [x] 源码 Apache 2.0 LICENSE、项目 NOTICE 与 Maven 许可元数据。开发 JAR 保留项目文档和依赖声明。
  - [x] 驱动和传输模块归入 `connectors/`，中英文目录指南可定位接口、部署和测试入口。
  - [x] 签名检查点可由定时任务自动调用留存工具，MinIO 通过精确版本和 COMPLIANCE 验证。
  - [x] 完整审计事件及签名检查点写入同一不可变版本。实库验证跨批次衔接、精确恢复和离线校验。
  - [x] 精确发行包核对外层与嵌套依赖。分发审查拒绝未知嵌套 JAR 及旧 BOM 漏审。
  - [x] 单固定 HTTPS OIDC 账号映射和撤销，双 Controller 真 HTTP 验收及账号界面绑定。
  - [x] 真实 Keycloak 授权码与 S256 PKCE 跨双入口，保留本地 Viewer 权限，绑定撤销后两个入口拒绝原会话。
  - [x] Keycloak 签名退出通知撤销双 Controller 上的关联会话，保留独立会话和本地 Bearer，拒绝延迟回调。
  - [x] 配置显式 MinIO 端点后通过完整审计归档、留存锁、同版本重试和精确恢复。
  - [x] APISIX 3.19.0 实际 HTTPS 入口通过双 Controller、两种控制库和 Keycloak/Chrome 验收。
  - [x] 按选定的本机范围实测 APISIX 入口的两种控制库、授权和撤销、签名退出，以及回环不可变审计。
  - [x] 精确审核草稿保留原归属文件，分发门禁拒绝草稿。 [证据](../../verification/README.md#lg-10-local-ingress-audit-and-draft-distribution)

  实际生产部署和正式发行使用独立的凭据及审核记录。 [发行指南](../../zh-CN/release-inventory.md)

## 最近交付细项（不重复计入48项总数）

| 归属 | 可验收交付 | 状态 |
|---|---|---|
| RC-08 | 不可改写的核验计划和范围摘要 | 已完成 |
| RC-08 | 管理员跨入口确认、持久命令和取消 | 已完成 |
| RC-08 | 重新扫描完整受影响表并比对封存源摘要 | 已完成 |
| RC-08 | 核验凭据与全部缺口关联原子提交、重复请求恢复 | 已完成 |
| RC-08 | 管理界面、权限、迟到响应和双语FAQ | 已完成 |
| RC-08 | 安全覆盖、连续应用和Broker确认语义区分 | 已完成 |
| RC-06 | 前镜像重建、目标事务、跨入口审批和控制台 | 已通过 Java、界面、两种目标原生检查及真实 CDC |
| RC-07 | 类型化录入、JSON 导入、前后值审批和原子批次 | 首批 SQL 档案已验收 |
| RC-09 | 跨节点取消和原请求恢复 | PostgreSQL 业务目标实库通过 |

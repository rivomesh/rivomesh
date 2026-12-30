# RM-SDD-024 · 本机收尾复核

2026-12-30。沿用 [原基线](baseline.json)、[第一轮](verification.md) 和 [第二轮](verification-02.md)。本轮按用户指定范围核查本机开发环境，保留对外接口和历史恢复。测试使用独立目录、临时映像和测试数据，未切换开发服务、改动现有卷、打开在线日志或写入业务库。

## CR-02 · 版本与调用方

本机开发容器运行包 SHA-256 为 `92a92249b9c38bba32603ac380e45942965c513c9694e02f9a1aa2c0a8f2f81a`。只读核对控制目录两次，注册信息一致。五个 RUNNING、九个 ARCHIVED，未见其他期望状态。此处统计的是任务定义，不代表五个进程全程健康。控制审计发件箱待发送为零。外置目录有十个 SDK 或驱动 JAR 和 CSV 提供者。保留 HTTP、ServiceLoader、外置扩展、离线维护和备份恢复契约，不依据本次活跃任务推断客户端已经退出。

| 对象 | 读写方及实物证据 | 处置依据 |
|---|---|---|
| SavedConnectionV1 | ConnectionRegistry.encode、encodeCluster → decode。21 份连接与 12 月 15 日独立备份目录的 13 份均为 v1 前缀 | 现行密文封装。集群授权与本地密文引用都须解码，保留两条存储路径 |
| ConfigurationVersions | TaskService 创建、编辑、导入、回切和重启。14 个引用命中，24 份版本内容与摘要相符，10 条父链吻合。最近版本时间 2026-12-22T14:22:43.962559554Z | 保留可追溯链，历史修订不属于重复实现 |
| DatabaseSourceV1、NativeSnapshotV1 | 产品描述和历史配置经 PipelineConfig 进入配置指纹、源端装配及快照恢复。14 个源中 GaussDB 10 个，PostgreSQL、MySQL、SQL Server、CSV 各 1 个 | 每种描述仍有当前消费者，不能删去离线产品或更改身份计算 |
| JdbcTargetV1、AnalyticalTargetV1 | 目标配置由产品目录解析，保存修订和重启时都需还原字段。原生 JDBC 与分析型目标的选项及回读不同 | 各自是当前描述，无共同旧版本替代对象 |
| LegacyJdbcOperations、JdbcLegacyWriter | jdbc-operations-v1.json、Jackson、MysqlTargetCatalog 的 SPI → JdbcTargets、JdbcSink、JdbcTargetRead、TargetOwnership。GaussLegacyTargetLayout 还由 NativeReceiptProfile 发现 | 现行字段名、错误码、归属检查和目标回执布局。保留装配，避免旧回执被当作空目标 |
| MessageConnectorV1、MessageRecoveryV1 | 本地零消息任务。LegacyMessageTaskRoutes 经 MessageRecoveryHttp 注册到 ConsoleServer，外部恢复通知、会话能力及旧客户端仍可调用 | 当前公共契约。用 NATS 旧任务恢复验证，不靠任务数决定去留 |
| TenantMigration、TenantRoleMigration | 1 个租户，accounts.formatVersion 为当前的 3，两个历史角色名 WORKSPACE_READER、TASK_MEMBER 均零命中。TenantVolumeCheck、AuditStore 仍识别历史状态 | 当前格式无需角色转换。独立升级、回退和历史审计保留 |
| JournalObjectMigration、LocalJournalNamespaceMigration、JdbcTargetReceiptMigration | 13 个 LOCAL、1 个 EXTERNAL，13 份本地 mv.db。另见断点恢复归档、备份和迁移暂存目录。PipelineMain、TaskService、JdbcMaintenanceCommands、LocalJournalCheckpointRecovery 仍需维护入口 | 本批无日志、回执或命名空间替换。未从文件名推断外部库布局、归档内容或最后写入点 |

## CR-03 · 迁移适用性

逐项对比以上对象的读写契约与候选差异。连接封装不换密钥或版本，配置不换指纹或父引用，四种描述不换字段，JDBC 不换所有权或回执，消息不换位置或恢复端点，租户不换角色或格式，日志不换表名、断点或事务顺序。CR-07 只复用迁移异常映射，CR-13 只统一变量名识别。需转换的对象集合为空，未设置生产写栅栏、排空租约或执行现场转换。

独立演练覆盖旧租户预检、备份升级、同卷重启、撤权和原版本回退，NATS 旧任务从 1 续至 2，本地日志迁移拒绝活动写者、断点校验及故障续跑。PostgreSQL 跨库路由和分桶交换检查失联、重启、已准备事务身份、重复中止与旧配置拒绝。这些是隔离样本验证，未对开发卷归档进行还原。

## CR-04 · 退役边界

本次待退役的存储版本、注册和开关分别为 0、0、0。没有迁移后的第二套在线实现，故无退役切换、增量追平或回退倒计时。上表保留项均未宣告旧写者退出、未知归档已验证或回退期已过。若以后移除这些契约，仍须重新获取旧写者退出、存量与增量为零、归档可恢复及回退期满的证明。

- JdbcJournal 正常打开走 requireCurrentExternalLayout 和当前 rm_ 布局。rm3_ 的专用旧布局受本地迁移模式加 legacyLayout 或指定迁移方言及前缀约束，普通新任务不会由名称猜测后回退。
- JDBC_LAYOUT、JDBC_OWNERSHIP 通过 JdbcMaintenanceCommands 显式进入回执或归属迁移。TaskService 的维护检查、PipelineMain 的本地命名空间入口和断点恢复均有独立调用边界。正常写入不运行离线导入。
- TenantMigration 是独立升级入口。当前格式进入 TenantRoleMigration.migrate 返回空变更。仍处理现行业务的消息路由和 JDBC 组件不属于历史导入器。

## CR-08 · SQL 方言与快照

窗口起点按基线文件顺序列出，多个起点指同一文件内的八行窗口。

| 组 | 位置 | 实现及保留条件 |
|---|---|---|
| C08 | ClickHouseTargetProvider 75，DorisTargetProvider 92 | 目标字段同名，ClickHouse 和 Doris 分别构造产品设置，目标类型及装载器不同。 |
| C09 | CloudberryTableWorkspace 8、9、12、13、14、15，GreenplumTableWorkspace 8、9、12、13、14、15 | Cloudberry 与 Greenplum 分别以产品标识加载，公共无参构造供 SPI 使用。 |
| C10 | CloudberryTableWorkspace 10–11，GreenplumTableWorkspace 10–11，DmTableWorkspace 16–17，Gbase8STableWorkspace 16–17，IbmDb2TableWorkspace 16–17，OracleTableWorkspace 16–17，OscarTableWorkspace 17–18，SapHanaTableWorkspace 18–19 | 八个工作区的嵌套入口各在产品包注册。精简包只含其中一个时仍须独立构造。 |
| C11 | DmCatalog 240、242、243，Gbase8sCatalog 556、558、559 | mapped、review 归 AnalyticalCatalog，DM 和 GBase 8s 继续按原生类型判定。 |
| C12 | DmExistingBaseline 129、130、131、133，OracleExistingBaseline 135、136、137、139 | DM 核对既有行策略，Oracle 使用事务锁 NOWAIT。锁冲突和释放异常必须保留原始链。 |
| C13 | DmSnapshotProvider 11–16，SqlISnapshotProvider 16–21 | DM 归档与 GBase 实时采集使用不同的原生源、验证和重启位置。 |
| C14 | DmTableWorkspace 18–21，Gbase8STableWorkspace 18–21，IbmDb2TableWorkspace 18–21，OracleTableWorkspace 18–21，OscarTableWorkspace 19–22，SapHanaTableWorkspace 20–23 | 六个表工作区保留无参加载和本产品委托，缺可选产品包不应阻断其他入口。 |
| C15 | DmTableWorkspace 15，IbmDb2TableWorkspace 15，OracleTableWorkspace 15，OscarTableWorkspace 16，SapHanaTableWorkspace 17 | 嵌套服务的实现名参与发现。五个产品不共享类加载器或驱动，打包时必须能单独选择。 |
| C16 | DmTargetDialect 56，OracleTargetDialect 69 | 相似约束投影依赖各自的数据字典。DM 环境不能要求安装 Oracle 产品包。 |
| C17 | DorisCatalog 236–237，HiveCatalog 241–242 | Doris、Hive 的投影工厂归 AnalyticalCatalog，复杂类型和不支持原因由各产品填写。 |
| C18 | DorisCatalog 238，HiveCatalog 243，OpenGaussCatalog 232 | OpenGauss 同用该工厂，REVIEW_REQUIRED 保留拒绝原因，不能按原生名称强制映射。 |
| C19 | DorisCatalog 239–240，HiveCatalog 244–245，OpenGaussCatalog 233–234，OracleWorkspaceProvider 233–234，SqlServerWorkspaceProvider 225–226 | Oracle 和 SQL Server 也调用该工厂，保留精度、类型名及只读原因。连同 C11、17、18 合计七处。 |
| C20 | DorisExistingBaseline 39–42，Gbase8aExistingExport 36–39 | Doris 既有基线与 GBase 导出清单各自校验范围和身份。不能将已导出的快照当作在线元数据。 |
| C21 | GaussDbGridOrigin 16，OpenGaussResultOrigin 14 | PG 元数据转换之后仍需区分仅插入与可定位的行。误用另一套身份校验会放开修改。 |
| C22 | GaussRestrictedQueryProvider 48、263、264，PgRestrictedQuery 189、348、349 | 受限查询分别设置超时，兼容库不一定接受 PostgreSQL 的空闲事务超时参数。 |
| C23 | Gbase8cProfile 25–27，KingbaseProfile 25–27 | GBase 8c、Kingbase 的公共目录调用已经委托，产品 profile 仍负责方言适配。 |
| C24 | Gbase8cWorkspaceProvider 58–63，KingbaseWorkspaceProvider 41–46 | 保留各自工作区入口和权限检查，目录共用 PgWorkspaceCatalog。 |
| C25 | Gbase8sProfile 210，Db2TargetDialect 88 | DECIMAL 投影片段相似。GBase 源配置和 Db2 目标方言各自判定精度边界。 |
| C26 | JdbcCatalogSnapshotProvider 47–50，PgCompatibleSnapshotProvider 66–69，HanaProvider 42–45 | Settings 仅形状相同。数据库名、端点和行数在各提供者验证，不跨模块传递私有设置。 |
| C27 | JdbcCatalogSnapshotProvider 114，PgCompatibleSnapshotSource 65，HanaSnapshotSource 65 | 身份改变必须关闭连接并附加关闭错误。三处分别取 JDBC、PG 兼容、HANA 身份。 |
| C28 | JdbcOlapSnapshotSource 111，MysqlCatalogSnapshot 105 | 方言过滤后再检查单表范围。OLAP 表与 MySQL 目录的标识、拒绝条件不同。 |
| C29 | MariaRowLog 133–135，TiCdcSource 164–166 | MariaDB、TiDB 及另查的 OceanBase 改用 Snapshot.materialized，起始位点和原生增量仍各自计算。 |
| C30 | MysqlRestrictedQuery 75、77，SqlServerRestrictedQueryProvider 97、99 | 超时设置和只读会话策略由 MySQL、SQL Server 驱动分别执行。 |
| C31 | OracleWorkspaceProvider 30、31、229、231、232，SqlServerWorkspaceProvider 32、33、221、223、224 | 两份 loadConsoleText 删除。ConsoleText.load 使用传入的产品类读相对资源，保留关闭和异常链。 |
| C32 | PerconaWorkspace 24–28，PolarDbWorkspace 27–31 | Percona、PolarDB 的 SPI 类名和产品身份不同，允许单独外置装载。 |
| C33 | PgColumnWritePermissions 19，PostgresqlPermissionReview 51 | 权限复核直接使用 PgColumnWritePermissions.DESTINATION_SCHEMA，两个调用者各自执行查询。 |
| C34 | PostgresBucketMaintenance 49–50，PostgresCrossDatabaseRoutes 164–165 | 两处 PreparedStatement 初始化归 PostgresBucketMaintenance.page。fetchSize 为 64，失败关闭并保留 suppressed。 |
| C35 | PostgresRelationCatalog 107，MysqlExistingBaseline 35 | 两个参数分别绑定 schema 与 table，PG 关系目录与 MySQL 基线 SQL 及结果不同。 |

## CR-09 · 消息协议与关闭顺序

窗口起点按基线文件顺序列出，多个起点指同一文件内的八行窗口。

| 组 | 位置 | 实现及保留条件 |
|---|---|---|
| C36 | ArtemisCdcSource 91、95、96、97、98、99、108、143、144、145、147、148、149，ClassicCdcSource 101、105、106、107、108、109、118、155、156、157、159、160、161 | 表构造归 TableSchema.messageTable，JMS 与 CORE 的原生列和头仍由产品定义。 |
| C37 | ArtemisCdcSource 132，ClassicCdcSource 144，KafkaCdcSource 243，NatsJetStreamCdcSource 167，PulsarCdcSource 193，RabbitMqQueueCdcSource 136，RabbitStreamCdcSource 121，RocketMqCdcSource 203，RedisStreamsCdcSource 119 | covers 先拒绝空位置，各自解码，不能在分区和队列之间互认游标。 |
| C38 | ArtemisCdcSource 128–131，ClassicCdcSource 140–143，KafkaCdcSource 239–242，PulsarCdcSource 189–192，RabbitMqQueueCdcSource 132–135，RabbitStreamCdcSource 117–120，RocketMqCdcSource 199–202，RedisStreamsCdcSource 115–118 | includes 使用协议自己的事务标识。缺失位置不能视作已确认。 |
| C39 | ArtemisCdcSource 133，ClassicCdcSource 145，KafkaCdcSource 244，RabbitStreamCdcSource 122，RocketMqCdcSource 204，RedisStreamsCdcSource 120 | 消息无关系型同库冲突，空检查是接口约定。不能将空快照当作可复制的关系表。 |
| C40 | ArtemisCdcSource 75，ClassicCdcSource 84，PulsarCdcSource 91，RabbitMqQueueCdcSource 66，RocketMqCdcSource 91 | 表构造同 C36。队列、主题、分区和消息 ID 的列序及主键不同。 |
| C41 | ArtemisCdcSource 160，ClassicCdcSource 172，RabbitMqQueueCdcSource 167 | 均产生 INSERT，但 JMS、CORE 与 AMQP 的事件标识和原始头不同。 |
| C42 | ArtemisCdcSource 134–142，ClassicCdcSource 146–154，RabbitStreamCdcSource 123–131 | Artemis、Classic 共用 OrderedQueueCapture，RabbitStream 需要流偏移。只返回起点，不读取快照行。 |
| C43 | ArtemisMessagePublisher 26–27，ClassicMessagePublisher 27–28 | 保留 verifyRetained 对前序提交的检查。两种会话由各自 transport 关闭，提交失败需映射原协议错误。 |
| C44 | ArtemisSourceProvider 57–58，ClassicSourceProvider 55–56 | 网络重试与不兼容配置分别映射。两类客户端异常来源不同。 |
| C45 | ArtemisSourceProvider 61，ClassicSourceProvider 59，PulsarSourceProvider 71，RabbitQueueSourceProvider 53，RabbitStreamSourceProvider 95，RocketSourceProvider 55 | resources 返回空表示显式指定资源，不允许把它当成授权列举全部主题或队列。 |
| C46 | ArtemisSourceProvider 60，ClassicSourceProvider 58，RabbitQueueSourceProvider 52，RocketSourceProvider 54 | 参数错误与探测异常继续区分。队列、路由与消费组对应不同的登录参数。 |
| C47 | ArtemisSourceProvider 59，ClassicSourceProvider 57，RocketSourceProvider 53 | 配置不匹配先于兜底异常，缺 SDK 的产品仍须独立报告。 |
| C48 | KafkaCdcSource 359–361，NatsJetStreamCdcSource 255–257，PulsarCdcSource 286–288，RabbitMqQueueCdcSource 215–217，RocketMqCdcSource 295–297，RedisStreamsCdcSource 204–206 | check 读取一次当前线程故障并抛出。Kafka 使用 wakeup，不能替换为中断。 |
| C49 | KafkaCdcSource 254、255、256、257、259，NatsJetStreamCdcSource 177、178、179、180、182，PulsarCdcSource 203、204、205、206、208，RocketMqCdcSource 213、214、215、216、218 | 空快照位置仍包括各自的初始代次或分区。恢复时须解码原协议。 |
| C50 | KafkaCdcSource 260，NatsJetStreamCdcSource 183，RocketMqCdcSource 219 | 先发布 capture 再启动线程，防止并发关闭丢失句柄。构造参数和退出条件按协议保留。 |
| C51 | NatsJetStreamCdcSource 168，PulsarCdcSource 194，RabbitMqQueueCdcSource 137 | 保留本协议位置包含关系和接收器绑定，空位置或错误分区不能通过。 |
| C52 | NatsJetStreamCdcSource 258–259，PulsarCdcSource 289–290，RabbitMqQueueCdcSource 218–219，RocketMqCdcSource 298–299，RedisStreamsCdcSource 207–208 | 五份关闭主体归 Stream.stopReader。仅首次取消和中断，每次关闭都等待，失败使用原超时码。 |
| C53 | NatsJetStreamCdcSource 184，RabbitMqQueueCdcSource 152，RocketMqCdcSource 220，RedisStreamsCdcSource 137 | 保留 NATS、Rabbit Queue、RocketMQ、Redis Streams 的 10、12、12、5 秒等待上限。Pulsar 为 15 秒。 |
| C54 | RabbitMqQueueCdcSource 220，RocketMqCdcSource 300 | Rabbit Queue 与 RocketMQ 共享等待动作，超时错误码仍由各自的调用者传入。 |

消息表结构沿用首轮 C36、40 的九个调用点。OrderedQueueCaptureTest 增加受控阻塞的阅读线程，第一次关闭超时后再关，核对取消在中断之前且只发生一次。保留 Kafka 的 wakeup、IBM MQ、EMQX 与 RabbitStream 的独立退出方式，未移动确认点。

最终完整包执行以下隔离测试，退出码均为 0。

- `tests/fidelity/broker/check.sh JAR IBM_MQ REDIS_STREAMS NATS_JETSTREAM RABBITMQ_QUEUE RABBITMQ_STREAM EMQX ACTIVEMQ_CLASSIC ACTIVEMQ_ARTEMIS ROCKETMQ`。分别检查 MQMD 和同步点撤销，三个原生回读及重投，流分区与过期，MQTT 断线与保留，JMS 事务，CORE 单播与多播，延迟消息及偏移重放。IBM 使用本机 SDK。
- `tests/pulsar-shared-groups-native.py --artifact JAR --test-classes PULSAR_TEST_CLASSES --partitioned`。MC-01、05 覆盖非分区和分区、独立订阅、Shared 工作进程、稳定重放及 ACK 丢失。
- `tests/fixtures/workspace/kafka.py JAR` 验证分区、消费组、消息边界与撤权。`tests/message-connector-legacy.py --java JAVA --previous BASE --core JAR --output OUT` 验证 NATS 恢复。沿用消息模块对代次和提交顺序的回归。不同协议各自验证声明的投递方式。

## CR-12 · 动态入口和无效包装

在合并 C08–54 后、清理工作区前，以生产 Java 声明和标识符词频筛选文件内唯一私有名及生产内唯一其他名。另查资源、测试、CLI 和部署文件。词频只用于产生候选，同名重载和反射不能据此删除。

| 类别 | 反证或实际删除 |
|---|---|
| 115 个类名 | 113 个命中生产资源，按提供者、注册描述、产品目录追踪装配。Healthcheck 由 Dockerfile、development compose 和 deployment-check 调用，TenantStagingRecovery 由中英文账户运维手册作为独立命令调用 |
| 接口、枚举、字段、常量 | 本次筛选未确认可删项。SPI 签名与实现、历史 JSON 字段和线上的枚举值须保留。C33 只移除重复 SQL 常量 |
| 12 个序列化入口 | PipelineConfig 的 4 个历史选项读写、Config 的 2 个结构化及旧源选项入口、JdbcSink.setWireProduct、AccountDirectory 的 3 个角色读取器和 PlatformConfig 的 2 个旧属性回调，均由 Jackson 处理配置或恢复 |
| 6 个回调 | RatisControlStateMachine 的存储、初始化、应用、位置通知、快照 5 个回调由 Ratis 触发，VerifiedNatsTlsPort.upgradeToSecure 由 SDK 调用 |
| 9 个其他方法 | Sql.quoteCatalogIdentifier、JdbcImage.selectList、ReplicationDirectory.validateTransfer 分别供 GBase 验收、保真及清单探针使用。KafkaOriginal 的 schemaHeaders 与 resolveHeader、InterleavedLog.rollbackTo、PublicationHistoryEnrollment.readyFor 是公开协议入口。TaskService.deferredOwner 在接收者和所有者恢复测试使用，TenantInFlight.queryCount 在读压探针使用 |
| 7 个误报 | AgeLogicalSource、TidbWorkspace、MysqlUniqueFreeze、OracleTargetObjectMigration 的多行 SQL 中的函数和比较表达式，均非 Java 声明 |
| 2 个无生产消费者的包内方法 | 删除 WorkspaceMutationPlans.claimReviewed 和 claimDirect，无注册、序列化、监听或 CLI 依赖。保留 execute → checkExecution 或 checkDirect → validateBinding → ledger.claim → dispatch → record。测试从真实入口验证拒绝不消费、成功仅一次和重放同回执。RedisReviewProbe 继续单独验证原生 CAS 与持久账本 |

共核对 151 个候选。C27、C34 的关闭异常、C37–39 的空检查、C44–47 的空列表和探测错误均有可观察语义。平台调度与 Ratis 回调不通过控制台直接调用。外置工作区测试和 `tests/fixtures/workspace/redis-review.sh JAR` 均通过。

## CR-13 · 配置、安全引用及库结构

- PlatformConfig 的 protectReference、resolveToken 共用预编译的 ENV_REFERENCE 和 environmentName。只匹配完整的环境变量引用，保留 null、字面量与空串，合法但未设置的引用解析为 null。受保护的变量名在解析之前记录。令牌、用户、集群地址和凭据、Ratis 命令密钥、OIDC、写入账号、工作区信任文件仍走原有保护范围。节点标识与广播地址只解析。旧建议服务的变量名仍须防止透传。
- 工作进程先取恢复映射，同名项由当前环境覆盖，传给子进程时仍检查引用范围。恢复文件权限、密钥隔离和相对证书路径检查不变。配置示例沿用当前产品描述。未将缺省、空值、零或禁用合为同一语义。未删用户可配置项。
- 仓库四个独立 SQL 文件分别为 Oracle 浏览、GBase 8s 结构、GBase 8a 分布和 Hive 探针输入。生产初始化和升级由代码按方言处理。未更改建表、版本、列、锁或索引。WorkerEnvironmentTest、TenantExecutionTrustTest、MysqlCaptureTlsTest，空库初始化、旧租户回退、日志中断恢复，以及 `tests/browser-sessions-tls.py --jar JAR` 通过。

## CR-15 · 回归有效性

没有移除独有测试或历史凭证。逐项核对了九处连续相同断言。OrderedQueueCaptureTest 两次读取会出队，GaussDbCnDecodingTest 两处会推进停滞观察，HandoffStagingTest 重复暂存、JournalTest 重复追加、TenantSharedStoreTest 重复路由、KafkaRecoveryNoticeTest 重复发布、postgres-bucket-exchange-native.py 两处重复中止均检查幂等。删除第二次调用会漏检重复执行。

| 旧步骤 | 替代及负例 |
|---|---|
| WorkspaceMutationLedgerTest 和 RedisReviewProbe 直接使用两个包内包装 | 通过真实审批执行和原生存储两层分别验证。缺审批或当前授权失效必须拒绝且写入计数为 0。重放后计数为 1 |
| tenant-upgrade-docker.py 对早于工作区能力字段的整个响应做原样比较 | 0c45ef27 旧包升级首次失败。只在预期响应增加八个明确的布尔值，仍严格比较旧字段、授权连接和版本。隔离副本将返回值 direct 篡改为 true 后测试退出 1，正常运行升级、重启与离线回退均通过 |
| PostgresCrossDatabaseRoutePreparedNative 的两个失效工厂调用 | 首次编译找不到 reviewedMysqlDdl。改用 openSchemaReview，双端仍执行 requireRouteCut。实库测试拒绝复用准备事务 ID 但 XID 不同、决策丢失、旧暂停请求及旧配置 |
| TenantTaskLifecycleTest 在轮询间隙立即写配置 | 全量复跑时调参、单独复跑时重新绑定各遇到一次 TASK_BUSY。后台 schedule 与 commitConfiguration 都会竞争同一任务的 busy 标记。仅对预期 200 的 PUT 遇到 409 且 code 为 TASK_BUSY 时，复用原版本和同一请求 ID，间隔 50 毫秒、至多重试十次。保留脱敏检查、最终状态、绑定修订、权限和旧版本失败断言。生产冲突行为不变 |

双语清单、命令与仓库内链接按既有 SDD 校验。历史记录中的原命令和制品摘要保留原貌。

## CR-16 · 交付计量与复核

生产清单由上轮 `99995ff0bd3c48283019a44fa1c1389389ae5fa25e4ffe88c937aed2dccbd86c` 变为 `0cac5152658ccf30053384863fc1a71dc5e8a64cbaf6a8157a2d8a557019de8e`。沿用 [实施计划](plan.md) 的 Git 清单、分组及八行窗口算法，计入未跟踪源码。以下为相对 024 起点的累计差异。

| 子系统 | 修改文件 | 增 LF | 删 LF | 最终 LF | 最终非空 | 非空变化 | 字节变化 |
|---|---:|---:|---:|---:|---:|---:|---:|
| connector-api | 8 | 100 | 7 | 11,698 | 9,774 | +83 | +4,663 |
| connectors | 40 | 147 | 409 | 82,280 | 74,517 | −245 | −10,844 |
| runtime Java | 7 | 61 | 99 | 93,361 | 86,343 | −33 | −2,513 |
| console | 2 | 52 | 55 | 29,600 | 28,987 | −8 | −2,648 |
| 合计 | 57 | 360 | 570 | 216,939 | 199,621 | −203 | −11,342 |

1,215 个生产文件，12,801,351 字节。LF 减少 210，重复窗口从 160 种、61 组降到 118 种、42 组。保留窗口不等于未核对。C01–07 的调用和反例见首轮，C08–54 见上表，C55–61 见第二轮。C01 合并授权路由，C03 复用账本校验但仍分别查询，C07 共用预检处理且继续传播中断。

按完整路径组合复算，剩余 42 组均能对应基线文件组合。按原归属划分，CR-07 的日志迁移保留 1 组，CR-08 的 SQL 方言、工作区和快照保留 20 组，CR-09 的消息适配器保留 16 组，CR-10 的跨产品路径保留 5 组。组数不等同于独立实现数。

例如 C09 的 Reader、Lineage、Plan、Writer 已委托公共实现，入口仍供不同产品独立装载。C42 的 9 个连续八行窗口在首个文件内从第 126 至 134 行开始，重叠后只覆盖 16 行。C36 仍有 13 个相同窗口，涉及发现、身份读取及故障切换等方法。这里仍有可研究的共享逻辑，进一步合并须验证协议特有的错误转换和位置校验。C53 保留启动及关闭委托，五份线程取消与等待主体已合并。完成判据是核对所有组并消除指定重复主体，不要求重复窗口清零。

本轮单独修改 15 个生产文件，+53 / −89 LF，非空 −32，字节 −1,979。以下各项删除整文件、类型、服务注册和开关均为 0。计数按消失的独立实现体计算，业务路径未删。

| 事项 | 本轮删除及成本 |
|---|---|
| 02、03、04 | 各 0 方法、0 路径、0 LF，逐项排除版本替换 |
| 08 | −42 / +19 LF。移除两个私有加载方法和一个局部分页方法。新增公共加载入口及包内分页方法，消除三处重复主体，包括重复 SQL |
| 09 | −31 / +20 LF。五个 close 保留协议签名，五份相同主体改为一个静态方法，减少四条独立实现 |
| 12 | −14 / +0 LF。删两个包内方法和两条测试专用执行路径 |
| 13 | −2 / +14 LF。未删方法。增加一个预编译常量和一个私有方法，将两套变量匹配合为一套 |
| 15、16 | 各 0 生产方法、0 生产路径、0 生产 LF。本轮六个测试文件 +74 / −13 LF。累计十一个测试文件 +183 / −13 LF。配置和构建无本轮修改。文档单列为六份双语页面、一份状态清单和本记录 |

### 制品及回退

| 制品 | SHA-256 |
|---|---|
| 024 基线重建 BASE | `883f809d8b5ff4f82b1ea4b8c3c939ce21fa0c62bc7eb74907cf03ee8e441fc3` |
| 最终完整包 JAR | `2839253108da3263e3d5a9da19688519478f94781b90111fd0782ce8a191366c` |
| 普通外置包 | `f8ecdadad4cea9b4b08f346494e3344c09f55b5e61010327f343c26b60011eee` |
| 最小包 | `fbbb474424f267ea02a3eb9f56e81643f329c4c74ac75c3ff9f523c5ad1467b6` |

JBR 21，独立源码副本。执行 `./build/maven -B -o -s build/settings.xml -pl :rivomesh-app -am -Dmaven.test.skip=true package`。外置包加 `-Drivomesh.products.external=true`，最小包加 `-Drivomesh.products.include=none -Drivomesh.localStorage.external=true -Drivomesh.messageRecovery.external=true -Drivomesh.control.pgjdbc.external=true`。三包分别运行 tests/verify-artifact.py，外置使用 product-profile external，最小使用 product-profile minimal 和 jdbc-profile external-vendor-jdbc，均通过。tests/workspace-extension-install.py --artifact JAR、tests/release-inventory-test.py 的 9 个测试、tests/deployment-check.py --image IMAGE 均通过。IMAGE 从 JAR 用 development 目标构建。

`javap -p` 对照基线与最终包，ConsoleServer 的 configureSavedConnectionRole 与 rotateConnectionCredential、两个 claim 包装、两个产品的 loadConsoleText、七对 mapped 与 review 声明都从原类消失。PostgreSQL 两类合计一个 page 方法，归维护类。复核类不再声明重复 SQL。SourceCapabilityInventory --json 规范化后逐项比较，WorkspaceInventory --details 按行排序比较，配同源码 CSV 插件，两版一致。48 个产品、94 个角色、105 条复制配置的行为声明和验证等级未变。这是清单对照，未把模拟或条件跳过提升为实库验证。

回退保留本轮前 21 个源文件与测试、7 份 SDD 文件，位于本机 target/sdd-024/prior-99995ff0.tar.gz，SHA-256 为 `bd11c6091b6bd9db3070543891e63e67033ce2ed4bba2c40d16df0e5bd171b3e`。在独立目录核对摘要后覆盖对应候选文件，去掉本轮新增的复核记录，按同一配置重建核心及插件并一起回退。完整 024 基线另见首轮。未实施线上切换，无需对业务数据逆向转换。

### 最终包的产品与恢复回归

下列脚本均在 tests 下运行，隔离输入分别用 JAR、BASE、IMAGE、临时目录 OUT 和 PostgreSQL 17.12 工具目录 PG。均为退出 0 的复核。实库结果限定于本次样本，单元模型、帧检查和 H2 兼容测试单独看待。

- `fidelity/sql/check.sh JAR BASE`，PostgreSQL 实际投影、全量、增量、重启和基线目标恢复。另核对配对准入、TiCDC 和 OBCDC 帧及 Db2 模型。对 `fidelity/sql/variants.py JAR OUT PRODUCT` 分别传 MARIADB、TIDB、OCEANBASE，验证有序变更表的全量和更新、删除、插入重放以及建表、复用、空值、回滚、缩窄拒绝。OceanBase 使用 OB_TEMP_STORE=1，未将帧检查视作完整原生日志实测。
- `fidelity/release/vendor.py JAR BASE PRODUCT PROFILE` 分别运行 DM DM_LOGMNR_V1、GBASE_8S GBASE8S_CDC_V66、OPENGAUSS LOGICAL_REPLICATION、SQLSERVER DATABASE_CDC、ORACLE TRANSACTION_LOG，核对原生 JDBC 初始化、更新、删除及最终回读。SQL Server 只用于本次隔离验收。
- `fidelity/analytics/check.sh JAR HIVE` 验证 4.0.1 ORC 分区、精度、嵌套值、空值和重复漂移，模拟架构容器的 JVM 使用 TieredStopAtLevel=1 和 urandom。传 DORIS 时默认 --pull=never 缺 BE 镜像，Docker 存储不足。核对官方 ARM64 be-4.1.6 层 SHA-256 `9bbb50ad8188e0ab5cd23e61d791504a047a62f5b855ed6a2b7627e423eefe98`，在宿主临时目录展开 BE，独立容器用 fe-4.1.6 基础环境挂载该目录并执行 start_be.sh。只改隔离副本的容器装配，实际 SHOW BACKENDS 报告 doris-4.1.6-rc02-816200977，LARGEINT、DECIMAL、数组、映射、结构、空值、重复行及额外行拒绝通过。未验证默认 BE 镜像打包或认证发布镜像。
- `postgres-cross-database-route-execution.py --artifact JAR --baseline BASE --postgres-bin PG`、`postgres-bucket-exchange-native.py --artifact JAR --baseline BASE --postgres-bin PG --out OUT/result.json`。覆盖原生锁、预备事务、回滚、重启、位点与回执。另跑 `postgres-query-tls.sh` 42 项通过，包含临时证书和主机名不匹配。另跑工作区 analytical_compat.py 的 H2 兼容检查。
- `fidelity/check-pairs.sh JAR` 默认中断注入覆盖文件、MongoDB、Redis、Qdrant、Elasticsearch、OpenSearch。`local-journal-migration.py --image IMAGE`、`tenant-upgrade-docker.py OLD JAR`、`ratis-worker-recovery.py --artifact JAR --runtime-image IMAGE`、`checkpoint-inspection-native.py --artifact JAR --test-classes CLASSES --product PRODUCT --output OUT` 分别取 MYSQL 和 POSTGRESQL、`outbox-recovery.sh JAR` 全部通过。OLD 来自 0c45ef27，Ratis 在法定多数恢复后从原日志继续，拒绝重复 START。

### 构建与文档

- `./build/maven -B -o -s build/settings.xml -DforkCount=3 verify` 使用独立的 target/test-tmp。首次并发执行 RatisRoutedCommandsTest 有一次超时，整类独立跑 8 项通过，第二次全量运行该类也全部通过。第二次运行遇到上文的租户调参竞争，未一次全绿。修正测试后单独连续运行三轮均通过，再用 `-Dtest=TenantTaskLifecycleTest,CsvFormatTest,MountedCsvTest -Dsurefire.failIfNoSpecifiedTests=false verify` 重验并跑完剩余模块，BUILD SUCCESS。按最终一份同名 Surefire 报告汇总，1,509 项中 1,469 通过、40 条件跳过、0 失败和错误，不重复累计补测和 TLS 测试。生产代码在上述复核之间未变。
- `npm --prefix tests/ui ci --offline` 和 `npm --prefix tests/ui test`，536 项通过。浏览器资产与第二轮相同。生产源清单、测试调用方及单独运行的两个脚本与最终隔离副本一致。回退归档 28 个条目逐字节对照原副本通过。
- `python3 tests/sdd-check.py` 在包含本批代码与 SDD 的隔离副本通过。工作树额外有未跟踪的 docs/connector-extension-prompt-draft.md 引用不存在的 RivoMesh_扩展连接器资源清单.xlsx，根目录检查仍会报断链。`git diff --check -- runtime connectors connector-api tests docs/sdd` 通过，全仓另有 TODO 的既有行末空白。两项独立于本批，未修改草稿或 TODO，未向检查器增加排除规则。

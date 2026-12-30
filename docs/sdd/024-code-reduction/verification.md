# RM-SDD-024 · 首次实施记录

2026-12-30。按[计划](plan.md)的工作树口径对比。编号对应 [baseline.json](baseline.json) 的全部起点，包括重叠窗口。仅下文有完整证据的组销账。未更改部署、权限模型、存储格式或复制位点。

## CR-01 · 复现与防误关

- 起点为 d0276c49 加 023 的未提交工作树，含新增的 JdbcGridTransaction、JdbcSnapshotSource。隔离副本以 Git 清单加生产、测试、SDD 新文件生成，排除个人草稿、运行数据和缓存。独立备份解压后重新计算四类原始字节清单、总摘要、61 组文件与 160 种窗口的全部行号，逐项一致。备份 SHA-256 为 `adc9a971b2eabdfbb6f441b750212bab08128c070a81490aaabda7ebfa7dc848`。本地备份位于 `target/sdd-024/base-adc9a971.tar.gz`，不入库。
- 原版生产摘要为 `f65e2186b4bed7e9f9092e62612874709334d31e69ab6be0bc8b24b810c552f4`。Java 21.0.11，原版 Maven verify 共 1,504 项，1,464 通过、40 条件跳过、零失败和错误。原版 npm 536 项通过。原仓库直接运行 SDD 检查有一处已有失败，未跟踪草稿 connector-extension-prompt-draft.md 引用缺失表格。保留草稿和链接校验，单列隔离检查结果。
- tests/sdd-check.py 接入 024，冻结验收文字、任务顺序和依赖、分组及基线摘要。隔离副本分别删末项、重复加入 C01、令 CR-01 依赖 CR-16、无凭据将 CR-01 改为 DONE，四次均被拒绝。撤回反例后恢复通过。这里没有生产删减。

## CR-02 · 版本与读写入口调查中

在本机开发容器只读统计。运行 JAR 的 SHA-256 为 `92a92249b9c38bba32603ac380e45942965c513c9694e02f9a1aa2c0a8f2f81a`。控制目录有 21 份当前连接文件，任务期望状态 RUNNING 5、ARCHIVED 9，14 项均带配置版本引用。另有备份目录和外置驱动。期望状态无法证明进程健康或最后写入时间。未读取明文凭据、未连接业务库。

| 对象 | 实际入口与处置 |
|---|---|
| SavedConnectionV1 | ConnectionRegistry 写本地 encode、集群 encodeCluster，读取和备份检查经 decode。后者需还原产品特有字段，集群单独保存授权。保留现行编解码。 |
| ConfigurationVersions 与四种 V1 描述 | TaskService 创建、编辑、回切及导入基线仍写版本，恢复读引用和摘要。DatabaseSourceV1、JdbcTargetV1、AnalyticalTargetV1、NativeSnapshotV1 仍解析产品资源和历史配置，选项参与 PipelineConfig 指纹。不能按后缀清除。 |
| LegacyJdbcOperations、JdbcLegacyWriter | 前者由 Jackson 命名策略及 jdbc-operations-v1.json 提供字段和错误码。后者经 ServiceLoader 装载 MysqlTargetCatalog，JdbcTargets、JdbcSink、JdbcTargetRead、TargetOwnership 消费。GaussLegacyTargetLayout 另由 NativeReceiptProfile 注册，真实回执与所有权校验仍需要。 |
| MessageConnectorV1、MessageRecoveryV1 | 消息绑定、任务标识及恢复通知仍取描述。Kafka 的 LegacyMessageTaskRoutes 注册 MessageRecoveryHttp，ConsoleServer 使用它分派 HTTP、校验操作和生成会话能力。外部调用不能按站内点击数排除。 |
| TenantMigration、TenantRoleMigration | 升级暂存、TenantVolumeCheck 和 AuditStore 仍使用历史结构或事件。没有所有可恢复备份的清单，保留。 |
| JournalObjectMigration、LocalJournalNamespaceMigration、JdbcTargetReceiptMigration | PipelineMain 与 TaskService 有离线和受控迁移入口，JdbcMaintenanceCommands 提供归属和回执迁移。历史命名空间、外部日志和目标回执不能从本地文件数判断。 |

未证明旧写者退出、归档均可恢复、全部外部扩展版本和回退期限。CR-03、04 未启动。现场操作须另行授权，不能用这次代码合并替代迁移。

## CR-05 · 连接访问

- C01 的两条直接路由和租户路由调用 ConsoleServer.changeConnectionAccess。删除 configureSavedConnectionRole、rotateConnectionCredential 的独立主体。解析请求、锁内重读身份、节点与作用域检查、存储异常映射、审计和响应只留一份。配置仍校验创建者并审计 configurationRevision，轮换仅按授权范围且审计 credentialRevision。未知权限拒绝。撤权后复用旧请求不能写入。
- C02 删除 ConnectionRoleChecks、GaussDbRoleReadiness 各自的 bool、equal，改由 JdbcSourceRoleReview.Row.nullableBoolean 和 equalIgnoringCase 共享。SQL NULL 与 false、未观测值与不匹配仍有区别，产品判定不共享。
- TaskRoleGrantsTest 覆盖越权、撤权、过期版本和脱敏。新增隔离文件故障测试在两个端点分别证实密文损坏为 409 CONTROL_PAYLOAD_INVALID、存储读取失败为 503 CONTROL_STORE_UNAVAILABLE。首次将损坏误判为 503，已用原版复核并修正测试。ConnectionRoleChecksTest 核对角色观测。合计移除 6 个私有方法，新增 3 个方法，生产 +34 / −56 行。

## CR-06 · 任务配置与路由

保留三个阶段。LocalTaskPlane 分派局部调参与整体编辑，tuneConfiguration 先验证操作授权、签名和脱敏文档，updateConfiguration 使用整份文档的签名。相同请求重放须早于旧版本拒绝。commitConfiguration 也由还原、路由编辑等路径调用，写版本前再次保护待处理操作、运行意图和忙状态。RatisTaskCommands 区分普通编辑和 TASK_TUNING 的授权及回执，OwnerWorkerLease 另外比对节点、代次和实例，不能把本地授权当作启动许可。

在隔离 TaskService 上持有测试任务的 busy 标志，更新返回 TASK_BUSY 且版本不动。释放后用同一请求提交再重放，版本只变一次。PlatformConfigurationTest、OwnerExecutionTest、TaskRoleGrantsTest、RatisRoutedCommandsTest 分别覆盖旧版本及提交投影故障、丢回执、调参、跨节点停机与取消。以上重复检查保护不同状态，保留，删减计零。

## CR-07 · 账本与目标预检

| 组 | 处置与反例 |
|---|---|
| C03 | JdbcSourceExclusion.verify 共用一个执行块，仍先查 source_exclusion 再查 source_gap，各自释放资源，最后校验事务表。JournalTest 在 H2 上对两表分别执行有记录、空表、删表、缺列。空表报账本丢失且无 SQL 原因，缺表保留 SQL 原因，缺列传播 SQLException。 |
| C04 | JdbcTargetReceiptMigration 的 migrate 和 migrateOwnership 复用 migrationFailure。55P03 与 42P07、42710 分别映射锁不可用与重名，其他 SQL 异常原样返回。事务、迁移入口和证明范围未改。 |
| C05 | 保留 MysqlJournalObjectMigration.Cut 与 JournalObjectMigration.Checkpoint。二者分属独立产品与运行时，私有记录参与各自证明计算。仅相同的确认序号投影不足以把 MySQL 离线迁移与事务重命名绑定到同一个类。 |
| C06 | MysqlSchemaChangeReview 的改名和删除共用 verifyIndexChange。仅改名按目录顺序重排，删除保留原次序。编码核对、版本加一与 validate 只执行一次。 |
| C07 | PipelineEngine.previewDraftChecks 合并目标探测结果和异常处理。分析型仍优先，原生、文件、目录和有状态目标按原顺序分派。保留 JDBC 权限路径的专用错误映射。隔离 SPI 探针在原版和候选分别成功、抛 SQLException 和 InterruptedException，各调用一次，结果依次为 OBSERVED、BLOCKED 且无内部错误内容、直接传播中断。 |

两项账本用例与凭据故障测试一起在原版、新版各跑一次，均通过。SkipTargetTest、SnapshotDispatcherTest 另查目标提交后确认丢失、重启和重复投递。CR-07 删除 4 处重复处理，新增 2 个私有方法，生产 +30 / −48 行。

## CR-08 至 CR-11 · 尚未完成的范围

| 任务 | 已做及待证事项 | 生产新增 / 删除 |
|---|---|---:|
| 08 | C11、C17–19 把 7 个产品重复的 mapped 和 review 移至已有 AnalyticalCatalog 两个工厂，保留原生类型和拒绝理由。C29 及 OceanBase 共用 SourceAdapter.Snapshot.materialized，读取位点仍由 MariaDB、TiDB、OceanBase 各自确定。移除 14 个私有工厂和 3 份匿名分页实现。C09、10、14、15、32 有 SPI 无参构造和各自的产品检查，保留。其余方言、锁及逐产品实库回归尚未销账。 | 40 / 82 |
| 09 | C36、40 涉及的消息表构造在 9 个适配器中归到 TableSchema.messageTable，保留每种列序、原生标识、主键和校验。只合并构造，保留连接探测、确认和投递。对 Classic、Artemis、RabbitMQ Queue、RabbitMQ Stream、Pulsar、NATS JetStream、RocketMQ 的 table 方法分别求 Codec 序列化摘要，原版与候选逐个相同。IBM MQ、EMQX 在 discover 内连接探测后构造，未做实机对照。仍需按协议验证消费重启、重投及发布准备。 | 101 / 157 |
| 10 | C57 合并 Redis、MongoDB 的准入条件，StatefulTargetProvider 默认仍只允许 PostgreSQL 源，两个内置产品显式允许同产品。原版和候选分别枚举 2 个目标、4 个源、3 种模式及 32 组唯一约束降级、业务结构复用、显式表、路由和托管日志选项，768 组接受或异常码完全一致。C55、56、58–61 和附加调用方仍需逐组判定。 | 10 / 16 |
| 11 | 初查功能入口及控制台回归。已加载草稿与刷新恢复都依赖连接版本、角色、数据库和执行器，刷新会清空参数。未删除会话注销、迟到响应保护或历史刷新。动态资源和事件生命周期仍待逐项核对。 | 0 / 0 |

## CR-14 · 构建与交付检查中

- 沿用 [023 的构建命令](../023-code-governance/verification-04.md)，隔离目录执行 Maven dependency:tree 3.8.1、help:effective-pom 3.5.1 与 tests/release-inventory-test.py，9 个清单测试通过。未删除依赖，私有 SDK 和传递依赖消费者审查未完成。
- 普通外置包使用 `-Drivomesh.products.external=true` 构建，`--product-profile external` 验收通过。首次误加外置 JDBC 参数，检查正确拒绝了仍带 MySQL 驱动的普通包。最小包按 023 的四项裁剪参数及 `--jdbc-profile external-vendor-jdbc --product-profile minimal` 验收通过。
- 普通外置包 SHA-256 为 `8026709d4ff952945f687188cbf3e74b482395d30b0f249c727ea54deb63b0b9`，最小包为 `6508cef046786a36fc4e2a193da00eecd558ace7363d5c36cc0ea84b1be6146b`。

## 同一候选的复核

生产清单 SHA-256 为 `f8515fd72dd73cab52a7dacd8eaf5c6884fed8901146021594691d90b3742ebf`。相对 024 基线，33 个生产文件改动，+215 / −359，净减 144 LF、133 非空行、4,898 字节。仍为 1,215 个文件，217,005 LF、199,691 非空行。重复窗口为 133 种、48 组，重分组不能视作关闭了 13 项。未删除整个源文件、公共类型、注册或开关。测试及检查器共新增 70 行，单独计量，未改配置、SQL 或部署脚本。

- 使用 JBR 21.0.11，隔离副本执行 `./build/maven -B -o -s build/settings.xml -DforkCount=3 verify`，设置工程内独立 java.io.tmpdir。临时 PostgreSQL 17.12 开启 logical WAL，直接补跑 readsNativePostgresWalRoleDatabaseAndSchemaUsageSeparately、verifiesFilteredIndexOnPostgresWithinTheColumnTransaction，两个方法均通过。未触碰开发容器。
- 通过独立 ServiceLoader 分析型提供者对照 C07，连同 7 个消息结构摘要与两种有状态目标的准入矩阵，原版和候选输出逐字节一致。探针输出 SHA-256 为 `da2d216f7a647f43252ff63999a4d1bcb0d19490fed956a7561b7c2b098a1432`。
- `npm --prefix tests/ui ci --offline` 后运行 `npm --prefix tests/ui test`，536 项通过。Chrome 159 执行 browser-layout、browser-workspace-accessibility、browser-fidelity、browser-key-value，四组均通过。
- 回退以 024 起点源码副本为准，一起还原调用方与公共方法，重新打包并核对摘要。部署时核心与依赖新增静态方法的插件须同批替换，禁止单独把新版插件加载到旧核心。本轮无数据库迁移。未覆盖的实库、驱动或外部调用不得标记已验证。
- 比较两侧编译结果中 33 个修改源文件对应的 117 个具名类。用 javap -protected -s 核对类型、声明和描述符，原有 850 个公开或受保护签名均保留，新增 7 个。此检查不覆盖反射访问的私有实现。
- 生产删减按所属任务记一次。本轮全部任务整文件删除 0、具名类型删除 0、注册删除 0、权限及配置开关删除 0。临时探针不进发行包，恢复副本上的三个新增故障用例不计入原版完整回归。

- Maven verify 完成，逐用例和状态比较原版及候选的 Surefire 报告。原版 1,504 项全部保留且状态相同，新增 JournalTest 两个账本参数用例。候选共 1,506 项，1,466 通过、40 条件跳过，无失败或错误。单独补跑的两个 PostgreSQL 方法未计入此数字。RatisRoutedCommandsTest 8 项通过。
- 完整包经 tests/verify-artifact.py 验收。原版 340,555,055 字节，候选 340,551,703 字节，减少 3,352 字节。候选 SHA-256 为 `800b24a67cfca0a275918159e98838253c8f2f9e87a90a971f997f588f7c10a1`。归档条目对比只移除了 MariaRowLog、OceanBaseLogSource 和 TiCdcSource 各一个匿名类，新增一个共用快照匿名类。tests/workspace-extension-install.py 对 TABLE、JSON、NONE 三种外置配置均通过。
- tests/deployment-check.py 使用基于上述完整 JAR 构建的临时 development 镜像。Helm 与原生模板、授权、凭据引用、非 root 启动、健康检查、登录、UI、配置权限、幂等和带卷重启均通过。已删除临时容器、卷及镜像标签，未改开发环境。
- 隔离目录内 tests/sdd-check.py 检查 412 份 Markdown，024 状态为 4 DONE、6 PARTIAL、6 NEW。实际工作区的历史草稿断链仍存在。

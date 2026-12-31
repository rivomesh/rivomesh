# RM-SDD-026 · 分片与合并验收 / Dataset routing verification

2026-12-30 · 基线 f4b7f09e · JDK 21。分别在 TZ=UTC 和 TZ=America/Los_Angeles 下执行以下命令，两个进程的 Surefire 报告均确认相应时区。每次 97 项通过，0 失败，0 错误，0 跳过。首批命令只覆盖编译器及兼容性。端到端实测见 RT-24。

```sh
./build/maven -B -o -s build/settings.xml -pl :rivomesh-app -am \
  -Dtest='LegacyRoutingTest,RouteCutoverTest,RowValuesTest,Routing*Test,ProjectionPreviewTest,PipelineConfigTest,SnapshotDispatcherTest,FidelityPlanTest,ValidationStoreTest' \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

[旧路由](../../../runtime/src/test/java/io/github/rivomesh/cdc/routing/LegacyRoutingTest.java) · [规则](../../../runtime/src/test/java/io/github/rivomesh/cdc/routing/RoutingRulesTest.java) · [计划](../../../runtime/src/test/java/io/github/rivomesh/cdc/routing/RoutingPlanTest.java)

## RT-01 兼容基线

LegacyRoutingTest 固定四字段 JSON、默认映射、重名阻断、原生子表和负数跨库桶。RouteCutoverTest 与 PipelineConfigTest 回归切换、旧指纹和还原。未改动 TableRouting 或 PipelineConfig。

## RT-02 数据集与扩展

multiTableDatasetFreezesInputsAndRequiresExplicitMerge 验证来源冻结和显式组合。providersAreVersionedAndParametersAreStrict 验证自定义提供方、未知版本、重复注册和错误参数。

## RT-03 字段编码

missingIsNotNullAndUnreferencedMissingFieldsAreAllowed 区分缺失、空值、空串和未引用字段。RowValuesTest 及规则测试覆盖越界、精度、非法 Unicode、二进制和布尔值。

## RT-04 取模与哈希

integerModuloAndSchemaBindingDoNotDependOnLaterMetadataChanges 验证整数上下界。独立 Python hashlib 计算摘要前缀，independentBigEndianVectorsDisambiguateTypesLengthsAndOrder 核对 97 桶结果。

| 字段值 | SHA-256 前 8 字节 | 桶 |
|---|---|---|
| INT64(-17) | f1cdb58b679ebc83 | 29 |
| INT64(-17), STRING(上海) | c0337c1c91257bf3 | 26 |
| STRING(上海), INT64(-17) | a24300d16a090542 | 9 |
| STRING(ab), STRING(c) | 28e3783d8f760e0d | 26 |
| STRING(a), STRING(bc) | 106a03fd78084725 | 27 |
| BYTES(ff00fe) | df9c3f3681293bbe | 13 |

## RT-05 范围

intervalsAreSortedAndHandleSingletonsGapsAndUnboundedEnds 与 invalidRangesFailBeforeRowsAreRead 验证开闭相邻、单点、无界、间隙及 UTF-8 字节序。重叠和空区间预先拒绝。

## RT-06 时间

calendarWindowsRespectTheConfiguredZoneAndRejectInvalidCivilTimes 验证纽约闰日边界、跨年、夏令时跳时和回拨。上海月份组合在两个进程中结果相同。

## RT-07 列表

typedListsRejectEquivalentLiteralsAndNeverSilentlyRound 检查规范化重复及不允许舍入。空串、NULL 与兜底命中分别断言。

## RT-08 组合

yamlAndRestoredJsonComposeMonthThenTenantWithoutUsingSystemTime 对独立数据集配置往返后仍命中 2025-01 的 29 号桶。choiceOrdersByPriorityAndPropagatesInputErrors 验证优先、次选、兜底、优先级冲突及缺失阻断。

## RT-09 布局

allDeclaredPathsMustHaveOneDistinctValidatedDestination 验证漏配、多配、别名碰撞、保留名、字节长度和非法文件路径。其余布局测试覆盖静态时间窗口、跨片和多表单输出的目标解析。存储标识由测试提供，实际适配器预检属于 RT-15。

## RT-10 版本

restoreBindsInputsAlgorithmSchemaAndPhysicalDestinations 重新载入引用和完整规格，核对 201 个输入在还原前后的物理目标。更换来源、算法、布局、版本、字段类型、映射摘要或时区均阻断。此处验证独立计划引用，实际 Journal 写入和接管属于 RT-11 至 RT-14。

## RT-11 全量投递

2026-12-30，DatasetDeliveryTest 在临时 H2 文件库中验证缺少清单时不发布，在第一块提交后中断，换租约续传并再次重放。两个输入最终各一行，空片有独立完成回执。Parquet 目标以单输出清单发布。跨库没有同时可见保证。

## RT-12 增量投递

DatasetDeliveryTest 用同一投影计划生成快照和增量。实查 CHANGELOG 表含两条快照及 INSERT、UPDATE、DELETE 各一条。空事务仍推进所有目标回执，按序校验事务内容。

## RT-13 跨片更新

localMoveRollsBackTogetherAndMissingImagesNeverWrite 验证同库移动遇到目标冲突时保留旧行。跨库测试同时修改主键与分片字段，核对移出、移入及后续删除。缺少必需字段在投递前阻断。

## RT-14 部分提交

uncertainCrossDatabaseCommitAndLeaseTakeoverKeepBothOverlappingKeys 使用两个独立 H2 目标和独立 Journal。第一个目标提交后注入 IOException，订阅均停在 0。换租约后拒绝旧写入方，核实已提交子事务并补齐另一目标，再确认源进度。重复 drain 无新写入。

## RT-15 能力预检

DatasetRouting.checkCapture 在 ReplicationDirectory 选定采集路径后核对模式与镜像。denyUnprovenCaptureAndIncompatibleTargetBeforeDelivery 验证路径声明、外键、接收 CDC 的文件目标和同名既有表阻断。业务唯一约束仅允许原有降级模式。投递以主键为身份，显式拒绝 DDL、TRUNCATE 和变化的结构版本。已有对象通过 JDBC 建表准备阶段在写入前核对，不能借普通路由复用业务表。

以下清单按本次基线 replication-routes.json 的多表条件归组。运行时还要通过实际装载的提供方、任务范围、角色、目标操作交集、命名空间和类型检查。每组中没有单列实测的产品只核对声明，不提升产品验证级别。

| 方向和模式 | 产品 | 证据与限制 |
|---|---|---|
| 来源，全量接增量，声明完整镜像 | MONGODB、MYSQL、OPENGAUSS、PERCONA_SERVER、POLARDB | MYSQL 8.4.13 实测双来源 GTID 快照接增量。其余仅声明候选 |
| 来源，全量接增量，需身份索引 | GAUSSDB、ORACLE、SQLSERVER | 仍须提供旧主键和完整新像 |
| 来源，仅快照候选 | CSV、PARQUET、POSTGRESQL | PostgreSQL 目录声明 TRUNCATE，当前数据集禁止该增量路径。普通复制不变 |
| 来源，多表未准入 | APACHE_AGE、CLICKHOUSE、CLOUDBERRY、DM、DORIS、ELASTICSEARCH、GBASE_8A、GBASE_8C、GBASE_8S、GREENPLUM、H2_DATABASE、HBASE、HIVE、IBM_DB2、KINGBASE、MARIADB、NEBULAGRAPH、OCEANBASE、OPENSEARCH、OSCAR、QDRANT、REDIS、SAP_HANA、STARROCKS、TIDB | 单表声明不能推导多表能力。单表仍逐路径判断 |
| 目标，全量接增量 | POSTGRESQL、MYSQL、内嵌测试目标 H2 | 真实 PostgreSQL 17.12、MySQL 8.4.13 目标和 H2 文件库。H2 测试引擎与 H2_DATABASE 产品分开记录 |
| 目标，目录声明应用能力 | APACHE_AGE、CLICKHOUSE、CLOUDBERRY、DM、DORIS、ELASTICSEARCH、GAUSSDB、GBASE_8A、GBASE_8C、GBASE_8S、GREENPLUM、H2_DATABASE、HBASE、HIVE、IBM_DB2、KINGBASE、MARIADB、MONGODB、NEBULAGRAPH、OCEANBASE、OPENGAUSS、OPENSEARCH、ORACLE、OSCAR、PERCONA_SERVER、POLARDB、QDRANT、REDIS、SAP_HANA、SQLSERVER、STARROCKS、TIDB | 仅允许经现有事务 JDBC 写入路径且通过任务配对的产品。专用会话、分析批写和状态型目标阻断 |
| 文件目标 | PARQUET、CSV | PARQUET 单输出快照已用 DuckDB 回读。CSV 无合并声明。两者均拒绝 CDC |
| 消息来源与目标 | ACTIVEMQ_ARTEMIS、ACTIVEMQ_CLASSIC、EMQX、IBM_MQ、KAFKA、NATS_JETSTREAM、PULSAR、RABBITMQ、RABBITMQ_QUEUE、RABBITMQ_STREAM、REDIS_STREAMS、ROCKETMQ | 仍使用现有消息路径，无数据集写入授权 |

## RT-16 多表合并

DatasetDeliveryTest 对同库输入实测 H2 和 Parquet。用两个逻辑库 sales、archive 的分表清单和真实 PostgreSQL 17.12 临时目标执行快照、增量及 SQL 回读，行数、不同来源数、主键合计依次为 2、2、3。来源行由测试生成。严格拒绝漂移、并集缺列补空和按输入显式改名分别验证。Parquet 发布后重试仍只见一个文件，DuckDB 对来源和字段实查结果为 2、2、2。

## RT-17 多源协调

DatasetSourcesTest 通过两个独立进程内测试读者、H2 日志库和 H2 目标模拟两个实例，同名表、相同本地事务号、不同快照基线。单个读者离线时停止接收，租约接管后分别从 2 和 1 恢复，拒绝旧写入，过滤已在快照中的事件。结果 4 个事务回执，5 行。入口为 PipelineEngine.forDataset，由宿主绑定同产品的独立读者。多连接凭据不进入路由配置。普通单源入口拒绝未绑定的多源任务。真实双实例联调另外记在 RT-24。

## RT-18 身份和冲突

DatasetDeliveryTest 覆盖来源限定键、全局拒绝、冻结输入顺序优先、精确数值版本与绝对事件时间比较、同分确定性和胜者删除后的候选恢复。每表同键只保留按源内位点更新的最新候选。冲突与事务号重放分别判定。

## RT-19 持久身份索引

sparseDeleteRestoresRunnerUpOnceAfterLostCommitAndMissingIdentityBlocks 在日志库中用同一带租约事务提交候选变更、归一化事件和序列。模拟快照回收、旧像缺列、提交响应丢失、接管重放、候选递补和最后一个候选删除。索引字节归零，再次删除报 ROUTE_INDEX_MISSING，目标断点不前移。禁止查询当前源表猜测历史值。

## RT-20 动态发现

DatasetEvolutionTest 用前缀、通配、受限数字正则和后缀编号范围从 orders_00、orders_01 扩展到 orders_02。逆序重扫不生成第二个版本。拒绝不兼容列和非受限正则。DatasetLiveAcceptance 将提案输入与第二版核对，使用生成的历史记录在独立 PostgreSQL 目标回填 3 张表共 9 行。运行中的任务不跟随通配自动扩张。

## RT-21 扩缩容

backfillExpandThenShrinkWithAtomicPublicationAndOldPlanReplay 在 PostgreSQL 17.12 三个独立命名空间走 2 → 3 → 2 片，使用 H2 测试日志及事务绑定表。实际校验位置、逐表快照确认、子回执、物理行摘要与分片归属。模拟发布事务中断并回滚，原计划可重算同一命中，原进度为 1。扩容、缩容各核对 9 行。移除测试库中新增表的一条确认记录后，切换在进入发布回调前拒绝。仅限停写、排空、双版本离线切换。

## RT-22 界面和 YAML

node --test tests/ui/console.test.mjs 覆盖以下向导场景。advanced dataset routing is opt-in and preserves the draft across target changes 检查面板初始折叠、未启用、切换产品后保留两个输入与复合键、提交两条物理绑定。DatasetDeliveryTest 检查 YAML 往返、任务指纹和编译版本一致，取模预览 64 个合成样本两个桶各 32。默认表单沿用原有任务。新增场景覆盖目录普通表勾选、通配筛选、清空和重选、附加来源引用、表名冲突、区间开闭、列表、跨时区月末、组合路径、分支优先级、JSON 切换和草稿还原。

## RT-23 观测与核对

DatasetSourcesTest 实测两个来源的待投递事务分别为 2 和 1，诊断未携带表名。模拟暂停后验证阻断序号 5 及来源积压 0 和 1。DatasetLiveAcceptance 调用 dataset-status 使用的只读检查，在双源 PostgreSQL 目标确认两个物理片、两条路径、快照行差 0 和待投递 0。任务状态轮询只查日志元数据，不主动连接业务目标。按需读取目标快照回执，不对增量最终业务行数做推断。

## RT-24 端到端验收

2026-12-30 本机隔离环境，JDK 21。使用 tests/dataset-routing-live.sh，要求本机 Docker 已缓存 mysql:8.4.13 和 postgres:17.12，Maven 离线依赖已安装。脚本限定回环映射端口，随机凭据，只停止本次创建的容器。未连接已有任务或用户数据库。

- 两个独立 MySQL GTID / ROW / FULL 源同时读取 sales.orders，初始主键相同。通过 DatasetConnectionFixture 注册实际连接，解析任务引用并用普通 PipelineEngine 入口写入 PostgreSQL。缺引用、内联额外读者、重复端点均拒绝，引用模板无读者凭据，重新解析校验端点。实际执行源端 UPDATE 同时改变主键和分片、DELETE、INSERT，核对旧片清空、新片命中和日志确认。
- 第三个 MySQL 实例独立作为目标，通过测试日志投递两张表的快照和跨片更新。SQL 回读 6 行、2 个来源、主键和 15、错片 0。此路径的变更由测试生成。
- Parquet 合并后用 DuckDB 读实际文件。部分提交、租约接管、旧任务兼容、扩缩容证据分别见 RT-14、17、21 和 22。f4b7f09e 与当前类分别编译，未启用路由的样例任务得到相同指纹。disabledRoutingReopensTheOriginalJournalAndOmitsTheSetting 使用该基准指纹重新打开日志，切换配置后拒绝复用。
- 未配置路径微基准在同一 JDK 分别编译 f4b7f09e 和当前 TableRouting，循环 256 张表每轮 100 万次 resolve，预热 6 轮、测量 9 轮，3 个独立 JVM 的中位数再取中位数。原版 4.557 ns/op，当前 4.479 ns/op，校验和一致。仅作为路由函数的回归检查，不能据此推断整条复制链路吞吐改善。


相关后端回归 188 项全部通过，控制台 480 项全部通过。使用 package 阶段构建包含 Pulsar 管理类的连接器后再运行应用测试。加入旧指纹重开测试后的本机隔离验收 16 项通过，0 跳过。以下三套命令有重叠，分别记录，不累加为独立用例数。

```sh
./build/maven -B -o -s build/settings.xml -pl :rivomesh-app -am \
  -Dtest='Dataset*Test,Routing*Test,LegacyRoutingTest,RouteCutoverTest,RowValuesTest,ProjectionPreviewTest,PipelineConfigTest,SnapshotDispatcherTest,FidelityPlanTest,ValidationStoreTest,FanoutDispatcherTest,SnapshotFilesTest,JdbcSinkTest,JournalTest,ReplicationDirectoryTest,ConnectionRoleBindingsTest,ConnectionTaskRebindingTest,PipelineSourcesTest,TenantExecutionTrustTest,RatisConnectionBindingsTest' \
  -Dsurefire.failIfNoSpecifiedTests=false package
node --test tests/ui/console.test.mjs
bash tests/dataset-routing-live.sh
```

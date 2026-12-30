# RM-SDD-024 · 生产代码精简实施计划

[规格](spec.md) · [任务](tasks.md) · [验收](acceptance.md) · [English](plan.en.md)

一批交付，按 [requirements.json](requirements.json) 的依赖执行。先跑 CR-01，再并行调查版本和无状态重复。任何涉及历史读写的删除必须经过 CR-04。迁移受阻时可继续独立项，CR-16 保持未关闭。

## CR-01 · 可复算的基线

从仓库根目录执行 `git ls-files --cached --others --exclude-standard -- runtime connector-api connectors`。按相对路径去重、排序，仅保留存在的文件中含 `/src/main/` 且以 .java、.js、.css 结尾的路径。Java 按顶层模块统计，其余归 console。基线包括 023 未提交内容和新增文件，单独检出 d0276c49 无法复现。

| 范围 | 文件 | LF | 非空行 |
|---|---:|---:|---:|
| connector-api | 175 | 11,605 | 9,691 |
| connectors | 618 | 82,542 | 74,762 |
| runtime Java | 393 | 93,399 | 86,376 |
| console | 29 | 29,603 | 28,995 |
| 合计 | 1,215 | 217,149 | 199,824 |

- 按原始字节计大小和 LF。非空行按 UTF-8 解码后的 Python `splitlines()` 逐行 `strip()` 判定，包含注释。每行清单取文件 SHA-256 小写十六进制、两个空格、相对路径和 LF，按上述顺序拼接为 UTF-8 后求 SHA-256。逐类和总计对照 [baseline.json](baseline.json)。保存工作树副本并试恢复。若摘要漂移，先分离并记录无关改动，禁止覆盖原基线。
- 连续 8 行逐行去首尾空白，保留空行。排除拼接后不足 160 字符或任一行以 `import `、`package `、`//`、`/*`、`*` 开头的窗口。按行元组精确匹配，出现两次以上含同文件的各计一种。按路径和行号排列出现位置，以有序文件名组合归组。文件名去后缀在基线候选中唯一。`starts` 每行与 `files` 逐列对应，从 1 开始。160 种窗口归为 61 组，重叠不能累加为删除行数。候选版按完整路径复算并追踪改名和新增重复。
- 实施时接入 `tests/sdd-check.py`。校验固定编号、唯一归属、依赖、双语一致性和完成证据。先跑原有检查，单列基线失败，不能以跳过失败取得通过。

## CR-02 至 CR-04 · 版本决策

| 入口 | 必查的写入、读取与恢复关系 |
|---|---|
| ConnectionRegistry、SavedConnectionV1 | encode、encodeCluster、decode，单机和集群密文引用、配置及凭据版本 |
| ConfigurationVersions | DatabaseSourceV1、JdbcTargetV1、AnalyticalTargetV1、NativeSnapshotV1 的创建、更新、导入和重启 |
| LegacyJdbcOperations、JdbcLegacyWriter | jdbc-operations-v1.json、JdbcTargets、JdbcSink、JdbcTargetRead、TargetOwnership、GaussLegacyTargetLayout 的装配与回读 |
| MessageConnectorV1、MessageRecoveryV1 | LegacyMessageTaskRoutes、MessageRecoveryHttp 服务发现、恢复路由、旧客户端和离线任务 |
| TenantMigration、TenantRoleMigration | 租户及角色映射、升级顺序、权限边界 |
| JournalObjectMigration、LocalJournalNamespaceMigration、JdbcTargetReceiptMigration | 日志命名空间、事务顺序、待应用记录、目标回执及断点 |

1. 逐对象记录节点和制品版本、插件与外部调用方、运行及暂停失败任务、旧格式数量、最后写入、归档和回退期限。现行唯一格式保留，纯代码重复归并，多个有效版本选定唯一目标。V1 或 Legacy 名称不能证明过时。未知写者、不可读状态或未知回退期均阻塞退役。
2. 对需迁移的对象先在隔离副本演练。核对备份可恢复，隔离写者与租约，排空在途请求，记录水位。按稳定标识幂等转换，模拟中断、重试和重复执行。对照数量、引用摘要、授权、断点、待处理事务及回执。禁止直接改写 Ratis 日志或复制槽。
3. 获准现场切换后复核上述条件，封住旧写入并验证增量。差异或错误触发停写，保留现场，按演练恢复原制品和数据，核对并重放切换后写入。无法无损回退则不得切换。回退期结束且零旧读写依赖后移除旧路径和装配。仍需读档时只保留独立导入入口，验证日常路径不可达。无迁移对象也要列出逐项依据。

## CR-05 至 CR-14 · 删除边界

| 任务 | 优先检查的位置及保留条件 |
|---|---|
| 05 | C01 在 ConsoleServer 的 configureSavedConnectionRole 与 rotateConnectionCredential 内合并锁内身份复核、节点检查和存储异常处理。分别保留配置与轮换权限、创建者范围及两种审计版本。C02 核对 GaussDbRoleReadiness 和 ConnectionRoleChecks 的职责。 |
| 06 | 比较 TaskService 的 tuneConfiguration、updateConfiguration、commitConfiguration，以及 LocalTaskPlane、RatisTaskCommands、OwnerWorkerLease 的提交、重放与租约边界。 |
| 07 | C03 在 JdbcSourceExclusion.verify 按原顺序检查 source_exclusion、source_gap，仅复用两表固定查询的执行和判错，保留事务校验。C07 在 PipelineEngine 合并 OBSERVED、BLOCKED 和异常映射，保留目标分派与中断传播。C04–06 的迁移删除回到 04。 |
| 08 | 对照 Cloudberry、Greenplum 工作区和 DM、GBase、Kingbase、PostgreSQL、SQL Server、Percona、PolarDB 方言。保留 SPI 构造入口、方言差异、事务与锁范围。 |
| 09 | 对照 Artemis、Classic、RabbitStream 等的表描述、空快照、关闭与发布准备。保留订阅、分区位点、确认时机和重投语义。 |
| 10 | 按 C55–61 检查图、向量、搜索、文件及跨产品路径。核对共享搜索代码的 Elasticsearch 调用方和 HBase、CSV 边界。保留协议特有的游标、投影和释放顺序。 |
| 11 | 从 app.js 的 forgetSession、pollConsole 到 sql-workspace 的草稿与历史、connections.js 和 workspace-*.js。追踪动态注入、事件解绑与请求取消，零文本命中仍需核查。 |
| 12 | 对生产模块按类、接口、方法、字段、常量、枚举及分支扫描。逐项追踪反射、注入、SPI、序列化、任务调度、监听、配置和外部调用。检查空实现、吞错、恒真校验和单纯转发。 |
| 13 | 从配置、环境变量和 SQL 脚本追到读取、默认值、生效优先级和最终库结构。保留有不同语义的缺省值及历史升级链。 |
| 14 | 核对有效 POM、SDK、build/ProductReactor.java、AssembleConnectorCatalog、镜像、模板及挂载。验证插件单独加载，禁止由完整包隐式补齐依赖。 |

共享实现放在所有调用方已有的最窄公共模块。先定义相同的输入、输出、异常和资源所有权。只在差异能由现有契约表达时提取。禁止为消除相似外观新增产品分支、反向依赖或无调用者的框架。

## CR-15 至 CR-16 · 回归与交付

先证明替代测试能捕获原故障，再删重复断言和失效手册步骤。基线和候选在一致的隔离环境执行以下命令。

```sh
python3 tests/sdd-check.py
mkdir -p target/test-tmp
JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=$(pwd -P)/target/test-tmp" ./build/maven -B -s build/settings.xml verify
npm --prefix tests/ui ci && npm --prefix tests/ui test
```

按[上轮回归记录](../023-code-governance/verification-04.md)和[产品记录](../023-code-governance/verification-04-products.md)选取受影响的实际路径。迁移覆盖 tests 下的 message-connector-legacy、local-journal-migration、tenant-upgrade-docker，恢复覆盖 ratis-worker-recovery、checkpoint-inspection-native 与 outbox-recovery。产品覆盖 fidelity/check-pairs、fidelity/broker/check 和工作区浏览器用例。交付覆盖 workspace-extension-install、verify-artifact、release-inventory-test 和 deployment-check。逐项记录参数、制品摘要和退出结果。缺少适用环境保留 PARTIAL，禁止用模拟结果替代实测。

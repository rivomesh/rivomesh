# RM-SDD-023 验证记录 / Verification record

基线 `d0276c49`。本记录只对第一批范围负责，未对运行中的开发环境写入或执行版本迁移。基线清单使用 `git ls-tree -r --name-only d0276c49`，代码核查以本批工作树为准。

## CG-01 入口与版本 / Entry points and formats

| 范围 | 已核对的证据 | 结论和限制 |
| --- | --- | --- |
| 全仓 5,139 个跟踪文件 | 主源码 1,184 个 Java 文件、27 个 JS 文件。按符号及重复片段初筛，重点阅读本批调用链。 | 引用次数仅用于定位。无逐行全仓审计或全产品认证结论。 |
| connector-api、connectors、runtime | 227 个生产 SPI 声明文件。候选包内 65 个 RivoMesh 服务文件的 313 条注册均有实现类文件，含 56 条 WorkspaceExtension、20 条 FidelityProvider。 | 用 ZIP 清单核对每个非注释服务名对应的 class。只证明当前打包存在，不证明所有外部插件均可用。 |
| 产品模块 | 按 `connectors/products/<类别>/` 归集，生产 Java 文件数量为关系 288、分析 73、消息 122、图 14、湖仓 11、NoSQL 43、搜索 11、向量 5。 | API、IoT、SaaS、可观测性和时序在这些同名目录没有独立跟踪实现。共享模块可提供多个产品，不能由目录数推断产品能力。 |
| 控制台 | `index.html` 声明延迟模块，`app.js#installDeferredModules` 加载工作区和草稿，`ConsoleServer` 分发资源。 | 生产入口和独立浏览器夹具均须先加载工作区规则。无新增网络请求。 |
| 构建、配置、部署、工具 | 核对 ProductReactor、AssembleConnectorCatalog、制品、部署断点检查选项。基线有 29 个配置、61 个部署文件、4 个独立 SQL 文件。库结构还依赖 Java 内嵌 SQL。 | 仅盘点。没有删除配置、依赖或手工运维脚本，未演练部署。 |
| 文档与测试 | SDD 双语检查、单元和隔离夹具，见 CG-06。 | 未跟踪草稿不属于候选副本。测试数据由夹具生成。 |

| 格式或入口 | 生产者和消费者 | 处置 |
| --- | --- | --- |
| 保存的连接 | `ConnectionRegistry` 调用 `SavedConnectionV1.encode/encodeCluster` 写入，解密后调用 `decode`，读写涉及角色字段及消息选项。 | 当前写路径仍使用该编码。保留单机和集群的字段边界。 |
| 数据库源 | `DatabaseSourceV1` 读取产品声明并解析选项，`PipelineSources` 用其定位已安装配置。 | 保留描述符和反射路径，不能只依据构造器调用数判断。 |
| 消息恢复 | `MessageRecoveryV1` 加载 `message-recovery-v1.json`，`SkipReceipt`、`SkipPlan` 和 `MessageNoticeCatalog` 使用属性映射。 | 保留历史凭据和缺少产品时的读取语义。 |
| JDBC 运维 | `LegacyJdbcOperations` 读取 `jdbc-operations-v1.json`。配置及诊断依赖稳定属性名和错误前缀。 | 当前制品有 33 份以 `-v1.json` 结尾的 RivoMesh 元数据，名称不代表冗余执行器。 |
| 工作区扩展 | `WorkspaceExtensions` 通过 `ServiceLoader.load` 聚合安装的实现。 | 保留注册与产品差异，未把权限或验证状态并入产品开关。 |

运行节点版本、外部读者、归档存量和回滚窗口均未核实。所查版本入口仍有用途，没有确认可退役的平行业务实现。本批不改变存储格式，无数据迁移。若改动上述格式，应先盘点写者和旧存量，隔离演练、备份、停旧写入、按对象迁移和重放核对，确认旧存量与新增量为零并验证回滚后再删除旧路径。

## CG-02 至 CG-04 实现与反例 / Changes and counterexamples

- **CG-02**。原先 `JdbcCatalogSnapshotProvider`、`PgCompatibleSnapshotSource`、`CoordinatedJdbcSnapshot` 和 `HanaSnapshotSource` 各自读取单表目录、比较完整编码、打开游标、失败时回滚关闭。现在四处都调用 `JdbcSnapshotRows.openVerified`。产品保持原有 `begin()`、目录及游标解码，成功后只有游标拥有连接。异常仍按回滚、关闭顺序附到原异常。MySQL 和 OLAP 的只关闭路径及共享事务保持独立。新增 `JdbcSnapshotRowsTest` 的三个用例验证连接移交、结构漂移、两处失败及清理异常。
- **CG-03**。`WorkspaceResultReferences` 共用截断判断和精确投影比对。受限查询额外拒绝脱敏列，普通执行保留单结果限制。`WorkspaceResultReferencesTest` 在签发器前断言缺列、错序、错误列名、拒绝来源和不明确截断不签发。身份、权限和执行时复核保持独立。
- **CG-04**。原工具栏和草稿各自判断完整性。修复前，向结果注入截断标志或缺失行凭据后，GaussDB、Apache AGE 两个浏览器夹具仍发现编辑入口。现在 `sql-workspace.js` 注册 `RivomeshCanEditGrid`，表格工具栏与 `workspace-drafts.js` 调用同一规则。要求完整列值、唯一有效行凭据和匹配行数。明确的行数限制不影响完整行，空表可以新增。规则缺失时不允许创建草稿。浏览器规则只控制交互，不能替代后端校验。

## CG-05 队列协议 / Queue semantics

| 入口 | 身份和重投证据 | 提交和资源释放 |
| --- | --- | --- |
| ArtemisCdcSource | 队列身份、原生 ID、正文摘要。序号回退触发 NATIVE_ID_MOVED_BACKWARD。 | 复用 OrderedQueueCapture，在接收端提交后确认，关闭时先停止捕获再释放 transport。 |
| ClassicCdcSource | 队列 marker、sequence、JMS ID 和正文组合摘要。回退触发 SEQUENCE_MOVED_BACKWARD。 | 同一捕获循环，确认由自身 transport 执行。 |
| RabbitStreamCdcSource | 按 stream 和 consumer 核对保留范围、已存 offset 和消息见证值。 | 处理 frame 后才可存 offset，另有 credit 释放与取消等待。 |

三者的初始快照都仅提供位置。前两者已有共用生命周期，第三者要处理流保留与流量控制。将三种捕获器合并会混淆确认条件。保留位置解码、摘要、错误码和确认适配。空的 `requireSeparateDatabase` 实现履行 SourceAdapter 的抽象契约，消息源无需 JDBC 同库判断。已核对 `OrderedQueueCaptureTest` 的提交前不确认、重投不重复提交、失败或关闭不确认三项用例，未启动外部消息集群。

## CG-06 复核命令与边界 / Candidate validation

2026-12-30，本机 JBR 21.0.11、Maven 3.8.4，离线使用缓存依赖。候选 JAR 的 SHA-256 为 `851f7db5129c87cae4ae5288320cdbc1eb741c99fcbfe56089f76aee36ed22dd`。本次为开发验证，没有使用 Temurin 发布工具链，不变更产品评级。

| 检查 | 证据 |
| --- | --- |
| 构建 | 下列定向 verify 分别报告 6、6、60 项，0 失败。最后一组初跑跳过 6 项，涉及 ConnectionQueryTest、ConnectionQueryProfilesTest、WorkspaceReaderRolesTest。 |
| 数据库前置条件 | `bash tests/postgres-query-tls.sh` 的 42 项包含上述三个测试类，均无跳过。另跑 `bash tests/fixtures/workspace/table-pages.sh` 11 项通过。重复执行不累加为独立用例。 |
| 前端 | `npm --prefix tests/ui test` 536 项无失败或跳过。Chrome 159.0.8154.113 通过文档、搜索、表格、CSV 与 11 个消息目录夹具。 |
| 制品 | `python3 tests/verify-artifact.py` 通过。GaussDB 离线用例含注册、写计划、身份、回滚、提交结果未知和 100 × 15 预算。 |
| 隔离实库 | H2 TCP 源端、目标端、外部日志和重启续传通过。PostgreSQL 与 openGauss 各自通过限行编辑、空表、过期结构拒绝、受限读取、审批和混合事务回滚。 |
| SDD | 在基线跟踪内容叠加本批文件的隔离副本执行 `python3 tests/sdd-check.py`。原工作树另有未跟踪的 `docs/connector-extension-prompt-draft.md` 指向不存在的 Excel 文件，原样保留。 |

```sh
tests=JdbcSnapshotRowsTest,OrderedQueueCaptureTest,ClassicTransportTest,ClassicAdminClientTest,WorkspaceGridProtocolTest,WorkspaceResultReferencesTest,WorkspacePlanAdmissionTest,WorkspaceExtensionsTest,WorkspaceTablePagesTest,WorkspaceWritesTest,WorkspaceMutationPlansTest,WorkspacePlanRouteTest,ConnectionQueryTest,ConnectionQueryProfilesTest,SqlWorkspaceTest,WorkspaceReaderRolesTest,WorkspaceReadAccessTest
./build/maven -B -o -Dtest="$tests" -Dsurefire.failIfNoSpecifiedTests=false verify
jar="$(python3 build/runtime_artifact.py)"
node tests/ui/browser-fidelity.mjs "$chrome"
bash tests/fixtures/workspace/gauss-grid-offline.sh "$jar"
python3 tests/h2-product-native.py --java "$JAVA_HOME/bin/java" --artifact "$jar" --output "$isolated_output"
python3 tests/fixtures/workspace/pg_grid_matrix.py "$jar" POSTGRESQL
python3 tests/fixtures/workspace/pg_grid_matrix.py "$jar" OPENGAUSS
```

复跑前指定 Chrome 可执行文件 `chrome` 和全新的临时输出路径 `isolated_output`。未验证 SAP HANA、MPP 或各厂商的独立实库快照，也不声称所有连接器均通过实库测试。

### English summary

CG-01 traced live repository consumers of saved connection, database source, JDBC operation and message recovery formats. All 313 provider registrations in 65 application service files resolve to class entries in the candidate archive. This does not attest to live node versions or external installations. No stored format changed.

CG-02 centralized schema drift detection and cleanup in JdbcSnapshotRows for four dedicated transaction owners. CG-03 kept grant and identity checks independent of shared projection checks. CG-04 reproduced toolbar exposure on two console fixtures and moved eligibility to one predicate shared with the lazy dialog. CG-05 retained distinct protocol handling because native IDs, JMS identity and stream offsets have different replay contracts.

CG-06 passed the selected Maven suites after provisioning the missing PostgreSQL prerequisites, 536 UI tests, browser fixtures, artifact checks and isolated H2, PostgreSQL and openGauss scenarios. The SDD check uses a clean candidate copy. The untracked local draft has an unrelated missing spreadsheet link. These are development checks only. No live deployment, database migration, external broker qualification or product regrading took place.

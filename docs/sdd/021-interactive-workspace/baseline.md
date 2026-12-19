# WS-01a · 旧工作区入口与测试索引

基线提交 `aa1f1e42`。路径相对仓库根，接口省略部署前缀和租户路由。表中 V 表示 `/api/v1/connections/{id}`，R 表示 `/api/connections/{id}`。控制台的 `sql-workspace.js` 通过 nativeWorkspace、route 和 execute 分流。以下列出改造时必须保留的行为，不代表新网格写入已实现。

| 路径 | 入口与实际调用 | 已有回归定位 |
|---|---|---|
| 原生查询 | V/sql-databases、sql-catalog、sql-relation → POST V/sql → ConsoleServer → NativeSqlWorkspace.execute。选库、连接修订和允许的角色随请求传入。支持时用 sql/cancel 取消，sql/history 查历史，grid 和 exportCsv 展示与导出返回样本 | tests/ui/console.test.mjs 搜索 `SQL workspace lists discovered databases`、`SQL workspace shows connection marks`。tests/ui/sql-editor.test.mjs 覆盖方言语句边界 |
| 受限查询 | /api/query-connections → R/query-profile、query-catalog → POST R/query → ConnectionQueryApi.execute → ConnectionQueryProfiles.resolve → ConnectionQuery。query/cancel 和 query/history 保持相同身份与连接范围。选库不增加写权限 | WorkspaceReaderRolesTest、ConnectionQueryProfilesTest、ConnectionQueryTest。前端搜索 `GaussDB read-only workspace`、`workspace readers only see` |
| 手写 SQL 提交审批 | workspace-writes.js 的 reviewSql 先 GET V/write-target 核对实际库，再预览并 POST V/write-intents。对 V/write-intents/{id} 发 GET 读取、POST 决策。WorkspaceWriteRequest 的 SUBMIT、DECIDE 分别进入 WorkspaceWrites.propose、decide。另一人审批后由原申请人执行 | tests/ui/workspace-writes.test.mjs 搜索 `reviews exact SQL`、`assigned reviewer`。实库夹具 tests/workspace-write-postgres-native.py 的 delegated_writes |
| 手写 SQL 直接执行 | reviewSql 选择直接执行 → POST V/write-direct → EXECUTE_DIRECT → WorkspaceWrites.executeDirect。失败后依据回执区分回滚和未知结果，不能为了显示成功而换请求 ID 重试 | 同一 UI 测试搜索 `direct and approval paths`、`same direct SQL`、`rolled-back request`。实库夹具 direct_workspace_writes |
| 集群及审计 | ConsoleServer 按 workspaceWriteRouting 分派，RatisWorkspaceWriteRoutes 绑定连接账本所属节点与持久目录。读取与写入分别检查授权，保留 WorkspaceSqlAudit 摘要和受控详情 | TenantSharedBoundaryTest、WorkspaceNotificationsTest、审计测试。三节点夹具 routed_writes 留给 WS-01c |

**重构注意事项**。原生 SQL 编辑器也可以按现有权限执行写语句，不能假设所有 DML 都经过 reviewSql。旧版结构化申请依赖写档案，不能拿手写 SQL 测试代替混合批次测试。WS-01b 已验证无 edit 描述时仍能查看与导出、没有编辑入口，以及历史申请仍能从列表重新打开。WS-01c 需独立采集浏览器冷启动及真实数据库和集群证据。

## WS-01a · English summary

At `aa1f1e42`, native SQL uses NativeSqlWorkspace, restricted reads use ConnectionQuery, and reviewed SQL uses WorkspaceWriteRequest with SUBMIT and DECIDE or EXECUTE_DIRECT. Preserve database selection, scoped cancellation and history, distinct approval, proposer execution, request identity and ledger ownership. Native SQL may also write where authorized. Existing reviewed SQL coverage does not certify editable batches. The table maps each route to its test names. Live fixtures are separate from this inventory.

## 回归记录 / Regression evidence

- U · Node v22.22.3，参见 [implementation.md](implementation.md) 两条 U 命令。19 + 73 passed, 0 skipped.
- J · Corretto 23.0.2, release 21. Run the J command with additional flags `-o -Dh2.bindAddress=127.0.0.1`. BUILD SUCCESS, 77 passed, 6 skipped (ConnectionQueryTest 3, ConnectionQueryProfilesTest 2, WorkspaceReaderRolesTest 1). No Temurin 21 release claim.
- D · 在仅含受版本控制文件和本次改动的临时快照执行 SDD 校验。Untracked draft excluded from snapshot. No business data or external services used for acceptance.

## WS-01b

- [console.test.mjs](../../../tests/ui/console.test.mjs) 的 assertLegacyGrid 覆盖原生和受限结果缺少 edit 的场景。双击和 F2 后检查只读状态，并读取实际 CSV Blob 核对列名和内容。
- [workspace-writes.test.mjs](../../../tests/ui/workspace-writes.test.mjs) 的 legacy committed SQL receipts 用例关闭再打开历史列表，核对 SQL、影响行数、无执行按钮和两次只读请求。
- Legacy grids remain read-only and exportable. Reopening a committed receipt issues only GET requests. JSDOM fixtures, not live browser or cluster evidence.
- 同 WS-01a 的 U、J 和 D 命令。U 20 + 73 passed. J 77 passed, 6 skipped. WS-01c pending.

## WS-01c · 2026-12-19

- Baseline artifact SHA-256 `99d184cacfad18e66b10e706da78685a42fba83b8e8fa91c3189e1827ea13f14`. Corretto 23.0.2, PostgreSQL 17.5, isolated loopback controllers and temporary data directories. No existing user database, topic, replication slot or account used.
- `node tests/ui/workspace-cold.mjs "$CHROME" runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar` 使用全新浏览器配置。单次导航 loadEventEnd 998 ms，登录后点击到工作区可见并进入下一帧 17.1 ms，20 个脚本合计 464761 字节 encodedBodySize。空库本机观察值，不代表生产网络或 P95。退出后删除临时配置、浏览器目录和数据。
- P 命令见 implementation.md，使用独立的 PostgreSQL 17.5 二进制目录、额外参数 `--psql "$(which psql)"`。原测试将只读权限绑定到已退役的独立账号前置条件，且在目录根读取表。现分别断言连接授权、指定 schema、按数据库账号可见性读取、禁止 DELETE、撤权拒绝、历史独立账号兼容。曾观察到 WORKSPACE_WRITE_BUSY，仅对有明确幂等键的申请以原请求短暂重试，保留同键异值冲突断言。取消与 CSV 导出覆盖范围见 WS-01a/b，不将 UI 模拟列作真实三节点操作。

## M0 · 扩展与表单 / Extension and form evidence

- `DataWorkspaces`、`JdbcWorkspaces`、`WorkspaceWriter` 继续负责旧读取和手写变更。构建期兼容资源由 AssembleConnectorCatalog 汇集。新增 WorkspaceExtension 独立使用 ServiceLoader，按产品与能力建立节点内快照，记录版本及实现类。描述不能充当实现。冲突、缺依赖、未知版本和缺失服务各自拒绝。旧实现未注册变更能力时不返回 editActions。
- `WorkspaceExtensionsTest` 通过临时 META-INF/services 与独立类加载器装入、替换、卸载未知提供者，测试无效实现和缺失依赖。内存测试覆盖跨租户、伪造删除、资源撤权、节点离线、键值与消息、搜索与文档、SQL 与分析能力组合。未验证实际产品打包。真实编辑始终关闭，直到来源、授权与事务链路通过。
- `WorkspaceProfileTest` 验证三种标识符引用、非法候选、容量和认证组合。`tests/ui/console.test.mjs` 覆盖未识别视图退回表格、JSON 文本、结果销毁、拒绝提示、扩展函数插入。执行 U 及 `node --test --test-name-pattern='connection|broker|Kafka|Pulsar|ClickHouse|credential' tests/ui/console.test.mjs`。前端 20 + 73，连接筛选 70 通过，筛选有交叉。更新后单独复跑两个表单场景通过。
- 表单快照以 `connection forms apply catalog fields`、`the connection editor saves and clears` 与 `WorkspaceProfileTest` 为准。MySQL 用户名与密码分离，源使用 database/expectedVersion，目标使用 businessSchema/managementSchema。Kafka 明文隐藏账号，SASL 启用时要求账号和密码。Pulsar 使用可选 Token，无用户名和源库字段。独立校验保留、替换、显式清除。中英文标签由 connections.js 的 authFields 映射到现有语言包。敏感值只从输入进入请求。
- 方言路径为 JdbcWorkspaceProvider → JdbcWorkspaces → connection-products → editorOptions。H2 提供版本化候选。原生对象来自当前数据库已加载 schema 和表，受限候选仅来自 readCatalogs 的授权结果，使用现有目录分页。仍需补完版本切换、异步重试和完整端到端验证。

三节点基线 P 最终结果 PASS，49 项，包括授权查询、同键重放、异值拒绝、远程审批、执行器重启、单次提交与复制审计。测试在 finally 中停止临时实例并清理临时数据。J 复跑计入 WorkspaceProfileTest 后 83 通过、6 跳过。工作区新写协议不在本轮实库基线中。

## WS-25a · 迁移边界

| 入口 | 旧行为和责任 | 回归与保留理由 |
|---|---|---|
| sql-workspace.js / dataOperations | 按固定产品名取文件示例，迁移到 fileConnector 和 workspaceExample | 已有文件预览回归，保留旧描述缺示例时的通用 files 请求 |
| connections.js / connectionForm | 产品认证、角色可见性与托管 CA 由产品表单及安全描述负责 | 无字段描述的旧目录仍需要兼容回退，保留凭据三态及角色校验 |
| JdbcWorkspaces / editorOptions | JDBC 提供版本化候选，旧目录通过标识符规则补全 | 旧提供者未声明新版契约时保留 editorDialect、legacyCatalog 和原始语法规则 |
| WorkspaceWriter / WorkspaceWrites | 既有 SQL 申请由原账本和现有写入 SPI 负责 | 历史回执与在途申请必须保持可读，未移除旧协议 |

## WS-21–25 · 核心冻结前核实

- `node --test tests/ui/console.test.mjs tests/ui/sql-editor.test.mjs tests/ui/workspace-writes.test.mjs` 472 passed。JSON 视图只在请求该视图时使用内置模块地址，离线回退后并发重试只加载一次。切租户清理时迟到的 Promise 不重新渲染。核对了中英文重试提示及不受信任的 URL。复测冷启动 342.6 ms，工作区打开 22.4 ms，20 个脚本，464948 字节，单个样本不用于声称加速。
- 表单补测 `workspace form round trip and revision-only probe` 直接校验模拟 HTTP 的创建、保留凭据编辑、按修订探测载荷。ClickHouse 保留多地址及查询参数，Kafka 未启用 SASL 时无账号和凭据，Pulsar 只有可选令牌。CA 版本沿用连接器原有测试。后端 ConnectionRoleBindingsTest 遍历已安装产品检查角色字段、认证策略和凭据回读。实际 Kafka/Pulsar 网络连通性未在本轮测试。
- 追加分页描述后复跑 `node --test --test-name-pattern='SQL workspace lists discovered|SQL workspace discards delayed' tests/ui/console.test.mjs`，版本 1 使用 12 条与反引号，未知版本保留 50 条和原引用规则。受限目录测试同名表按 schema 区分、脱敏列不进入候选、清空视图移除候选。未新增批量拉取对象的请求。
- J 加入 ConsoleAssetsTest、ConnectionRoleBindingsTest、ConnectionRegistryTest、ClickHouseHttpClientTest、PulsarConnectionBindingTest、KafkaConnectionBindingTest，执行 package。125 项中 119 通过、6 跳过。WS-25 清理仅涉及上表已迁移的文件示例分派、认证字段和编辑器引用，保留有调用方的旧描述回退与在途审批。无 CDC 代码改动。

## WS-26 / WS-27

[扩展指南](extension-guide.md) · [English guide](extension-guide.en.md)。按指南在 M0 的独立检出目录复跑，BASE_REF 为 `9b7ed21194335c7765c25026ec33cb9bc23ad57a`。此快照只用于 M0 扩展包测试。后续核心功能开发单独验收。

首次冻结 c8314a25 后，新增 NONE 表单的测试暴露 SQL-only 产品不读取表单。原边界检查报告 AdapterCatalog.java 变化。独立修订 9b7ed211 仅补齐 SQL 角色查找，原角色优先级保留，无产品名分支。按同一 Java 命令重新 package，119 通过、6 跳过。随后两轮安装期间没有更改核心或应用包。

| 检查 | 结果 |
|---|---|
| 保护清单 | 773 个文件，核心 POM、服务声明、共享 UI 三个变异均触发差异，文档对照不触发 |
| 应用包 SHA-256 | 81ba2b0da95de5a40e77bf1cafb387bd63f95388c41254b44273872d02a71843 |
| 平台类摘要 | af036ce17d7fa22eb92846fe43ccba2f5d9b4ddbe05c11049f362c782ab85c9c |
| SPI 摘要 | 4a0ad9cf2e6f5f832e8b0e875ea36e6664f2fb60d74845f80a7368526e7caf56 |
| 公共界面摘要 | 01224a0f8369563b379cbf09cd4ad451f15b7e6961af91c51125e31338359775 |
| 服务摘要 | 4b495aa7e4008b92eecadd66859a7fd393058cc229c91e9fb03fe44c97bd8dc3 |
| 临时产品 | FIXTURE_8FA1B0F10673、FIXTURE_01CCDD0294B4 的 NONE、TABLE、JSON、NONE 均通过，其他产品 ID 列表 hashCode 为 1943328790 |

测试范围为独立 JVM、实际注册和目录、SPI 假数据、视图键、权限拒绝及审计摘要。独立 UI、审计落库和错误版本测试见前述 U、P 和 J。示例不附带数据库驱动，应用 JAR 不含示例实现。临时目录由 TemporaryDirectory 回收。

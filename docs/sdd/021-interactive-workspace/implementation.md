# RM-SDD-021 · 实施手册

[任务入口](tasks.md) · [产品规格](spec.md) · [架构约束](plan.md) · [验收](acceptance.md)

## 每轮怎么做

工作目录为 rivomesh 仓库根，分支为 `feature/021-interactive-workspace`。v0.3 从 **WS-29d** 开始，可并行推进 WS-32b 和设计 WS-34a。按[产品登记表](product-baseline.md)末尾模板记录逐动作证据，每批执行适用的 F 项。WS-11 等待专用分布式环境，禁止在现有业务库试写。后续可直接使用以下指令。

> 继续 RM-SDD-021。先读 implementation.md 和 tasks.md，选第一个依赖已满足且未完成的子项。只实现这一项，先补回归用例，再做最小改动，运行对应检查，更新中英文任务和验收记录。汇报修改文件、验证结果及下一项。不操作业务数据，不发布。

1. 用 `git status -sb` 确认位置和已有改动。按 tasks 中的顺序执行同一父项 a → b → c。检查 requirements.json 中的 dependsOn。对照对应验收行和 plan 中的现状，先用检索确认当前实现。任务入口是定位建议，不要求把逻辑都写在入口文件内。
2. 每个子项完成后，勾选中英文相同编号，记录命令和可复查结果。未完成父项保持未勾，开始实施后将 JSON 和两个验收表的状态一起改为 PARTIAL。没有独立实例或权限时，写清阻塞，继续可独立验证的项。不得借用现有生产槽、用户连接、真实主题或清空已有卷。
3. 所有子项和父项验收通过后，勾选双方 T-WS-xx，状态同步改为 DONE，verification 指向仓库内真实证据文件。证据至少包含版本、测试对象、执行命令、实际断言、跳过项、失败与清理。禁止附凭据或业务原文。WS-19 为 M1 首次发布检查，之后每增一种产品都补跑并追加证据。每轮最后运行 D。
4. 如遇需要扩大权限、降级并发校验、绕过审批、重复提交未知事务或替换公共协议的选择，保持该动作关闭，先登记具体差距。新实现不自动删除旧协议，原有查询、手写 SQL、审批和集群兼容测试必须保留。

## 代码导航

| 代号 | 路径及优先定位点 |
|---|---|
| UI | [控制台](../../../runtime/src/main/resources/console/) 的 sql-workspace.js，检索 refreshCatalog、grid、execute、completionChoices。sql-editor.js 提供编辑器行为，workspace-writes.js 的 reviewSql 是原有 SQL 路径 |
| API | [平台](../../../runtime/src/main/java/io/github/rivomesh/platform/) 的 ConsoleServer 只接入路由，ConnectionQueryApi、ConnectionQueryProfiles、NativeSqlWorkspace 负责各自读取路径 |
| GOV | 同目录 WorkspaceWrites、WorkspaceWriteRequest、WorkspaceWriteStore、WorkspaceWriter、RatisWorkspaceWriteRoutes、WorkspaceSqlAudit。先读 proposedChanges、proposalFields、decide 和路由绑定 |
| SPI | [连接器接口](../../../connector-api/src/main/java/io/github/rivomesh/api/) 的 JdbcWorkspaceWriteProvider、RestrictedJdbcQueryProvider、DataWorkspaceProvider；产品实现见[产品目录](../../../connectors/products/) |
| TEST | [UI 测试](../../../tests/ui/)、[连接器测试](../../../tests/connectors/)、[平台测试](../../../runtime/src/test/java/io/github/rivomesh/platform/)。新增测试名带 Workspace 或 workspace，便于定向运行 |

## M1 协议约定

以下是实现约束和示例字段，当前版本尚未提供这些接口。优先沿用旧版类型与命名。不要将示例直接作为可执行语句。

- **上下文**。每个标签有 tabId、connectionId、revision、database、schema、requestGeneration 和单独的取消句柄。身份或租户切换时销毁旧上下文。请求完成只更新发起它且代次一致的标签。切库先处理草稿。旧执行的回执按操作 ID 查阅，禁止覆盖新结果。
- **读取**。原结果格式保持兼容，新增可选 edit 描述。缺失时只读。目标由服务端绑定到查询结果；每个列 ID 唯一，区别同名标题。列包含数据类型、可空性、默认值、生成规则和动作。行引用绑定查询时的键与冲突证据，不能用数组下标。首批只接受单表、单可靠键、无损字段。禁止根据列名猜测主键、解析展示 SQL 后直接写入、把部分预览当成完整行。
- **草稿**。新行临时 ID 仅客户端关联。原行引用不因排序改变。操作归并顺序为新增后修改合并、新增后删除抵消、反复修改保留最后值、原行删除覆盖编辑、还原原值消除差异。未指定字段保持缺省，显式 null 与默认值分开。敏感值不得进入本地持久缓存。
- **预览**。独立于旧手写 SQL 入口，禁止复用旧请求的 sql 字段输送网格变更。服务端从结果引用校验当前人、租户、连接、修订、库表、字段和行。只接受已知操作和类型，拒绝多目标、重复行、空批、超限及过期引用。SQL 模板、绑定值和执行顺序由同一计划产生。预览不提交写入，不跨用户等待持有数据库锁。

```json
{
  "resultRef": "opaque-result",
  "changes": [
    {"op":"UPDATE","rowRef":"row-a","fields":{"c2":{"kind":"VALUE","type":"BIGINT","value":"9007199254740993"}}},
    {"op":"INSERT","clientRowId":"new-1","fields":{"c2":{"kind":"DEFAULT"},"c3":{"kind":"NULL"}}},
    {"op":"DELETE","rowRef":"row-b"}
  ]
}
```

- **受理**。预览返回 planId、版本、过期时间、可选动作、差异、脱敏参数以及不可执行原因。提交只传计划引用、预期版本、动作、说明和 X-Request-ID。复用现有审批状态，直接执行也须单次认领及持久化回执。预览过期要求重新审阅，已受理的不可变计划独立保存。权限、连接凭据或对象改变后拒绝旧计划。新协议未全节点就绪时显式禁用新增写能力。
- **执行**。一批一连接一库一表一个事务。先校验并认领，再按固定顺序执行，提交前复核授权。保留每条语句的尝试结果与整批最终结果。原值不匹配、影响范围异常、任意语句失败时回滚。已请求提交但无法判断结果时进入 OUTCOME_UNKNOWN，连接或回执恢复不触发第二次写。确认已提交后回读失败只能重读。集群沿用连接账本所有者，不在另一节点重建空账本。
- **表格写入**。应用启动后自动按连接器能力、结果来源、连接权限和已保存账号的数据库权限判断可用操作，无需 JVM 参数。额外数据库需逐库授权。集群仍校验执行节点与版本兼容性。未注册的产品、无法确认行身份的结果保持只读。

## 检查命令

下列命令从仓库根执行。按 CONTRIBUTING.md 使用 Temurin 21，前端依赖首次按需执行 `npm --prefix tests/ui ci`。检查名只说明最低回归范围，必须追加本次新用例，核实实际运行数量。未执行或跳过的用例不计通过。

**D · 规格同步**

```sh
python3 tests/sdd-check.py
git diff --check
```

**U · 工作区前端**

```sh
node --test tests/ui/sql-editor.test.mjs tests/ui/workspace-writes.test.mjs
node --test --test-name-pattern='workspace|read-only|audit|SQL' tests/ui/console.test.mjs
```

**J · 平台及连接器**

```sh
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am \
  '-Dtest=*Workspace*Test,*ConnectionQuery*Test,TenantSharedBoundaryTest,*Audit*Test' \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

**P · 隔离 PostgreSQL 和三节点**。先扩展现有夹具使之覆盖新计划。仅原手写 SQL 流程通过不足以验收。准备候选包 ARTIFACT、PostgreSQL 17 工具目录 PG_BIN 和 JAVA_HOME，使用全新输出目录。

```sh
python3 tests/workspace-write-postgres-native.py --artifact "${ARTIFACT:?}" \
  --pg-bin "${PG_BIN:?}" --java-home "${JAVA_HOME:?}" --verify-ratis \
  --output "$(pwd)/target/ws-$(date +%s)"
```

**R · 产品实测**。先读 [tests/README.md](../../../tests/README.md) 和对应夹具的帮助。找不到对应夹具时新增可重复、显式启用的隔离用例并记录准确运行命令。分布式 GaussDB 须有专用 CN、跨分片测试表和独立账号。消息系统使用独立主题及验证组，执行前后比对位点。无环境只跑契约测试并留 PARTIAL。

**F · 发布回归**。执行 [CONTRIBUTING.md](../../../CONTRIBUTING.md) 内完整 verify 和 UI 测试，复核真实浏览器、单机、三节点及候选产物。此步骤不包含发布。

## M0 扩展路径与检查 A

**定位顺序**。先看 [ProductReactor](../../../build/ProductReactor.java) 如何选产品、[AssembleConnectorCatalog](../../../build/AssembleConnectorCatalog.java) 如何独立汇总 compatibility 资源。再看 [DataWorkspaces](../../../runtime/src/main/java/io/github/rivomesh/cdc/DataWorkspaces.java)、[JdbcWorkspaces](../../../runtime/src/main/java/io/github/rivomesh/platform/JdbcWorkspaces.java)、WorkspaceWriter 的既有加载方式和 ConnectorProtocol 的版本约束。前端从 ConsoleAssets、connections.js、sql-workspace.js 和产品目录内的 compatibility/console 追踪注册到渲染。不可直接修改生成的 JS 或 target 文件。迁移旧脚本时保留已有路径的兼容测试，新产品只提供声明式数据。

**A · 架构验收**。首先在仓库根运行下列盘点命令。第一条只输出已有脚本参数，不能据此判定通过。

```sh
python3 tests/product-bundle-isolation.py --help
rg -n 'ServiceLoader.load|ConnectorProtocol.SPI' runtime/src/main/java
git diff --name-status "${BASE_REF:?}" HEAD -- runtime connector-api connectors build
```

BASE_REF 为迁移已完成、测试产品尚未加入时的基线提交。工作树有未提交改动时另查暂存区、未暂存及未跟踪文件。已有 [隔离测试](../../../tests/product-bundle-isolation.py) 的产品清单固定，可复用其摘要、服务声明和装载断言。WS-26 应增加独立的陌生产品用例并将实际可执行命令写回此处。新增测试夹具使用独立临时目录，禁止在生产产品清单硬编码测试标识。

| 子项 | 必须产出的证据 |
|---|---|
| WS-26a | 固定基线提交、核心 JAR 与公共界面摘要。核对共享模块的编译和运行依赖、服务声明及共享 UI 分派。隔离副本分别注入厂商驱动依赖和产品名分支，两种违规均应被拒，文档中提到产品名不能误判 |
| WS-26b | 无测试包 → 安装随机标识的同类包 → 替换实现 → 卸载。每步重启隔离进程后检查目录、表单、视图、受限读取、拒绝越权、审计及未涉及产品。核心和公共视图摘要不变，聚合目录仅有可追溯的产品差异 |
| WS-26c | 输出可复现命令、版本、每步摘要、成功断言与故意失败的检测项。缺依赖、重复能力、旧版本和混合节点分别验证。测试未运行时保持未完成 |
| WS-27c | 用新标识从模板重新构建并复跑同一检查。临时样本、依赖及测试身份不进入正常发行包 |

**拆分责任**。WS-02 约定接口与内存测试，WS-20 负责装载，WS-24 负责动作交集，WS-21 负责视图，WS-22 负责表单，WS-23 负责目录候选，WS-04 负责光标和语句上下文。WS-25 清理时一条路径一个等价性证据，不能借机删除仍在使用的兼容读逻辑。WS-26 通过后才进入主要交互开发，WS-27 可独立进行。

### WS-26 与 WS-27 实际验收入口

见[扩展指南](extension-guide.md)与[基线记录](baseline.md)。在独立检出的 M0 源代码上使用同一份完整应用包运行两个检查。扩展验收期间禁止替换基线。

```sh
python3 tests/workspace-extension-boundary.py --base "${BASE_REF:?}" --artifact "${ARTIFACT:?}"
python3 tests/workspace-extension-install.py --artifact "$ARTIFACT"
```

### 连接账号与表格写入

结果来源、计划和执行分别通过产品 SPI 注册。PostgreSQL 与 openGauss 共用 JDBC 来源核对和计划构造，产品保留各自的系统目录和事务约束。MySQL 只注册表格写入路径。服务端在预览、提交与执行阶段校验连接修订、授权和物理表身份。每批最多 16 行。无权读取必要元数据时保留查询能力。

使用隔离实例核对 HTTP 查询、计划、混合事务、冲突回滚及最终行值。分布式 GaussDB 的目录采样和断连验收分开执行，详见 interactive.md。

```sh
python3 tests/fixtures/workspace/mysql.py "$ARTIFACT"
python3 tests/workspace-write-opengauss-native.py --artifact "$ARTIFACT" --output target/ws021oggrid.json
```

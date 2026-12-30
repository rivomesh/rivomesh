# RM-SDD-023 第二批验证记录 / Batch two verification

基线 `d0276c4979a35b4c7bc01a5b23ef9b39f9866429` 加第一批工作树。候选应用包为 340558776 字节，SHA-256 为 `8e25d8497489b53301fd95ad3c29abdb7175b3cc1c1956528eaad6550ad7a4a1`。以下隔离测试使用该文件，PolarDB 模拟例外。

## CG-07 至 CG-09 处置 / Changes

| 编号 | 原入口及风险 | 合并后的职责与保留项 |
| --- | --- | --- |
| CG-07 | `JdbcGridWriter.executeGrid` 和 `MysqlGridWriter.executeGrid` 分别维护提交状态及异常翻译。回包丢失可能被错误解释为可重试。 | 两个入口委托 `JdbcGridTransaction.runGrid`，按顺序开启、核验、执行、复核、检查授权、提交。提交开始后出现异常返回 `OUTCOME_UNKNOWN`。共用关闭与回滚处理。MySQL 的库名检查、匹配行计数、锁与公钥选项仍在产品侧。 |
| CG-08 | 两个 `apply` 各自处理影响行数、警告、参数与 SQLState。 | `executeMutation` 统一执行和记录证据。保留 TiDB 的警告筛选、各产品事务参数、通用列比对及 MySQL JSON 回读。没有把 JSON 归一化规则用于其他方言。 |
| CG-09 | `ConsoleServer` 在签发前后分别调用 `editing`，并自行遍历结果列。 | 先检查可用的 planner，再签发凭据。`NativeSqlWorkspace.Execution.verifiedActions` 只判断签发结果允许哪些动作。`WorkspaceExtensions.editing` 最后一次性核对产品声明及操作者权限。估算和账本冲突不返回编辑操作。审批、执行阶段仍独立复核。 |

SPI 仍由 `JdbcWorkspaceWriteProvider` 分派。通用写入器接收 Transport，MySQL 系列沿用接口默认转发的布尔重载。普通批量写入声明没有随共用事务逻辑继承给 MySQL。打包后从 ServiceLoader 加载并断言 MySQL、MariaDB、Percona、PolarDB、OceanBase、TiDB、SQL Server、H2 的表格、删除、DDL 和批量标志。这个检查不代表八种产品都经过实库测试。

## CG-10 测试与限制 / Validation

- 定向 Java 构建覆盖 13 个测试类，首次 65 通过、6 跳过、0 失败。含 6 个新事务测试及 8 个结果凭据测试。补齐 TLS 和分页环境后分别 42 和 11 通过，覆盖原先跳过的 6 项。两次补跑有重复用例，不叠加统计。
- UI 测试 536 通过，0 失败，0 跳过。Chrome 159 通过文档、搜索、表格、CSV 和 11 个目录夹具。
- `grid-scalars.sh` 通过 22 个产品的增删改计划检查，以及 H2、通用 JDBC 对 H2、PostgreSQL、MySQL、MariaDB、Percona 六条路径的增删改、精度、过期行拒绝和回滚。GaussDB 通过离线注册、计划、身份、提交不确定和快照预算检查。
- PostgreSQL、openGauss 隔离验证通过默认库和指定库、源端和目标端、空表插入、限行预览、审批、权限限制、结构漂移和原子回滚。PostgreSQL 还覆盖提交结果未知、拒绝重放、权限撤销与复制槽连续性。
- TiDB v8.5.4 通过只读快照、权限撤销、独立审批、过期计划和混合写入回滚。使用 UniStore，仅验证 SQL 行为。
- PolarDB 夹具首次缺少镜像。拉取 MySQL 8.0 后，使用夹具的临时 JAR 副本替换产品识别标志，通过审批、空表、过期计划、事务回滚、权限撤销和凭据轮换测试。未连接 PolarDB 云端。
- OceanBase CE 4.4.2.1 第一次进入审批流程时，旧夹具在组合断言处失败，无法从该次日志区分回执状态和回读不符。相同候选包在两个全新租户上连续通过查询、授权撤销、独立审批、发起人执行、空表写入、结构变化拒绝、混合回滚和大小写冲突。首个异常原因未核实。
- 审批夹具的组合断言现分为提交状态和行回读两项。用提交成功、提交后行不一致、回滚、结果未知四种输入核对，后两种不发起回读。失败输出仅含状态和错误码，不打印行值。

### 全量构建

独立副本按物理临时目录设置 `JAVA_TOOL_OPTIONS=-Djava.io.tmpdir=...`，执行 `./build/maven -B -o -s build/settings.xml verify` 与 `python3 tests/verify-artifact.py`。62 个模块成功，按 Maven 模块汇总并与 256 个测试类日志交叉核对，1,499 项中 1,459 通过、40 跳过、0 失败、0 错误。仅扫描常规 target 目录会漏掉应用模块的 1,383 项。独立构建包 SHA-256 为 `f7d1b0ee1c51aebdcaedfd5bf0116b093885cee1b62143bcf67b9c2c64445db3`。两个构建分别通过制品检查，场景测试证据只绑定文首候选包。

跳过的 `ConnectionQueryTest` 3 项、`ConnectionQueryProfilesTest` 2 项及 `WorkspaceReaderRolesTest` 1 项在上述隔离环境通过。其余 34 项本轮未执行，按类列出如下。

`ClickHousePipelineIntegrationTest` × 3、`ConnectionRoleChecksTest` × 1、`GapVerificationServiceTest` × 6、`GaussCnTenantAcceptanceTest` × 1、`GaussDbDdlBatchTest` × 1、`JdbcSinkIntegrationTest` × 1、`JournalIntegrationTest` × 1、`ManagedWriterTransactionTest` × 3、`MessagePipelineIntegrationTest` × 1、`Mysql84ProfileTest` × 1、`MysqlCdcSourceIntegrationTest` × 2、`PipelineClusterIntegrationTest` × 1、`PipelineConsoleIntegrationTest` × 1、`PipelineGroupIntegrationTest` × 1、`PipelineIntegrationTest` × 1、`RedisMessagePublisherIntegrationTest` × 5、`TenantMigrationTest` × 1、`TenantPostgresRecoveryTest` × 3。

`python3 tests/sdd-check.py` 在索引副本叠加本批及第一批改动后通过。直接检查工作树时，未跟踪的 `docs/connector-extension-prompt-draft.md` 引用了缺失的 `RivoMesh_扩展连接器资源清单.xlsx`。保留该个人草稿，未修改检查器的链接规则。

## 版本和回退 / Version boundary

| 入口 | 存量、读写与迁移 | 回退 |
| --- | --- | --- |
| 工作区写入 | 请求、SPI 版本、审批账本与证据结构不变。运行中节点版本和线上存量未核实。本批无需转换存储或移除旧读取器。 | 一并撤回共用事务类、两条调用路径、TiDB 覆写及相关测试。已提交的业务写入不能通过回退代码撤销。 |
| 工作区读取 | 可见结果与凭据格式不变。未变更用户授权、历史任务、断点及消息恢复格式。 | 同时回退控制台、结果模型和扩展的操作判断。 |

本批修改了核心模块，扩展专用的零核心差异检查不适用。未发布、未部署、未迁移现场数据、未修改产品验证等级。第一批识别出的在用版本见[前次记录](verification.md)。

## 复跑方式 / Reproduction

使用 JDK 21。下列命令的数据库夹具使用本机隔离实例。全量构建在临时目录检出索引、叠加本次源代码并将 JVM 临时目录设置为物理路径后执行。SDD 检查同样隔离未跟踪的个人文档。

```sh
./build/maven -B -o -Dtest=JdbcGridTransactionTest,JdbcSnapshotRowsTest,WorkspaceGridProtocolTest,WorkspaceResultReferencesTest,WorkspacePlanAdmissionTest,WorkspaceExtensionsTest,WorkspaceTablePagesTest,WorkspaceMutationPlansTest,WorkspacePlanRouteTest,SqlServerGridPlanTest,WorkspaceReaderRolesTest,ConnectionQueryTest,ConnectionQueryProfilesTest -Dsurefire.failIfNoSpecifiedTests=false verify
python3 tests/verify-artifact.py
jar=$(python3 build/runtime_artifact.py)
bash tests/fixtures/workspace/gauss-grid-offline.sh "$jar"
bash tests/fixtures/workspace/grid-scalars.sh "$jar" PLANS H2_DATABASE JDBC POSTGRESQL MYSQL MARIADB PERCONA_SERVER
bash tests/postgres-query-tls.sh
bash tests/fixtures/workspace/table-pages.sh
python3 tests/fixtures/workspace/pg_grid_matrix.py "$jar" POSTGRESQL
python3 tests/fixtures/workspace/pg_grid_matrix.py "$jar" OPENGAUSS
python3 tests/fixtures/workspace/tidb.py "$jar"
python3 tests/fixtures/workspace/polardb_sim.py "$jar"
npm --prefix tests/ui test
node tests/ui/browser-fidelity.mjs "$chrome"
```

OceanBase 使用本机镜像 ID 而非可变标签，单独启动临时租户。首次默认存储启动退出，后续以临时存储复跑。命令中 `chrome` 为本机 Chrome 可执行文件。

```sh
OB_TEMP_STORE=1 PYTHONPATH=tests/fixtures/workspace python3 - "$jar" <<'PY'
import sys
from oceanbase import docker, isolated_tenant, verify
image = 'sha256:8e9c9b91bff288ca574ed414c047356744a645c0a2f149c711c18faebf5ef4ae'
with isolated_tenant(local_image_id=image) as (cid, sql, password, _):
    verify(sys.argv[1], docker("port", cid, "2881").split(":")[-1], password, sql)
PY
```

## English summary

CG-07 and CG-08 share transaction ownership, commit ambiguity handling, affected row checks and statement evidence between JDBC and MySQL grid edits. Both SPI dispatch paths and dialect-specific checks remain intact. CG-09 derives actions from a single signed result before evaluating permissions once. No stored format, deployment or product verification grade changed.

CG-10 passed all 62 Maven modules, both artifact checks, 536 UI tests, Chrome fixtures and the isolated grid checks above. Of 1,499 Java cases, 1,459 passed and 40 were skipped in the full build. Six skipped cases passed separately. PolarDB used a modified temporary MySQL simulation. The first OceanBase approval assertion failed without a diagnostic code. Two fresh tenants subsequently passed on the same candidate. The initial cause remains unknown. The SDD check passed in an isolated copy. An unrelated untracked draft has a missing spreadsheet link in the working tree.

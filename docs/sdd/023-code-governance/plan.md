# RM-SDD-023 实施顺序

## 第一批

1. CG-01 在基线核对生产入口和历史格式。只读检查仓库，不以命名判定废弃。发现旧写者时先登记迁移范围、备份、演练、切换和回滚条件，未核实前保留读取器。
2. CG-02 在 JdbcSnapshotRows 收拢四处独立事务的结构检查和失败清理。产品继续负责开始事务、读取目录和创建游标。不得改变共享事务和只关闭连接的路径。
3. CG-03、04 分别复用服务端签发条件与浏览器编辑条件。保留服务端独立复核、延迟加载、旧响应拒绝策略和审计字段。
4. CG-05 检查三种队列。不得改变消费位置、确认时机、队列身份及重投。CG-06 按相同代码构建、回归和保存证据。
5. 每批按文件回退到变更前的实现与测试，不覆盖其他本地改动。无数据格式变更。新增发现另列，不扩大本批。

## 第二批

先核对 SPI 分派与产品覆盖，再合并写入事务和执行证据。查询操作由结果模型给出，权限仍由工作区扩展核定。用隔离库验证，不更改旧协议、存储、线上数据或验证等级。回退时一并撤销基类及其调用方改动。

## 第三批

先在独立目录保留前两批基线并复现额外连接，再合并逐表读取和位置校验，最后复用 MPP 与变更表目录。产品保留事务配置、方言、身份和反馈环路判断。回退共用快照流程时同时回退四个调用方。不得重写断点、变更当前部署或调整验证等级。

## 第四批 · 全仓治理收尾

[范围与标准](spec.md) · [实施与回退](plan.md) · [任务清单](tasks.md) · [验收表](acceptance.md)

### 执行边界

从 `d0276c49` 加前三批工作树开始。CG-16 至 CG-39 是同一批的 24 个验收点，按依赖连续执行，共用一次集成验收和一份最终报告。前三批的 DONE 和原验证记录保持不变。沿用 SDD 001、003、004、006、013、015、016、018–022 的恢复、路由、扩展、权限、文件、消息、租户和保真契约。禁止新增连接器、改采集协议、提高验证等级或引入新框架。

1. 先做 CG-16、17，冻结工作树清单和版本决策。保存分支、提交、差异、工具版本、基线失败和候选 JAR 摘要。仅纳入已跟踪源码与明确属于前三批的改动。用户草稿、凭据、本机配置和业务数据不入包。生成物从生成器和发布清单核对。
2. 执行 CG-18 至 CG-35。按依赖先固定反例再改代码，每处修改后跑相关测试。CG-18 管通用残留，领域任务负责各自实现，按符号只登记一次。允许独立回退。发现依赖旧数据的删除动作统一交 CG-36、37，先完成本项其他工作。CG-31 和 CG-32 只处理无历史依赖的清理，保留的别名及升级分支由 CG-37 最终复核。
3. CG-36、37 只处理 CG-17 确认的版本对象。CG-38 随改动同步资料，最后复核。某项受阻时登记原因并继续其他可执行工作，CG-39 汇总一次。新发现另记，不加号、不拆批。若影响安全或正确性，阻止对应项关闭。
4. 只按实际证据更新 `requirements.json`、双语任务与验收表。NEW 为未开始，PARTIAL 为未满足验收或受阻，DONE 要求全部依赖和本项条件通过。无候选时须有范围、检索、动态反证及验证结果。条件未触发须附逐对象判定。不得将未核实写成不适用。

### 删除与抽象规则

- 每个候选记录文件和符号、使用者、触发路径、价值、维护成本、风险、排除证据、决定及测试。除静态引用外，逐项追踪反射与注解、SPI 与外置 JAR、启动与退出、监听与定时补偿、序列化属性、配置与生成资源、外部 API 和浏览器动态键。确认无用即连同注册和调用直接删除，不留注释实现或废弃目录。
- 对重复代码对照输入、输出、错误码、权限、事务、重试和所有权。记录旧调用链、唯一事实来源、新调用链、保留差异及反例。优先删中间层或复用现有函数。产品方言、位点语义和确认时机留在适配器。核心只依赖既有契约，不按产品名扩充分支。前端提示与服务端授权独立。
- 清单按实际来源取并集。检查 `connectors/products` 的 13 个类别、全部子模块与配置档、`connectors/jdbc`、兼容资源、SPI、运行目录和外置插件。分别标明已实现、可选、仅规划和未核实。关系与分析型含共享驱动的 MariaDB、Percona、PolarDB、TiDB、Oscar 及 Gauss 系列。核对 Redis 与 Redis Streams、RabbitMQ 的不同角色及共用搜索模块的 OpenSearch 与 Elasticsearch。API、SaaS、IoT、可观测性、时序即使只有目录声明也要列出。每个产品填源端全量、增量机制与前提、源端和目标端各自操作、消息收发、工作区及证据，不用目录数代替产品数。

### 版本切换与回退

默认只在仓库与隔离副本执行。CG-17 对每个对象登记运行节点、活跃或暂停及失败任务、归档、读写方、格式、存量及新增量。当前唯一路径继续使用。纯代码重复且无存量差异可直接合并。涉及未核实写者、存量或外部读取者时保留兼容入口，阻塞相关退役。

若有旧数据，先验证可恢复备份和旧制品，核实空间、映射、回滚窗口、停写人及切主顺序。复用适用迁移工具，隔离演练通过且另获现场授权后，排空在途事务和消息、锁定写入、防止旧写者重入，再按对象记录进度。映射冲突或提交未知立即停写核对。禁止直接改写 Ratis 日志、复制槽和位点。核对全量、采集、应用、待投递、授权及回执，验证重启和历史恢复后再退役。已有新写入时先回放差异或反向转换，禁止用旧备份覆盖。无格式变动时按调用方与共用代码一起回退，保留他人改动和业务进度。

### 逐项定位与测试

路径以仓库根目录为准。Java 符号按类名定位，前端脚本在 runtime/src/main/resources/console，浏览器夹具在 tests/ui。表中为优先检查入口，脚本参数依测试指南和各自入口确定。

| 任务 | 代码与资源入口 | 验证入口 |
| --- | --- | --- |
| CG-16 | `d0276c49 · git ls-files · META-INF/services · Main · ConsoleServer · ProductReactor` | `git diff --name-status · tests/verify-artifact.py` |
| CG-17 | `ConnectionRegistry · SavedConnectionV1 · DatabaseSourceV1 · LegacyJdbcOperations · MessageRecoveryV1 · ConfigurationVersions` | `ConnectionRegistryTest · tests/message-connector-legacy.py` |
| CG-18 | `connector-api/src/main · connectors/**/src/main · runtime/src/main/java · tools` | `*Test.java · tests/verify-artifact.py` |
| CG-19 | `PipelineMain · PipelineControls · AgentDirectory · TaskWorker · OwnerWorkerLease · DurableCommands · RatisTaskCommands` | `WorkerShutdownTest · RatisRoutedCommandsTest · tests/ratis-worker-recovery.py` |
| CG-20 | `AccessControl · AccountGrants · BrowserSessions · TenantDirectory · AuditStore · WorkerJdbcTrust` | `TenantAuditTest · ConnectionRoleBindingsTest · tests/ui/browser-secret-audit.mjs` |
| CG-21 | `PipelineEngine · PipelineReconciliation · SourceCaptureRecovery · SourceSchemaReview · SnapshotDispatcher · TargetOwnership · JournalStores` | `PipelineProgressTest · LocalJournalCheckpointRecoveryTest · tests/checkpoint-inspection-native.py` |
| CG-22 | `connectors/jdbc · relational · analytical · PipelineSources · PipelineSinks` | `JdbcGapVerificationTest · tests/outbox-recovery.sh · tests/connection-workspace-greenplum-native.py` |
| CG-23 | `messaging · MessageRecoveryV1 · MessageResourceCatalog · DurableMessageRecovery` | `MessageConnectorsTest · tests/message-source-external.py · tests/rabbit-stream-source-native.py` |
| CG-24 | `nosql · graph · search · vector · lakehouse · PipelineFileSnapshots` | `tests/fidelity/{Mongo,Redis,Index,File}Pair.java · tests/redis-provider-boundary.py` |
| CG-25 | `FidelityProvider · PipelineFidelity · FidelityEvidence · native-rows` | `PipelineFidelityTest · tests/fidelity/check-pairs.sh` |
| CG-26 | `WorkspaceExtensions · NativeSqlWorkspace · NativeDataWorkspace · MessageWorkspace · WorkspaceMutationLedger · RatisWorkspaceWriteRoutes` | `WorkspaceReadAccessTest · WorkspaceMutationLedgerTest · tests/workspace-stream-browser.py` |
| CG-27 | `index.html · app.js#installDeferredModules · ConsoleAssets · ConsoleServer · ConnectionQueryApi` | `console.test.mjs · workspace-cold.mjs · browser-smoke.mjs` |
| CG-28 | `connections.js · sql-workspace.js · workspace-*.js · configuration-editor.js` | `workspace-writes.test.mjs · browser-workspace-writes.mjs · browser-key-value.mjs` |
| CG-29 | `app.css · connection-metrics.css · theme.js · brand/ · compatibility/console` | `browser-layout.mjs · browser-workspace-accessibility.mjs · browser-editor-profiles.mjs` |
| CG-30 | `AdapterCatalog · ConnectorProductDetails · BuildQualification · *CapabilityCatalog · connector-catalog.json · product-details` | `tests/workspace-capability-report.py · tests/workspace-release-audit-test.py` |
| CG-31 | `config/ · Config · PipelineConfig · ClusterConfig · ConfigurationDocuments · ConnectionFormProfile` | `PlatformConfigurationTest · PipelineConfigTest · configuration-bindings.test.mjs` |
| CG-32 | `tests/**/*.sql · ControlStoreJdbcDialect · JdbcJournal · JdbcSchemaMigrationTask · connectors/` | `tests/tenant-upgrade-docker.py · tests/mysql-schema-migration-run.py` |
| CG-33 | `pom.xml · **/pom.xml · build/ · META-INF/services · NOTICE` | `tests/verify-artifact.py · tests/workspace-extension-install.py · tests/provider-release-gate.py` |
| CG-34 | `Dockerfile · .dockerignore · deploy/ · tools/ · build/runtime_artifact.py` | `tests/deployment-check.py · deploy/development/verify.py` |
| CG-35 | `**/src/test · tests/ · tests/ui/package*.json · tests/fixtures · tests/README.md` | `tests/workspace-fixture-guards.py · tests/release-inventory-test.py · Maven · npm` |
| CG-36 | `TenantMigration · TenantRoleMigration · JournalObjectMigration · LocalJournalNamespaceMigration · JdbcTargetReceiptMigration` | `TenantMigrationTest · tests/local-journal-migration.py · tests/ratis-authorization-migration-native.py` |
| CG-37 | `CG-17 · CG-36 · AssembleConnectorCatalog · ProductReactor · compatibility/` | `tests/verify-artifact.py · tests/tenant-upgrade-docker.py · tests/message-connector-legacy.py` |
| CG-38 | `README.md · CONTRIBUTING.md · docs/ · tests/README.md · LICENSE · NOTICE` | `tests/sdd-check.py · tests/prepare-release-documents-test.py` |
| CG-39 | `CG-16 … CG-38 · docs/sdd/023-code-governance` | `Maven verify · npm test · tests/sdd-check.py · tests/verify-artifact.py · tests/deployment-check.py` |

### 一次集成验收

在候选源码的独立物理目录执行，使用 Temurin 21、tests/ui 指定的 Node 版本和 Helm。记录完整包哈希，裁剪包和外部扩展分别留摘要。先确认基线失败，禁止放宽断言或把跳过算作通过。

```sh
set -eu
mvn -version
test_tmp="$(pwd -P)/target/test-tmp"
mkdir -p "$test_tmp"
JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=\"$test_tmp\"" ./build/maven -B -s build/settings.xml verify
npm --prefix tests/ui ci
npm --prefix tests/ui test
python3 tests/sdd-check.py
python3 tests/verify-artifact.py
python3 tests/deployment-check.py
git diff --check
```

上述命令覆盖集成基线。根据变更运行表内的浏览器、实库、重启与迁移用例，保留既有测试层级。仅扩展变更才使用 tests/workspace-extension-boundary.py 的独立基线检查。缺少环境时列出实际阻塞路径，未经授权不部署。

最终报告按编号提交模块覆盖表、候选处置表、抽象前后对照、版本迁移表和测试汇总。列明成功、失败、跳过、代码完成、隔离验证、现场切换、旧路径移除及发布验证。仅记录脱敏摘要，不写入业务行或凭据。

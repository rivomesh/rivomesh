# RM-SDD-022 · 设计与执行交接

[规格](spec.md) · [任务](tasks.md) · [验收](acceptance.md) · [基线](baseline.json) · [English](plan.en.md)

## 接手第一步

01–30 已完成开发验收。见[集成及恢复记录](implementation-tests.md)、[七种产品同构回读](native-pair-tests.md)、[五项路径验收](route-tests.md)、[关系库行镜像验收](sql-tests.md)和[MySQL 兼容系列验收](mysql-variant-tests.md)、[分析型数据库](analytics-tests.md)、[消息协议](broker-tests.md)。FD-30 [开发验收](release-tests.md)于 2026-12-30 关闭。候选包 b6b805b0 仍缺 GaussDB 三项和 PolarDB MySQL 五项实测，发布阻塞。以下保留原始执行顺序。

先读 [requirements.json](requirements.json) 的状态和依赖，再读 [逐产品清单](../021-interactive-workspace/fidelity-review-20261229.md)。第一批按 02 → 03 → 04、05 实现，03 后可做 29。首个闭环用 GaussDB → PostgreSQL 与 GaussDB 同构对照，连接 06、28、29。只使用隔离夹具，不改动 test222 等运行任务。不要为演示重置复制槽、清理日志或替换既有检查点。

|阶段|工作与退出条件|
|---|---|
|M0 基础|01–05。先写失败测试，证明现有默认转换在严格模式不能隐式通过。完成描述往返、拒绝规则、旧任务升级和崩溃恢复。|
|M1 首批路径|06–08、14、15、17、18、28、29。SQL、BSON、键值和消息各有正反例、真实目标回读及控制台预览。|
|M2 产品扩展|09–13、16、19–24。每组按 baseline.json 的 owner 分产品交付，逐条记录源路径、目标与未验场景。|
|M3 工作区及预留领域|25–27。独立读写、指标及权限测试。预留领域仅做契约样例。|
|M4 发布|30。持续积累证据，最终按同一候选版本重新核对，未实测范围保持发布阻塞。|

## 实现边界

1. 在 [connector-api](../../../connector-api/src/main/java/io/github/rivomesh/api/) 复用 ReplicationProfile 的能力、采集机制、操作、前提与衔接，扩展 JdbcTargetPairing 与非 JDBC Provider。Provider 提供能力和原生比较器，核心负责协商与判定。旧 Provider 使用兼容默认值。禁止按产品名扩大核心分支。
2. FD-02 先定义可版本化的值对象。用定长二进制尾零、嵌套 BSON、重复二进制消息头及未知扩展编写往返测试。保留 [TableSchema](../../../connector-api/src/main/java/io/github/rivomesh/cdc/TableSchema.java) 和原有 Cell 兼容读取。不要让新字段改变旧任务的序列化、哈希和原始事件 ID。
3. FD-03/04 让 [ProjectionPreview](../../../runtime/src/main/java/io/github/rivomesh/cdc/ProjectionPreview.java)、[TargetConversion](../../../runtime/src/main/java/io/github/rivomesh/cdc/TargetConversion.java)、[JdbcSink](../../../runtime/src/main/java/io/github/rivomesh/cdc/JdbcSink.java) 及原生目标共用不可变计划。示例反例包括缺日志解码器的变长列、键比较规则变化、第二目标不支持删除。原因码、字段路径和建议同时返回。
4. FD-05 在 [PipelineConfig](../../../runtime/src/main/java/io/github/rivomesh/PipelineConfig.java) 区分未指定的存量配置与新建默认值。保留 preserveNativeTypes、nativeTypeProfile 的既有行为。新旧选项冲突报错。新计划摘要包含身份、模式、类型定义、规则版本、前提及目标差异，排除凭据与易变统计。先只读比较，再决定能否续传。不可兼容时保留旧链，显式新建基线，提供回退路径。
5. FD-17 起区分输出契约 RAW、NATIVE、PAYLOAD_ONLY、SCHEMA_AWARE、ENVELOPE、CUSTOM 与保真策略。原件保留，解码作为独立视图。禁止把内部事件壳当业务载荷。TTL 按绝对过期点核对，目标 ID、去重和重复投递分开验收。工作区不得确认生产消息。沿用只读、变更申请、审批、直接执行及租户资源范围，无每类型开关。
6. FD-28/29 由服务端生成同一结果供 UI、API、CLI、Worker 使用。对新增、修改、复制任务与旧配置导入分别测试。原有任务仅可显式迁移。工作区预览显示截断、脱敏和单位，错误写入不能清除原值。

## 最小接口草图

```text
Scope = product + version + dialect + topology + stableResourceId + revision
Descriptor = shape + nativeDefinition + logicalType + parameters + children + encoding
Route = sourceScope + captureRoute + handoff + sinkScope + applyMode + contract
Decision = route + fieldPath + stage + dimension + grade + conditions + reason + remedy
Plan = policy + version + decisions[] + transformations[] + exclusions[] + digest
Delivery = identity + orderScope + transactionScope + ackPoint + replay + dedupWindow
Evidence = route + planDigest + buildDigest + fixture + stage + operation + result + report
```

## 每次交接

按任务 ID 记录改动、测试命令、证据位置、剩余阻塞和下一个可执行项。同步更新 requirements.json、中英文规格、任务、验收。先运行对应夹具，再从仓库根目录执行 `python3 tests/sdd-check.py`。文档校验只验证追踪关系。运行时构建和回归遵循 [CONTRIBUTING](../../../CONTRIBUTING.md)。商业实例缺失时保留发布阻塞，转到其余可执行项。

## 冻结范围与修改域

执行 `python3 tests/sdd-check.py` 时会校验 [范围摘要](scope.sha256)。摘要覆盖结构化需求、产品基线、双语判定规则、任务正文和下表。仅更新进度、勾选、证据和交接记录无需修改摘要。不得因检查失败直接重算摘要。

v0.1 在实现和验收阶段均冻结。下表是允许修改的生产代码边界。每项可改自己的测试、夹具、文档和证据。发现冻结断言未满足属于本项缺陷。发现额外需求只在交接记录列为候选，不能追加任务、扩大 AC 或作为本期阻塞。确需变更时另提版本差异、受影响 ID、原因和测试，取得用户确认后再改基线。禁止把核心重构、依赖更新和额外部署夹带进产品项。

|修改域|允许职责|禁止事项|
|---|---|---|
|docs / release|盘点、测试与证据工具|修改运行逻辑、硬编码通过|
|SPI|FD-02、17 仅在 connector-api 增加兼容的可选接口与通用值对象|厂商类、SDK、协议解析、按产品分支、破坏旧 Provider 的必实现方法|
|policy / planner / replay|FD-03–05 仅在通用协商层、预览和执行入口、指纹及日志边界做必要接线|产品 ID 判断、类型名列表、方言 SQL、产品回退逻辑、核心引入厂商依赖|
|SQL / analytics / document / key / wide / broker / mapping / graph / search / vector / file|仅对应 connectors/products 产品与其注册资源。已有同族共享逻辑可放 connectors/jdbc 对应方言模块，跨协议使用两端 Provider 暴露的契约|修改 runtime、connector-api 或其他产品，新增核心开关和全局路由分支|
|contract|仅测试 Provider 和契约夹具|注册虚拟生产产品|
|workspace / console / catalog|FD-26–29 仅在对应工作区、任务、目录投影、客户端及所属 Provider 接线，由描述驱动|前端按产品硬编码判定、绕过服务端复核、增加每类型授权|

每项开始和结束分别记录变更文件，按本项增量检查，保留其他未提交工作。产品任务若缺公共扩展点，只登记依赖缺口。已约定接口的缺陷回归原基础任务，新增接口须另行评审。不得把阻塞变成绕过 SPI 的理由。验收只核对[固定条件](acceptance.md)。每组首次执行前按清单拆分为“任务 ID + 源 ID + 路径 ID + C 编号 + 样例”，同一编号可复用证据。没有为新增类型自动扩展测试的义务。

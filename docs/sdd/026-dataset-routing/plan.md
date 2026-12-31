# RM-SDD-026 · 实施计划

[规格](spec.md) · [任务](tasks.md) · [验收](acceptance.md) · [English](plan.en.md)

## 约束与示例

基线为 main 的 f4b7f09e。新任务在现有「表级路由」内增加默认折叠的「高级分片与合并」。不增加必经步骤。未启用时省略整个配置，沿用 TableRouting、旧指纹、分片、回执和断点，行路径不增加计算。保留 TABLE_ROUTE_COLLISION 和旧 PostgreSQL 原生 HASH 分区、跨库 floorMod 的区别。已有任务变更须经显式切换。

例如将两个连接下的 orders_00 至 orders_63 合入 ods_orders。预览逐一列出物理来源，确认后冻结。可只合并，也可再按业务月和租户桶分布。入湖时一个数据集可含多个不可变文件，用同一清单发布。验证时读取该批文件中的实际记录。当前 CSV 和 Parquet 只支持快照，Parquet 还限制输入类型和自定义路由。首个文件合并路径使用其已支持的 PostgreSQL 快照来源。禁止借用文件输出承诺湖表 CDC。本期不新增湖表产品或调整消息投递。

## 01–10 · 编译与版本

- SourceSelection 唯一标识来源、库、模式和表。LogicalDataset 指定合并模式 NONE、UNION_ALL（快照保留每行）、KEYED_MERGE（当前态）或 CHANGELOG（追加历史）。分布方式 SINGLE、SHARDED、NATIVE_PARTITION 与合并正交。1→1、1→N、N→1、N→M 从来源和输出推导。
- 先映射逻辑列，默认严格同型，显式并集才允许补空或确定性默认值。显式映射须满足原生类型保真约束。编译时绑定逻辑字段类型及顺序。规则提供方按类型和版本注册，新增类型提供参数、编译器、稳定向量和预览说明。只运行可信注册的纯函数，不接受用户脚本。逻辑路径是有序片段列表，不拼接用户输入生成 SQL。
- MODULO 对整数作非负余数。HASH_MOD 版本 1 固定 SHA256_U64_BE_V1，每字段依次写入大端四字节长度和类型名、四字节长度和规范值，读取摘要前八字节为无符号大端整数再取模。类型名和文本用严格 UTF-8，保留大小写与空白，二进制解码后取原字节。精确数值去尾零，布尔值归一，拒绝浮点及未定义类型。缺失字段阻断，NULL 默认阻断，可设独立路径，空串是普通值。
- RANGE 显式开闭，无界端省略，禁止空区间和重叠。字符串按无符号 UTF-8 排序。LIST 禁止重复规范值。未命中可指定兜底，否则只允许在 FIRST_MATCH 内继续，根节点阻断。TIME_WINDOW 使用显式时区和自然日历边界，左闭右开。日期用当地日，民用时间拒绝夏令时歧义和缺口，绝对时间要求偏移量。无偏移时间戳须由来源适配器明确时间语义。PIPELINE 顺序生成路径，FIRST_MATCH 按唯一优先级从小到大选择，错误不得当作未命中。
- TargetLayout 将逻辑路径绑定到目标连接、库、模式、物理表或文件分区。计划指纹覆盖来源、映射、字段、规则、时区数据库版本、布局及算法。预览、快照、增量、重试和接管使用同一不可变版本。缺原计划或规则版本则停止，不自动重算。

## 11–15 · 投递与恢复

SnapshotDispatcher 和 FanoutDispatcher 复用计划。MutationPlanner 按旧像删旧、按新像写新，迁移和主键变化一起计算。预检 ReplicationProfile、写入能力、唯一键、既有表、DDL 和完整镜像。旧值不足时不得查现值猜测。产品适配器处理原生分区、命名和写入，核心不增加产品分支。按事务和物理目标分组，同库支持事务时原子提交。跨库独立可见，子回执绑定来源、代次、事务、事件序号、操作、计划和物理目标。Journal 仅在全部回执持久化后推进，保留空事务顺序。

## 16–19 · 合并

每源独立快照边界、积压、日志和位点。组级协调器持有 TargetOwnership 和写租约，不能由独立任务共享写入。默认单源失败整组暂停。保持源内顺序，不假设全局事务顺序。默认来源身份含物理表和原主键，显式选择全局业务键时默认拒绝碰撞。可按优先级、版本或事件时间决胜，同分用稳定来源身份和源内位置打破平局。记录候选和删除标记，删除胜者后恢复下一候选。禁止单源 TRUNCATE 清空整组。来源、事务、操作和位置等列显式配置，保留内部可追溯关系。缺少旧像的持久身份索引是独立 P1。

## 20–24 · 演进和交付

新增表须复核结构、历史补齐及切入边界。扩缩容复用 RouteCutover 等维护流程。向导和 YAML 共用后端编译器，展示匹配来源、字段、冲突策略、示例分布、目标和不支持原因。切换产品保留草稿但阻止不兼容提交。按连接器、角色和模式记录实测范围。P0 不依赖 P1，默认限定冻结表集、静态布局和充分行像。以 requirements.json 依赖顺序为准，18 先于 17。开发测试不能替代 24 的实测。

## 第一批接口与配置示例

下例是 LogicalDataset 的独立输入，供编译器测试使用。任务文件及控制台接入归 RT-22。created 为带偏移量的绝对时间，tenant 为整数。windows 每个窗口提供一个与字段同类型的代表值。编译物理计划时冻结窗口，要求下例的两个桶均有物理目标，超出窗口报错。规则单独试算时可不列 windows。

```yaml
id: ods_orders
inputs:
  - {sourceId: shop, database: sales, table: orders_00}
  - {sourceId: shop, database: sales, table: orders_01}
merge: UNION_ALL
distribution: SHARDED
rule:
  type: PIPELINE
  version: 1
  parameters:
    steps:
      - type: TIME_WINDOW
        version: 1
        parameters: {field: created, unit: MONTH, zone: Asia/Shanghai, windows: ["2025-01-01T00:00:00Z"]}
      - type: HASH_MOD
        version: 1
        parameters: {fields: [tenant], buckets: 2}
```

- 新规则通过 RuleCompiler.Provider 注册类型、版本、参数类及绑定函数。函数通过 Context.field 固定逻辑字段，通过 Context.bind 组合子规则。Rule 同时提供逐行求值与静态输出路径枚举。更改结果语义必须使用新版本并保留旧版本恢复入口。
- RoutingPlan.Spec 接收版本、数据集、字段映射与身份策略摘要及目标绑定。TargetLayout.Scope 需要适配器解析的物理身份和命名限制。路径示例为 `["2025-01", "0"]`、`["2025-01", "1"]`，各自绑定 ods_orders 下不同的文件分区。单目标未分片路径为 `[]`。
- 编译后 Reference 仅含版本和摘要。恢复时调用方须提供保存的完整规格、映射、逻辑结构和物理目标信息，restore 重算摘要并拒绝漂移。实际进度与版本的持久化由投递阶段负责。

## 任务配置与运行边界

在新建任务的「表级路由」内展开「高级分片与合并」并勾选启用。下例替换任务根节点的同名字段。假设来源标识为 source，已选择 sales，目标 fast 将 sales 映射到 ods。来源列表每行填写一个 库名.表名，也可沿用已选表。预检仅用 64 个合成样本展示命中及未命中，实际偏斜需看投递后的回执。默认不启用，不与已有表级规则混用。

```yaml
sourceTables:
  sales: [orders_00, orders_01]
datasetRouting:
  revision: 1
  dataset:
    id: orders
    inputs:
      - {sourceId: source, database: sales, namespace: "", table: orders_00}
      - {sourceId: source, database: sales, namespace: "", table: orders_01}
    merge: KEYED_MERGE
    distribution: SHARDED
    rule:
      type: MODULO
      version: 1
      parameters: {field: tenant, buckets: 2}
  alignment: STRICT
  conflict: SOURCE
  identityIndex: false
  bindings:
    - path: ["0"]
      location: {targetId: fast, namespace: ods, object: orders_0}
    - path: ["1"]
      location: {targetId: fast, namespace: ods, object: orders_1}
```

- 单字段整数取模用 MODULO。复合哈希用 HASH_MOD 和 `{fields: [tenant, id], buckets: 2}`。范围、列表、日到年时间窗口、顺序组合及优先匹配均可在表单配置。时间窗口选择字段类型和时区，每个窗口选一天。单目标按 {dataset}、{path} 或 {1}、{2} 展开表名，预览每侧最多 16 项。小时窗口和多目标需高级布局，手写 JSON 仍可用。连接决定物理库，绑定不接受数据库或分区覆盖。原生分区沿用原有表级路由。快照合并入湖使用 Parquet、SINGLE、一个空路径和 UNION_ALL。
- SOURCE 用来源身份及原主键隔离同名键。全局键可选 REJECT、PRIORITY（输入顺序靠前者胜）、VERSION 或 EVENT_TIME（后两者指定 decisionField）。全局键自动启用持久索引。DDL、TRUNCATE、旧表接管和未声明的增量路径均阻断。
- 向导可从主连接目录勾选普通表，用 * 和 ? 匹配当前页或候选表。保存具体表名，后续新增表不自动纳入。可附加独立 MySQL 实例，复用同一批库名、表名。额外连接逐个固定 SOURCE 角色和修订号，校验租户和端点，禁止通过创建接口内联额外读者。宿主仍可用 PipelineEngine.forDataset 注入同产品读者，两种方式互斥。DatasetDiscovery.preview 接收单源的完整元数据目录，返回候选版本，重新确认来源和 sourceTables 后在独立目标补齐历史。
- 扩缩容使用 DatasetCutover.publish。旧版和候选版均须暂停、释放写租约、排空日志并位于同一采集位置。维护期间冻结外部写入。逐行核对分片及原输入内容，每版至多 100 万行。仅允许 SOURCE 策略追加输入，追加表须完成回执校验。宿主负责在一个事务内按旧指纹比较并切换绑定，失败保留旧版本。禁止原地改桶数或自动覆盖旧表。
- `dataset-status config.yml` 按需查询来源积压、规则版本和 JDBC 快照分片回执。多来源积压最多按最早 1000 笔细分。snapshotDifference 只对来源隔离且回执齐全的快照计算，不代表实时增量行差。旧表修复流程不用于新路由。

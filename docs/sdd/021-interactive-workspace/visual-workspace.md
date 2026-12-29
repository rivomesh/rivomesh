# RM-SDD-021 · 分类型可视化工作区 / Visual workspaces

[需求](spec.md) · [任务](tasks.md) · [验收](acceptance.md) · [产品范围](product-baseline.md)

本补充定义用户操作的验收条件。按现有依赖先交付视图注册和 Redis，再覆盖 Pulsar、Kafka，然后是 MongoDB、搜索及其余产品。每批都验证单机和集群。产品名作为交互参考，实际支持范围按登记表逐项确认。

These are user-facing acceptance criteria. Respect existing dependencies. Deliver view registration and Redis first, then Pulsar and Kafka, then MongoDB, search and remaining products. Verify both deployment modes in each batch. Reference products do not imply connector support.

## V1 · 视图注册 / View registration

- 工作区外壳负责连接和库选择、标签页、授权、审批、执行状态与审计。连接器声明视图类型、资源层级、值类型、操作、指标、限制及不可用原因。前端注册表按类型和协议版本按需加载内置视图。禁止服务端下发任意脚本，禁止在公共 SQL 页面追加产品分支。
- 视图提供挂载、上下文更新、取消和销毁。租户、用户、权限版本、连接修订、库或标签切换时隔离缓存、草稿和历史，丢弃迟到结果，释放订阅。未保存草稿切换前提示。未知版本、加载失败或节点缺插件时显示原因和重试入口，禁止回退到任意命令执行。
- 用测试连接器复用已有视图，证明无需修改外壳。对象标题、筛选提示、示例、快捷键及错误信息随视图变化。中英文均不得显示翻译键或无关的 SQL 表单。

The shell owns context, tabs, authorization, review, execution state and audit. Resolve trusted lazy views by family and contract version using declared resources, types, operations, metrics and limits. No remote scripts or product switches in the SQL shell. Test reuse without shell edits. Mount, update, cancel and dispose with scoped caches, history and drafts. Warn before losing changes, drop stale responses and release subscriptions. Fail closed with localized reasons and retry on incompatible or missing modules.

## V2 · Redis 键浏览器 / Redis key browser

现有受限查询、键列表和字符串替换只覆盖部分路径。以下操作须能在浏览器完成，无需手写 JSON。

1. 顶部选择连接、逻辑库，提供刷新、新增键、命令行和监控入口。按服务端能力列库，集群仅支持 DB 0 时禁用切库并说明原因。切库后重置游标和详情。
2. 左侧按库、类型和前缀筛选。中间切换平铺与按冒号分组的树，支持通配符、继续加载、取消和刷新。使用有预算的 SCAN，去重并处理空页非零游标。集群按主节点维护游标，标明部分结果和拓扑变化。KEYS * 只转换为有限扫描。已加载数量不可冒充总量。
3. 右侧展示键名、类型、TTL、大小及值。区分永久、已过期和无权限。String 支持文本、JSON 树、十六进制，Hash 按字段，List 按位置，Set 按成员，ZSet 按成员及分数浏览和编辑。大集合分页，二进制保留原始字节，截断或无法无损转换时禁用覆盖。
4. 新建、修改、删除、重命名、调整或移除过期时间均先展示差异、命令预览和权限决定。默认保留原过期时间，禁止静默覆盖同名键。执行时原子核验类型、原值及过期条件，列表位置变化、键过期、跨槽重命名或无法保证原子性时拒绝并提示刷新。保存后重新读取并显示执行结果。
5. 底部命令行提供允许命令、参数和已授权键名补全，使用相同校验、预算和审批路径。监控显示内存、连接数、命中率、采样范围和时间。指标缺失不得显示为零。

Verify without entering JSON. Switch supported logical databases and explain DB 0 restrictions. Browse flat or prefix trees with type and glob filters, bounded per-primary scans, deduplication, cancellation and partial results. Inspect TTL, size, text, JSON and hex. Page and edit strings, hash fields, list positions, set members and sorted scores without losing bytes. Preview creation, edits, deletion, rename and expiry changes. Preserve expiry by default, atomically check prior state and reject conflicts, unsafe overwrites and cross-slot renames. Read back results. Provide governed CLI completion and scoped memory, client and hit-rate metrics.

## V3 · 消息 / Messaging

Pulsar 按租户、命名空间、主题、分区、订阅逐层展开。Kafka 按集群、主题、分区、消费组查看位点与积压。详情包含生产者、消费者、吞吐、速率、积压、单位和采样时间。根目录拒绝时允许输入已知授权路径，子级拒绝保留父级和其他分支。区分空目录、认证失败、权限不足、超时和指标不可用。提供按时间或位点定位的表单，正文按授权脱敏，浏览不得创建持久订阅、确认消息或提交位点。发送和重置位点须独立预览影响范围并走变更流程。

Browse Pulsar tenants, namespaces, topics, partitions and subscriptions, and Kafka topics, partitions, groups, offsets and lag. Show scoped producer, consumer and traffic metrics. Support known authorized paths when root listing fails. Preserve accessible branches and distinguish denial, timeout and empty results. Locate by time or position without durable subscriptions or acknowledgements. Mask payloads and govern publish and offset changes separately.

## V4 · 其他视图 / Other views

| 视图 / View | 最小可操作路径 / Required interaction |
| --- | --- |
| 关系与分析 / Relational and analytical | 库表结构、SQL 补全、结果表格编辑或具体限制原因。ClickHouse 展示分区和异步作业状态，区分已受理与已完成。 / Schema, completion, grid eligibility, partitions and job completion. |
| 文档 / Document | MongoDB 库、集合、索引、过滤、投影、聚合、文档树及保留 BSON 类型的变更预览。 / Collections, indexes, filtering, projection, aggregation and typed diffs. |
| 搜索 / Search | 索引、映射、DSL、命中详情、版本冲突。 / Indexes, mapping, DSL, hits and version conflicts. |
| 图与向量 / Graph and vector | Cypher 节点关系图和有界展开。向量集合、维度、距离、过滤与近邻结果。 / Bounded graph expansion and filtered nearest neighbors. |
| 湖仓与文件 / Lakehouse and files | 目录、分区、结构、编码和受限预览。 / Paths, partitions, schema, encoding and bounded previews. |
| 后续类型 / Future families | 时序时间窗与曲线、API 分页、SaaS 记录版本、工业点位质量、日志游标与断线续读。沿用 WS-51，不计入已交付。 / Time charts, API pages, SaaS versions, point quality and resumable logs under WS-51. |

## V5 · 每批验收 / Release evidence

统一使用只读、变更申请、审批、直接执行。使用账号或角色已授予的连接范围。全部连接授权覆盖新增的工作区操作，无需额外开关。额外库写入仍逐库授权。沿用连接账号，无独立写入档案。服务端在提交和执行时复核申请人、授权、资源和连接修订，禁止自批。执行结果未知时不得自动重发。

每个产品记录版本、拓扑、角色、操作步骤、预期与实际结果、脱敏截图或浏览器测试记录及审计证据。覆盖只读拒写、提交到他人审批、直接执行、权限撤回、节点切换、重复请求、取消和重连。仅在隔离资源验证写入。只有接口或模拟测试时保留未勾选状态，缺少环境时登记阻塞项。

Use read, submit, approve and direct execution. Use the connection scope of the account or role. All-connection grants also cover newly supported operations without extra switches. Additional writable databases still require explicit grants. Revalidate the applicant, scope and revision on submission and execution using saved credentials. No self-approval or blind retries. Record product version, topology, role, steps, expected and actual outcomes, sanitized browser and audit evidence. Test denial, approval, direct execution, revocation, failover, duplicates, cancellation and reconnect. Isolate writes. API or mock evidence alone cannot close UI tasks.

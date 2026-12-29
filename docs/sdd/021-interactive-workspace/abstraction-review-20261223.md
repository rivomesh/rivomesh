# 开发环境部署后复核 · 2026-12-23

[逐产品分析](capture-review-20261223.md) · [角色与路径清单](capabilities-20261223.csv) · [工作区实测范围](release-20261223.md)

## 复核范围

开发容器制品 SHA-256 为 `9f9e58ba3e7231061c73cf41821f5e5d261e8ec757006d3ba884ab1141a97da9`。使用部署脚本检查健康、制品和任务检查点。读取开发环境 /api/capabilities 共 93 个角色，排除 H2 的 JOURNAL 后，将剩余角色按 tests/workspace-capability-report.py 的 generate 函数展开，工作区模式使用同制品 inventory.txt，结果与清单所有 94 行一致。此比较检查声明与部署一致性，未逐个连接业务实例。

46 个源端有 48 条路径。33 个具备有条件的全量接增量，按优先识别原生路径去重后，11 个具备日志、数据库 CDC、变更流或 WAL 路径，12 个仅有事务变更表，10 个仅有上游发布记录。另有 11 个消息消费端和两个文件全量源端。MariaDB 与 HBase 各有两种采集方式。事务变更表可以传递删除，但仅能覆盖同一事务中被业务记录的变更。上游发布记录的完整性取决于发布者。

46 个目标端中 28 个声明新增、修改、删除，StarRocks 仅声明新增，Apache AGE、CSV、Elasticsearch、OpenSearch、Parquet、Qdrant 的 TARGET_APPLY 没有声明行级操作，另有 11 个发布端。不能据此推导任意源目标组合可复制。

## 风险与修订顺序

| 优先级 | 观察 | 建议与验收 |
|---|---|---|
| P0 | 94 条路径中 35 条角色和路径均已验证，30 条角色已验证而路径仅部分验证，5 条角色已验证而路径仅模拟，余下 24 条角色可用。模拟差异涉及 Doris、GBase 8a、Hive 源端及 StarRocks 两端 | 将角色可用性、功能成熟度、证据等级分开。列表按所选路径显示验证范围。绑定产品版本、构建、拓扑、操作、证据引用。模拟记录不可产生实测徽标 |
| P0 | JdbcOutboxSource 将表 epoch 写入 streamGeneration，日志层检查任务 generation。两个值的来源不同，尚未复现实例失败 | 隔离测试固定不同的值，覆盖全量切换、首笔增量、断点重启、表重建。任务代次与源端位置分别校验，保留旧位点读取与过期拒绝 |
| P0 | TARGET_APPLY 加空操作集无法区分仅全量和未知。INSERT 也无法区分追加与幂等覆盖 | 明确全量加载、增量应用、消息发布，另列目标键要求、删除语义和重放保证。创建任务时按用户要求匹配双方，禁止静默丢弃操作。用 Elasticsearch 全量、StarRocks 拒绝删除、无键更新做反例 |
| P1 | AdapterCatalog 同时计算 sourceCapture 和 replicationProfiles。HBase 旧字段只有 HBASE_ORDERED_FEED_V1，路径还含 WAL_REPLICATION | 以提供者声明为主，旧字段仅作兼容投影。提供稳定 routeId、适用版本、配置选择规则。测试声明与实际工厂选择一致，恢复沿用原 routeId，不自动换机制 |
| P1 | SNAPSHOT_AND_INCREMENTAL 需要额外表达衔接保障。QUIESCED_SNAPSHOT 与专用位点属于不同阶段 | 分别声明快照、持续采集、衔接方式及条件。保留组合字段兼容。分别测试停写和在线切换，不能从两个独立能力自动推导无缝衔接 |
| P1 | ReplicationProfile 的机制要求与增量或消息绑定，FILE_DISCOVERY 不能用于纯文件快照。条件集合不能表达替代条件，Provider 返回空列表会覆盖内置声明 | 将发现方式与持续采集分开。明确声明覆盖与继承规则，校验重复路径、角色混用和空声明，条件支持全部满足或任选一组 |
| P1 | 工作区 GRID、SQL、DATA、MESSAGE、DIRECTORY、FILE 是交互模式，无法证明可申请、审批、执行、导出或恢复 | 复用共享证据模型，保留独立的工作区操作清单。按连接角色、资源、运行探测和账号权限求交集，服务端执行时复核。Elasticsearch 查询成功不能推出文档写入可用 |

## 方案边界

保留五维复制描述。提供者负责声明与实际工厂的映射，目录负责校验和索引，任务规划器负责判定兼容性，执行器负责检查当前环境，控制台显示判定原因。核心只处理通用约束。内置 JSON 可在迁移阶段作为兼容来源，不能长期与产品工厂分别维护相同事实。

优先补齐声明和真实运行的契约测试，再按逐产品分析引入原生采集。发布前检查位点保留、删除、重复、回放、模式变化和故障恢复。本次复核没有更换采集引擎、调整授权或提升验证状态。

## 首批实施记录

以下变更晚于本页开头的开发环境快照，原制品证据保持不变。

- 目标写入保留 TARGET_APPLY 兼容标记，内置数据写入路径显式声明 SNAPSHOT_APPLY 和可选的 INCREMENTAL_APPLY。旧插件只有兼容标记时不推测写入阶段。
- ReplicationProfile.supportsTransferTo 在单条源路径与单条目标路径间检查快照、衔接和请求的行操作。调用者必须传入任务可能产生的完整操作集合。返回真仍需做格式、主键、目标表和恢复条件检查。已接入任务配置校验，保留原提供者的专项校验。
- 目录拒绝重复路径及角色混用。控制台按路径计算展示与筛选状态，保留原角色注册信息。多路径源端展示所有采集机制。用 node tests/replication-console.cjs 回归。
- JdbcOutboxSource 实现 JournalBoundSource。运行时绑定的任务代次用于事务，表 epoch 保存在原位置中。未绑定的独立调用沿用原行为。OutboxProbe 使用不同的值验证首笔与重启后事务，继续检查缺失变更。H2 还验证了同序号更换 epoch 后拒绝旧位点。端到端验证见 WS-56。

## H 阶段任务依据

[任务状态](tasks.md) · [验收条件](acceptance.md) · [机器可读清单](requirements.json)

首批开发制品 SHA-256 为 `49ccf5d1ddf46cebf3e70d17400a6f12482e64750e59e74a52952c5c97a4083a`。以下开发检查不替代 WS-50 同制品发布验收。

| 任务 | 已有证据 | 尚未覆盖 |
|---|---|---|
| WS-52 | SourceCapabilityInventory 的 92 个复制角色检查，含仅全量、仅追加和完整行操作反例 | 任务执行见 WS-55 |
| WS-53 | tests/replication-console.cjs 中英文多路径和展示等级断言 | 浏览器验收仍归 WS-50 |
| WS-54 | OutboxProbe 隔离 H2 TCP 验证 journal-generation 与 run 分离，重建 epoch 后拒绝原位点 | 持久日志重启见 WS-56 |
| WS-55 | supportsTransferTo 对一对路径判断全量衔接与行操作 | [共用路径、主键、重放和多目标验收](transfer-admission-20261223.md) |
| WS-57 | 稳定路径标识、覆盖规则、旧字段投影和工厂绑定 | [验收](route-binding-20261223.md) |
| WS-58 | 衔接条件及恢复路径检查 | [升级限制](route-binding-20261223.md) |
| WS-59 | 按路径关联历史实测范围 | [证据清单](route-binding-20261223.md) |

WS-56 见[隔离恢复验收](outbox-recovery-20261223.md)。WS-55 已完成行复制准入检查。新增原生采集路径须分别保留产品版本与证据，禁止以家族中单个产品的结果覆盖整个家族。

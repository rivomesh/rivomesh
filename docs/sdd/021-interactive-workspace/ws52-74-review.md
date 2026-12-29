# WS-52 至 WS-74 代码复核

范围为制品 3eda33e8 和当前源码。核对正式任务调用、路径注册、测试断言及[逐路径证据](ws52-74-review.csv)。没有检查用户实例中每个任务的运行位点。开发项 DONE 不能直接推导为日志路径已开放。

## 任务与代码

| WS | 核对位置 | 结果与边界 |
|---|---|---|
| 52 | ReplicationProfile、replication-routes.json | 目标操作集独立，不能反推源端有原生日志 |
| 53 | console/app.js、ReplicationEvidence.describe | 按路径显示，角色、展示和路径等级可能不同 |
| 54 | JdbcOutboxSource | 任务 generation 和源 epoch 独立，旧位点仍需此逻辑 |
| 55 | ReplicationDirectory.validateTask | 校验所有目标需求，显式路径还要匹配工厂 |
| 56 | outbox_task.py | 验证变更表任务的重启和恢复 |
| 57 | ReplicationDirectory.selectedSource、CaptureProvider | 核对打开后的路径身份 |
| 58 | ReplicationProfile、PipelineConfig | 衔接条件和路径指纹，不能继承异构路径位点 |
| 59 | ReplicationEvidence.java | 按产品、角色和路径关联历史报告，未按运行包或操作覆盖计算等级 |
| 60 | ConnectionRegistry、ConnectionQueryProfiles | 工作区读写能力单独声明，不证明日志可读 |
| 61 | qualification-60-65.md、log_boundaries.py | 早期协议验证，后续入口见 67 至 70 |
| 62 | ApacheAgeSnapshotProvider、analytical_compat.py | AGE 后续已接逻辑复制，分析库保留事件发布 |
| 63 | gbase8a_log.py、clickhouse_mutation.py、replication-routes.json | 负例与可行性检查不提供原生订阅 |
| 64 | ApacheAgeSnapshotSink、OpenSearchSnapshotSink、QdrantSnapshotSink 等 | 目标 apply 与源端捕获是不同方向 |
| 65 | PipelineFileSnapshots | 文件快照替换不提供行级 CDC |
| 66 | CaptureProvider、PipelineSources、PipelineNativeSnapshots、CatalogSnapshotSource | 指定路径失败时拒绝切换，未指定时沿用提供者入口 |
| 67 | MysqlSourceProvider、TiCdcSource | TiDB 显式 TICDC_OPEN_V1，兼容入口仍绑变更表 |
| 68 | OceanBaseCdcReader、MysqlSourceProvider | 有 SDK 记录读取与回放，正式工厂仅有变更表 |
| 69 | RedisSourceProvider | 显式 REDIS_PSYNC_V1，默认追加事件 |
| 70 | Db2LogReader、Db2SourceProvider | 合成记录验证，正式入口绑定 JdbcOutboxSource |
| 71 | ApacheAgeSnapshotProvider、PgCompatibleSnapshotProvider | AGE、Kingbase、GBase 8c 已有逻辑复制工厂，后两者无显式选择时走变更表 |
| 72 | Gbase8sLogReader、dm_log_probe.py、oscar_matrix.py、HanaProvider | 分别为限定布局、归档 SQL、目录、监控或变更表。均无正式原生日志路径 |
| 73 | analytical_compat.py、replication-routes.json | 五个分析库均用 APPEND_FEED，分片恢复不证明引擎日志可订阅 |
| 74 | console/app.js 的 captureRouteOptions、capture_selection.py | 创建页默认空值，自动识别兼容既有配置。七个双路径产品已验证 API 可选，脚本未覆盖浏览器编辑保存往返 |

## 变更表退出条件

13 条事务变更表路径中，MariaDB、TiDB、Kingbase、GBase 8c 有替代路径。MariaDB 的自动识别还会先检查原生日志配置。其余 DM、GBase 8s、Db2、OceanBase、H2、Oscar、HANA、Cloudberry、Greenplum 只有变更表增量。仅做全量不需要变更表。追加事件是另一种协议，仍依赖上游写入。HBase 两个选择共用读取器，实际机制由初始记录决定，WAL 模式需要插件。

先查运行任务的实际路径和持久位点，再评估替代。不得把表序列当作日志位点。只有建立一致性新基线或可证明的交接点、核对目标数据、验证重启与回退且旧消费者全部退出后，才考虑移除旧表及写入逻辑。

## 升级验证的建议标准

- 先限定产品、版本、拓扑、方向、路径和声明操作。真实源库走正式任务入口，回读真实目标。检查快照期间并发或停写边界、提交与回滚、增删改、丢失确认、重复回放、断点重启、保留缺口、换源与错误身份。仅承诺已测范围。
- 优先回归 MariaDB、MySQL、HBase 两条路径和 PostgreSQL 目标。5 条已有历史报告，需核清实际断言及当前构建差异。其次补 TiCDC 分区水位、Redis RDB 到命令流及积压过期、AGE 和两个 PG 兼容槽的截断与主备变化。Percona、Oracle、openGauss 需分别在声明版本复测，不能复用同协议厂商报告。
- GaussDB 分集中式、分布式 CN、直连 DN 验证，分别检查槽、CSN 或对应位置恢复。只在支持的拓扑验全量接增量。PolarDB 需 MySQL 8.0 主地址、GTID、ROW/FULL 和独立日志实例。Doris、Hive、StarRocks、GBase 8a 先对正式追加事件实测，不能因此标成原生。
- 当前 99 条有 31 条 VERIFIED、60 条 PARTIALLY_VERIFIED、7 条 SIMULATED、1 条 EXPERIMENTAL。已关联的 5 条均为部分验证且来自其他构建。其余 94 条未关联，包括所有 VERIFIED。未关联不表示从未测试。建议外置按最终制品摘要索引的证据，避免把自身摘要写回 JAR 导致摘要变化。区分历史认证、当前构建回归与当前连接预检。
- 复核命令：从制品运行 SourceCapabilityInventory --json 保存为清单。依次运行 `python3 tests/replication-report-check.py "$INVENTORY"`、`python3 tests/replication-review.py "$J" "$INVENTORY" /tmp/review.csv` 和 `python3 tests/fixtures/workspace/capture_selection.py "$J"`。导出脚本只比较报告中的构建摘要，不验证清单来源或自动授予等级。

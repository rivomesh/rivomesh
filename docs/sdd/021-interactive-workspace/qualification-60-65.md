# WS-60–65 开发验收记录

开发验收与 WS-50 实库发布门槛分别记录。以下版本限定本次结论，升级后重新核对。命令从仓库根目录运行，J 指向本次构建的应用 jar，T 为 tests/fixtures/workspace。

## WS-62、63 采集边界

原生订阅须有一致性基线、稳定提交位置、更新与删除语义、明确的过期拒绝行为。以下产品均保留显式上游发布路径。通过的是发布记录的恢复测试，不能据此宣称引擎日志已经接入。接口评估参见[采集审查与产品文档](capture-review-20261223.md)。

|产品和基线|尚未证明的原生语义|本次验证|
|---|---|---|
|[AGE 1.6.0 / PG16](https://age.apache.org/age-manual/master/intro/graphs.html)|PG 标签表解码还须还原 agtype、边端点与级联删除的事务顺序|实库图发布表|
|[Doris 4.1.3](https://doris.apache.org/docs/4.x/data-operate/update/update-overview/)|当前表更新不能提供订阅位置。5.x CHANGELOG 另验历史旧值、删除与保留窗口|兼容模拟|
|[StarRocks 3.5.8](https://docs.starrocks.io/docs/table_design/table_types/)|主键表覆盖、聚合与明细表追加语义不同，未证明统一的行删除游标|兼容模拟|
|[Hive 4.0.1](https://cwiki.apache.org/confluence/spaces/Hive/pages/40509723/Hive%2BTransactions)|元数据事件须关联有效 write ID 和 delete_delta，压缩清理后须拒绝过期断点|兼容模拟|
|[ClickHouse 25.3](https://clickhouse.com/docs/concepts/best-practices/use-materialized-views)|增量物化视图不能保证回传旧分区 mutation、合并与删除|实库及模拟|
|GBase 8a 9.5.3.28.12 FREE|未确认跨节点全局提交顺序、分片迁移和删除前像的公开协议|兼容模拟|
|[OpenSearch 2.19.3](https://docs.opensearch.org/latest/tuning-your-cluster/replication-plugin/index/)|CCR 跟随索引未证明可向任意下游输出删除和可恢复分片断点|实库|
|[Elasticsearch 8.17.4](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/xpack-ccr.html)|搜索分页无法返回已删除文档，CCR 不能直接替代外部事件消费者|实库|
|[Qdrant 1.16.3](https://qdrant.tech/documentation/data-synchronization/with-postgres/)|scroll 游标不能证明删除与分片重排后的增量顺序|实库|

- `python3 $T/verify_capture.py $J`。AGE、Qdrant、Redis 先消费 I/U/D 并核对前后像，关闭连接，发布第二批，用原位置和新连接仅收到第二批。两个搜索引擎均从 PostgreSQL 回读全量、增删改与重启结果，并覆盖外部日志。
- `python3 $T/analytical_compat.py $J`。真实产品 SPI 配合 H2 模拟发布表，在首批后从保存位置续读 UPDATE、DELETE。不能替代各引擎的权限、提交可见性和故障测试。
- `python3 $T/analytical_reader.py $J`。ClickHouse 实库验证冻结基线、双行增量、缺口拒绝和续读。

## WS-65 文件快照

CSV 和 Parquet 均只接受快照。源清单固定文件身份与内容。替换或移除后旧快照停止，须重新发现并发布新快照。文件消失不向目标行发送 DELETE，内容替换也不合成 UPDATE。输出使用同文件系统暂存与不覆盖的原子硬链接。链接成功而回执未落盘时仅认领同一暂存文件；链接丢失时可从完整暂存重试。不同 inode 即使字节一致也拒绝认领。已确认发布的文件须保留，人工删除不能视为行删除或成功的新发布。

`bash $T/mounted-files.sh $J` 双格式通过。覆盖替换、移除、恢复原件、链接后子进程退出 73、恢复与冲突拒绝。

## WS-60 资源能力

查询目录和写入目录分别返回 workspaceCapabilities。仅合并同一连接 ID 与 revision 的两部分，每次刷新丢弃旧结果。query 和 exportReturnedRows 限于当前用户可读取并已返回的行。metrics 来自提供方声明的实例指标、搜索健康统计或组进度。change 表示可以发起变更，submit、approve、direct 与连接授权对应。归档或运行路径不可用时不声明写入。recovery 为 false，未提供工作区强制恢复或自动重试未知结果的权限。目录不代替操作授权，执行仍核对当前主体、连接版本、运行条件和资源前置状态。

`python3 $T/elastic.py $J` 通过。实测只读、申请、独立审批、直接执行、过期删除拒绝、撤销直接执行后旧预览及新预览被拒且文档数不变，覆盖默认和租户查询入口。

## WS-61 采集试验

- `python3 $T/psync_recovery.py` 在隔离 Redis 7.4.2 单机验证 FULLRESYNC、RDB 校验、快照后 SET、按 RESP 字节数恢复、断线 DEL 和错误复制 ID 回退 FULLRESYNC。未覆盖集群、过期、驱逐和任意脚本。
- `python3 $T/log_boundaries.py` 在本地 SQLite 持久化目标与断点。TiCDC 模拟双分区最低 resolved TSO，OceanBase 模拟租户 SCN 和跨快照事务，Db2 模拟单日志链有序 LRI 与交错工作单元。三者均在应用删除后、提交位置前注入中断，重开文件检查前态、拒绝来源变化并重复回放。
- 后三项只验证解码后的兼容模型。未连接 changefeed、日志代理或 db2ReadLog，真实日志保留缺口、解码、权限和故障切换保留为发布门槛。现有路径和产品成熟度不变。

## WS-64 目标增量

`python3 $T/native_replay.py $J` 在隔离环境以真实提供方、H2 日志和合成 PostgreSQL 事务验证四个目标。每次写入在目标已确认、日志回执前中断，重开适配器并重复投递，再从业务视图查验。源端 WAL 到目标端的整链路和多节点故障切换仍需实库验收。

|目标|允许的增量和限制|
|---|---|
|AGE 1.6.0 / PG16|实体表和图投影在同一事务更新，校验图身份。最多 5000 个实体。重建投影会改变 AGE 内部 ID，以业务 entity_id 关联。实测顶点，不含并发图修改。|
|Elasticsearch 8.17.4、OpenSearch 2.19.3|按 doc_id 向任务独占物理索引写入或删除并逐条检查结果。仅全量模式保留写锁，增量模式须独占目标。|
|Qdrant 1.16.3|按 point_id 替换向量及载荷或删除，等待完成后回读。仅适用当前支持的稠密向量配置。|
|StarRocks 3.5.8 兼容模拟|沿用单表封存追加。单行更新和删除须有稳定主键且原始行摘要匹配，保留物理行 ID。拒绝主键修改、混合事务及多行修改删除。|

原生目标要求已完成的基线、完整行和单写者，按序投递。超出契约的操作必须停止，禁止自动跳过。搜索与向量目标按键最终收敛，多键事务可能短暂部分可见。DDL、TRUNCATE 不在此次范围。

`python3 $T/analytical_compat.py $J` 在 H2 模拟 StarRocks 回执丢失及更新删除，真实 FE/BE 的 SQL 方言、发布可见性另验。`python3 $T/sync_profiles.py $J` 校验 48 份配置及连接器说明。SourceCapabilityInventory 需要将可选 CSV 连接器加入运行类路径。验证信息不提升 WS-50 的发布等级。

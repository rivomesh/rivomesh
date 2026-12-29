# 复制与工作区能力复核 · 2026-12-23

## 运行制品 3eda33e8

[按产品和路径导出的清单](ws75-3eda33e8/replication.csv)共 99 行，包含 46 个源端的 53 条路径和 46 条目标路径。33 个产品有全量接增量，另有 11 个消息源和 2 个纯快照文件源。40 条组合路径均声明增删改。以下按产品去重，有多条路径时优先计入原生或日志组。

| 路径 | 产品 |
|---|---|
| 已验证的原生或日志路径 | PostgreSQL、SQL Server、MongoDB |
| 部分验证 | MySQL、MariaDB、Percona Server、Oracle、TiDB、openGauss、Kingbase、GBase 8c、Apache AGE、HBase、Redis |
| 实验或模拟 | GaussDB（实验）、PolarDB（模拟） |
| 仅事务变更表 | OceanBase、Db2、DM、GBase 8s、Oscar、SAP HANA、Greenplum、Cloudberry、H2 |
| 仅上游追加事件 | ClickHouse、Doris、StarRocks、Hive、GBase 8a、Elasticsearch、OpenSearch、Qdrant |

原生路径不保证在线衔接或任意拓扑。Redis PSYNC 仅限单主 DB 0 字符串，HBase WAL 需插件。OceanBase SDK、GBase 8s 日志和 DM 归档探测仍需接入正式任务。变更表或追加事件未记录的更新和删除不能从快照补出。逐路径查看 handoff、requirements 和 verification 列。

## 早期制品记录（保留历史口径）

[逐角色清单](capabilities-20261223.csv)来自打包应用、CSV 扩展和工作区注册表。每一行只描述一个产品的一个方向和一条路径。94 行中，48 行是 46 个源端的可选路径，46 行是目标端。日志存储角色单列于原能力页。验证范围以版本、拓扑、账号和操作为限。

## 先按任务选路径

| 入口 | 当前情况 | 缺口与优先级 |
|---|---|---|
| 原生采集 | 11 个产品至少有一条原生或日志路径，包括实验性的 GaussDB、需插件的 HBase 及需登记的 MariaDB | P0 核对快照边界、主键变化、删除、DDL 停止策略、日志过期。只在实测版本自动推荐 |
| 同事务变更表 | 13 个产品支持，MariaDB 同时有原生路径 | P0 先补源事务纪元与日志代际不同的端到端测试。JdbcOutboxSource 用 epoch 赋值 streamGeneration，而 JdbcJournal 比对任务 generation，不能从单独读到事件推定目标端恢复成功 |
| 上游发布 | 11 个产品支持，HBase 另有 WAL 路径 | P0 冻结基线和变更序号必须匹配。未发布的覆盖、删除或过期不会被捕获 |
| 消息 | 11 个消费入口。RABBITMQ_QUEUE 负责队列消费，RABBITMQ 负责发布 | P1 显示队列与发布端的对应关系。分区位点不代表历史全量 |
| 文件 | CSV、Parquet 仅全量 | P2 文件清单、版本、重名覆盖、删除墓碑、重放去重。只读新文件不能证明行级删除 |

数据复制、机制、操作、条件和验证分别建模。SNAPSHOT_AND_INCREMENTAL 需证实一致性衔接，不能只由两个独立模式推断。源端和目标端的 operations 各自表示声明过的增量操作下限。空集表示未声明行级增量。历史表或事件投递不能推定原表原位更新。TRUNCATE 和 DDL 逐产品、逐目标、逐策略确认。角色状态沿用既有目录，路径状态可更保守。暂未声明的条件以连接器预检为准。工作区权限独立于复制路径。

运行时内置声明在 runtime/src/main/resources/replication-routes.json。新提供者可实现 ReplicationProfile.Provider，按产品及角色返回多条路径。控制台显示同一角色下的各条路径。现在只作为能力说明。后续计划器应先选明示路径、校验目标操作包含源操作、检查版本与授权，再持久化机制和位点类型。拒绝静默降级和复用其他机制的位点。原任务保留旧协议，切换时以只读影子任务对账，记录末次共同提交点，验证重放和回退后再交接。无法证明共同点时重建基线。

## 可替代同事务变更表的候选路径

| 产品 | 建议 | 上线前需验证 |
|---|---|---|
| MariaDB | P0 沿用原生 ROW/FULL 分支，保留变更表。把源库 rm_binlog_config 登记迁移为任务级显式选择 | 支持更多列类型、取消一万行基线限制前做一致性快照，验证日志轮转、GTID、主从切换与 DDL |
| TiDB | WS-67 已接入 [TiCDC changefeed](https://docs.pingcap.com/tidb/stable/ticdc-changefeed-overview/)，由原生 CDC 服务提供事件 | 快照 TSO、resolved-ts、多分区合并、旧值、GC 安全点 |
| OceanBase | 4.4.2.1 已验证 [OceanBase CDC](https://docs.oceanbase.com/oceanbase-database/V4.2.2-overview-of-cdc) 工具的跨分区日志与回放 | 仍需多租户隔离、SCN 和正式任务接入 |
| IBM Db2 LUW | P1 独立适配 [db2ReadLog](https://www.ibm.com/docs/en/db2/11.5.x?topic=apis-db2readlog-read-log-records) | 客户端库、归档、回滚、行格式、压缩和 LOB |
| Kingbase、GBase 8c | decoderbufs 和 mppdb_decoding 已分别通过单表任务到 PostgreSQL 的验收 | 不从 JDBC 兼容推断复制槽、输出插件或故障转移能力 |
| DM | P2 验证厂商 DMHS 对外事件接口及许可 | 先确认可订阅的事务输出、前镜像与位点 |
| GBase 8s、Oscar | 8s 已读取并验证三笔事务，Oscar 已核对目录 | 8s 需验证断点和跨版本格式，Oscar 需验证订阅及删除前镜像 |
| Greenplum、Cloudberry | P2 评估全分片日志合并 | 协调节点单独位点不作为全局边界。要求 Segment 迁移、分布式提交和重分布实测 |
| SAP HANA | P2 核对具体版本可对外消费的复制服务和许可 | 将触发器、代理和直接日志区分，未确认前保留变更表 |
| H2 | P3 现有路径用于嵌入式和兼容测试 | 触发器写变更表仍需数据库对象，不归为日志 CDC |

## 发布增量的产品逐项结论

| 产品 | 判断与计划 |
|---|---|
| Redis | WS-69 单机验证 [PSYNC](https://redis.io/docs/latest/commands/PSYNC/) 的 RDB 基线、复制 ID、字节偏移、SELECT、MULTI、过期、驱逐及 backlog 缺口。命令重放需维护前态。[键事件通知](https://redis.io/docs/latest/develop/pubsub/keyspace-notifications/)在断开期间会丢失，不能作为可靠主路径。自动模式保留字符串发布表，显式 PSYNC 仅覆盖专用 Redis 7.4 单主 DB 0 的字符串键，驱逐场景仍待独立验证 |
| Apache AGE | 已接入固定图 [PostgreSQL 逻辑解码](https://www.postgresql.org/docs/current/logicaldecoding-output-plugin.html)。验证标签表变更、agtype 解码、顶点和边的事务顺序及级联删除 |
| Doris | P1 对 5.x 单独评估 Table Stream 或增量查询。[开发版 CHANGELOG 文档](https://doris.apache.org/docs/dev/sql-manual/sql-functions/table-valued-functions/changelog/)说明调试函数的版本和历史值限制，当前 4.1.3 保留发布路径 |
| ClickHouse | P2 按表引擎评估业务版本列和删除标志。普通[增量物化视图](https://clickhouse.com/docs/concepts/best-practices/use-materialized-views)不能证明既有行的 mutation、合并和删除已被捕获 |
| StarRocks | P2 对 3.5.8 逐表模型试验可公开订阅的变更接口。要求主键覆盖、删除和过期边界。目标端已模拟验证批量新增及按稳定主键单行更新、删除 |
| Hive | P2 [复制事件](https://cwiki.apache.org/confluence/spaces/Hive/pages/66850051/HiveReplicationv2Development)用于定位批次，另验 ACID write ID、delete_delta、压缩和清理。不能把元数据通知直接当行变更 |
| GBase 8a | P2 要求厂商说明分片日志、全局提交和恢复接口。验证 EXPRESS 表更新删除前保留发布路径 |
| OpenSearch、Elasticsearch | P2 [OpenSearch CCR](https://docs.opensearch.org/latest/tuning-your-cluster/replication-plugin/api/) 和 [Elasticsearch CCR](https://www.elastic.co/docs/deploy-manage/tools/cross-cluster-replication/ccr-recreate-follower-index) 不直接作为通用行流。需验证分片历史、保留租约、删除及重建。常规搜索加时间戳无法观察已删除文档 |
| Qdrant | P2 优先[由权威库发布向量变更](https://qdrant.tech/documentation/data-synchronization/with-postgres/)。需可公开订阅的分片游标及删除记录才可启用原生日志 |
| HBase | 保留有序变更表与单 Region WAL 插件两条路径。多 Region 前验证 split、迁移、重复与乱序 |

## 工作区逐类缺口

- 22 个 SQL 表格入口按主键、列类型、表结构和权限判断是否可保存。源端增量不授予工作区写权限。
- ClickHouse、Doris、StarRocks、Hive、GBase 8a 是受限查询，下一步逐个补查询计划、异步作业和读后可见性。异步写入需区分已受理和已完成。
- Elasticsearch、OpenSearch、MongoDB、Redis、HBase、Qdrant 有数据工作区。Elasticsearch 8.17.4 已验证索引列表、别名解析、映射、精确筛选、文档版本、只读 SELECT 与旧授权拒绝。SELECT 使用 Elasticsearch SQL 接口。P1 补版本冲突、条件修改与删除、审批重验、部分失败逐项回执。索引查询成功不代表审批写入已通过。
- Kafka、Pulsar、Redis Streams、NATS JetStream 有消息定位。ActiveMQ Classic、Artemis、EMQX、IBM MQ、RabbitMQ 三个标识及 RocketMQ 为目录入口。目录产品先补不会确认或推进位点的定位与指标。指标按是否有数据区分未知和零。
- CSV 和 Parquet 支持文件入口。补目录越界、导出限额、取消及文件版本冲突的浏览器验收。

## 逐产品速查

源端除仅全量、流消费和空缺外都声明了全量接增量。列中状态为路径范围，实测动作见独立工作区矩阵。目标增删改包含历史记录模式，不代表任意方向的表都能直接互写。

| 产品 | 源端采集 | 目标端 | 工作区 |
|---|---|---|---|
| ACTIVEMQ_ARTEMIS | 流消费 | 消息发布 | 消息目录 |
| ACTIVEMQ_CLASSIC | 流消费 | 消息发布 | 消息目录 |
| APACHE_AGE | 固定图 pgoutput 或上游发布（部分） | 全量和增删改（部分） | SQL 表格 |
| CLICKHOUSE | 上游发布（部分） | 增删改 | 受限 SQL |
| CLOUDBERRY | 同事务表（部分） | 增删改 | SQL 表格 |
| CSV | 仅全量 | 全量 | 文件 |
| DM | 同事务表（部分） | 增删改 | SQL 表格 |
| DORIS | 上游发布（模拟） | 增删改 | 受限 SQL |
| ELASTICSEARCH | 上游发布 | 全量和增删改（部分） | 原生查询 |
| EMQX | 流消费 | 消息发布 | 消息目录 |
| GAUSSDB | 逻辑复制（实验） | 增删改 | SQL 表格 |
| GBASE_8A | 上游发布（模拟） | 增删改 | 受限 SQL |
| GBASE_8C | 单表 mppdb_decoding 或同事务表（部分） | 增删改 | SQL 表格 |
| GBASE_8S | 同事务表（部分） | 增删改 | SQL 表格 |
| GREENPLUM | 同事务表（部分） | 增删改 | SQL 表格 |
| H2_DATABASE | 同事务表（部分） | 增删改 | SQL 表格 |
| HBASE | WAL 插件（部分） / 上游发布（部分） | 增删改 | 原生查询 |
| HIVE | 上游发布（模拟） | 增删改 | 受限 SQL |
| IBM_DB2 | 同事务表（部分） | 增删改 | SQL 表格 |
| IBM_MQ | 流消费 | 消息发布 | 消息目录 |
| KAFKA | 流消费 | 消息发布 | 消息定位 |
| KINGBASE | 单表 decoderbufs 或同事务表（部分） | 增删改 | SQL 表格 |
| MARIADB | 事务日志（部分） / 同事务表（部分） | 增删改 | SQL 表格 |
| MONGODB | 变更流 | 增删改 | 原生查询 |
| MYSQL | 事务日志（部分） | 增删改 | SQL 表格 |
| NATS_JETSTREAM | 流消费 | 消息发布 | 消息定位 |
| OCEANBASE | 同事务表（部分） | 增删改 | SQL 表格 |
| OPENGAUSS | 逻辑复制（部分） | 增删改 | SQL 表格 |
| OPENSEARCH | 上游发布 | 全量和增删改（部分） | 原生查询 |
| ORACLE | 事务日志（部分） | 增删改 | SQL 表格 |
| OSCAR | 同事务表（部分） | 增删改 | SQL 表格 |
| PARQUET | 仅全量 | 全量 | 文件 |
| PERCONA_SERVER | 事务日志（部分） | 增删改 | SQL 表格 |
| POLARDB | 事务日志（模拟） | 增删改 | SQL 表格 |
| POSTGRESQL | 逻辑复制 | 增删改 | SQL 表格 |
| PULSAR | 流消费 | 消息发布 | 消息定位 |
| QDRANT | 上游发布（部分） | 全量和增删改（部分） | 原生查询 |
| RABBITMQ | — | 消息发布 | 消息目录 |
| RABBITMQ_QUEUE | 流消费 | — | 消息目录 |
| RABBITMQ_STREAM | 流消费 | 消息发布 | 消息目录 |
| REDIS | 专用单机 PSYNC 或上游发布（部分） | 增删改 | 原生查询 |
| REDIS_STREAMS | 流消费 | 消息发布 | 消息定位 |
| ROCKETMQ | 流消费 | 消息发布 | 消息目录 |
| SAP_HANA | 同事务表（部分） | 增删改 | SQL 表格 |
| SQLSERVER | 数据库 CDC | 增删改 | SQL 表格 |
| STARROCKS | 上游发布（模拟） | 全量、批量新增与单行更新删除（模拟） | 受限 SQL |
| TIDB | TiCDC Open Protocol 或同事务表（部分） | 增删改 | SQL 表格 |

## 第一批实施与验收

1. 在提供者增加稳定的路径 ID 和版本、目标匹配及条件探测。声明源支持操作与本次允许操作，禁止将未匹配的删除静默跳过。把昂贵检查放在任务预检，不在产品列表建立连接。
2. MariaDB 原生和同事务表做相同样本对照。将源纪元、任务日志代际、检查点分别持久化。构造源纪元与日志代际不同、空基线、跨表事务、主键更新、回滚、重复投递、丢失确认和日志回收用例。
3. TiDB、OceanBase 在各自模块实现外部 CDC 服务适配。每个分区记录身份、恢复位置和水位，同一事务跨分区时仅在确定完整后提交。Redis PSYNC 只允许专用单主实例，先覆盖字符串命令，再按数据结构增加专用解码和资源限制。
4. 在控制台显示源端选择、目标端可接受操作、缺失条件与升级影响。只有同版本、同拓扑的外部日志恢复、业务行回读、漏删检测均通过，才提升对应路径的验证状态。日志扩权独立于工作区只读授权。
5. T-WS-50 对照同一制品逐项验收。对角色无该动作语义的格子，需要说明产品、动作、原因和证据后评审。不能把所有未提供入口的动作自动改成不适用。

### 重建清单

使用 JDK 21 编译 tests/fixtures/workspace 下的 SourceCapabilityInventory.java 和 WorkspaceInventory.java，运行时同时加载应用与 CSV 扩展。在仓库根目录设置 JAR 与 CSV_JAR 后运行以下命令。

```sh
out=$(mktemp -d)
javac -proc:none -cp "$JAR" -d "$out" tests/fixtures/workspace/SourceCapabilityInventory.java tests/fixtures/workspace/WorkspaceInventory.java
java -cp "$out:$JAR:$CSV_JAR" io.github.rivomesh.platform.SourceCapabilityInventory --json > "$out/roles.jsonl"
java -cp "$out:$JAR:$CSV_JAR" io.github.rivomesh.platform.WorkspaceInventory --details > "$out/workspace.txt"
python3 tests/workspace-capability-report.py "$out/roles.jsonl" "$out/workspace.txt" "$out/coverage.csv"
```

[开发环境部署后抽象复核](abstraction-review-20261223.md)

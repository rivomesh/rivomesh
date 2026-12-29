# 数据工作区逐产品登记表

[整体评审与交付顺序](delivery-review.md) · [产品专项要求](unified-workspace.md) · [历史验证证据](interactive.md)

本地开发测试包快照，2026-12-21。仅目录表示没有消息正文或位点入口。此表保留注册证据，后续实际验收应按产品、动作和环境追加记录。按产品 ID 排除重复角色。通用目录来自 ConnectionExplorer，专用目录来自 MessageDirectory 或流名接口。成员 SQL 表示已装受限查询提供者。表格表示写入、来源和计划已同时注册。空缺符号“—”仅表示该列未注册。专用读取仍须核对连接角色、成员授权和版本；本表不声明某一用户能读取或某张表能写入。

| 分类 | 产品 ID | 工作区入口 | 通用目录 | 成员 SQL | 表格 | 消息目录 | 首要验收或补齐项 |
|---|---|---|---|---|---|---|---|
| 关系数据库 | DM | SQL | LOCAL_DM | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | GAUSSDB | SQL | LOCAL_GAUSSDB | 有 | 有 | — | 独立分布式集群跨 DN、断连与回执 |
| 关系数据库 | GBASE_8C | SQL | LOCAL_GBASE8C | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | GBASE_8S | SQL | LOCAL_GBASE8S | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | H2_DATABASE | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | IBM_DB2 | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | KINGBASE | SQL | LOCAL_KINGBASE | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | MARIADB | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | MYSQL | SQL | LOCAL_JDBC | 有 | 有 | — | 物理表身份、仅草稿与可执行差异 |
| 关系数据库 | OCEANBASE | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | OPENGAUSS | SQL | LOCAL_JDBC | 有 | 有 | — | 版本、存储格式、键和事务 |
| 关系数据库 | ORACLE | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | OSCAR | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | PERCONA_SERVER | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | POLARDB | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | POSTGRESQL | SQL | LOCAL_JDBC | 有 | 有 | — | 宽表、索引、触发器、回滚 |
| 关系数据库 | SAP_HANA | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 关系数据库 | SQLSERVER | SQL | LOCAL_JDBC | 有 | 有 | — | 选库与模式、标识列、中文和精度 |
| 关系数据库 | TIDB | SQL | LOCAL_JDBC | — | — | — | 成员查询、行身份、审批和事务 |
| 分析数据库 | CLICKHOUSE | SQL | LOCAL_CLICKHOUSE | — | — | — | 成员查询、表模型和变更回执 |
| 分析数据库 | CLOUDBERRY | SQL | LOCAL_JDBC | — | — | — | 成员查询、表模型和变更回执 |
| 分析数据库 | DORIS | SQL | LOCAL_DORIS | — | — | — | 成员查询、表模型和变更回执 |
| 分析数据库 | GBASE_8A | SQL | LOCAL_GBASE8A | — | — | — | 成员查询、表模型和变更回执 |
| 分析数据库 | GREENPLUM | SQL | LOCAL_JDBC | — | — | — | 成员查询、表模型和变更回执 |
| 分析数据库 | HIVE | SQL | LOCAL_HIVE | — | — | — | 成员查询、表模型和变更回执 |
| 分析数据库 | STARROCKS | SQL | LOCAL_STARROCKS | — | — | — | 成员查询、表模型和变更回执 |
| NoSQL | HBASE | 原生读取 | LOCAL_HBASE | — | — | — | 行键、列族、多版本和原子范围 |
| NoSQL | MONGODB | 原生读取 | LOCAL_MONGODB | — | — | — | BSON、原生 ID 与并发版本 |
| NoSQL | REDIS | 原生读取 | — | — | — | — | 多类型、绝对过期及条件变更 |
| 消息系统 | ACTIVEMQ_ARTEMIS | 仅目录 | — | — | — | 有 | 管理端点、角色及受限目录 |
| 消息系统 | ACTIVEMQ_CLASSIC | 仅目录 | — | — | — | 有 | 管理端点、角色及受限目录 |
| 消息系统 | EMQX | 仅目录 | — | — | — | 是 | 5.8.8 独立管理源连接，节点、客户端、订阅、路由与指标 |
| 消息系统 | IBM_MQ | 仅目录 | — | — | — | 有 | 管理端点、角色及受限目录 |
| 消息系统 | KAFKA | 消息元数据 | LOCAL_KAFKA_TOPICS | — | — | 有 | 消费组、Lag、定位与发布 |
| 消息系统 | NATS_JETSTREAM | 流名 | LOCAL_NATS_STREAMS | — | — | 有 | 实机流目录、Consumer 与重投 |
| 消息系统 | PULSAR | 消息元数据 | — | — | — | 有 | 授权目录、订阅及分区指标 |
| 消息系统 | RABBITMQ | 仅目录 | — | — | — | 有 | 管理端点、角色及受限目录 |
| 消息系统 | RABBITMQ_QUEUE | 仅目录 | — | — | — | 有 | 管理端点、角色及受限目录 |
| 消息系统 | RABBITMQ_STREAM | 仅目录 | — | — | — | 有 | 管理端点、角色及受限目录 |
| 消息系统 | REDIS_STREAMS | 流名 | LOCAL_REDIS_STREAMS | — | — | 有 | 消费组、PEL 和位点 |
| 消息系统 | ROCKETMQ | 仅目录 | — | — | — | 有 | 管理端点、角色及受限目录 |
| 图数据库 | APACHE_AGE | SQL | LOCAL_APACHE_AGE | — | — | — | 成员 SQL、表格与独立图查询 |
| 搜索与索引 | ELASTICSEARCH | 原生读取 | LOCAL_NATIVE_SNAPSHOT | — | — | — | 文档全量、独立变更索引与别名发布 |
| 搜索与索引 | OPENSEARCH | 原生读取 | LOCAL_OPENSEARCH | — | — | — | 索引别名、版本、批次回执 |
| 向量与 AI 存储 | QDRANT | 原生读取 | LOCAL_QDRANT | — | — | — | 向量维度、过滤及异步回查 |
| 湖仓与文件 | CSV | 文件预览 | LOCAL_MOUNTED_FILES | — | — | — | 编码、分隔符和版本发布 |
| 湖仓与文件 | PARQUET | 文件预览 | LOCAL_PARQUET | — | — | — | 模式、行组、分区与版本发布 |

## 复核方式

从仓库根目录用配套 JDK 和已构建应用包运行。替换部署驱动路径时同时记录驱动版本。若产品新增、移除或角色改变，重新核对分类与专项要求。

```sh
(
  set -eu
  jar=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
  out=$(mktemp -d)
  trap 'rm -rf "$out"' EXIT
  shasum -a 256 "$jar"
  javac -proc:none -cp "$jar" -d "$out" tests/fixtures/workspace/WorkspaceInventory.java
  java -cp "$out:$jar:deploy/development/drivers/*" io.github.rivomesh.platform.WorkspaceInventory --details
)
```

## 实际验收记录模板

| 产品和版本 | 构建与驱动 | 部署及节点 | 身份和连接角色 | 对象与动作 | 预期与实际 | 状态 | 回执、清理与证据 |
|---|---|---|---|---|---|---|---|
| 待填 | 待填 | 待填 | 待填 | 待填 | 待填 | 未验证 | 待填 |

独立登记查询、预览、申请、审批、直执、取消、回查、导出、指标和故障恢复。仅记录脱敏引用，禁止写入连接密钥、会话、消息正文或业务原始值。

### 2026-12-22 · WS-38 登记增量

WorkspaceInventory 从本次应用制品确认 OSCAR、DM、GBASE_8S、IBM_DB2、ORACLE、SAP_HANA、GBASE_8C、KINGBASE、H2_DATABASE 均有成员 SQL 和表格提供者。此前快照保留供比对。按产品查看[隔离实库、模拟和发布条件](unified-workspace.md)。

### 2026-12-22 · WS-39 登记增量

WorkspaceInventory 确认七种分析库均注册成员查询，Greenplum 和 Cloudberry 注册表格提供者。其余五种结果只读。全量、增量协议、目标端和证据范围见[分析库开发验收](unified-workspace.md)。

## 2026-12-23 同步增量范围

工作区读取、源端采集和目标端应用分别验收。下列发布协议要求生产者维护独立变更记录。直接修改基线、未发布的删除及 Redis 自然过期均不会生成事件。

### MariaDB 11.4 原生行日志

单个 InnoDB 主键表在源库按表登记。未登记时沿用同事务变更表。请分配独占且不同于主库的复制 ID。新建任务前完成配置，已有任务切换协议须重新建立基线。

```sql
CREATE TABLE rm_binlog_config (
  table_name varchar(64) PRIMARY KEY,
  replica_id bigint NOT NULL,
  source_epoch varchar(64) NOT NULL
);
INSERT INTO rm_binlog_config VALUES ('items', 54321, 'e1');
```

要求 ROW、FULL、未压缩、无日志过滤，账号需要读表、加读锁、查看日志及复制权限。远程复制连接校验 TLS 服务器身份。快照持有表读锁至读取结束，上限一万行。支持有符号整数和 utf8mb4 VARCHAR。提交按 XID 交付，文件与偏移量用于续读。仅用于结构稳定的专用实例，遇到不支持的语句事件或日志缺失会停机。重置日志、换主前停任务，更换 source_epoch 并重建基线。

### 冻结基线与发布协议

仅选择一个对象。冻结全量数据作为序号 0。生产者从 1 连续发布，每批先持久化完整数据，最后推进 head。每批最多 1000 条，并服从任务上限。不得改写已发布批次，保留重放所需记录。重建基线时更换 epoch 并重建任务。以下为一批完整行镜像的示例，字段按源表顺序，非空值使用字符串。

```json
[
  {"op":"I","after":["1","a"]},
  {"op":"U","before":["1","a"],"after":["1","b"]},
  {"op":"D","before":["1","b"]}
]
```

ClickHouse、Doris、StarRocks、Hive、GBase 8a 使用同库 rm_feed_head(table_name,epoch,last_seq) 和 rm_feed_表名(epoch,seq,row_no,row_count,image_json)。每个事件占一行，行号从 1 开始，同一批的行数一致。兼容原有数组插入格式。

其他产品用 head 记录保存 {"tableId":"源表标识","epoch":"e1","sequence":1}，用 e1-1 记录保存 {"tableId":"源表标识","changes":[上述事件]}。tableId 使用源适配器 discover 返回的 TableSchema.id。以下各项给出存放位置与镜像字段。

| 产品 | 存放位置 | 镜像 |
|---|---|---|
| Redis 7.4 单机 | 同逻辑库 Hash rm_feed_redis_strings，字段为记录名 | Base64 键、Base64 字符串值、绝对到期毫秒或 null |
| Apache AGE 1.6 | public.rm_graph_feed(graph_name,record_id,body jsonb)，图名和记录名联合唯一 | 实体 ID、v 或 e、标签、起点、终点、属性 JSON 字符串 |
| Qdrant 1.16 | rm_feed_集合名中的点 payload，点 ID 用 Java UUID.nameUUIDFromBytes 对记录名 UTF-8 字节生成 | 点 ID、向量 JSON 字符串、载荷 JSON 字符串 |
| OpenSearch 2.19、Elasticsearch 8.17 | rm_feed_索引名中的同名文档 | 每个 before 或 after 使用对象 {"id":"1","document":{"name":"a"}}，单文档上限 256 KiB |

Elasticsearch 8.17.4 与 PostgreSQL 17.12 的验证覆盖搜索源全量及发布增删改、重启回读，以及反向文档表全量批量写入和别名发布。目标端未验证持续增量应用。

使用 JDK 21 和预拉取的隔离镜像执行 `python3 tests/fixtures/workspace/verify_capture.py <应用 JAR>` 和 `python3 tests/fixtures/workspace/analytical_reader.py <应用 JAR>`。后者验证 ClickHouse。其余四种分析引擎仍需逐产品实库验收。

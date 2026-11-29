# Kafka 源

[English](../en/kafka-source.md)

Kafka 源可以把原消息转发到另一个 Kafka 主题、写成 PostgreSQL 记录，或同时投递两个目标。已验证的环境为本机 Docker、Kafka 3.9.2 双分区和 PostgreSQL 17.12。生产迁移前请按实际版本、集群拓扑、鉴权和资源配置验收。

## 创建任务

1. 预建源主题，使用本任务专用的消费组。主题配置使用 `cleanup.policy=delete` 和 `unclean.leader.election.enable=false`。设置足够的保留时间，覆盖可能的积压和故障。
2. 在**连接**中创建 Kafka **源**连接。主地址填 `kafka://主机:端口`，可另填多个 `主机:端口` 候选地址。安全协议、SASL 机制和账号密码配置在连接上。启用 SSL 时，执行节点须能读取所配置的 PEM 信任文件。**测试连接**检查 Broker 是否可达。主题选择器使用同一组连接参数列出有权查看的主题。
3. 创建增量任务，选择主题、消费组和初始位点方式。**从最早保留位置读取**从各分区当前保留的第一个位置开始。**只读启动后的新消息**从初次启动时各分区可见的已提交末端开始。重启时使用任务已经保存的位点。
4. PostgreSQL 目标分别指定承接 `messages` 表的业务 Schema 和记录回执的管理 Schema。让任务创建业务表，或提前创建与预览结构和主键相符的表。Kafka 目标必须预建独立主题，分区数与源一致，关闭自动创建。
5. 在 Worker 上执行任务预检，然后启动。源账号需有主题 Describe、DescribeConfigs、Read 权限，以及所选消费组的位点查询和确认权限。Kafka 中转账号需有目标主题 Describe、Produce 权限和 Broker 对幂等生产者要求的权限。

命令行单机配置示例见[英文配置](../en/kafka-source.md#set-up-a-task)。界面导出使用连接引用，地址和凭据仍由连接管理。

## 记录格式与投递

| 字段 | PostgreSQL 类型 | 内容 |
| --- | --- | --- |
| `source_cluster_id`、`source_topic_id`、`source_topic` | TEXT | Broker 集群 ID、主题 UUID 和主题名 |
| `source_partition`、`source_offset` | BIGINT | 原分区和从零开始的原位点 |
| `message_timestamp_ms` | BIGINT | 可获取时记录消息时间戳，单位为毫秒 |
| `message_key`、`message_value` | BYTEA | 原始字节。Kafka 删除标记等空值保留为 SQL NULL。 |
| `message_headers` | JSONB | 保序的头部数组，值采用 Base64，允许同名和空值。 |

PostgreSQL 的业务主键是 `(source_cluster_id, source_topic_id, source_partition, source_offset)`。日志和目标事务回执避免已提交的任务序号重复写入。Kafka 转发保留原始分区、键、载荷和头部顺序。若有时间戳，会交给目标 Broker，最终值按目标主题的时间戳策略保存。

Kafka 转发使用至少一次语义。Broker 接收消息后，如果 Worker 在保存回执前退出，恢复后可能再次转发。转发使用原始载荷与头部。下游需要去重时，可在原消息中使用应用事件 ID。PostgreSQL 目标独立维护回执。

## 恢复与排障

- 消息进入持久化同步日志后，才向 Kafka 确认其位点。写入失败时，消息可再次读取。任务重启时，如果日志比 Broker 记录的位点更新，会按日志恢复并补齐消费组确认。
- PostgreSQL 故障期间，源和 Kafka 转发可在日志有剩余容量时继续。恢复原 PostgreSQL 实例后，待处理消息按目标回执继续写入。更换 Worker 时保留原日志。
- `KAFKA_SOURCE_DURABLE_OFFSET_OUTSIDE_RETENTION` 表示任务需要的位点已在源可用区间之外。保留原任务日志，评估从授权的备份恢复原始消息，或另建任务并审批新的边界。
- `KAFKA_SOURCE_GROUP_OR_OFFSET_CHANGED` 表示消费组的位点或回执所属任务与当前任务不符。复核消费组使用方和位点后再处理。每个任务使用独立组，避免手动重置。
- `KAFKA_SOURCE_TOPIC_OR_PARTITIONS_CHANGED` 表示原 Broker 集群、主题 UUID 或分区集合发生变化。停下来核对。主题重建、分区扩容及目标地址别名实际指向源主题均需重新评估。同步期间只允许受控运维账号变更主题。

原生测试覆盖双分区位点、持久化后确认、写日志失败重投、原始转发与 SQL 落库、Broker 重启，以及另一 Worker 容器在同一 Docker 主机上使用原日志接管。跨物理主机 Broker 切主及独立存储故障域需专项复验。 [原生测试](../../tests/kafka-ingress-run.py)

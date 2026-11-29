# Redis Streams 源

[English](../en/redis-streams-source.md)

当前档案把一个 Redis Stream 写入 PostgreSQL。本机原生测试使用 Redis 7.4.2 的原 AOF 卷和 PostgreSQL 17.12。源连接使用启用 AOF 的直连可写实例，设置 `maxmemory-policy noeviction`。启动前，Stream 至少要有一条实际记录。保留首条记录和任务所需的后续历史。

1. 创建 **Redis Streams** 的**源**连接，填写 `redis://主机[:端口][/数据库]` 和源端凭据。需启用 TLS 时使用 `rediss://`，证书须匹配主机名并由执行节点 JVM 信任。此次原生验收使用 `redis://` 和密码认证。
2. 选择 Stream、任务专用消费组前缀和起点。**从最早保留位置读取**包括当前保留的已有记录。**只读启动后的新消息**从首次启动看到的最后一条记录之后读取。Rivomesh 在组名前缀后追加任务代际摘要，同组内使用稳定的消费者名称。
3. 选择 PostgreSQL 增量目标，设置独立的管理 Schema。把 `redis` 映射到承接 `messages` 表的业务 Schema。可由任务创建表，或提供与预览一致的已有表。
4. 源账号须能读取服务端及复制状态、查询淘汰策略、查看 Stream 和组、创建任务的消费组、读取并确认消息。界面浏览还需要读权限用于发现 Stream。由负责恢复的运维人员控制组和历史变更操作。

连接引用负责注入 URL 和凭据。命令行任务的源端示例见[英文配置](../en/redis-streams-source.md#redis-streams-source)。

## 落库和恢复

PostgreSQL 保存 `source_id`、`stream_name`、`message_id` 和 `message_fields`。前三列是业务主键。JSONB 列是保序数组，字段名和字段值分别以 Base64 保存，允许重复字段名。

Worker 先写入持久化日志，再向 Redis 发送 XACK。写入失败时，消息留在消费组的待确认列表。新 Worker 使用原日志接管时，先处理待确认消息，再读更新的 ID。日志已写入但确认未完成时，新 Worker 按原 ID 清理待确认状态。PostgreSQL 独立维护事务回执，恢复后继续投递故障期间落入日志的消息。 [Redis XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/) · [Redis XACK](https://redis.io/docs/latest/commands/xack/)

- `REDIS_SOURCE_RETENTION_CHANGED` 或 `REDIS_SOURCE_STREAM_IDENTITY_CHANGED` 表示原历史和断点不再一致。保留任务日志并检查 Stream、消费组和 AOF。恢复原历史后再运行，或另建任务并审批新起点。
- `REDIS_SOURCE_GROUP_HISTORY_GAP` 或 `REDIS_SOURCE_PENDING_HISTORY_UNAVAILABLE` 表示消费组无法证明断点之后的消息齐全。复核待确认项和原始历史。同步期间避免手动确认、重置组位点、删除消息，或对源 Stream 执行 `MAXLEN` 和 `XTRIM`。
- `REDIS_SOURCE_PERSISTENT_STREAM_REQUIRED` 表示 Stream 缺失、类型不符或配置了过期时间。恢复原持久化 Stream 后再重试。
- Redis Cluster、Sentinel 发现、跨主机故障切换，以及 PostgreSQL 以外的目标，需分档实测。

原生测试覆盖二进制字段、写日志失败后的原 PEL 重放、PostgreSQL 故障、Worker 在原日志处接管、Redis 使用原 AOF 重启及保留历史缺失时拒绝续传。 [原生测试](../../tests/redis-ingress-run.py)

# NATS JetStream 源

[English](../en/nats-jetstream-source.md)

当前档案可把一个采用文件存储和 Limits 保留策略的 JetStream Stream 写入 PostgreSQL、转发到 Kafka，或同时投递两者。Rivomesh 创建代际专用的持久 Pull Consumer，并显式确认。同步期间保留原 Stream，按预计最大积压设置保留容量。该档案按 Stream 原序号读取完整 Stream。主题过滤、镜像、Source、内存 Stream 和其他保留策略需分档验收。

## 配置与启动

保存 NATS JetStream 连接时启用**源**角色，填写地址和认证信息。Stream 选择器使用该连接的身份读取有权查看的 Stream。任务配置 Stream、持久消费者前缀及起点。

单机命令行示例见[英文配置](../en/nats-jetstream-source.md#configure-and-run)。使用 Token 时在 `source.password` 中配置，用户名留空。使用账号密码认证时填写用户名和密码。需要 TLS 时使用 `tls://`，证书须受执行节点 JVM 信任。原生测试使用 `nats://` 和 Token。

`EARLIEST` 从当前保留的第一条记录开始。`LATEST` 从任务初始化看到的最后序号之后开始。任务先保存边界，再创建持久消费者。其他候选地址放在 `source.natsJetStream.endpoints`，沿用相同协议和认证。

源账号需要读取 Stream 和 Consumer 信息、创建任务专用 Consumer、按序号查阅保留记录、拉取和确认消息。PostgreSQL 目标选择 `INCREMENTAL_ONLY`，把 `jetstream` 映射到业务 Schema，并设置独立的管理 Schema。

Kafka 目标也选择 `INCREMENTAL_ONLY`。配置专用的单分区 Topic，并把 `jetstream` 映射为事件命名空间。关闭 Broker 自行创建 Topic；可授权 Rivomesh 按其目标档案显式建 Topic，也可事先配置并授权写入。Kafka 接收 RivoMesh V1 `BEGIN`、`ROW`、`COMMIT` 等事件，`ROW` 包含原 JetStream 序号、Subject、Base64 载荷和消息头。下游按 `rivomesh_event_id` 去重，并用 `COMMIT` 判定事务完成。确认超时后可能重投。两个目标各自恢复位点。

## 落库与恢复

数据库表记录源 ID、Stream 名、物理 Stream 创建时间、原生 Stream 序号、Subject、毫秒级时间戳、原始二进制值和 JSONB 消息头。同名消息头的值以列表保存。前四列组成主键。

Worker 先写持久日志，再确认 JetStream 消息。日志写入失败时，消息在等待确认时间到期后重投。已记录的消息重投时，可按原序号重新确认，无需再次落库。Worker 恢复时校验原 Stream、Consumer 代际和配置、Broker 已确认的序号，以及最近一条仍保留的消息内容。 [JetStream 消费者](https://docs.nats.io/concepts/jetstream/consumers) · [JetStream 保留策略](https://docs.nats.io/concepts/jetstream)

- `NATS_SOURCE_RETENTION_GAP` 或 `NATS_SOURCE_SEQUENCE_GAP` 表示缺少恢复所需的序号。保留任务日志，核查原 Stream 的保留区间和原始数据后再恢复。
- `NATS_SOURCE_STREAM_CHANGED` 表示物理 Stream 被替换或地址指向了其他 Stream。恢复原 Stream，或审批新边界后另建任务。
- `NATS_SOURCE_CONSUMER_SEQUENCE_AHEAD` 或 `NATS_SOURCE_CONSUMER_IDENTITY_CHANGED` 表示消费者位点或身份与任务代际不一致。保留原消费者元数据和任务日志，由运维人员核对后处理。

`python3 tests/nats-ingress-run.py --relay-kafka` 验证 NATS 2.11.8 同时写入 PostgreSQL 17.12 与 Kafka 3.9.2。测试在两个目标下线后写入消息，终止旧 Worker，使用原数据卷重启 Broker 和目标，由新 Worker 从原同步日志继续，再比较两端内容与 Kafka 事件 ID。[原生测试](../../tests/nats-ingress-run.py)

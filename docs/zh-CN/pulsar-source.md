# Pulsar 源

[English](../en/pulsar-source.md)

当前档案把 Pulsar 的持久化非分区主题写入 PostgreSQL。任务使用独占持久订阅，从当前保留的最早消息开始读取，每个任务代际使用独立订阅。生产端逐条发送消息，关闭批量和分块。分区主题、批量生产、Shared 和 Key_Shared 订阅以及跨地域复制需单独验收。

## 准备主题

- 提前创建持久主题，将主题属性 `rivomesh.ingress.instance` 设为这个物理主题专用的小写 UUID。主题恢复沿用原 UUID。重建主题时换新的 UUID。
- 配置单集群命名空间、无限保留、消息 TTL 为 0，并关闭不活跃主题删除。积压策略保留待处理消息。Worker 在运行前读取实际生效的策略。
- 任务账号需要读取主题元数据、生效策略、订阅游标和恢复时核对的原账本条目，以及消费和创建任务订阅权限。游标由 Rivomesh 管理。运行期间避免手动重置或删除订阅。 [Pulsar 管理 API](https://pulsar.apache.org/docs/4.0.x/admin-api-topics/) · [Pulsar 订阅](https://pulsar.apache.org/docs/4.0.x/concepts-messaging/)

## 配置与启动

在界面的 Pulsar 连接中启用**源**用途，填写管理端地址和集群，并按需填写 Token、监听器和 CA 证书路径。创建任务时选择这条连接，填写主题及任务专用订阅前缀。连接测试核对管理端集群和可用 Broker，任务再核查主题策略并建立专用订阅。

单机命令行的源端示例见[英文配置](../en/pulsar-source.md#configure-and-run)。可选的 Pulsar Token 配置在 `source.password`。启用 TLS 时同时使用 `pulsar+ssl://` 和 `https://`。选填的 `tlsTrustCertsFilePath` 是执行节点上的绝对路径，`listenerName` 选择 Broker 监听器。原生源验收使用直连明文监听器。

PostgreSQL 目标选择 `INCREMENTAL_ONLY`，把 `pulsar` 映射到目标业务 Schema，另设管理 Schema 保存回执。先按任务文件执行 `check`，再运行 `run`。

## 数据与恢复

目标 `messages` 表的主键由 `source_id`、`topic_instance`、`ledger_id`、`entry_id` 组成。表中还保存主题名称、毫秒级发布时间和可选事件时间、BYTEA 原始键和值，以及 JSONB 消息属性。

Worker 先将原消息及原生 Ledger ID、Entry ID 写入持久日志，再逐条发送确认并请求 Broker 返回确认结果。重启时核对原主题、订阅代际和 Broker 游标，并校验原生账本中能读取同一条已记录的消息。已记录消息重新投递时，PostgreSQL 中已提交的记录保持唯一。

- `PULSAR_SOURCE_TOPIC_CHANGED` 表示物理主题身份改变。恢复原主题，或评估新位点后另建任务。
- `PULSAR_SOURCE_SUBSCRIPTION_POSITION_CHANGED` 或 `PULSAR_SOURCE_SUBSCRIPTION_IDENTITY_CHANGED` 表示 Broker 游标或订阅身份与日志不一致。保留日志，核对订阅后再恢复。
- `PULSAR_SOURCE_RETAINED_MESSAGE_REQUIRED` 或 `PULSAR_SOURCE_RETAINED_CONTENT_CHANGED` 表示原账本条目缺失或内容有变。恢复原历史，或确认新的起点。
- `PULSAR_SOURCE_NON_BATCHED_MESSAGE_REQUIRED` 表示捕获遇到了批量或其他不支持的消息。保留原订阅并复核生产端配置。

[原生测试](../../tests/pulsar-ingress-run.py)

# RocketMQ 源

[English](../en/rocketmq-source.md)

首个源档案从独立 Broker 上已存在的单队列主题拉取原消息，写入 PostgreSQL。本机原生 Docker 实测使用 RocketMQ 5.5.0 和 PostgreSQL 17.12。任务使用同步 Pull，按原队列位置读取。Broker 使用同步刷盘，关闭自动建主题，保留原历史。启动时主题至少有一条数据。保留任务初始化看到的首条记录，作为物理队列身份锚点。

## 配置与启动

配置 NameServer 地址、集群、Broker、主题和任务专用的消费者组前缀。Rivomesh 根据前缀和任务代际生成原生组名。当前档案适用于参与网络内无密码的直连 RocketMQ TCP。ACL、TLS、Controller 切换和多队列需分档验收。

保存的**源**连接负责配置 NameServer 主地址和候选地址、集群和 Broker。连接测试核对原生 Broker 和同步刷盘档案。主题、消费组前缀和初始模式由任务配置。能力 API 返回 `PLAINTEXT_NO_ACL`，该档案拒绝凭据和 TLS 地址。

命令行示例见[英文配置](../en/rocketmq-source.md#configure-and-run)。`EARLIEST` 从首条保留记录开始，`LATEST` 从初始化看到的队列末端开始。其他 NameServer 地址放入 `source.rocketmq.endpoints`。PostgreSQL 目标选择 `INCREMENTAL_ONLY`，把 `rocketmq` 映射到业务 Schema，使用独立的管理 Schema 保存回执。按任务文件运行 `check` 和 `run`。

## 数据与恢复

PostgreSQL 保存源 ID、原生 Broker 与主题、锚点摘要、队列和 CommitLog 位点、原 Message ID、时间、Keys、Tags、二进制载荷和 JSON 属性。源 ID、Broker、主题、锚点摘要和队列位点组成主键。客户端附加的当前最小和最大位点属于读取提示。

Rivomesh 先写持久同步日志，再原生更新消费组的后续位点，并从 Broker 读取确认值。读取时关闭客户端把未找到的位点转换为零的行为。重启会核查锚点和最近已捕获记录对应的 CommitLog。Broker 位点较旧时按原日志补齐。Broker 位点超前或保留内容变化时停止捕获。 [RocketMQ 消费接口](https://rocketmq.apache.org/docs/featureBehavior/06consumertype/)

- `ROCKETMQ_SOURCE_RETENTION_GAP` 或 `ROCKETMQ_SOURCE_ANCHOR_CHANGED` 表示原保留历史或队列发生变化。保留日志并核查位点区间和 CommitLog。
- `ROCKETMQ_SOURCE_BROKER_OFFSET_CHANGED` 表示 Broker 消费组的位置与任务不一致。核查组的使用方，避免手动改位点。
- `ROCKETMQ_SOURCE_STANDALONE_BROKER_REQUIRED` 或 `ROCKETMQ_SOURCE_SINGLE_QUEUE_REQUIRED` 表示实际路由不属于当前档案。

[原生测试](../../tests/rocketmq-ingress-run.py)

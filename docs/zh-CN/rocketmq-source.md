# RocketMQ 源

[English](../en/rocketmq-source.md)

源端从独立 Broker 上已存在的单队列主题拉取消息，可把原消息写入 PostgreSQL，也可将 RivoMesh 事务事件转发到 Kafka。本机原生 Docker 实测使用 RocketMQ 5.5.0 和 PostgreSQL 17.12。任务使用同步 Pull，按原队列位置读取。Broker 使用同步刷盘，关闭自动建主题，保留原历史。启动时主题至少有一条数据。保留任务初始化看到的首条记录，作为物理队列身份锚点。

## 配置与启动

配置 NameServer 地址、集群、Broker、主题和任务专用消费组前缀。Rivomesh 根据前缀和任务代际生成原生组名。单 Broker 档案使用 RocketMQ Remoting TCP，兼容无凭据连接和 ACL 2.0 签名。TLS、Controller 切换和多队列需要单独验收。

在「连接」编辑 RocketMQ，启用「作为同步源」，填写 NameServer 主地址、候选地址、集群和 Broker。启用 ACL 2.0 时同时填写源端 AccessKey 和 SecretKey。连接测试核对 Broker 及同步刷盘设置。主题、消费组前缀和初始模式由任务配置。CLI 通过 `source.username` 和来自环境变量的 `source.password` 传入凭据。

请 Broker 管理员启用 ACL 2.0 认证和授权，核对账号可读 Broker 配置、拉取主题、创建任务消费组，以及读取和更新消费位点。隔离容器验收使用测试管理账号。报告 `ROCKETMQ_SOURCE_ACCESS_REJECTED` 时，请核对凭据及上述权限。凭据生效后，在原任务更新绑定的连接修订以保留消费组和原位点。 [RocketMQ ACL 2.0](https://rocketmq.apache.org/docs/bestPractice/06access/)

命令行示例见[英文配置](../en/rocketmq-source.md#configure-and-run)。`EARLIEST` 从首条保留记录开始，`LATEST` 从初始化看到的队列末端开始。其他 NameServer 地址放入 `source.rocketmq.endpoints`。PostgreSQL 目标选择 `INCREMENTAL_ONLY`，把 `rocketmq` 映射到业务 Schema，使用独立的管理 Schema 保存回执。转发到 Kafka 时选择仅增量目标，将 `rocketmq` 映射到目标命名空间并配置专用 Kafka 主题。RivoMesh 事务事件包含原载荷、队列位点、消息属性和稳定事件 ID。按任务文件运行 `check` 和 `run`。

## 数据与恢复

PostgreSQL 保存源 ID、原生 Broker 与主题、锚点摘要、队列和 CommitLog 位点、原 Message ID、时间、Keys、Tags、二进制载荷和 JSON 属性。源 ID、Broker、主题、锚点摘要和队列位点组成主键。客户端附加的当前最小和最大位点属于读取提示。

Rivomesh 先写持久同步日志，再原生更新消费组的后续位点，并从 Broker 读取确认值。读取时关闭客户端把未找到的位点转换为零的行为。重启会核查锚点和最近已捕获记录对应的 CommitLog。Broker 位点较旧时按原日志补齐。Broker 位点超前或保留内容变化时停止捕获。 [RocketMQ 消费接口](https://rocketmq.apache.org/docs/featureBehavior/06consumertype/)

- `ROCKETMQ_SOURCE_RETENTION_GAP` 或 `ROCKETMQ_SOURCE_ANCHOR_CHANGED` 表示原保留历史或队列发生变化。保留日志并核查位点区间和 CommitLog。
- `ROCKETMQ_SOURCE_BROKER_OFFSET_CHANGED` 表示 Broker 消费组的位置与任务不一致。核查组的使用方，避免手动改位点。
- `ROCKETMQ_SOURCE_STANDALONE_BROKER_REQUIRED` 或 `ROCKETMQ_SOURCE_SINGLE_QUEUE_REQUIRED` 表示实际路由不属于当前档案。

用 `python3 tests/rocketmq-ingress-run.py --acl2 --relay-kafka --artifact /path/to/rivomesh.jar` 复验 ACL 拒绝、凭据导出遮蔽、持久化后确认和原存储重启。 [原生测试](../../tests/rocketmq-ingress-run.py)

# RabbitMQ 队列源

[English](../en/rabbitmq-queue-source.md)

该档案从一个 RabbitMQ 持久 Quorum 队列取出队列中尚存和后续进入的消息，并写入 PostgreSQL。同一条消息由一个消费者取走，已确认消息会从队列移除。需要按位置重读历史时使用 RabbitMQ Stream 档案。需要将同一消息交给多个独立任务时给每个任务绑定独立队列。

## 准备队列

1. 为任务声明持久 Quorum 队列。关闭过期、会删除待处理消息的策略及投递次数限制。将 `x-delivery-limit` 设为 `-1`，将 `x-rivomesh-ingress-instance` 设为该物理队列专用的小写 UUID。重建队列时使用新 UUID。
2. 发送持久消息，为每条消息填写稳定且唯一的 AMQP `message-id`，避免为消息设置过期时间。重试同一条消息时沿用同一 ID。ID 最多 255 字符，可使用字母、数字、点、下划线、冒号和连字符。
3. 源账号需有队列消费权限及读取管理元数据的权限。AMQP 和管理地址指向同一集群及虚拟主机。启用 TLS 时同时使用 AMQPS 与 HTTPS。任务会核对 AMQP 和管理端的集群，以及队列的真实身份和保留策略。 [RabbitMQ Quorum 队列](https://www.rabbitmq.com/docs/quorum-queues) · [消息属性](https://www.rabbitmq.com/docs/publishers)

保存 **RabbitMQ Queue** 源连接时，地址、管理接口、用户名和密码填写在连接上。任务选择队列和 PostgreSQL 业务 Schema。Queue 与 Stream 的源身份及记录格式不同，分别使用目标表。

单机命令行示例见[英文配置](../en/rabbitmq-queue-source.md#prepare-the-queue)。PostgreSQL 目标设为 `INCREMENTAL_ONLY`，将 `rabbitmq` 映射到业务 Schema，另设管理 Schema 保存回执。先按任务文件执行 `check`，再运行 `run`。

## 数据与恢复

PostgreSQL 保存原消息 ID、队列身份、Exchange、路由键、原始二进制载荷和有类型的消息属性。Broker 在重投时会修改投递计数，因此这些计数不进入消息身份及导出的属性。主键是 `(source_id, queue_instance, message_id)`。

Worker 先写入日志，再在原 AMQP Channel 上手动确认。日志写入失败时，Channel 关闭会把未确认消息退回队列。确认结果不确定时，重投的相同消息复用原回执。生产端用同一 ID 发送不同内容时，捕获以 `TRANSACTION_CONTENT_CHANGED` 停止，需核对生产端的消息身份后再恢复。 [RabbitMQ 消费确认](https://www.rabbitmq.com/docs/confirms)

队列缺失或身份改变时保留原日志。恢复原队列，或审批后另建任务。启动前核对虚拟主机、Quorum 状态及保留设置。跨主机主节点选举和其他队列类型需要单独验收。

[原生测试](../../tests/rabbit-queue-ingress-run.py)

# 消息源接入与验收契约

[English](message-source-contract.en.md) · [验收项](acceptance.md)

Rivomesh 在源适配器与各目标之间保留消息原始数据、稳定事件标识和带版本的原生位点。一个任务由其 Worker 租约保护。适配器在同步日志及配置要求的副本确认写入后，才能向 Broker 确认相应消息。目标独立保存应用回执。消息目标与同步日志之间发生不确定提交时，允许重复交付，目标的原生去重能力需要单独验收。

消息源按产品、版本和角色启用。起点、可重放范围和排序粒度取决于 Broker。消费组、订阅、主题、队列、过滤器和原生确认方式纳入任务身份。连接持有地址、鉴权和 TLS 参数，任务持有队列或主题及起点。给同一逻辑源配置多路 fanout 时，各任务使用独立的持久订阅或消费组。允许同组多消费者的档案需证明分配、撤销、迟到确认与处理顺序。

| 档案 | 首批范围与验收 |
| --- | --- |
| Kafka | 已验证 3.9.2 双分区。保存分区位点和主题 UUID，原样转发到 Kafka 或原始落库 PostgreSQL。复验多 Broker 分区选主及租约转移时的确认边界。 [Kafka 源](../../zh-CN/kafka-source.md) |
| Redis Streams | 已验证 7.4.2 直连持久流。先读取原消费组的待确认清单，持久化后 XACK。复验真实主库切换、独立存储和可回收已确认历史的档案。 [Redis Streams 源](../../zh-CN/redis-streams-source.md) |
| Pulsar | 4.0.14 持久非分区主题已验收独占订阅、逐条确认、原 MessageId 和账本接管。分区、批量、Failover、Shared 和 Key_Shared 需继续验证。 [Pulsar 源](../../zh-CN/pulsar-source.md) |
| RabbitMQ 队列与 Stream | 队列 4.1.4 已验证稳定 Message ID、原 Channel 手动确认和退回重投。Stream 4.3.8 已验证原生 Offset、保留边界和持久追踪。Super Stream 分区与跨主机接管需另验。 [队列源](../../zh-CN/rabbitmq-queue-source.md) · [Stream 位点](https://www.rabbitmq.com/docs/streams) |
| RocketMQ | 5.5.0 单 Broker/单队列 Pull 已验证先写日志再推进原生位点、原 CommitLog 重放与接管。ACL/TLS、Controller 切换和 SimpleConsumer 不可见期、重试上限及死信处理需分档验收。 [RocketMQ 源](../../zh-CN/rocketmq-source.md) |
| NATS JetStream | 2.11.8 文件 Stream 已验证持久 Pull、AckSync、源序号、重投和原存储接管。可同时追加 PostgreSQL 并发布 Kafka V1 事件。源端独立物理节点、更多留存及过滤档案另验。 [NATS JetStream 源](../../zh-CN/nats-jetstream-source.md) |
| ActiveMQ Classic 与 Artemis | Classic 5.19.12 OpenWire 与 Artemis 2.57.0 CORE 各验证单次会话的事务确认、稳定重投标识、原 Store 恢复和同名队列替换拒绝。持久 Topic、共享消费与其他认证方式需分档验收。 [Classic 源](../../zh-CN/classic.md) · [Artemis 源](../../zh-CN/messaging.md#读取-artemis-core-队列) |

原生档案使用实际 Broker 验证二进制消息、目标投递、日志先于确认和原存储恢复。每种协议按是否支持可选起点、空载荷、历史重放和原生身份见证分别记录边界。高可用档案增加真实主节点、复制存储和网络分区切换。兼容矩阵记录 Broker 版本、认证方式、部署拓扑与目标。

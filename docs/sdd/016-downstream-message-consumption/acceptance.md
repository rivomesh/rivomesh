# RM-SDD-016 · 验收

| 验收项 | 验收条件 | 状态 |
|---|---|---|
| AC-MC-01 | 同一目标可供独立业务各收一份，同一消费组、订阅或队列内可按 Broker 语义分工。任务仍可投递到多个目标。 | DONE |
| AC-MC-02 | 预建交换机按原生绑定向两个持久业务队列投递。同队列内多个实例分工，业务 ACK 后仍可复核独立回执，完全无路由时保留断点，同名交换机更换归属后暂停。 | DONE |
| AC-MC-03 | 一个 Virtual Topic 发布到多个持久业务队列，正常消费不需要 RivoMesh selector。业务发布和私有回执使用同一 Broker 事务。 | DONE |
| AC-MC-04 | 验证持久订阅队列和消费者接管，正常业务 ACK 不影响独立回执和归属凭证。 | DONE |
| AC-MC-05 | Kafka、RocketMQ 和 Pulsar 原生多分区或多队列保留每个受影响物理位置的回执，验证重投、事务或业务键路由及布局切换。 | DONE |
| AC-MC-06 | 验收 JetStream 和 Redis Streams 独立组及组内分工，区分 EMQX 在线接收与可恢复离线投递。 | DONE |


## 本机 Docker 验收

- **MC-02** · RabbitMQ 4.3.8。两个持久业务队列各收到一份，同队列的两个工作者分工。业务 ACK 后独立回执可复核。模拟确认后中断，重放保留原事件 ID。完全无路由时保留原进度。同名交换机换了归属标记后旧凭证校验失败。默认交换机直投也通过回归。 [测试](../../../tests/rabbit-exchange-native.py)
- **MC-03** · ActiveMQ Classic 5.19.12。两个 Virtual Topic 业务队列各收到一份，业务消费者无需 EVENT selector。业务 ACK 后重新打开发布者可核对原回执。禁止写私有回执时，两个业务队列的新增写入均回滚。原单队列共享 KahaDB 接管用例也通过。 [测试](../../../tests/classic-virtual-topic-native.py) · [原单队列接管](../../../tests/classic-shared-store-run.py)
- **MC-04** · Artemis 2.57.0。MULTICAST 业务队列各收到一份，同队列的两个工作者分工。业务队列 ACK 后清空，私有摘要回执仍可验证。移除所有业务队列后发布拒绝，回执不前进。 [测试](../../../tests/artemis-multicast-native.py)
- **MC-06** · NATS 2.11.8 的 LimitsPolicy 和 Redis 7.4.2 的 Streams 已验证独立组与组内分工。业务 ACK 保留原消息历史和其他组的状态。EMQX 离线会话及 JetStream 其他保留策略的验收见下文。 [JetStream 用例](../../../tests/nats-cluster-run.py) · [Redis 用例](../../../tests/redis-promotion-run.py)

原有目标保持各自的配置和恢复路径。本轮通过新增可选命名目标接入下游业务队列。切换在用目标时需核对原位点、原资源和目标配置。本机验收未迁移实际运行环境。

Temurin 21.0.13.1 候选包 SHA-256 为 `c994ac833d13c409142a8a1d5b4937732dd59b1318cf58d5768ecc9d439af704`，用于 RabbitMQ、Classic Virtual Topic 和 Artemis 验收。Redis、JetStream 和 Classic 原单队列接管测试使用先前同批候选包 `ca5b920614b616ac8d7eca7122e82ec81cbb25fe6441a3f7d4d7aa67cb724764`。


## Kafka 多分区与 Pulsar Shared 验收

- **MC-05** · Kafka 4.1.2，2 个预建物理分区。使用发布包和真实 JDBC 发布日志验证结构分发、事务与快照路由、独立组、组内分工及退出接管。模拟确认后进度未提交，重投保留事件 ID 和字节。删除已确认记录、扩分区、替换同名 Topic 均阻止推进断点。 [Kafka 原生测试](../../../tests/kafka-partitions-native.py)
- **MC-01** · Pulsar 4.0.14，现有非分区 Topic。两个独立订阅分别收齐消息，同一 Shared 订阅中的两个消费者分工，业务 ACK 后仍能基于原回执恢复发布。 [Pulsar 原生测试](../../../tests/pulsar-shared-groups-native.py)

以上用例使用 Temurin 21 候选包 `8152e1fbece6f9187b8b627f275419359ecd5175bf2ca704fc176104265f9611`。单机原生验收用两分区验证投递和消费语义，并确认 32 分区的进度向量可写入日志并在重启后复核。

原 Kafka 单分区控制通知也通过三 Broker 原生回归。模拟提交响应丢失后可读取原回执，替换同名 Topic 后无法重放旧回执，发布断点未变化。 [回归夹具](../../../tests/kafka-notice-writer-run.py)


## Pulsar 原生多分区

- **MC-05** · Pulsar 4.0.14 的两个原生分区。两个独立订阅都收到结构和事务事件，同一 Shared 订阅里的两个成员分工。同一事务在所选分区按发布顺序可见。两个订阅 ACK 后，发布者从保存的位点重开并复核两个分区的原记录。模拟收到确认后位点未提交，重投保留事件 ID 和内容。物理归属标记变化、回执摘要损坏、分区扩容及同名替换均阻止从原断点继续。30 分区的回执通过日志字段长度与序列化往返校验。 [Pulsar 原生测试](../../../tests/pulsar-shared-groups-native.py)

候选包 SHA-256 为 `2005b7ea200ddfc11675f6fc3d8ffb5b0776bc17ebffcf057c82a7b94682fb4a`。采用 Temurin 21 构建，58 项定点 Java 测试、432 项控制台测试和发布包检查通过。原非分区 Shared 场景用同一候选包通过。


## EMQX 在线分组与离线持久会话

- **MC-01 / MC-06** · MySQL 8.4.13 到 EMQX 5.8.8。普通订阅和一个独立 Shared 组都收到全部事件，另一个 Shared 组的两个成员在组内分工。仅有离线普通持久订阅时，发布包收到 PUBACK 并可推进目标位点。Broker 使用原存储重启后，原 Client ID 继续收到事件。无匹配订阅时日志位点保持原值。原生 MQTT 用例记录离线持久订阅的 PUBACK 原因码 0，并验证未 ACK 消息的重投。启用持久会话后，Shared 订阅在会话过期时间为 120 秒时收到 SUBACK 0x9E，设为 0 时获准 QoS 1。该配置不保证 Shared 组离线积压，跨 Broker 持久性待验收。 [同步任务夹具](../../../tests/emqx-target-native.py) · [原生 MQTT 夹具](../../../tests/emqx-mqtt-qualification.py)


## JetStream 保留策略与独立业务队列

- **MC-06** · NATS 2.11.8 三节点 TLS 夹具。Interest 在两个独立消费者均 ACK 后删除原记录。WorkQueue 拒绝同一 subject 上重叠的第二个持久组，并在 ACK 后删除原记录。两种策略都无法直接满足发布端读回原记录的恢复契约。由 Limits 源流原生派生的 WorkQueue 可以清除已 ACK 的业务副本，源流的发布记录仍可完整读回。同一候选包通过 Limits 独立组、主节点接管、多数派故障与恢复、原流替换保护。 [JetStream 夹具](../../../tests/nats-cluster-run.py)

- **MC-01 / MC-05** · RocketMQ 单 Broker 双队列。原生拉取客户端显式分配队列，同组分工，独立组读全量，替换客户端读回两个队列的组位点。从旧断点重放保留事件 ID 和内容，损坏第二个回执会阻止恢复。两个 LitePull 成员自动分配队列，一个退出后另一个接管并收到原队列的下一条事件。队列数变化时恢复被拒绝。[原生测试](../../../tests/rocketmq-transport-in-container.sh)

- **MC-05** · Kafka 4.1.2，32 分区。发布包按同一行键路由更新和删除。逐分区末端偏移核验了结构和事务边界的分发，分区 0 额外保留归属标记。完整回执可恢复。共享路由测试覆盖快照、删除和缺失键。

- **MC-04** · IBM MQ Developer 9.4.5.1，本机 Docker。两条持久订阅各收一份。独立客户端以共享方式打开同一业务队列并分工，其中一个回退并断开后另一个接收未提交的消息。业务队列排空后仍可验证回执。禁止写入私有回执队列时两条投递同时回滚，删除所有订阅后不再推进回执，清空测试回执队列后拒绝恢复。[原生测试](../../../tests/ibm-mq-pipeline-native.py)

- **MC-01 / MC-04** · 本机 Docker [MySQL → IBM MQ](../../../tests/ibm-mq-pipeline-native.py)，IBM MQ Developer 9.4.5.1。单个任务同时向本地队列和 Topic 发布。队列管理器原卷重启前后，两个持久订阅分别收到字节相同的事件，各包含一个 COMMIT。停机期间源端继续采集。重建本地队列后对应目标拒绝推进。验收使用已授权的 Developer 许可、外部 IBM 客户端和 JDK 21。Topic 本轮验证 TCP，未覆盖 TLS 或多个队列管理器。

## 本机 Docker 多副本故障验收

- **MC-05** · [Kafka](../../../tests/kafka-partitions-native.py) `--replicated-tls`。三个 KRaft 节点，两个分区各三个副本，最小同步副本数为二。客户端使用私有 CA。停止分区 0 的主节点后，从原回执恢复，在两个分区发布结构事件，重开后复核新回执。
- **MC-05** · [Pulsar](../../../tests/pulsar-quorum-run.py) `--secure-metadata-quorum`。TLS 和 Token 认证，双分区在原 Broker 被强制停止和 BookKeeper 恢复后均能复核回执并继续发布。单独的非分区测试确认只剩一个 Bookie 时不能推进。
- **MC-05** · [RocketMQ](../../../tests/rocketmq-controller-promotion.py) `--product --memory-stores`。三副本 Controller 模式，主节点切换前后两个队列的确认偏移分别为 1 和 2。只剩一个同步副本时禁止继续发布。

上述故障注入均使用单机容器。未验证跨物理主机、所有内部链路加密或生产负载容量。

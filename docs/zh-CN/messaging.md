# 消息队列目标：配置、消费与恢复

English: [Messaging targets](../en/messaging.md)。配置示例：[messaging-v1.yml](../../config/messaging-v1.yml)。通用源、日志和多目标操作见 [手册](pipeline.md)。

## 在连接中选择 CA 证书

在「连接」中新增或编辑连接，启用源端或目标端，填写 TLS 地址。Kafka 请选择 SSL 或 SASL_SSL。点击「选择 CA 文件」，选择已有证书和版本或上传证书，点击「插入 CA 引用」，保存并测试连接。任务选择已保存的连接。每个角色单独绑定固定版本，上传新版本不会自动切换已有引用。更换 CA 时重新输入凭据。

Kafka, Pulsar (`pulsar+ssl://`), RabbitMQ (`amqps://`, `rabbitmq-stream+tls://`), NATS JetStream (`tls://`), EMQX (`mqtts://`), ActiveMQ Classic (`activemqs://`), Artemis (`artemiss://`), Redis Streams (`rediss://`), IBM MQ (`ibmmqs://`).

引用格式为 `rivomesh://files/<UUID>@<version>`。仅用于验证服务端证书。请勿上传客户端私钥。

## 实现范围

消息目标目前覆盖 Kafka、Pulsar、RabbitMQ、RocketMQ、ActiveMQ Classic、Artemis、Redis Streams 和 NATS JetStream。每个目标有独立投递线程、投递和快照断点、故障版本，可与多个 SQL 目标并行运行。一个目标阻塞时，其他目标继续投递。日志回收由全部订阅共同决定。

消息目标使用 **Broker 确认后的至少一次投递**。Broker 与日志数据库之间没有共同事务：消息已接收、确认丢失，或者确认后服务还没写下回执就崩溃，均可能重复。事件 ID 和内容在重放时保持稳定；消费者必须持久去重。目标断点表示 Broker 已确认，不表示业务消费者已经完成处理。不要以此断点直接判断业务接管已就绪。

PostgreSQL 17.12 和 Oracle Free 23.26.4.0.0 已分别通过 8 种消息目标的全量、原生事务和源断点续传。使用原存储恢复时，夹具核对原生位置和消息字节。各产品的部署和故障边界见对应档案。[PostgreSQL 验收](../verification/README.md#postgresql-source-milestone-and-native-wal-loss-boundaries) · [Oracle 断点](oracle-source.md)

### 路由与顺序

Kafka（2–32 分区）、Pulsar（2–30 分区）和 RocketMQ（2–24 队列）默认按事务 ID 或快照 ID 路由。勾选「按业务键路由」或设置 `messaging.routeByKey: true`，快照行和后续变更就会按包含表标识的行键路由。更新取新键，删除取旧键。改键可能跨分区。当前不支持自定义列表达式。

结构事件广播至所有分区。按业务键路由时，BEGIN、COMMIT 和快照边界也广播。副本和重投按事件 ID 去重。单个分区收到 COMMIT 时，其他分区的行可能还没到。需要原子处理时，下游应跨工作者按事务 ID、序号和预期行数重组。分区内发布有序，多工作者并发处理的完成顺序不保证。切换路由需在对账后的断点启用新代次。

### 本机多容器集群恢复档案

下表记录每种 Broker 的选主或提升方式，以及对应的资源、回执和消费检查。缺口测试在 Broker 确认后中断日志提交，再核对重试的事件 ID 和内容。经审批跳过事务时，保留原业务回执，只推进选中的订阅逻辑断点。消费端应将事件 ID 和业务变更一同持久化，再确认消息或提交偏移。[非 Kafka 缺口通知](../verification/README.md#native-non-kafka-destination-gap-notices) · [原生事务跳过](../verification/README.md#native-message-transaction-skip)

| 目标 | 本机拓扑与恢复证据 |
| --- | --- |
| Kafka | KRaft 选主、同步副本不足时暂停、保留原分区和消费组偏移。多副本缺口 Topic 复核原记录，拒绝替换后的 UUID。[选主与偏移](../verification/README.md#replicated-kafka-publication-and-offsets) · [缺口复核](../verification/README.md#native-message-transaction-skip) |
| Pulsar | 双 Broker、BookKeeper 多数派和 ZooKeeper 选主。恢复后保留原账本、条目和消息字节，拒绝同名空 Topic。[原生回执和消费去重](../verification/README.md#pulsar-original-topic-and-native-receipt-verification) · [内部 TLS](../verification/README.md#pulsar-authenticated-internal-links) |
| RabbitMQ | 三成员 quorum 业务队列和可选三成员回执流。多数派丢失时保留回执，SQL 同级目标继续。使用原卷恢复后 Worker 续传，核对原生重投和 ACK，拒绝丢失的队列和同名空回执流。[集群恢复](../verification/README.md#lg-04-local-message-cluster-acceptance) · [回执丢失](../verification/README.md#rabbitmq-preceding-receipt-loss) |
| RocketMQ | Controller 选主、Broker 提升和同步副本门槛。原 Topic 丢失时保留回执。重开的消费组从已提交偏移继续。[Worker 恢复](../verification/README.md#packaged-mysql-cdc-worker-with-rocketmq-controller-broker-recovery) · [消费确认](../verification/README.md#artemis-and-rocketmq-native-gap-consumer-settlement) |
| ActiveMQ Classic | KahaDB 共享卷主备，同一 OpenWire 和 Jolokia 入口接管。发布重试和消费事务重投保留原事件 ID。清空队列导致归属记录丢失时停止投递，恢复较早的非空备份时也拒绝续传。[KahaDB 恢复](../verification/README.md#activemq-classic-shared-kahadb-failover) · [资源丢失](../verification/README.md#lg-04-local-message-cluster-acceptance) |
| ActiveMQ Artemis | 共享存储主备，共用稳定 Core 入口。接管后丢队列时保留原回执。非破坏性游标重读已确认的缺口通知。[共享存储](../verification/README.md#artemis-shared-store-primary-and-backup) · [队列丢失](../verification/README.md#artemis-promoted-backup-queue-loss) · [消费确认](../verification/README.md#artemis-and-rocketmq-native-gap-consumer-settlement) |
| Redis Streams | 原 AOF 副本提升、双份持久确认和消费组待确认列表恢复。原生回执记录丢失时停在原断点。[副本提升和消费组](../verification/README.md#redis-streams-promotion-and-pending-entry-recovery) · [回执丢失](../verification/README.md#redis-streams-preceding-receipt-loss) |
| NATS JetStream | 三容器流副本、原生选主与持久确认。流丢失、同名替换或原记录丢失均阻止续传。[多数派和积压](../verification/README.md#nats-jetstream-tls-and-quorum) · [回执丢失](../verification/README.md#postgresql-to-jetstream-with-a-missing-confirmed-receipt) |

管理台将八种目标标记为 **已验证**，并注明本机多容器范围。验收中，恢复原存储或切换至保有原数据的副本后，积压消息补发并由消费者读到。ActiveMQ 共享存储主备共用同一持久目录。Redis 副本由运维或外部故障切换组件提升。[验收范围](../verification/README.md#lg-04-local-message-cluster-acceptance) · [站点部署验收](#站点部署验收)

## 配置与界面

在「连接」和任务向导选择 **RabbitMQ**，再选 **AMQP 队列** 或 **原生 Stream**。每条连接可开启一个或两个角色，如需不同账号，请分别创建连接。AMQP 消费使用源端角色的管理 API 设置。具体队列或 Stream 在任务中指定。现有 V1 YAML 的适配器标识继续有效。

在「连接」启用所需角色后，可以分别测试源端和目标端。九种消息目标都提供「测试目标端登录」。测试使用该角色的凭据，并记录执行节点和连接修订。RocketMQ 检查 NameServer 是否发现 Broker，Pulsar 验证二进制连接，ActiveMQ Classic 验证 OpenWire 登录。Redis Streams、NATS JetStream 和 Artemis 还检查相应的服务能力。测试期间不创建业务 Topic、队列或消费组。选定资源后，在任务预检中继续核对权限和资源配置。

Kafka 目标连接可以保存安全协议、SASL 机制、备用 Broker 及 SSL/SASL_SSL 的 CA PEM 路径。使用本地路径时，CA 文件应挂载到执行节点的相同绝对路径。选择「在任务中配置」可保留旧任务中的 Kafka 安全参数。启用连接级设置后，绑定到该修订的任务使用连接参数，Topic 和路由仍在任务中配置。ActiveMQ 连接可保存默认使用 JVM 信任库的 `activemqs://`（Classic）和 `artemiss://`（Artemis）地址。

新建 任务时选择对应消息产品，逐个源 database 填写消息命名空间；可添加其他消息或数据库目标。界面提供 Topic、Stream、Kafka 认证协议/SASL 机制、令牌、副本数和消息上限，预览遮蔽密码/令牌，保存后仍需检查和启动。多地址、高级部署通过 YAML 导入。命名空间只能使用字母开头的字母、数字和下划线，最多 63 个字符。

`url` 和 `messaging.endpoints` 不允许内嵌用户信息或查询参数。用户名/密码使用独立字段；NATS 可以选择 `messaging.token`。密码/令牌可引用 `${ENV_NAME}`，不放入事件或状态响应。检查只建立连接/查询能力，不创建队列、Stream 或复制连接。

| 参数 | 作用 |
|---|---|
| `messaging.autoCreate` | 首次发布前创建资源；false 要求运维先创建。已经初始化的资源消失时不自动重建 |
| `replicas` | Kafka/NATS 副本数、Redis 总副本数（含主节点）；Rabbit quorum 队列首次创建成员数，不是自动添加 Broker 节点 |
| `maxMessageBytes` | 完整 JSON 包络 UTF-8 字节上限，默认 1 MiB；还需满足 Broker 实际限制 |
| `connectTimeoutMillis` / `requestTimeoutMillis` | 连接、发布确认/管理请求超时，范围 100–120000 毫秒 |
| `endpoints` | 同一 Broker 集群的额外入口；不能把独立 Broker 集群作为故障替换地址 |
| Kafka `topic` | 此目标订阅的专用 Topic，所有映射库/表共用，避免海量表各建 Topic |
| Kafka `securityProtocol` / `saslMechanism` | PLAINTEXT、SSL、SASL_PLAINTEXT、SASL_SSL；SASL 支持 PLAIN、SCRAM-SHA-256/512 |

Rabbit 默认虚拟主机 `/` 使用 `amqp://host:5672` 或 `amqp://host:5672/%2f`。`amqp://host:5672/` 按 AMQP URI 规范表示空名字虚拟主机，通常不存在。额外入口必须使用相同协议和虚拟主机。`amqps://`、NATS `tls://` 默认使用 JVM 信任配置；当前只提供用户名/密码或令牌认证，NKey/JWT 文件、完整证书向导和 TLS 实测矩阵仍待完成。

## 资源与发布协议

每个命名空间使用 `namespace.__schema`、`namespace.__transactions`，以及 `namespace.table`。表名包含路由语法、长度过长，或者以 `__`/`_rm_` 开头时，表通道改为 `_rm_` 加表 ID 的 SHA-256；包络中的 `tableId` 和 schema 仍保留原始数据库/表名。不要把保留控制通道当作业务表。

Kafka 将这些逻辑通道合并写入 `messaging.topic`，用 `rivomesh_channel` header 保留通道名。默认使用专用单分区 Topic，固定 acks=all、enable.idempotence=true、max.in.flight=1；不是 Kafka 原生事务生产者，仍采用上述至少一次契约。副本数为配置值，min.insync.replicas 为 `replicas/2+1`，关闭 unclean leader election，retention.ms/bytes 为 -1，cleanup.policy=delete。消费者需自行规划归档/保留，不能随意启用压缩淘汰历史。增加分区或改保留策略需要新计划；单分区吞吐有硬件上限，不承诺任意横向扩容。

Kafka 所有 Broker 必须关闭 `auto.create.topics.enable`；服务可用 Admin API 显式首次建 Topic。否则误删 Topic 可能被生产者的元数据刷新自动建空，掩盖缺失历史。服务检查所有 Broker 的该配置，需相应 DescribeConfigs 权限；Topic 还需 Describe/DescribeConfigs/Write，首次创建需 Create。已有 Topic 的副本、ISR、大小和保留属性不符时阻断，不直接修改。Kafka clusterId 首次绑定到持久日志，重连到不同集群报 `BROKER_IDENTITY_CHANGED`，不能将独立集群当作普通备用地址。

副本数为 3 时，分别核对数据分区的 ISR 和 KRaft Controller 多数派。Rivomesh 的 Topic 要求最小 ISR 为 2，并使用 `acks=all`。两个 Controller 可以提交集群元数据，同一时刻某个 Topic 可能只剩一个同步数据副本。用 `kafka-topics.sh --bootstrap-server <broker>:9092 --describe --topic <topic>` 查看分区 Leader 和 ISR，用 `kafka-metadata-quorum.sh --bootstrap-server <broker>:9092 describe --status` 查看 KRaft 元数据状态。若 `KAFKA_RETRY` 时发布回执停住且 ISR 不足，恢复原 Broker 存储并等待分区恢复 ISR。重投时沿用原事件 ID。[Kafka KRaft 手册](https://kafka.apache.org/39/operations/kraft/) · [Kafka 3.9.2 最小 ISR 语义](https://kafka.apache.org/39/javadoc/constant-values.html#org.apache.kafka.common.config.TopicConfig.MIN_IN_SYNC_REPLICAS_DOC)

消费者先持久暂存事件字节和 ID，再提交消费组位点。Kafka 提交的值是下一条记录的位点。消费位点与 Rivomesh 发布回执分别记录，重放时按事件 ID 去重。[Kafka 消费位点 API](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

[Kafka 实库夹具](../../tests/kafka-cluster-run.py) 使用 Apache Kafka 3.9.2、三副本单分区 Topic、三个 KRaft 投票节点和一个独立 Broker 来验证数据 ISR 不足的情况。夹具将确定性源事务写入持久 JDBC 日志，使用 Rivomesh 发布包中的传输实现与原生消费组提交。它验收保留原数据卷时的进程故障。源库实库 CDC、TLS、Controller 多数派丢失、存储丢失和吞吐容量需分别验收。

#### Kafka 多分区发布

在 Kafka 4.1.2 上预建空的专用 Topic，在任务向导填写分区数，或在 YAML 设置 `messaging.kafkaPartitions` 为 2 到 32。分区数与原物理 Topic UUID 在整个投递期间保持稳定。RivoMesh 首次发布前写入一条 `PUBLICATION_START` 归属记录，后续通过具备 Topic UUID 的 Produce 请求投递。需要 ACL 允许读取确认记录，同时只授予此目标的发布者写入权限。本档案要求预建 Topic。

BEGIN、ROW 和 COMMIT 按事务 ID 固定到同一分区。快照按快照 ID 路由，SCHEMA 发往每个分区。原始消息键和事件 ID 保持稳定。每个消费者组独立维护位点。同组实例分配不同分区，接管按 Broker 的消费组协议运行。下游应识别归属记录，并保留本分区已收到的结构版本。跨事务没有全局顺序，源事务也可能分批发送。持久保存业务结果和事件 ID 后再提交消费位点。

RivoMesh 记录已确认的每个分区的位点和摘要。重启后核对归属和整组进度。扩分区、Topic 换代或确认记录缺失会暂停目标，应先保留原资源和日志，再计划切换。现有固定 Topic 追加、Kafka 原生转发和恢复通知仍使用单分区档案。 [协议](https://kafka.apache.org/41/design/protocol/) · [本机验收](../sdd/016-downstream-message-consumption/acceptance.md)

#### 核对失败事务之前的 Kafka 回执

Kafka 因完整增量事务应用失败而暂停后，先暂停整个任务，将目标错误代次传入只读核对命令。

```bash
java -jar rivomesh.jar review-kafka-recovery config.yml kafka 1
```

`PRECEDING_KAFKA_RECEIPTS_VERIFIED` 返回前一笔已确认事务在每个映射命名空间的原生 `COMMIT` 位点和字节摘要。命令使用无消费组的只读已提交消费者，最多检查最后 512 个分区位点，核对已绑定集群、本次读取的 Topic 身份和稳定分区范围，并在结束时重读日志。缺少回执，或看到后续事务的 `BEGIN`/`COMMIT` 时拒绝核对成功。返回的 Topic UUID 摘要对应这次读取，原日志的传输绑定保存的是 Kafka 集群身份。

核对结果用于审阅前一笔已确认事务的回执。日志暂停后，仍需核实可能在途的 Kafka 生产者。发布持久缺口通知需要独立审批操作及 Broker 围栏。此命令保留原事件、Broker 记录、消费位点和日志确认。可用 `tests/kafka-cluster-run.py --only-recovery-review` 复现实库核对。

在共享管理模式下，给运行同一发行版本的 Controller 和 Agent 启用 `cluster.recoveryReview`。有权管理该任务及所属 Agent 的管理员可暂停整条任务，然后在暂停的 Kafka 目标上点击 **核对 Kafka 回执**。任务历史会显示完成状态，点击 **查看回执** 可查看位点和摘要。请求离开近期列表或 Agent 离线后，仍可 **按请求 ID 查询回执**。

API 调用方以稳定的 `X-Request-ID` 调用 `POST /api/tasks/<task>/actions`，请求体为 `{"action":"REVIEW_KAFKA_RECEIPTS","expectedRevision":"<当前任务修订号>","subscriptionId":"kafka","errorCount":1}`。HTTP 202 表示控制面已接收请求并等待所属 Agent 处理。轮询 `GET /api/tasks/<task>/recovery-receipts/<request>` 获取结果。成功时 `kafkaReview` 包含观测的任务代次、错误代次、事务序号和摘要。`KAFKA_RECOVERY_PUBLICATION_UNCERTAIN` 表示投递状态无法确认，回执不包含已核对的位点。再次核对请使用新请求 ID 和当前修订号。回执记录的是当时的观测，跳过或重放失败事务需要另行审批。

可用 `tests/kafka-cluster-run.py --only-managed-recovery-review` 在四个真实 KRaft Broker 上验证发行包的 HTTP 管理流程。隔离用例使用两个仅监听环回地址的管理入口和共享 H2 控制库，核验跨入口重试、所属节点离线后查询、拒绝确认部分发布，以及目标进度保持原值。

#### 核对 Kafka 通知计划

管理员可以预览发往预先登记的 Kafka 专用控制 Topic 的故障通知。先在 Kafka 目标的 `messaging` 配置下填写可选的 `recoveryNotice` 并使配置生效，再核对前序回执。

```yaml
messaging:
  topic: sales.events
  recoveryNotice:
    controlTopic: rivomesh.sales.recovery
    clusterSha256: "<KAFKA: 加 Kafka 原生集群 ID 的 SHA-256>"
    topicId: "<Kafka Topic UUID 的原生字符串>"
    reservationId: "<预先登记的 Topic 预留 UUID>"
```

控制 Topic 必须与任务为每个 Kafka 业务目标配置的 Topic 不同，管理面也会按已知 Broker 连接地址检查目标资源冲突。计划会验证专用 Topic 已存在于原 Kafka 集群，满足单分区、至少三个副本、最小 ISR 为多数派、无限期保留和禁用自动创建的要求。已知地址无法证明所有别名或外部写入端所指向的物理资源均独立，发布受阻状态为 `KAFKA_NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED`。

专用 Topic 设置 `cleanup.policy=delete`、`retention.ms=-1`、`retention.bytes=-1`、`unclean.leader.election.enable=false` 和 `remote.storage.enable=false`。`max.message.bytes` 可取 2048 至 65536，`min.insync.replicas` 取配置副本数的多数。所有 Broker 均设置 `auto.create.topics.enable=false`。核对计划时需要读取业务 Topic，并有权查询 Kafka Topic 和 Broker 配置。

暂停整条任务，获得新一次成功的 Kafka 回执核对结果，再从回执窗口选择 **核对 Kafka 通知计划**。API 调用使用 `POST /api/tasks/<task>/kafka-notice-plan`，请求体为 `{"expectedRevision":"<当前任务修订号>","predecessorRequestId":"<成功核对的请求 ID>"}`。所属节点重新核对已认证的前序回执、任务修订号、管理员、原始失败事务和 Topic UUID。响应返回计划与通知内容的确定性摘要，并始终标记 `executionAuthorized: false`。修改配置、迁移所属节点或旧回执缺少原始失败摘要后，请重新核对回执。

可用 `tests/kafka-cluster-run.py --only-managed-notice-plan` 在两个管理入口和真实 Kafka 集群上验证只读计划流程。

### 为新的业务发布保留物理归属证据

在所属 Agent 的启动配置设置 `kafkaPhysicalOwnershipEvidence: true`，即可核对新的 Kafka 业务发布。Agent 在 Worker 启动时检查共享库的生效配置及投影文件，只交给 Worker 在该配置及所属目录下可用的签名密钥。同一生效配置与日志代次下，首个成功核对的 COMMIT 记录 Kafka Topic UUID、Broker 确认偏移和精确内容摘要。发布检查点先暂存证据，成功 ACK 与正式证据在同一个日志库事务提交。

Linux 和 Docker 部署在执行成员的 platform YAML 根级设置此项，然后重启该成员。手工部署 Kubernetes 时，修改 Agent ConfigMap 内的 `platform.yml`，重新应用清单并滚动更新 Agent。Helm 部署在 Agent Release 或运行 Worker 的共享任务组合 Release 中设置 `platform.kafkaPhysicalOwnershipEvidence=true`。

启用后，Worker 在发布前检查收据表及对应的 SQL 权限。有建表权限时，Worker 可补建缺失的收据表。遇到 `KAFKA_PHYSICAL_JOURNAL_NOT_READY` 时，请检查日志库 schema、暂存表的 SELECT、INSERT、DELETE 权限和历史表的 SELECT、INSERT 权限。MySQL 收据表使用 InnoDB 和 utf8mb4_bin 排序规则，PostgreSQL 协议的日志库使用持久普通表。关闭此选项时，现有日志库可继续处理业务 ACK，无需收据表。

共享控制库为签发授权的 Agent 节点、进程实例、租约代次和租约窗口独立签名，证明授权签发时观察到的成员租约。日志库给发布检查点和订阅 ACK 记录 UTC 毫秒并签名，只比较同一日志库的两个时间值。控制库、日志库和 Kafka 的时钟差异无法证明事件先后。两次写入之间如遇日志库时钟回拨，业务 ACK 仍提交，该条 COMMIT 保持缺证。同一配置重启后可在待入库收据中保留原 Agent 见证。早期物理收据缺少新增的成员及时序证明，同一配置后续新观察到的 COMMIT 可以生成新证明。

Kafka 业务身份需要 READ 权限才能回读确认偏移。只有 WRITE 权限时，业务仍正常发布和 ACK，物理归属保持缺证。该配置最多核对 16 个命名空间，读取不可用时，每个 Worker 最多每 30 秒重试一次。证据从记录对应的 ACK 起算，早期写入和未留证的历史配置仍缺证。此流程不回填过去的证据，通知发布仍受阻。

管理员可以通过任一受管入口查询留存的证据。任务仍处于暂停状态时，打开成功的 Kafka 回执核对结果并选择 **查验物理收据**。API 客户端向 `POST /api/tasks/<task>/kafka-physical-receipt` 提交 `{"expectedRevision":"<当前任务修订号>","predecessorRequestId":"<成功的 Kafka 回执核对请求 ID>"}`。所属节点核对当前失败、签名、确切前序 ACK 和 Kafka Topic 的物理标识。`VERIFIED` 返回收据摘要及日志库时间。`MISSING` 表示未留证、签名未核实、物理 Topic 已变化，或旧收据只覆盖较早的 ACK。`UNREACHABLE` 表示所属节点、日志库或 Broker 的读取未完成。任务或失败变化后请刷新前序核对。查询不授予通知发布权限。

Kafka 3.9.2 实库档案使用 TLS/SCRAM-SHA-512，两个 Controller 通过同一个 Agent 查验。重建同名 Topic 会提示缺证。使用 Temurin 21 运行 `python3 tests/kafka-notice-writer-run.py --managed-physical-receipt <应用JAR>` 可复验。[实库证据](../verification/README.md#managed-signed-receipt-queries-with-a-native-kafka-broker)

预览的 `catalogCoverage` 显示受管任务的物理归属。`VERIFIED_SINGLETON` 表示一项任务、一个配置版本和一个 Kafka 目标。目录最多四项任务、八个保留配置版本、十二条 Kafka 路由时，`VERIFIED_AT_REVIEW` 表示已按原生 Kafka 集群 ID 和 Topic UUID 核对每条业务路由，范围包括已停止的任务和配置历史中可回退的版本。由当前所属节点按各版本的配置读取 Broker 元数据。即使连接地址使用不同的别名，只要业务目标和通知 Topic 的物理标识相同，就返回 `CONFLICT`。

超过核对上限、Broker 或所属节点不可达、历史配置无法解析时，归属状态为 `INCOMPLETE`。目录或配置在核对期间变化时，需要重新核对。所属节点先按当前 Worker 的凭据引用授权和受保护环境规则检查历史配置。已撤销的引用会阻止该路由发起探测。核对结果描述当前恢复这些配置会连接到哪里。发布仍需历史物理归属、完整的 Kafka 授权和审批证据，所有预览仍会阻止发布。

所属 Agent 可在私有启动配置中设置 `kafkaNoticeWriters`，核对独立通知写入身份。每项包含 `taskId`、`targetId`、`clusterSha256`、`topicId`、`bootstrapServers`、`username` 和 `password`。凭据引用只交给 Agent，连接地址使用可信的 Kafka `host:port` 列表。任务使用其他别名时，独立身份仍连接 Controller 配置的地址。两个身份的用户名和密码均须不同。两个会话都使用 Kafka 目标的 SCRAM 机制，经 `SASL_SSL` 和 Agent JVM 信任的 CA 校验证书与主机名。

预览的 `writerEntitlement` 来自 Broker 返回的有效权限。业务身份须能读取两个 Topic 的元数据，且对通知 Topic 只有只读权限。独立身份在通知 Topic 需要 `WRITE` 及其隐含的 `DESCRIBE`，对该业务 Topic 至少要有 `DESCRIBE`，且不能修改它。两个身份均须取得 Broker 的有效操作列表。可用 `python3 tests/kafka-notice-writer-run.py <应用包>` 验证该权限规则。核对结果适用于当前身份和 Topic，发布仍需完整的管理目录、Broker 授权证据与审批后的事务发送流程。

### 为新任务登记首次发送证据

对含 Kafka 目标且使用 `LOCAL` 日志的新任务，在通过共享管理入口创建前，于任务 YAML 根级设置 `kafkaHistoryFromFirstSend: true`。启动前还要在所属 Agent 启用 `kafkaPhysicalOwnershipEvidence`。独立运行、外部日志以及给既有任务修改登记开关均会被拒绝。

任务创建时，共享控制库签署初始配置和分配的日志代次。首个 Worker 启动前，Agent 在本地一笔事务内写入任务、订阅、同一起点和空的首次发送记录，然后重新核对 Agent 租约和生效配置，才在控制库标记起点就绪。重启会校验原日志及代次。请同时保全所属 Agent 的数据目录和控制库备份。若已就绪任务的日志缺失或签名校验失败，应停止并检查原始存储。通过重启无法为替换日志重新登记同一起点。

每个 Kafka 订阅的首批业务消息实际发送前，日志提交一条带签名的摘要，绑定生效投影、日志代次、订阅、租约代次和首批消息的准确内容，保存的只是摘要及必要元数据。每次结构、快照或增量发送都会核对起点。首次发送失败或结果不明时保留 `UNKNOWN`，普通业务重放或 ACK 成功也不会把它升级为已证。每个订阅只保留首批意图，后续发送和 Broker 内部重试没有逐笔记录。没有配置物理 Topic 时，Produce 按 Topic 名称发送，首批意图本身无法确定完整的历史归属。恢复独立备份时应协调控制库与本地日志的时间点。

### 为新任务绑定物理 Topic

启用审批发送前，先创建各个业务 Topic，再创建托管任务。每个 Kafka 目标都要指定以下配置，并补充常规连接地址、凭据、映射和 Topic 策略。

```yaml
kafkaHistoryFromFirstSend: true
targets:
  - id: orders-kafka
    product: KAFKA
    messaging:
      autoCreate: false
      securityProtocol: SASL_SSL
      saslMechanism: SCRAM-SHA-512
      topic: orders.events
      physicalTopic:
        clusterSha256: "<将 KAFKA: 与原生集群 ID 拼接后计算 SHA-256>"
        topicId: "<业务 Topic 的原生 UUID>"
```

从 Kafka Topic 描述和集群管理接口获取原生标识。托管任务把这些路由与初始配置和日志代次一起签名。Worker 用 Produce v13 按指定 UUID 发送结构、全量和增量数据，并逐目标逐配置保存最近一次已确认 COMMIT 的位点及摘要。管理员审阅故障时，所属 Agent 读回确切的 Kafka 原生记录。更换 UUID 需要新建登记任务并审核迁移。历史上曾按名称发送的配置仍会阻断完整历史审批。 [Kafka 4.1 协议](https://kafka.apache.org/41/design/protocol/)

审批发送需要 Kafka 4.1 或更新版本，并启用事务版本 2。应用包内的通知传输使用隔离的 Kafka 4.1.2 SDK。普通按名称同步使用独立的 Kafka 3.9.2 SDK。故障切换后检查管理接口返回的原生标识。同名重建会产生新 UUID，应先确定恢复方案。

在任务所属 Agent 配置通知写入身份。业务身份需要集群级 `DESCRIBE`，用来核对匹配控制 Topic 的权限。通知身份需要该 Topic 名称的精确 `WRITE` 授权，以及其负责通知所用 `rivomesh-kafka-notice-` 事务标识的权限。Kafka 超级管理员仍由 Broker 运维管控。专用控制 Topic 应隔离其他业务写入方。发送前检查覆盖匹配字面名称、通配符和前缀的授权。 [Kafka 授权](https://kafka.apache.org/41/security/authorization-and-acls/)

### 发送目标缺口观察通知

在 Redis Streams、NATS JetStream、Pulsar、RocketMQ、ActiveMQ Classic、ActiveMQ Artemis 和启用了[回执流](#rabbitmq-回执流)的 RabbitMQ 订阅上，可配置 `messaging.gapNotice: true`。启用后沿用现有业务断点。Kafka 使用下文的审批与投递流程。

Artemis 实库复验按通知 ID 和字节精确核对后 ACK，并在同一非破坏性队列上重新打开消费游标。新游标可重读已确认的消息，消费者应在持久收件箱中按通知 ID 去重。RocketMQ 校验原始偏移和字节，消费后提交该测试消费组的下一偏移，并从已提交偏移重新打开。通知流程保持业务检查点。 [Artemis 非破坏性队列](https://artemis.apache.org/components/artemis/documentation/latest/non-destructive-queues.html) · [验收记录](../verification/README.md#artemis-and-rocketmq-native-gap-consumer-settlement)。

暂停流水线，等待 Worker 释放所有权。失败订阅须有完整的增量投递故障，以及上一笔已确认事务保留的原生 COMMIT。操作人员在具备任务配置、日志库和 Broker 权限的受信主机上审阅当前切点，并使用返回的 SHA-256 审批投递。

```sh
java -jar rivomesh.jar plan-destination-gap config.yml subscription-id 3
java -jar rivomesh.jar dispatch-destination-gap config.yml subscription-id 3 APPROVED_SHA256
```

审阅结果的 `plan.resource` 是独立的 Broker 资源。JetStream 使用主题 `<resource>.notice`。ActiveMQ Classic 另用 `<resource>.receipts` 为回执队列。按产品档案给操作账号和消费者授予所需资源权限。若关闭 `messaging.autoCreate`，投递前须按产品档案预建这些资源及原生归属记录。

`RIVOMESH_DESTINATION_GAP_OBSERVED_V1` 通知包含任务、日志代次、订阅、失败与已确认序列，以及审批范围摘要。通知不携带业务行数据。成功投递会把 Broker 回执写入日志库。在同一暂停切点重试会返回原回执。Broker 已确认但日志库回执写入中断时，重试可能重复投递。消费者用 `noticeId` 去重，并独立记录消费完成状态。

失败事务和各订阅检查点保持原位。切点须与审批一致。每次新投递都会核验前序原生回执。请先恢复原目标证据。命令结果可归入事故记录，目前可通过独立命令行发送。


### 跳过发送前超限的事务

新建 Redis Streams、JetStream、RabbitMQ、ActiveMQ Classic、Artemis、Pulsar 或 RocketMQ 任务时，启用 `messaging.gapNotice: true` 和 `messaging.retainPublicationAttempts: true`。RabbitMQ 同时启用回执流。从任务创建起保留发送记录，日志才能覆盖首次业务投递。

出现 `MESSAGE_TOO_LARGE` 后暂停整个任务，保留选中订阅的完整故障证据，再打开目标断点审阅。审阅需要核对原生前序回执和发送前拒绝记录。确认任务、订阅、故障位点及前序回执后，在 **跳过事务** 中显式批准数据缺口。已有发送尝试时需要另行恢复。

专用原生通知的类型为 `RIVOMESH_DESTINATION_TRANSACTION_SKIPPED_V1`。消费者可按任务、流代次、订阅和故障序号关联缺口，并按 `noticeId` 去重。日志分别保留逻辑跳过与最近一笔真实业务回执。审批和确认完成后，显式恢复对应订阅和任务。若原生确认后日志提交中断，按原审批和事件重试。审批待恢复期间任务保持暂停。每两笔真实业务确认之间支持一次跳过。Kafka 保留独立的预留 Topic 审阅和通知协议。 [原生验收](../verification/README.md#native-message-transaction-skip)

下一笔业务事务提交前，保留已确认的跳过通知及原 Broker 资源。发布器从逻辑缺口重开时，会先核对通知 ID、确认时的原生位置及资源身份，再打开业务发布器。缺少这些证据时订阅停在原缺口，从 Broker 原存储恢复该通知后再重试。相同 ID 的早期重复通知无法代替该确认记录。

### 审批并发送缺口通知

暂停任务，在已完成的 Kafka 回执审阅中预览失败订阅。管理目录通过完整路由核对时，选择 **登记审批**。历史归属不完整时可以 **登记条件审批**。记录封存本次故障、审批人、配置修订、控制 Topic UUID、路由摘要和通知内容。配置、写入权限或物理 Topic 变化后应重新预览和审批。

API 调用使用 `POST /api/tasks/<task>/kafka-notice-approvals`，携带固定的 `X-Request-ID`，请求体包含 `expectedRevision`、`predecessorRequestId` 和 `approvalScopeSha256`。条件齐备返回 `RECORDED`，缺证时返回 `RECORDED_BLOCKED`，两种响应均含 `executionAuthorized: false`。

原审批人选择 **核对发送条件**，也可调用 `POST /api/tasks/<task>/kafka-notice-approvals/<request-id>/preflight` 并提交 `expectedRevision` 和 `approvalScopeSha256`。服务重新核对原审批、审计记录、路由、写入权限和故障前最近一笔 ACK。返回 `SENDER_READY` 后可选择 **发送缺口通知**。受阻时界面显示缺失证据或 Broker 条件。

发送接口使用 `POST /api/tasks/<task>/kafka-notice-approvals/<request-id>/dispatch`，保留上述两个字段，并分配新的固定 `X-Request-ID`。两个管理入口都能通过 `GET /api/tasks/<task>/recovery-receipts/<dispatch-request-id>` 查看进度。HTTP 响应丢失时沿用原发送请求 ID。结果不明时保留原发送记录，所属 Agent 核对 Kafka 原生回执后再确认。通知成功记录物理 Topic、原生位点及内容摘要，发送期间保留原失败事务、两路订阅 ACK、业务 Topic 和消费者位点。

所属 Agent 在 Kafka 提交前中断时，事务日志保留待确认的确切位点。只有 Broker 确认事务已中止且原消息仍可核对时才会补发。提交响应丢失时，Agent 从原位点找回已提交通知及回执。控制 Topic 缺失或更换时，操作保持待确认。

### 审批跳过 Kafka 事务

任务和订阅暂停后，打开 Kafka 回执审阅。对于有持久 `REJECTED_BEFORE_SEND` 证据的订阅，选择 **跳过 Kafka 事务**，填写原因，核对缺口，登记审批并检查发送条件，再选择 **确认跳过该事务**。此流程要求 Kafka 4.1 的事务型 Topic UUID 寻址、从首笔发送开始可核验的历史、`retainPublicationAttempts: true`、固定的业务 Topic UUID 和单独预留的控制 Topic。API 在预览和登记审批时提交同一个 `skipReason`，发送前检查和发送使用登记的审批摘要。省略 `skipReason` 则走普通通知流程。

Kafka 将 `RIVOMESH_KAFKA_TRANSACTION_SKIPPED_V1` 提交到控制 Topic。消费者按 `noticeId` 去重，并从消息体读取跳过的流序号。该记录表示指定 Kafka 订阅出现数据缺口。Agent 核对原生记录后，在同一次日志库事务中提交逻辑 ACK、缺口回执及发布尝试状态，保留原业务物理 ACK 和其他订阅断点。日志提交中断时，普通恢复保持阻塞。Agent 重启后沿用原发送和原生位点。成功回执包含 `KAFKA_NOTICE_TRANSACTION_SKIPPED` 和 `nativeReceipt.skippedSequence`。显式恢复订阅和任务后，业务发布器打开时会先核对原控制 Topic UUID 和原生记录，再发送下一笔业务事务。

每两笔已确认业务事务之间可跳过一次。如果失败前可能已经向业务 Topic 发送消息，需要走独立的恢复流程。订阅停在缺口处时应保留原控制记录。原记录或 Topic UUID 无法核实时，恢复原控制 Topic 后重新核对持久请求。

单主机三节点验收还在 Kafka Broker 间及 KRaft Controller 链路启用了双向 TLS。每个节点使用独立证书和私钥。客户端即使信任集群证书，未提供客户端证书时仍会被内部监听端口拒绝。外部监听端口使用 TLS 和 SCRAM。复现使用 `tests/kafka-notice-writer-run.py --managed-notice-dispatch --internal-mtls`。 [验收记录](../verification/README.md#native-message-transaction-skip)

Temurin 21 下的五项实测覆盖分区 Leader 强杀后选主、ISR 只剩一个时元数据仍可提交且发布回执停在序列 2，以及恢复 Broker 后复用原事务续传到序列 3。消费者从位点 7 重开，暂存六条待处理记录并提交到 13。新消费者确认没有剩余记录，13 条原始事件正文仍可读取。

```sh
python3 tests/kafka-cluster-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java-home "$JAVA_HOME" --output target/kafka-cluster-proof
```

Rabbit 每个通道对应一个 durable、非独占、非自动删除队列，通过默认交换机直接路由。消息为 persistent，开启 publisher confirms 和 mandatory/return；无路由或 nack 不会推进回执。默认 quorum，可显式选 classic。创建时设置 overflow 为 reject-publish；部署策略不能静默改为丢弃旧消息、过期或将超投递消息丢到无法处理的死信。生产 quorum 应部署多个节点并设置副本数；单节点测试不证明集群多数丢失或机房断电的持久性。

RabbitMQ 三节点部署应在首次建队列前配置 `messaging.queueType: quorum` 和 `messaging.replicas: 3`。一个节点作为 `url`，另外两个放入 `messaging.endpoints`。入口属于同一集群，使用同一虚拟主机和 TLS 模式。副本配置是首次声明的大小，用 `rabbitmqctl list_queues -p / name type durable leader members online` 核对实际成员、在线成员和 Leader。Quorum 队列的发布确认取决于可用多数派。[RabbitMQ Quorum 队列](https://www.rabbitmq.com/docs/4.1/quorum-queues) · [发布确认](https://www.rabbitmq.com/docs/4.1/confirms)

Leader 故障且多数派仍在线时，RabbitMQ 重新选主，Rivomesh 通过剩余入口重连。多数派失联时保留原数据卷和策略。先启动一个原副本并确认多数派已恢复，再启动下一个。RabbitMQ 4.1.4 夹具曾在同时启动两个故障节点时遇到 Mnesia 启动错误。在另一节点就绪后重试启动失败节点，三个原成员全部恢复。[RabbitMQ 可靠性](https://www.rabbitmq.com/docs/4.1/reliability)

Broker 确认后推进发布回执。消费者在 ACK 前持久暂存原事件 ID 和消息字节，重投时跨连接按事件 ID 去重。实测收到 19 次投递，共 18 个不同事件 ID。重复投递与原字节一致，本地暂存后的手动 ACK 清空了三个队列。消费 ACK 与业务处理断点应分别核对。[RabbitMQ 消费确认](https://www.rabbitmq.com/docs/4.1/confirms)

可用冻结的发布 JAR、Python 3.11 或更高版本及本地 Temurin 21 JDK 运行隔离档案。夹具将宿主机 AMQP 端口绑定在本机回环接口，检查 Broker 进程故障、源坐标、发布回执、消费者原始字节和手动 ACK。默认使用 MySQL GTID，加 `--source POSTGRESQL` 可以检查原 WAL LSN 和逻辑槽。TLS、存储丢失、性能和消费者业务事务需另行验收。[实库夹具](../../tests/rabbit-quorum-run.py)

```sh
python3 tests/rabbit-quorum-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java-home "$JAVA_HOME" --output target/rabbit-quorum-proof
```

在上面的命令附加 `--inter-node-tls`，可验证三节点 RabbitMQ 4.1.4 的 Erlang 节点间双向 TLS、主节点故障、多数派要求、积压恢复和队列丢失拒绝。夹具的 AMQP 客户端走隔离测试网络。 [RabbitMQ 节点间 TLS](https://www.rabbitmq.com/docs/4.1/clustering-ssl) · [验收记录](../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)

400 行恢复档案在 RabbitMQ 仅剩一个副本时暂存一笔 PostgreSQL 事务，恢复多数派后核对消息字节。运行时附加 `--source POSTGRESQL --inter-node-tls --recovery-load-rows 400 --limited-cpus 1`，也可将 CPU 配额设为 `2`。本机恢复耗时包含副本启动，分别记录 Broker 确认和消费者落盘、核对及 ACK。 [实测记录](../verification/README.md#rabbitmq-recovery-under-cpu-quotas)

#### IBM MQ 原生队列收发

**MySQL → IBM MQ 可选 Topic 模式。** 主题路径留空时继续投递本地队列。需要广播时，在 messaging 中设置 `topic: orders/events`、`stream: RM.PROOF`、`autoCreate: false`。使用新目标代次和空的专用本地回执队列，配置唯一 DESCR 标记。发布者需要回执队列 PUT、INQ、BROWSE 和主题 PUB 权限。业务消费者不得读写 RM.PROOF。

预建主题并设置 PMSGDLV(ALL) 和默认持久化。每个独立应用建立一条持久订阅，绑定各自的持久队列，同一应用的多个工作者共享队列。发布者不知道预期应用数，切换前需核对订阅是否齐全。无匹配订阅时拒绝发布。事件批次与回执在同一队列管理器的同一工作单元提交。消费者独立提交，回退或提交结果不明时按事件 ID 去重。保留首条归属记录及仍被引用的回执。回执按批次累积，需监控 MAXDEPTH 和磁盘空间，回执写入失败会回滚本次发布。

IBM MQ 本地队列提供两个仅增量档案，**IBM MQ → PostgreSQL** 和 **MySQL → IBM MQ**。请将 IBM MQ Java 客户端 `com.ibm.mq.allclient.jar` 和其依赖安装到控制台及执行节点的 classpath。RivoMesh 发行包与镜像不内置此 SDK。开发容器从 `deploy/development/drivers` 挂载。Linux 用 `java -cp 'rivomesh-app.jar:drivers/*' io.github.rivomesh.Main serve platform.yml` 启动。Docker 和 Kubernetes 可把驱动目录以只读卷挂载，并通过同一 classpath 语法启动。

在「连接」启用 IBM MQ 的源端、目标端或两种能力。地址 `ibmmq://host:1414/QM1/APP.SVRCONN` 依次包含主机、端口、队列管理器和通道。通过连接表单保存 MQCSP 用户和密码，源端与目标端共用这套凭据。TLS 用 `ibmmqs://host:1414/QM1/APP.SVRCONN?cipherSuite=TLS_AES_128_GCM_SHA256&peerName=CN%3Dmq.example`。可在连接中选择 CA，未选择时使用执行节点 JVM 信任库，`peerName` 是 URL 编码后的对端证书 DN。连接测试验证登录和 TLS。本机原生链路已通过 TCP 和 TLS 的双向同步、同卷 Broker 重启续传及错误对端 DN 拒绝。

请 IBM MQ 管理员预建任务专用的持久本地队列，并把队列描述 `DESCR` 设置为 `rivomesh:<新的随机 UUID>`。恢复原存储时保留原标识，重建队列时使用新标识。源角色需要队列管理器 `connect`、`inq` 和队列 `get`、`inq` 权限，目标角色需要队列管理器 `connect`、`inq` 和队列 `put`、`inq` 权限。已在 IBM MQ 9.4.5.1 和隔离 LDAP 实测同一连接的独立收发账号及权限隔离。任务配置分别使用 `source.ibmMq.queue` 和 `targets[].messaging.stream`，目标设置 `autoCreate: false`。

源端从队列获取带原生消息 ID 的持久未过期消息，写入并保留同步日志后执行 MQCMIT。PostgreSQL 默认追加原始字节、MQ 格式、CCSID 和原生消息 ID，原消息重投按稳定 ID 去重。目标的 JSON 事件存为持久 MQSTR（UTF-8），MQCMIT 成功后推进发布位点。提交结果丢失时可能重投，消费者可按 JSON 事件 `id` 去重。

Worker 会核对队列管理器标识、队列创建时间和队列描述。发现同名替换或标记缺失时保留位点。请管理员恢复原队列和数据卷并核对离线缺口后再恢复任务。原数据卷备份可能不包含较新的消息，多实例接管、复制故障域、独立生产 ACL 和备份回滚策略需要另行验收。 [原生端到端测试](../../tests/ibm-mq-pipeline-native.py)

#### 从 EMQX MQTT 持久会话落库

使用 EMQX 5.8.8 单 Broker，开启 `durable_sessions.enable = true`，使用单节点发现策略（`EMQX_CLUSTER__DISCOVERY_STRATEGY=singleton`），并保留原 Broker 数据目录。在「连接」选择 **EMQX (MQTT)**，开启源端能力，填写有目标主题订阅权限的账号和 `mqtt://host:1883` 或 `mqtts://host:8883`。MQTTS 用执行节点的 JVM 信任库并校验证书主机名。连接测试校验登录，任务启动校验 QoS 1 订阅。

在同步任务中选择一个明确的 Topic，填写离线会话保留时间（60–604800 秒，默认 86400 秒）和单条消息大小上限（默认 256 KiB，最高 1 MiB）。目标选择 PostgreSQL 和仅增量，映射 `emqx` 到业务 Schema。任务首次订阅成功后开始采集。发布者使用 MQTT 5 QoS 1，关闭 Retain 和消息过期时间，并给每条消息设置一个全局唯一的用户属性 `rivomesh-event-id`。重投同一消息时沿用原 ID 和内容。

原始消息字节写入目标 `messages.message_value`（`BYTEA`），同时保存源标识、Client ID、Topic 和事件 ID。同步日志持久化后才发送 PUBACK。同一 ID 重投只落一行。重复 ID 携带不同内容会暂停采集并保留原位点。恢复沿用原 Client ID 和持久订阅。出现 `EMQX_SOURCE_SESSION_LOST` 时，请让 EMQX 管理员恢复原持久会话存储并核对离线缺口，再恢复任务。共享订阅、通配符和多 Broker 接管未进行本档案验证。 [原生验收](../../tests/emqx-source-native.py)

#### 写入 EMQX MQTT 目标

在「连接」添加 **EMQX (MQTT)**，开启目标端能力并保存有发布权限的用户名与密码。连接地址使用 `mqtt://broker.example:1883` 或 `mqtts://broker.example:8883`。MQTTS 默认使用执行节点的 JVM 信任库，并校验证书主机名。可在连接中选择私有 CA。

创建 MySQL 增量任务，选择 EMQX 目标连接，填写一个固定主题，例如 `rivomesh/orders/changes`。V1 YAML 对应 `product: EMQX`、`syncMode: INCREMENTAL_ONLY`、`messaging.topic` 和 `messaging.autoCreate: false`。启动任务前先建立匹配的 MQTT 订阅。Broker 返回无匹配订阅时，RivoMesh 保留同步日志位点并自动重试。

RivoMesh 以 QoS 1 发布非保留的 JSON 事件信封，Broker 返回成功 PUBACK 后推进目标位点。PUBACK 表示 Broker 接收，消费端的业务处理确认由其自身管理。重放可能重复，下游可按 MQTT 用户属性 `rivomesh-event-id` 或 JSON 的 `id` 去重。已验收 MySQL 8.4.13 到 EMQX 5.8.8，并在 Broker 和 Worker 重启后补发原日志。 [原生测试](../../tests/emqx-target-native.py)

同一主题可同时使用独立订阅和 Shared 组。直接订阅主题可独立收到一份，通过 `$share/<组名>/<主题>` 订阅可在组内分工。EMQX 5.8.8 开启持久会话后，离线的普通 QoS 1 订阅也可以匹配发布。会话过期前使用原 Client ID 重连，即可接续积压，Broker 使用原存储重启后也能恢复。该配置下，会话过期时间为 120 秒的 Shared 订阅收到 SUBACK 0x9E。在线 Shared 工作者应将会话过期时间设为 0。离线积压请使用普通持久订阅。多 Broker 持久性需单独验收，单次成功的 PUBACK 无法证明这些条件。 [Shared 订阅](https://docs.emqx.com/en/cloud/latest/connect_to_deployments/shared_subscription.html) · [原生测试](../../tests/emqx-target-native.py)

#### RabbitMQ 命名交换机

在 RabbitMQ AMQP 目标中，将 `messaging.rabbitExchange` 设置为管理员预建的持久、非内部 `topic`、`direct` 或 `fanout` 交换机。创建时将 `x-rivomesh-publication-id` 参数设为新的小写 UUID。恢复原 Broker 存储时保留原标记。新建替代交换机时生成新标记，并按切换计划恢复投递。留空时沿用默认交换机和队列名路由。

开启 `messaging.rabbitReceiptStream`，在 `messaging.adminUrl` 填写 Broker 管理地址。RivoMesh 沿用事件通道作为路由键。使用 topic 交换机时，每个业务可将自己的持久队列绑定到 `sales.#`，接收该命名空间的表、结构和事务消息。发布前建立绑定。开启 `autoCreate` 时，RivoMesh 可以初始化私有回执流。业务消费者 ACK 后，私有回执仍可读取。为回执流保留独立的访问权限。

Broker 返回无路由时暂停目标，成功确认覆盖 Broker 实际应用的路由。变更部署或切换前应核对完整绑定。已有专用离线目标追加流程继续使用队列配置。 [原生交换机验收](../sdd/016-downstream-message-consumption/acceptance.md)

#### ActiveMQ Classic Virtual Topic

在 ActiveMQ Classic 目标填写 `messaging.classicVirtualTopic`，例如 `VirtualTopic.sales`，同时保留 Broker、Jolokia 和回执队列前缀设置。Broker 使用原生 Virtual Topic 拦截器、`Consumer.*.` 前缀、持久队列和事务投递。发布前预建各业务队列，例如 `Consumer.Inventory.VirtualTopic.sales` 和 `Consumer.Reporting.VirtualTopic.sales`。一个业务的实例共享其队列和消费 ACK。

发布者有权写入 Topic 和私有回执队列，业务消费者只读各自的业务队列。私有回执队列保存归属标记，OpenWire 在同一本地事务提交业务发布和回执。RivoMesh 核对 Topic 和至少一条匹配业务队列，Broker 管理员负责拦截器和队列配置。原生拦截器是分发的前提。绑定变化或历史缺失时需按切换计划处理。留空时沿用现有的单队列模式和 EVENT 选择器。 [原生 Virtual Topic 验收](../sdd/016-downstream-message-consumption/acceptance.md)

#### Artemis MULTICAST 地址

在 Artemis 目标中，将 `messaging.artemisMulticastAddress` 设置为预建的原生 MULTICAST 地址。为每个下游业务配置一条持久队列。业务自行管理实例数、消费确认和重投策略。现有队列前缀用于生成私有回执队列名。开启 `autoCreate` 时，RivoMesh 可初始化该队列。业务消费者只需访问各自的业务队列，回执队列要保留独立权限。

Core 事务一起提交业务消息和摘要回执。重启后核对原 Broker、MULTICAST 地址、回执队列及确认记录。无可用持久队列或配置了溢出丢弃策略时暂停发布。配置同步刷盘，保留目标的专用写入权限。地址留空时沿用非破坏性 ANYCAST 单队列。 [原生 Artemis 验收](../sdd/016-downstream-message-consumption/acceptance.md)

#### 读取 RabbitMQ Stream 源

通过 V1 YAML 配置 `RABBITMQ_STREAM` 数据源。在单个 RabbitMQ 4.3 Broker 中预建 Stream，启用 RabbitMQ Stream 插件，并将 Broker 公布的 Stream 地址与 Worker 配置的主机和端口保持一致。此档案从专用网络直连 Stream，把原始消息追加到 PostgreSQL。 [RabbitMQ Stream 与位点跟踪](https://www.rabbitmq.com/docs/streams)

```yaml
formatVersion: 1
pipelineId: orders-inbox
source:
  type: RABBITMQ_STREAM
  clusterId: orders-broker
  username: intake
  password: ${RM_RABBIT_STREAM_PASSWORD}
  rabbitStream:
    host: rabbit.internal
    port: 5552
    vhost: /
    stream: orders
    consumer: orders-intake
databases: [rabbitmq]
targets:
  - id: inbox
    product: POSTGRESQL
    url: jdbc:postgresql://warehouse.internal:5432/inbox
    username: writer
    password: ${RM_INBOX_PASSWORD}
    metadataSchema: sync_meta
    syncMode: INCREMENTAL_ONLY
    mappings: {rabbitmq: inbox}
```

首次启动从最早仍保留的消息开始。Worker 先把消息及位点写入同步日志，再在 Broker 保存具名消费位点。PostgreSQL 保存消息字节、Stream 名称、位点和 Broker 数据块时间。重启时保留原 Stream 存储和同步日志，并设置足够的消息保留期，覆盖最后一条已落盘消息。如果 Broker 位点超前、所需消息不再保留，或者同一位点读取的内容已变化，Worker 会拒绝续传。恢复原 Stream 和同步日志后再启动。

原生验收使用 RabbitMQ 4.3.8、Stream 客户端 1.13.1 和 PostgreSQL 17.12，核验 Broker 具名位点、Broker 和控制器重启后续传，以及保留消息丢失时拒绝接入替换 Stream。 [原生测试](../../tests/rabbit-stream-source-native.py)

#### 写入 RabbitMQ Stream 原生目标

MySQL、PostgreSQL、Oracle、SQL Server 和 RocketMQ 源可通过仅增量档案写入 RabbitMQ 4.3.8 Stream。请 Broker 管理员启用 Stream 插件，预建任务独占的空 Stream。保存连接时填写 Broker 公布的主机和端口，例如 `rabbitmq-stream://broker.example:5552/%2F`，开启目标端能力并使用有读写权限的账号。读权限用于核对原流与已确认消息。

在任务向导中选择 **RabbitMQ** 和 **原生 Stream**并填写预建的 Stream 名称。V1 YAML 使用 `product: RABBITMQ_STREAM`、`syncMode: INCREMENTAL_ONLY`、`messaging.stream` 与 `messaging.autoCreate: false`。原生协议确认发布，消息保留 RivoMesh 事务事件和稳定事件 ID。消费端可以用 AMQP 消息 ID 或 `rivomesh_event_id` 属性去重。

保留原 Broker 存储和从第一条事件开始的历史。原始记录缺失、同名流替换、历史到期或已确认内容变化时会停止投递，保留原日志回执。请为每个任务独立预建 Stream，不要让其他发布者写入同一个 Stream。 [RabbitMQ Streams](https://www.rabbitmq.com/docs/streams)

MySQL 8.4.13 原生测试验证了跳过现有行、发布带事务事件的新增、更新和删除，以及原 Broker 与 Worker 重启后补发同步日志中的事务。[原生测试](../../tests/rabbit-stream-target-native.py)

PostgreSQL 17 或 18 作为源时，创建任务前先配置发布。Worker 使用 pgoutput，重启时沿用原复制槽。使用预先准备的历史起点时，须同时提供复制槽、LSN、系统标识和时间线。事务写入同步日志后，PostgreSQL 源才确认 WAL。Stream 投递另有回执。原复制槽丢失时，任务停在已保存的源位点和目标回执。[PostgreSQL 源配置](postgresql-source.md) · [原生测试](../../tests/rabbit-stream-target-native.py)

SQL Server 作为源时，为源库、业务表和采集边界表启用 CDC，并保持 SQL Server Agent 运行。从历史位置启动时，同时提供仍在保留窗口内的提交 LSN 和原数据库 GUID。CDC 保留窗口超过已保存的 LSN 后，采集停止，Broker 已确认的消息继续保存在 Stream 中。[SQL Server 源端配置](sqlserver.md) · [原生测试](../../tests/rabbit-stream-target-native.py)

Oracle 作为源时，配置 CDB 根容器和 PDB 连接，并启用归档与所需的补充日志。Stream 事件保留 Oracle 提交 SCN 和 XID，并从任务的增量起点接收变更。同一任务的 SQL 目标可以选择全量加增量，Broker 离线时仍可消费同步日志中的变更。[Oracle 源端配置](oracle-source.md) · [原生测试](../../tests/oracle-source-probe.py)

#### 使用 TLS 连接原生 Stream

在「连接」选择 RabbitMQ 和原生 Stream，填写 `rabbitmq-stream+tls://broker.example:5551/%2F`。Broker 配置 TLS 监听器及公布的 TLS 地址。每个地址都必须与 Broker 证书中的 DNS 或 IP SAN 匹配。执行节点默认使用 JVM 信任库。使用本地 CA 文件时，在控制节点及可能执行任务的 Worker 或 Agent 挂载 CA PEM，并设置环境变量 `RIVOMESH_RABBIT_STREAM_CA_PEM` 指向各自可读的文件。直接使用源端 YAML 时，配置 `rabbitStream.tls: true` 和 TLS 端口。 [RabbitMQ Stream TLS 配置](https://www.rabbitmq.com/docs/stream#tls-support) · [源端夹具](../../tests/rabbit-stream-source-native.py) · [目标端夹具](../../tests/rabbit-stream-target-native.py)

#### 原生 Stream 三 Broker 切换

在三 Broker 集群预建含三个副本的专用 Stream。在「连接」填写各 Broker 公布的地址，用英文逗号分隔且不加空格。所有地址使用同一 vhost 和协议。直接使用源端 YAML 时，首个 Broker 写在 `rabbitStream.host` 和 `rabbitStream.port`，其余 URI 写入 `rabbitStream.additionalEndpoints`。目标端 YAML 的 `url` 填逗号分隔的地址。选主后 Worker 会核对原 Stream 的保留位点或发布回执，再继续推进。本机 Docker 验收让原主节点保持离线，并重启 Worker 验证续传。跨物理主机的独立存储故障需要按部署环境验收。 [RabbitMQ Stream 可用性](https://www.rabbitmq.com/docs/streams#availability) · [源端测试](../../tests/rabbit-stream-source-native.py) · [目标端测试](../../tests/rabbit-stream-target-native.py)

#### 在 Docker 中模拟跨主机故障

使用三台 RabbitMQ 4.3.8 容器，每台挂载独立命名卷，共用专用桥接网络。验收先断开原分区主节点的容器网卡，同时保留其进程和卷。其余两台 Broker 重新选主，源端核对落库行和分区位点，目标端核对增量事务和原发布回执。重新接入原主节点并确认三个分区都恢复副本后，突然停止当前主节点，再检验使用已恢复节点组成的多数派能否继续同步。

在仓库根目录运行。源端测试需要 PostgreSQL 的 `initdb` 和 `pg_ctl`，`PG_BIN` 为对应的可执行文件目录。

```bash
JAR=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
python3 tests/rabbit-stream-source-native.py --cluster --super-stream --simulate-hosts \
  --artifact "$JAR" --pg-bin "$PG_BIN" --output /tmp/rivomesh-rabbit-source
python3 tests/rabbit-stream-target-native.py --cluster --super-stream --simulate-hosts \
  --artifact "$JAR"
```

测试容器统一使用 12 秒节点心跳窗口，以缩短故障注入的等待时间。该数值仅属于本机验收配置。

本档案覆盖容器网卡隔离、单节点掉线、独立卷和顺序故障。物理主机、底层存储故障及持续生产负载按部署环境分别验收。

#### 使用预建 Super Stream

管理员先在对应 vhost 创建 Super Stream，例如运行 `rabbitmq-streams add_super_stream orders --partitions 3`。创建同步任务时，在 RabbitMQ 原生 Stream 源或目标填写逻辑名称 `orders` 和分区数 `3`。V1 YAML 的字段为源端 `source.rabbitStream.superStreamPartitions`、目标端 `messaging.superStreamPartitions`。支持 2 到 8 个固定分区。物理分区沿用 RabbitMQ 默认命名 `orders-0`、`orders-1` 等。

- 作为源时，每个分区从最早保留的消息开始，重启后从各自的日志位点继续。PostgreSQL 的 `stream_name` 列保留物理分区名，同一 offset 在不同分区可以同时存在。
- 作为目标时，使用专用的空 Super Stream。增量事务按事务 ID 计算分区，一个事务的 BEGIN、ROW 和 COMMIT 始终进入同一分区，字段结构事件会写到所有分区。分区内有序，跨分区没有全局顺序。下游可按稳定事件 ID 对故障重放去重。
- 同步期间保持分区数、物理分区和目标历史。若报 `RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED` 或 `RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED`，请 RabbitMQ 管理员核对 vhost、原 Super Stream 的分区绑定及副本，再恢复原拓扑和存储。需要改变分区布局时，使用新任务和独立资源做切换，保留旧任务位点直至校验完成。

[官方 Super Stream 指南](https://www.rabbitmq.com/docs/streams#super-streams)

#### RabbitMQ 回执流

新建 任务时，可勾选 **启用 RabbitMQ 回执流** 并填写 **RabbitMQ 管理 API 地址**。YAML 对应 `messaging.rabbitReceiptStream: true`，`messaging.adminUrl` 填 RabbitMQ 管理插件的 HTTP(S) 源地址。AMQP 与管理 API 必须报告同一个 RabbitMQ 集群名称。任务使用 AMQPS 时，管理 API 也使用 HTTPS。

任务账号需要能通过管理 API 查看对应虚拟主机，并能在同一虚拟主机配置、写入和读取保留的 `rivomesh.receipts.*` 流。关闭自动建资源时，按任务发布代次预建对应流。流名是 `rivomesh.receipts.` 加归属串的 SHA-256。归属串是 `rivomesh:` 加 `pipelineId:subscriptionId:generation` 的 SHA-256。流参数使用 `x-max-length-bytes=16777216` 和 `x-stream-max-segment-size-bytes=1048576`，初始成员数使用任务副本数。恢复期间保留原流及这些参数。 [RabbitMQ Stream 保留](https://www.rabbitmq.com/docs/4.1/streams#data-retention)

业务发布收到确认后，Rivomesh 把末尾事件摘要与回执标记保存在独立流，读到原生位点后才确认日志事务。任务暂停核对时，系统通过独立游标读取确切位点，业务消费 ACK 保持原值。该回执用于核对生产者发布确认。消费端业务处理仍以自己的断点为准。原位点已经清理时，核对拒绝并保留日志位置。

发布器会在重连后首次发送、以及新事务或快照开始前，重读已保存的原生偏移和摘要。回执流缺失、或同名空流缺少对应回执时，以 `RABBIT_PRECEDING_RECEIPT_LOST` 暂停并保留原确认位点。使用本档案时需估算回执留存空间及额外读回开销。[实库记录](../verification/README.md#rabbitmq-preceding-receipt-loss)

回执流属于新任务的发布身份。已有普通任务可以继续使用消费者凭据，也可以通过审批建立新的基线。配置三个副本时，AMQP 地址需指向回执流副本所在节点，管理入口需能在同集群 Broker 切换后继续访问。回执流选主或本地副本尚未就绪时，以可重试的 `RABBIT_RECEIPT_STREAM_UNAVAILABLE` 暂停，重新读到原回执后续传。使用 `--source POSTGRESQL --inter-node-tls --receipt-stream` 可复验。[RabbitMQ 流副本](https://www.rabbitmq.com/docs/4.1/streams) · [本机集群验收](../verification/README.md#lg-04-local-message-cluster-acceptance)

#### 核验 RabbitMQ 已准备的起点

单机命令核验单 Broker 上已准备的仅增量目标。命令读取候选任务文件和 Broker 配置。准备期间 vhost 只允许一条 AMQP 连接，命令持有该连接并读取原生偏移量 0 的起点标记。RabbitMQ 离线追加仍需完成业务发布的启用流程。

候选目标使用一个直连 AMQP 地址、单副本、仅增量模式，并配置 `messaging.rabbitReceiptStream: true` 和管理 API 地址。生成一个唯一的 64 位小写十六进制随机值，取已停止原任务的日志代次，生成安装时需要的 vhost、回执流名称和标记内容。

```bash
java -jar rivomesh.jar review-rabbit-offline-origin candidate.yml rabbit JOURNAL_GENERATION ORIGIN_NONCE --describe
```

Broker 管理员创建返回的专用 vhost，将最大连接数设为 1，撤销创建者隐式获得的 AMQP 权限，仅为发布账号授予 `^amq\.default$` 写权限。其他账号可授予读取权限，配置和写权限均设为 `^$`。在 Broker 上使用内置认证，并在核验前断开该 vhost 已有的连接。用不同于发布账号的管理员账号读取完整权限清单，凭据通过 `RIVOMESH_RABBIT_REVIEW_USERNAME` 和 `RIVOMESH_RABBIT_REVIEW_PASSWORD` 提供。 [RabbitMQ 权限](https://www.rabbitmq.com/docs/4.1/access-control) · [管理 API](https://www.rabbitmq.com/docs/4.1/http-api-reference)

只创建命令返回的回执流，设置 `x-queue-type=stream`、单初始成员、`x-max-length-bytes=16777216`、`x-stream-max-segment-size-bytes=1048576` 和 `x-rivomesh-offline-nonce=ORIGIN_NONCE`。按命令返回的消息 ID 和正文原样发布一条持久消息，等待 Broker 确认并关闭安装连接。候选目标的 AMQP 地址使用返回的 vhost。 [RabbitMQ 发布确认](https://www.rabbitmq.com/docs/4.1/confirms)

```bash
java -jar rivomesh.jar review-rabbit-offline-origin candidate.yml rabbit JOURNAL_GENERATION ORIGIN_NONCE
```

`MARKER_OBSERVED` 表示已读到偏移量 0 的原生标记。`RABBIT_OFFLINE_ORIGIN_HEAD_UNVERIFIED` 表示仍需从 Broker 确认提交位置。AMQP 能读出后续记录，但从最后一批的首条记录无法确定提交位置。额外写入授权和业务队列会阻断核验。准备期间，第二条 AMQP 连接须等到连接释放后才能建立。 [实测夹具](../../tests/rabbit-offline-vhost-native.py)

在 Broker 上运行 `rabbitmq-streams stream_status --vhost VHOST RECEIPT_STREAM`，查看写节点的 `offset`、`committed_offset` 和 `first_offset`。新建流仅写入起点标记时，这三项均为 0。将该结果保留在初始化记录中。 [RabbitMQ 流状态命令](https://www.rabbitmq.com/docs/man/rabbitmq-streams.8)

RabbitMQ 4.1.4 真库将两条记录写入同一批次。AMQP 的 `last` 依次返回偏移量 0 和 1，Stream Java 客户端的 `committedChunkId()` 返回 0。Broker 本地的 `stream_status` 则报告 `offset=1`、`committed_offset=0`。验证新起点时需持有唯一写入连接并核对上述三项计数。Stream Java 客户端文档将逐消息的 `committedOffset()` 限定为 RabbitMQ 4.3 及以上。 [实测夹具](../../tests/rabbit-offline-vhost-native.py) · [StreamStats API](https://rabbitmq.github.io/rabbitmq-stream-java-client/stable/api/com/rabbitmq/stream/StreamStats.html)

启用夹具以 AMQP 随机标记匹配 Broker 的实时连接记录。在发布账号持有 vhost 唯一连接时，从 Broker 本地确认三个位置均为 0。随后管理员提高 vhost 连接上限并保持发布账号的连接上限为 1。只读账号能消费业务消息，发布消息及删除队列均被拒绝。使用 `--stream-classpath` 指定 RabbitMQ Stream Java 客户端 1.13.1 及运行时依赖，可复验该流程。 [实测夹具](../../tests/rabbit-offline-vhost-native.py)

#### 追加已准备的 RabbitMQ 4.3.8 目标

在 RabbitMQ Broker 宿主机上运行此单机命令。先停止原 MySQL 同步任务并等待其数据全部确认。原任务的 PostgreSQL 日志和现有全量加增量目标必须在同一个 PostgreSQL 数据库。候选配置保留原任务配置，只增加一个仅增量的 RabbitMQ 目标。使用 RabbitMQ 4.3.8 单 Broker、内置认证、管理及 Stream 插件。AMQP 和管理地址均使用回环 IP。操作期间保持 Broker 配置、权限和策略稳定。管理员需掌握 Broker 本地工具，并确保原同步进程和其他管理操作退出维护窗口。

1. 为新目标设置 `messaging.rabbitReceiptStream: true`、`messaging.rabbitOfflineOrigin: ORIGIN_NONCE`、`messaging.autoCreate: false` 和 `messaging.queueType: classic`，使用单副本。按上一节的 `review-rabbit-offline-origin ... --describe` 初始化专用 vhost 和偏移量 0 的持久起点。关闭安装连接后，验证 Broker 重启仍能读到同一条标记，且三个偏移量均为 0。初始化的流丢失时，先查明原因再执行追加。
2. 在同一 vhost 预建映射得到的 `namespace.__schema`、`namespace.__transactions` 和表队列。业务队列必须持久、为空，参数使用 `x-queue-type=classic`、`x-overflow=reject-publish` 和 `x-rivomesh-offline-nonce=ORIGIN_NONCE`。普通表名对应 `namespace.table`，需要编码的表名对应 `namespace._rm_` 加源表标识的 SHA-256。vhost 内仅保留这些资源，且不设置策略和其他 Broker 集成。
3. 给 vhost 和发布账号分别设置单连接上限。只给发布账号授予 `^amq\.default$` 写权限，configure 设为 `^$`，read 允许读取已准备的队列和回执流。发布账号使用 `management` 标签读取本 vhost 的队列元数据。其他账号的 configure 和 write 均设为 `^$` 并断开已有连接。执行命令时，通过 `RIVOMESH_RABBIT_REVIEW_USERNAME` 和 `RIVOMESH_RABBIT_REVIEW_PASSWORD` 提供独立的管理员账号。

```bash
java -jar rivomesh.jar add-prepared-rabbit-target original.yml candidate.yml \
  --broker-tools /absolute/path/to/rabbitmq/sbin --confirm-offline
```

PostgreSQL 提交新订阅和原生回执前，命令再次确认发布连接、当前连接上限、权限和原生流的三个偏移量。如果执行结果不确定，使用原来的两个文件重跑。`TARGET_ADDITION_ALREADY_APPLIED` 表示日志已保存本次追加的游标。提交后用候选文件启动同步，并保留原文件供核对。同步进程只使用发布账号。需要放行消费者时，提高 vhost 上限，保持发布账号最多一个连接，并仅为消费者授予所需业务队列的读取权限。发布从原确认位置续传，重试使用稳定的事件 ID。

此命令适用于 Broker 宿主机上的单机追加。 [RabbitMQ 4.3 命令](https://www.rabbitmq.com/docs/4.3/man/rabbitmqctl.8) · [实测夹具](../../tests/rabbit-offline-vhost-native.py)

#### 从 Ratis 控制台追加已准备的 RabbitMQ 目标

沿用 RabbitMQ 4.3.8 的准备流程和 PostgreSQL 同库要求。已停止任务当前的 Ratis 执行节点必须运行在 Broker 宿主机，并保留其控制器数据目录。在新目标配置中填写 `messaging.rabbitOfflineOwnerNode`，值为该执行节点 ID。AMQP 和管理地址继续使用回环 IP。该任务固定在这个节点执行，因为回环 IP 指向该主机上的服务。

在执行节点的部署环境中设置 `RIVOMESH_RABBIT_OFFLINE_BROKER_TOOLS`，指定管理员控制的绝对目录，其中包含 `rabbitmqctl` 和 `rabbitmq-streams`。使用 `RIVOMESH_RABBIT_REVIEW_USERNAME` 和 `RIVOMESH_RABBIT_REVIEW_PASSWORD` 配置独立审计账号，并为该控制器配置 Broker 本地命令权限。任务配置只填写发布账号和业务参数。同步进程使用常规任务凭据。

从任一 Ratis 节点打开已停止任务的配置，加入已准备的目标并校验。看到 `TARGET_ADDITION_RABBIT_ORIGIN_VERIFIED` 时，执行节点已核对源端断点和 RabbitMQ 原生起点。保持专用 vhost 隔离，在界面执行追加。Ratis 对整个 vhost 保留归属，包含以其他地址连接到同名 vhost 的情况。PostgreSQL 提交前，执行节点再次核验资源保留、租约和 Broker 实况。如果提交前发生可重试中断，恢复原 Broker，原命令会继续执行。若 PostgreSQL 已提交但执行节点中途重启，恢复原控制器目录即可根据保存的回执收敛该命令，期间 Broker 可以下线。候选配置显示生效且原 Broker 卷可用后，再启动同步任务。

故障恢复需保留原 Broker 数据和原执行节点目录。 [三服务 Ratis 夹具](../../tests/rabbit-offline-vhost-native.py)

#### 在三个 RabbitMQ 4.3.8 Broker 上准备追加目标

使用三个 Broker、内置认证和标准的 AMQP、Stream、HTTP 管理及集群监听器。执行节点的本地工具必须能通过 `-n` 和原生节点名访问每个 Broker。保留常规的预备目标配置和 Classic 业务队列。预建回执 Stream 时设置 `x-initial-cluster-size=3`，等待三个副本均提交原偏移量 0 的标记。任务中的 `messaging.replicas: 1` 对应业务队列。

核验前，将 vhost 内所有账号的 `configure` 和 `write` 均设为 `^$`，包括未来执行同步的发布账号。保留该账号限定范围的读取权限，并保持单连接上限。关闭该 vhost 在三个 Broker 上已有的 AMQP 和 Stream 会话，停止相关集成，并保持拓扑和权限固定，直至 Ratis 显示追加成功。执行节点持有独立命名的只读连接，逐个核对 Broker 成员、权限、会话和流位置。有成员离线，或成员对领导者、任期或副本位置的报告不一致时，注册等待恢复。 [RabbitMQ 权限](https://www.rabbitmq.com/docs/access-control) · [RabbitMQ 4.3 网络分区](https://www.rabbitmq.com/docs/4.3/partitions) · [Stream 管理命令](https://www.rabbitmq.com/docs/4.3/man/rabbitmq-streams.8)

看到命令完成且候选配置已生效后，恢复所有原业务队列的存储卷，只为同步发布账号恢复 `^amq\.default$` 写权限，再启动同步。其他账号继续保持只读。回执流可在一个 Broker 下线时完成领导者切换，Classic 业务队列须等待所属 Broker 和原数据卷恢复。原生夹具在一台宿主机启动三个 RabbitMQ Broker 和三个 Ratis 服务，分别核对回执恢复及 Classic 队列后续消息。 [原生夹具 `--ratis --rabbit-cluster`](../../tests/rabbit-offline-vhost-native.py)

### NATS JetStream

NATS 使用 JetStream 发布确认和 `Nats-Msg-Id`。不使用易失 Core NATS。Stream 要求 File 存储、Limits 保留、Discard New、无消息年龄过期、精确的 `namespace.*` subjects，以及配置的副本数。Stream description 绑定 pipeline/subscription/generation，发现不符不会改写既有资源。有限容量满时拒绝新发布；需要恢复容量后重试，不静默覆盖未消费历史。服务不会自动清理消费者历史，请制定容量、归档和消费进度策略。Broker fsync、复制和底层磁盘决定掉电保证。

独立业务使用各自的持久 Pull Consumer，同一持久 Consumer 可由多个工作者分工。Interest 和 WorkQueue 策略可能因业务 ACK 删除原记录，影响发布端复核。WorkQueue 还拒绝同一 subject 上重叠的消费者。业务队列需要随 ACK 清除时，可用 JetStream Source 从 Limits 发布流派生独立的 WorkQueue。RivoMesh 绑定并确认原流，派生流 ACK 仅移除业务副本。派生流交付按 Broker 的异步复制运行。 [JetStream 保留策略](https://docs.nats.io/learn/jetstream/) · [原生验收](../../tests/nats-cluster-run.py)

NATS 2.11.8 三节点档案要求主地址和各备用地址均使用 `tls://`，配置 `messaging.replicas: 3`，在连接中选择 CA 或在 JVM 信任库中加入 Broker CA。客户端根据证书核验地址名，并按显式配置连接。实测覆盖 Leader 停止、失去多数派时拒绝确认、恢复后使用原事件 ID 重试。同一三节点夹具已验证路由端口双向 TLS。三个节点各使用独立证书，由同一私有路由 CA 签发，第四个未受信节点被拒绝且原路由保持。客户端端口核验服务端证书并使用 Token。夹具运行在单台主机。[路由 TLS 证据](../verification/README.md#nats-jetstream-private-route-mutual-tls)[JetStream 集群](https://docs.nats.io/learn/topologies/jetstream-in-a-cluster) · [验收记录](../verification/README.md#nats-jetstream-tls-and-quorum)

隔离环境中的 PostgreSQL 同步夹具使用三个文件副本。JetStream 失去多数派时 SQL 目标继续同步，恢复一个原节点后，JetStream 保留已确认消息并补齐积压。Oracle 夹具验证单 Broker 原卷重启后的归档 SCN 续传。验收核对了原流序号和发布确认，消费位点由消费者维护。 [PostgreSQL 验收](../verification/README.md#postgresql-to-native-jetstream) · [Oracle 验收](../verification/README.md#oracle-to-native-jetstream)

Rivomesh 在每批发布前后核验流的创建身份。发送新批次前，还会读取上次确认的消息序号并核对正文摘要。写入账号需要业务 subject 的发布权限，以及该流的读取权限，包括 `$JS.API.STREAM.INFO.<stream>` 和 `$JS.API.STREAM.MSG.GET.<stream>`。首次建流需要单独的创建权限。`JETSTREAM_PRECEDING_RECEIPT_LOST` 表示无法核实上一条已确认消息。恢复投递前请恢复原流存储并核对消费者位点。流缺失或被同名替代时需要明确的恢复方案。

已有 Stream 可用 `autoCreate: false`，但仍须匹配上述属性和绑定。绑定值为 `rivomesh:` 加 `SHA-256(pipelineId + ':' + subscriptionId + ':' + generation)`；generation 从已初始化的只读状态获取。未初始化任务推荐由服务首次创建，不要猜测 generation。

### Redis Streams

首个 Redis 档案支持 **Redis 7.2 及以上的直连独立主节点**。使用 `redis://host:6379/0` 或 `rediss://host:6379/0`、数据库编号、独立 ACL 用户名/密码和 `messaging.stream`。本档案尚不支持额外入口、Sentinel、Cluster 路由或代理故障切换。`rediss` 默认使用 JVM 信任配置校验服务端主机名。

全部逻辑通道合并到一个物理 Stream。每条记录含 `body`、`rivomesh_event_id`、`rivomesh_channel`、可选 `rivomesh_key` 及传输 header。Redis 自动生成的 entry ID 只是传输位置，不是事件身份或 MySQL 顺序；消费者仍需按包络持久暂存和去重。保留消费者组 `_rivomesh_stream_marker_v1` 用于创建空 Stream，避免塞入伪业务记录；它不是消费者业务断点。

准备阶段要求 AOF 开启、`maxmemory-policy=noeviction`、Stream 和所有权键均无 TTL，并且入口为可写非集群主节点。`_rivomesh_publication_owners_v1` 按 Stream 绑定目标订阅；已有无绑定 Stream 需要接管计划，其他订阅占用时拒绝写入。已初始化资源消失时不自动建空继续；在线期间使用 `XADD NOMKSTREAM` 避免误删后被自动重建。管理员不能随意清空、裁剪或设置过期；同名替换或恢复旧备份仍需对账。

每批 `XADD` 后在 **同一物理连接** 执行 WAITAOF，必须确认返回的本地 fsync 数 >=1、从节点 fsync 数 >=`replicas-1`；请求返回或超时本身不能算确认。Socket factory 禁止 SDK 重新打开连接；重试必须构造新客户端并重新认证、选择配置的数据库，避免写入默认数据库 0。发布前后再核对 server run ID 和 client ID，拒绝客户端隐式换连接产生的错误确认。AOF 写入故障、副本不足、noeviction 下 OOM 或断连均保留回执并重试。`replicas: 1` 仅确认本地 AOF，不具有 Redis 故障切换持久性保证；更大值要求实际存在对应数量、开启 AOF 的从节点，不会自动部署复制，也不证明提升任意从库都不丢数据。RDB 单独持久化和易失 Pub/Sub 不能代替此协议。

新一批投递前，发布器用 `XRANGE` 核验已保存的最新 Stream ID 和正文摘要。流仍存在而该条记录缺失或正文不符时，以 `REDIS_PRECEDING_RECEIPT_LOST` 暂停投递。重启发布器仍保留原日志确认位点和回执。恢复原 Stream 的一致副本，或对账并重新建立目标后再续传。归档历史时保留最新回执指向的条目。检查仅覆盖该条目，首批确认后每批增加一次 Redis 读取。[实库记录](../verification/README.md#redis-streams-preceding-receipt-loss)

发布账号需要连接/认证/SELECT（适用时）、INFO、CONFIG GET maxmemory-policy、CLIENT ID、EXISTS/TYPE/PTTL、HGET/HSETNX、XGROUP CREATE、XRANGE、XADD、WAITAOF 权限，并将键权限限制到选定 Stream 与所有权 hash。消费者另配读取/消费者组权限。`check` 只读能力，不创建键。WAITAOF/fsync 会影响延迟，需要按实际磁盘与复制拓扑测量。服务不自动裁剪 Stream，容量和消费者安全归档需要单独规划。

直连主库档案可使用运维系统管理的固定入口。提升原 AOF 副本前先隔离故障主库，并对照保留的确认位点核查原 Stream 记录、归属及消费者组状态。把现有入口指向已提升的副本，再恢复足够的 AOF 副本满足 `replicas`。配置 `replicas: 2` 时，第二份 fsync 未确认会保持发布回执不动。此前本地 `XADD` 仍可能可见，消费者应按事件 ID 去重，等齐事务 COMMIT 和所需行数后处理。[WAITAOF](https://redis.io/docs/latest/commands/waitaof/) · [REPLICAOF](https://redis.io/docs/latest/commands/replicaof/)

先持久暂存原事件和流条目 ID，再执行 `XACK`。消费确认也要落到 AOF 副本时，在 `XACK` 后用同一连接调用 `WAITAOF`，核对本地及副本数。使用 `XAUTOCLAIM` 认领失联消费者的待确认条目，再读取新记录。空闲阈值应考虑正常消费者完成处理所需的时间。[Redis Streams 复制](https://redis.io/docs/latest/develop/data-types/streams/) · [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)

[Redis 实库夹具](../../tests/redis-promotion-run.py) 使用 Redis 7.4.2、Temurin 21 和写入发布包 JDBC 日志的确定性源事务，验收运维提升、副本 fsync 暂缺及恢复、原字节重投、消费者 ACK 和待确认条目恢复，以及使用提升节点原 AOF 卷冷重启。使用 `--replication-tls` 可复现私有 CA 下的加密复制。每个 Redis 节点和发布端独立持有证书。各节点启用 `port 0`、`tls-port 6379`、`tls-auth-clients yes` 和 `tls-replication yes`。Worker 使用 `rediss`、JVM 信任库和客户端密钥库。两个候选主库的证书都覆盖稳定入口名。实测拒绝明文和缺少证书的客户端，并在原副本提升及冷重启后保留 AOF 回执、消费组断点和原待处理项。Sentinel、Redis Cluster、跨物理主机及已确认副本全部丢失另行验收。[Redis TLS 配置](https://redis.io/docs/latest/management/security/encryption/)

Redis 8.0.2 私有 CA 档案在 Temurin 21 验证主机名、限定 ACL 账号和 DB 2。未受信的 CA、证书未覆盖的主机名和错误账号密码均未创建键。AOF 冷重启保留原 Stream ID 和快照，发布器续传到 ACK 2。使用本机 Redis 7.2 及以上和 OpenSSL 执行 `python3 tests/redis-tls-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --java-home "$JAVA_HOME" --output target/redis-tls-proof`。 [验收记录](../verification/baseline.json)

六项实库检查中，第二份 fsync 恢复前发布回执停在序列 1，恢复后用原事务推进到序列 2。11 个流条目对应 10 个事件 ID，重复事件的字节一致。此前四条消费确认继续有效，恢复消费者认领了原有三条待确认记录。提升后的主库重启后，原流条目 ID、消费组位点和空待确认列表均保留。

```sh
python3 tests/redis-promotion-run.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java-home "$JAVA_HOME" --output target/redis-promotion-proof
```

### Pulsar

Pulsar 将所有映射的命名空间发布到一个持久 Topic。省略分区数时沿用现有的非分区模式。配置 `url: pulsar://host:6650`、`messaging.adminUrl: http://host:8080`、`cluster` 和 `topic: persistent://tenant/namespace/topic`。tenant/namespace 必须已经存在，且只属于配置的集群；跨地域复制需要单独计划。首个档案使用一个服务入口和原生 Broker 发现，拒绝额外 `endpoints` 和用户名/密码认证；令牌使用 `messaging.token`。TLS 要求同时使用 `pulsar+ssl://` 和 HTTPS 管理入口，并验证主机名。单 Broker 的令牌和 TLS 档案已核验 CA、主机名、认证和重启后的消息历史。另有两 Broker、三 BookKeeper 恢复档案。部署需提供故障后仍可访问的服务和管理入口，并让 Worker 可以访问 Broker 发现返回的地址。

使用本地路径时，把 PEM 证书包挂载到 Worker 和执行检查的 Agent。在 `messaging.tlsTrustCertsFilePath` 填写绝对路径，数据连接和 HTTPS 管理连接共用同一 CA。Broker 公布的主机名须在相应证书的 SAN 中。Token 需要当前资源创建策略所用的集群、命名空间和 Topic 权限。 [Pulsar TLS](https://pulsar.apache.org/docs/4.0.x/security-tls-transport/) · [Pulsar Token 认证](https://pulsar.apache.org/docs/4.0.x/security-token-admin/)

如果部署为数据连接配置了具名监听器，可在 **连接 → Pulsar → 作为同步目标** 填写监听器名称。连接 API 将名称存入 `roles.SINK.listenerName`，任务绑定该修订后使用这个值。清空后重新绑定可恢复默认的地址发现方式。手填连接地址的任务可设置 `messaging.listenerName`。管理 API 地址仍单独填写。 [Pulsar 多监听器配置](https://pulsar.apache.org/docs/4.0.x/concepts-multiple-advertised-listeners/)

```yaml
url: pulsar+ssl://pulsar.example:6651
messaging:
  adminUrl: https://pulsar.example:8443
  cluster: pulsar-production
  topic: persistent://tenant/namespace/rivomesh-events
  token: ${RIVOMESH_PULSAR_TOKEN}
  tlsTrustCertsFilePath: /run/secrets/pulsar-ca.pem
```


新建原生多分区 Topic 时，可配置 `messaging.pulsarPartitions: 4`，也可在任务向导填写分区数，支持固定 2 到 30 个分区。RivoMesh 创建 Topic，并将各物理分区绑定到同一发布代次。任务运行期间应保持布局稳定。扩分区或替换 Topic 需要安排切换。预备式离线追加和目标缺口通知使用非分区模式。

同一事务或快照按事务 ID 或快照 ID 路由到同一分区，结构事件发到每个分区。发布顺序在分区内有效。Shared 订阅的多个工作者可能乱序处理，消费者应暂存事务分片直到 COMMIT 并按稳定事件 ID 去重。独立订阅各自收到一份。RivoMesh 为有确认记录的各分区保存原生账本位置和内容摘要。业务 ACK 推进各自订阅的位点，发布恢复需要通过管理 API 读回原物理分区保留的记录。 [Pulsar 订阅](https://pulsar.apache.org/docs/4.0.x/concepts-messaging/) · [保留与过期](https://pulsar.apache.org/docs/4.0.x/cookbooks-retention-expiry/) · [Topic 管理](https://pulsar.apache.org/docs/4.0.x/admin-api-topics/)

所有活动 Broker 必须关闭自动建 Topic、关闭闲置 Topic 删除并启用 Topic 级策略；命名空间覆盖策略不能重新允许自动创建。服务通过各 Broker 广播的管理入口读取配置，因此除 Topic 操作外，还需要集群/Broker/命名空间的管理读取权限。原生客户端重连不能误删后自动建空。同步期间应限制管理员修改保留策略；存在性/所有权检查不能发现所有清空或旧备份回退。

首次创建时原子写入 `rivomesh.owner`（通用 pipeline/subscription/generation 绑定）与 `rivomesh.provision=BUILDING_V1`。仅对这个未完成、属于当前订阅的 Topic 设置策略：时间/大小均无限保留、TTL 0、禁止闲置删除、BookKeeper 持久化，以及拒绝生产者而不淘汰消费者历史的积压策略。确认实际生效后才标记 `READY_V1` 并创建生产者。策略异步传播时自动重试，尚不发布业务事件。已有 READY 策略不符、无所有权或其他订阅占用时需要计划，不直接覆盖。`autoCreate: false` 预建资源必须具备正确绑定、READY_V1 与全部策略；已初始化 Topic 丢失时不建空替代。

此档案的 `replicas` 表示 **BookKeeper 最少 ACK 副本数**。新 Topic 的 ensemble/write/ACK quorum 都设置为该值；已有兼容 Topic 可以使用更大的 ensemble/write quorum，但 ACK quorum 不能低于配置下限。它不会部署 bookie、Broker 副本或故障域。确认依赖 BookKeeper 的持久 journal、复制配置及可恢复元数据；单 bookie 测试不是生产高可用或断电保证。无限保留需要规划容量、归档和消费者安全清理。

本机故障夹具使用 Pulsar 4.0.14、两个活动 Broker、三个 BookKeeper 节点和一个 ZooKeeper 节点。验收核对原 Topic 绑定及 2/2/2 的集合、写入和确认策略。服务 Topic 的 Broker 退出后，发布端可通过幸存服务入口重新打开原 Topic。消息写入端在发布未确认时关闭旧连接，并用新连接重试相同事件。两个 bookie 离线时，需要两份确认的发布保持未确认。原 bookie 使用各自的持久卷恢复后，传输端打开原 Topic，并重试同一个稳定事件 ID。消费者应按事件 ID 去重。此档案使用隔离明文网络。安全集群档案同时验证 Broker TLS、Token 与三节点元数据多数派。存储故障域和负载容量仍需单独验收。 [Pulsar 集群配置](https://pulsar.apache.org/docs/4.0.x/deploy-bare-metal/) · [验收记录](../verification/README.md)

安全夹具使用私有 CA，并分别为两个 Broker 的公布主机名签发证书。两个 Broker 入口均要求 HTTPS、Pulsar TLS 与 Token。终止 ZooKeeper 主节点后，剩余两节点重新选主。传输端随后能创建并确认新的已绑定 Topic，且再次核对原 Topic 的已确认历史。另一本机档案验证 ZooKeeper 节点间及远程客户端双向 TLS，并按证书角色限制 BookKeeper 写入。两个 Broker 均验证与三个 BookKeeper 节点的 TLS。ZooKeeper 拒绝无证书客户端和远程明文连接，BookKeeper 拒绝明文写入和没有账本授权角色的证书。夹具在同一主机使用 DNS、IP SAN 和 ZooKeeper 非 FIPS 信任管理器。生产故障域、PKI 与 FIPS 需按部署单独验收。 [Pulsar TLS](https://pulsar.apache.org/docs/4.0.x/security-tls-transport/) · [ZooKeeper 与 BookKeeper](https://pulsar.apache.org/docs/4.0.x/administration-zk-bk/)

发布器在打开已初始化 Topic 和发送下一批消息前，重新读取原生 ledger entry 并核对 SHA-256。Pulsar 管理账号需能读取原 Topic 的原生消息。原回执缺失或变化时以 `PULSAR_RECOVERY_PUBLICATION_UNCERTAIN` 暂停。重启时 Topic 缺失返回 `MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED`。恢复原 Topic 和保留的 ledger 后再重试，部署容量规划需要计入额外读回。

客户端同步发送字节消息，关闭批处理/分片并限制待发送请求数。消息 properties 携带稳定事件 ID、逻辑通道与传输 header，Pulsar key 携带逻辑行/事务键。收到发送确认后才提交日志回执。Pulsar message ID 或 Broker 去重不能代替事件 ID 持久去重和事务暂存；这里不使用 Pulsar 原生事务，更换生产者或源租约接管后仍采用通用至少一次契约。

Rivomesh 固定 Pulsar 客户端 4.0.14，通过 `rivomesh-pulsar-transport` 隔离其日志、加密、Jackson 注解和 protobuf。Worker 使用 Temurin 21。请用 `./build/maven verify` 构建整个 reactor，使私有 SDK 先完成打包。传输测试将核心 JAR 放在 classpath 最前，验证两套依赖共存，并验证只读检查、所有权、发布/读取、Broker 重启、错误保留策略拒绝及丢失 Topic 保护。完整混合链路恢复单独记录于[验证记录](../validation.md)。

Broker 启动与源事务追平分别测量：故障脚本先确认 Broker 停止时 SQL 继续、消息目标自动重试，再等待 Broker 健康，之后验证无需人工恢复即可追平。管理服务或存储尚在启动时，不能把目标当作已经就绪。诊断码可显示 `PULSAR_ADMIN_HTTP_503` 等安全状态，不向界面复制行数据或凭据。

Pulsar 依据：[Java 基线决策](https://github.com/apache/pulsar/blob/master/pip/pip-421.md)、[Topic 与资源管理](https://pulsar.apache.org/docs/4.0.x/admin-api-topics/)、[保留与 TTL 区别](https://pulsar.apache.org/docs/4.0.x/cookbooks-retention-expiry/)、[Broker 配置 API](https://pulsar.apache.org/docs/4.0.x/admin-api-brokers/)。服务端存储身份与恢复仍需按实际部署验收。

## 包络与消费者规则

`version: 1` 包含 pipeline、subscriptionId、generation、事件 ID、kind、namespace、表/结构版本、源位置和序号。发布事件 ID 包含目标订阅身份，避免不同目标映射混用去重；内部 Change.eventId 仍表示逻辑源事件。单元格值按 schema 类型解释；数值以字符串保持精度，`present: false` 表示字段缺失，`present: true, value: null` 表示 SQL NULL。JSON `null` 是 JSON 文本值，不等于 SQL NULL。

| kind | 含义 |
|---|---|
| `SCHEMA` | 类型、列、身份键和源索引描述；消息目标不执行建表/降级索引 |
| `SNAPSHOT_BEGIN` / `SNAPSHOT_ROW` / `SNAPSHOT_END` | snapshotId、基线、分块、行序号和完整计数；只在 END 与去重后计数一致时完成快照 |
| `BEGIN` / `ROW` / `COMMIT` | 源事务边界、源顺序及前后镜像；COMMIT 在所有发布确认后发送 |

主键更新同时给出 `beforeKey` 和 `afterKey`，消费者应删除旧身份并写入新身份，不能只向新 key upsert。无主键表每个重复行有独立 rowId；删除只针对对应出现，不能按全行去重。快照和增量使用同一出现身份。

事务控制消息包含全局 `totalChanges`、各命名空间的 `expectedChanges`、transactionKind 和源事务 attributes；controls 按原始 ordinal 保留 BARRIER 控制变更。行 ordinal 为这个目标所接收事务内的全局顺序。订阅多个库的消费者应先持久暂存、按事件 ID 去重，等待所有所需行及 COMMIT，按计数/顺序核对后在自己的事务中同时提交业务和消费断点。不同队列/subjects 的消费速度不同，COMMIT 可能先被应用线程看到；看到 COMMIT 本身不能立刻认定行已齐全。

COMMIT 的 contentHash 是规范化、按该目标映射投影后的 `SourceTransaction` 的 `Codec` SHA-256。订阅全部映射的消费者可用 BEGIN 的 id/generation/position/kind/attributes 和有序 ROW.change 重建事务再核对；仅订阅部分命名空间时不能声称验证了整个源事务的 hash。传输 epoch 放在 header 中，不参与不可变正文；消费者需记录 generation/序号，避免迟到旧发布覆盖更新的状态。不要用时间戳代替源顺序。

NATS 去重窗口和 Rabbit 消息 ID 都不能代替消费者持久去重。消费者崩溃后的 ack、重复投递、事务缓存容量、缺失行和长期离线，需要自己的恢复协议；该版本不附带自动运行的消费者物化服务。

Kafka 的幂等生产者也不覆盖更换生产者实例后的全部重放。Broker offset 不是源序号；旧 owner 的迟到发布需要按 generation、epoch、逻辑序号及事件 ID 处理，不能只按物理 offset 覆盖业务状态。仅消费一个命名空间时，先按包络过滤，再核对该命名空间 expectedChanges。

## 故障处理与 FAQ

**网络断开或 Broker 重启怎么办？** 连接失败/可重试错误保留断点并重连，重新验证已存在资源后重放未确认事务。不可恢复的权限、路由或属性错误暂停该目标，其他目标继续；在界面修复后“恢复此目标”会使用独立错误版本重试原事务。

**队列/Stream 丢失可以建空继续吗？** 不能从旧断点这么做。`MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED` 要求恢复原 Broker 存储，或制定包含下游消费状态、缺失历史和新全量的重建计划。直接重建空资源再按“恢复”不能证明历史完整。管理员删除消息/清空后用同名资源替换、修改 Broker 策略，无法只靠存在性检测发现；必须对账。

**是否支持跨目标原子提交？** 每个目标独立确认。某目标已成功时另一个可能失败，没有跨数据库/Broker 分布式事务保证。源历史会为落后目标保留，直到各自成功；日志配额满会阻止继续采集，不能丢弃落后目标的数据。

**暂停后是否可以切业务？** 消息目标返回 `UNCONFIRMED_IN_FLIGHT_PUBLICATION`，因为日志 epoch 不能撤回已经发出的 Broker 请求。还需要停止/隔离旧发布者、消费者追平屏障、消费对账和业务写入隔离。自动切换流程仍在开发中。

**大消息怎么办？** 超出上限报 `MESSAGE_TOO_LARGE`，不推进该事务。调整服务和 Broker 上限并考虑消费者内存；目前没有透明分片/LOB 外置。超大源事务、全目录内存和回执增长仍属于资源扩展工作，不应宣称无硬件上限。

**Redis 一直没有确认怎么办？** 检查 AOF 状态、所需从节点的 AOF fsync、复制延迟、磁盘及 ACL。`REDIS_DURABILITY_NOT_CONFIRMED`、`REDIS_CONNECTION_CHANGED_DURING_CONFIRM` 表示投递未确认、可重放，即使 XADD 已到达服务端。修复根因，不删除历史或随意降低运行中任务的持久性配置。界面的“源快照行数”只表示源快照准备，各目标确认数单独显示，消息目标确认仍不表示消费者完成。

**如何验证？** 执行 `SYNC_MAVEN_CACHE=/path/to/cache bash tests/messaging-run.sh`，只创建/重启/清理自己的 Compose 项目。版本、结果和剩余验收见[验证记录](../validation.md)，包括单机 Broker 与集群故障的区别。

协议依据：[Kafka 3.9 Java 基线](https://kafka.apache.org/39/operations/java-version/)、[生产者参数](https://kafka.apache.org/39/configuration/producer-configs/)、[RabbitMQ Java 客户端与 Java 8 基线](https://www.rabbitmq.com/client-libraries/java-client)、[确认与可靠性](https://www.rabbitmq.com/docs/reliability)、[NATS Java 客户端](https://github.com/nats-io/nats.java)、[JetStream 设计](https://docs.nats.io/learn/jetstream/)。这些资料说明协议行为，不替代本项目的真实环境验收。

Redis 依据：[WAITAOF 同连接语义和返回计数](https://redis.io/docs/latest/commands/waitaof/)、[持久化](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)、[Jedis](https://github.com/redis/jedis)。当前使用 Jedis 8.0.2 的单连接 API。

## 站点部署验收

在隔离环境复刻生产的 Broker、复制、网络、存储、Rivomesh 日志和业务消费者配置。每轮记录组件版本、制品摘要、拓扑、故障时间和预期恢复入口。故障前、故障中、恢复后分别写入带唯一事件 ID 的事务。记录源位点、Rivomesh 投递断点、Broker 原生位置和消费者业务断点。追到指定源位点后按事件 ID 与内容摘要对账，检查事务完整性和已审批缺口。允许物理重投，同一业务事件只能提交一次。

### 跨物理主机

| 场景 | 通过条件 |
| --- | --- |
| 主 Broker 所在宿主机直接断电，连同该机上实际共置的进程一起失联 | 存活副本满足配置要求时完成选主或主备接管。Rivomesh 通过配置的入口重连，从原断点补发故障期间的积压，消费者从原消费断点继续 |
| Broker 复制链路分区，或只有部分 Worker 能访问 Broker | 有主节点资格的一侧继续服务。少数派、旧主或失去写入资格的 Worker 不推进确认。网络恢复后原任务追平。单独验证选主链路、Broker 间复制链路、Worker 发布链路和消费者连接 |
| 稳定入口从旧主切换到新主，包括 DNS、负载均衡或管理 API | 验证 DNS 缓存、旧 TCP 连接回收、证书主机名、ACL 及多个配置入口。使用原任务配置恢复；若档案需要外部提升或路由切换，记录操作步骤和耗时 |
| 旧主或旧 Worker 在接管后重新上线 | 原仲裁和日志写入隔离继续有效。旧主按配置回到备用或跟随状态。消费者按事件 ID、发布代次和序号核对迟到消息，保护当前业务状态 |
| Broker 故障同时影响共享日志、控制库或其他目标 | 单独核对各目标断点。日志仍可用时，健康同级目标继续；日志失去写入能力时，采集安全停在确定位置，日志恢复后原断点续传 |

运行前核对物理节点与卷的实际分布。多个容器、虚拟机或 Kubernetes Pod 共用同一物理主机时，宿主机关机会同时影响它们。记录每种 Broker 的实际确认门槛和接管方式，例如 Kafka 的 ISR、RabbitMQ 的业务队列与回执流副本、Pulsar 的元数据与账本、RocketMQ 的 Controller 与同步副本、Redis 的 AOF 副本确认，以及 ActiveMQ 主备的共享存储锁。

### 独立存储故障域

| 场景 | 通过条件 |
| --- | --- |
| 单个 Broker 数据卷卸载、只读、写入超时或空间耗尽 | 仍有满足持久化要求的副本时继续确认。确认条件不足时保持已确认位点，积压在可用日志内保留并触发告警。原卷恢复或由原副本重建后补发 |
| 单个存储故障域整体失联 | 按实际共享依赖同时隔离卷、存储控制器或可用区。验证剩余副本和 Rivomesh 日志是否可用，并核对能恢复到哪个已确认位置 |
| 主备接管时重新挂载原卷 | 验证卷只允许合法的写入者持有，旧进程失去写权限。接管前后核对队列、Topic 或 Stream 的原生身份、前序回执及消费断点 |
| 恢复较早的备份、创建同名空资源，或清理了已确认回执 | 系统保留旧断点并阻止未经核验的续传。逐条确认哪些历史仍可从原副本、可信备份、源日志或 Rivomesh 日志恢复。缺少必要历史时走经审批的新基线和消费对账 |
| 所有可用副本或 Rivomesh 日志卷都丢失 | 测量实际可恢复的最新位置，记录缺失区间和实际数据损失。使用恢复后的原资源或新基线重新对账，业务消费者按验证过的断点恢复 |

独立命名卷可以使用同一块磁盘、阵列、CSI 后端或可用区。按实际故障域验证副本隔离。ActiveMQ 共享存储档案需额外验证共享存储本身的高可用，以及中断后原锁、队列身份和回执能否恢复。

### 持续生产负载

1. **固定硬件与负载档位。** 记录每台主机及容器的 CPU、内存和 JVM 限额，磁盘类型、容量、fsync 延迟，网络带宽和跨主机 RTT。固定副本数、TLS、日志模式及保留策略。按生产实际分布准备消息大小、事务批量、表数、并发任务数、目标数及消费组数，每轮保留完整配置。
2. **覆盖稳态、峰值和离线积压。** 先在正常写入速率下跑过实际的保留、归档或压缩周期，再施加业务峰值、大事务和慢消费。保持源端继续写入，分别中断 Broker、消费者和 Worker，到达预计的最大离线时间后恢复。回放期间也保留实时写入，检查是否能在业务约定时间内追平。
3. **分开记录生产、发布和消费指标。** 同时测源端事务/秒、Broker 确认的消息/秒与 MiB/秒、消费者业务提交速率和端到端 P95/P99 延迟。记录积压数量、字节和最老事件年龄，重复投递率、重试、告警、CPU、内存、GC、磁盘及网络水位。记录从故障注入到首条恢复确认的时间，再记录到消费者追到指定源位点的时间。
4. **按业务目标判定。** 稳态积压应收敛，故障积压应在恢复窗口内清空，资源水位应在约定预算内。超出可持续速率时验证限流、配额和告警，确认数据仍可回放。故障、保留过期或批准跳过导致的缺口必须可定位、可对账。

以相同单位粗算追平时间，可用「故障积压 ÷（恢复后持续消费速率 − 持续进入速率）」。差值小于或等于零时，维持当前输入速率就无法清完积压。按每种硬件档位多轮实测并记录结果区间。当前 1 和 2 vCPU 的 RabbitMQ 数据是固定 400 行积压的本机样本。[测量方法](performance.md) · [RabbitMQ 数据](../verification/README.md#rabbitmq-recovery-under-cpu-quotas)

## RocketMQ 原生 TCP 配置

`ROCKETMQ` 已实现 Java 8 兼容的 5.5.1 原生客户端，依赖单独隔离。原生 Broker 确认、客户端/Broker 重启、不安全刷盘拒绝、Topic 丢失保护已通过（`target/rocketmq-transport-cached.log`）；联合全量/增量、Worker 强杀及三轮 Broker 重启已通过（`target/messaging-rocketmq-mixed.log`，49 项执行），既有单机实测未覆盖 ACL 或 TLS。默认档案使用单个 `ASYNC_MASTER` Broker 组，确认 **一份本地同步落盘副本**，不代表同步复制或 Raft 保证。默认档案的 `replicas` 为 1。认证配置完成验收前拒绝 username/password/token，应在可信网络使用。

配置 `rocketmq://nameserver:9876`，其他同一集群的 NameServer 放在 `messaging.endpoints`；另填 `cluster`、`broker`、`topic`、`minimumRetentionHours`。地址是原生 TCP NameServer，不是 5.x gRPC Proxy。`topic` 是 1–48 位前缀，首位字母，后续仅字母、数字、下划线、连字符；物理 Topic 是 `<前缀>_<64位任务/订阅/代次绑定哈希>`。日志代次初始化后，界面目标卡片展示实际名称。同代次重启复用，新代次使用新名称。这些名称专供 Rivomesh，禁止外部创建、删除、扩队列和写入。

### 启用 Controller 主备切换

在 `messaging.rocketmqControllerEndpoints` 填齐集群通告的所有受信原生 Controller 地址，并将 `messaging.replicas` 设为 `2`。目标 URL 和 `messaging.endpoints` 继续填写 NameServer 地址。在控制台的 RocketMQ 目标设置中，可填写带端口的 Controller 地址，以逗号分隔。向导自动选择最少两份副本。留空时沿用原单 ASYNC_MASTER 档案。

```yaml
url: rocketmq://rocketnamesrv:9876
messaging:
  cluster: BusinessCluster
  broker: broker-a
  topic: sales_events
  replicas: 2
  rocketmqControllerEndpoints:
    - rocketmq://rocketnamesrv:9877
```

同一 Broker 组须配置三个使用独立存储的数据副本，受信 Controller 采用干净选主。Controller 主节点和过半成员须对 leader 达成一致。填写 Controller 通告的主机名和端口。投递前，Broker 主节点地址、永久副本编号须与 NameServer 的活动路由及 Broker 实际角色一致。SyncStateSet 内成员须在线，且至少有两个。活动 Broker 角色为 `SYNC_MASTER`，配置 `SYNC_FLUSH`、`allAckInSyncStateSet=true`、`minInSyncReplicas=2`、`syncFromLastFile=false`、`asyncLearner=false`。所有副本应符合下文的保留策略、强制清理及自动建主题规则。数据路径使用 AutoSwitch CommitLog，停用 DLedger CommitLog。[RocketMQ Controller 部署说明](https://rocketmq.apache.org/zh/docs/deploymentOperations/03autofailover/)

物理主题包含日志代次。首次初始化可在已确认的活动 Broker 创建主题，等活跃同步副本都能读取配置的队列数后才写入归属记录或事件。已经初始化的主题须保有元数据与原生历史。提升后，主题元数据或主节点路由未就绪时保持已有确认并重试。少于两个在线同步副本时停止继续投递。

已确认的主节点或任期变化时，Rivomesh 关闭旧 SDK 连接，直接向已核验的活动地址发送。读取原生消息，并再次核对同一任期、主节点和同步集合后才接受回执。原主题代次和 `ROCKETMQ_OFFSET_V1` 坐标继续使用。确认丢失或不确定时仍可能以相同事件 ID 重放。已确认内容出现冲突时，恢复前须核实历史。Controller 档案有独立的配置指纹，切换持久性档案需明确迁移计划。

已使用 RocketMQ 5.5.0、在线的内嵌 Controller 和三个独立 Broker 数据卷完成产品发布者实测。主节点任期从 1 增至 2 后，保留事件的队列偏移 1、物理偏移 451 和内容摘要一致。新事件在 2 / 906 得到确认，新建发布者能以原生回执重开。停止剩余备用节点后，已确认回执及 Broker 队列末尾保持不变。Broker 存储丢失、DLedger CommitLog、TLS、ACL 和跨主机 Worker 迁移分别验收。NameServer、Controller 与 Broker 保持在可信网络。[原生夹具与复现命令](../../tests/rocketmq/controller-promotion.md)

### 主题和保留设置

准备阶段读取 Broker 配置，默认在选定 Broker 组上创建一个读写队列。要求 `flushDiskType=SYNC_FLUSH`、`transientStorePoolEnable=false`、`autoCreateTopicEnable=false`、`cleanFileForciblyEnable=false`，且 `fileReservedTime >= minimumRetentionHours`（默认 87600 小时）。默认模式拒绝复制组。Controller 档案执行上文的在线检查。刷盘配置必须在 Broker 启动时生效，不应运行中切换存储模式。客户端同步持久发送并启用 waitStoreMsgOK，只有 `SEND_OK` 才推进日志确认位点；刷盘/从库超时状态不推进，重试可能产生同一事件 ID 的重复消息。

队列偏移 0 是归属清单，用户属性包含 `rivomesh_publication_manifest`。消费者需先过滤此消息，再按通用 JSON 信封解析后续事件。后续消息带 `rivomesh_event_id`、`rivomesh_channel`、`rivomesh_key` 属性；默认所有逻辑表和控制通道共用队列 0。消费者仍需去重、核对 SNAPSHOT_END / COMMIT 及行数，Broker 确认不代表业务处理完成。

创建后中断可在同一代次继续写清单；已有非空 Topic 的清单不符、已初始化 Topic 丢失、队列/策略改变或偏移 0 过期均阻止续传，要求恢复计划。每批投递复核 Broker 配置、Topic 结构及归属；不能误建空历史继续。保留期限是**有限的**，到期前需要下游归档及可验证的重建方案，极大保留值不等于无限空间。存储丢失、人工清理、配额、历史到期需要恢复处理；监控磁盘，不能通过悄悄缩短保留时间清压。

执行 `bash tests/rocketmq-transport-run.sh` 可验证真实发布 JAR 与原生 Broker。测试使用隔离的 5.5.0 Broker、无宿主端口、启动时初始化数据卷权限，并只清理该 Compose 项目。单机匿名验收不覆盖 ACL、TLS、断电、controller/DLedger、副本切换和持续吞吐。[官方配置说明](https://rocketmq.apache.org/docs/4.x/parameterConfiguration/02server/)；[客户端源码](https://repo.maven.apache.org/maven2/org/apache/rocketmq/rocketmq-client/5.5.1/rocketmq-client-5.5.1-sources.jar)。

管理页目标卡片显示产品、映射、投递保证和消费者所需 Topic/Stream；接口不返回连接地址或凭据。RocketMQ 的实际物理 Topic 在日志代次初始化后出现。Broker 确认和消费者业务断点分别核对。

仅归属清单匹配不能证明已确认历史仍保留。RocketMQ 已加入下述原生确认回执与回退检测；其他消息产品仍需各自的检测和故障验收，不能把这项保证外推到全部 Broker。

MySQL 8.4 实库演练验证了 Broker 主节点切换和 Rivomesh Worker 强杀后沿用原日志与快照。只剩一个在线同步副本时，源事务继续进入日志，投递回执和 Broker 队列保持原切点。原备用节点恢复后，同一 Worker 自动补发积压的 GTID，两个在线副本确认相同的 COMMIT。三 Controller 集群的主节点强杀后，原 Worker 也沿用了原 Broker 路由和写入任期，并确认下一笔事务。只剩原 Controller 主节点可达时，新 MySQL 事务留在日志中，两个 Broker 的队列末尾和原生回执均保持不变。使用原卷恢复一个 Controller 后，同一 Worker 从原断点补发。原生拉取客户端在本地业务提交后保留旧消费位点，新客户端重读三条相同事件，通过事件 ID 和摘要去重，处理后续 GTID 后再推进消费位点。长时间等待时，核对是否填齐通告地址，并恢复原 Controller 存储。源采集仍受采集日志配额限制。若多数派已恢复仍出现 `ROCKETMQ_CONTROLLER_TOPIC_METADATA_PENDING`，对比在线副本上当前代次的 Topic 配置。原 Topic 均缺失时，应恢复原存储并核对原回执。需要更换 Topic 时，按重建方案重新核对消费切点。实测在两个在线 Broker 删除原 Topic 后，Worker 重启仍沿用原回执，源事务继续入日志。主机或磁盘丢失、DLedger CommitLog、TLS 和 ACL 单独验收。 [原生证据](../verification/README.md#packaged-mysql-cdc-worker-with-rocketmq-controller-broker-recovery)

### RocketMQ 原生确认回执

每批发布成功后，日志先保存按代次绑定的原生回执，再推进结构、快照和事务回执。新增 `publication_transport` 表，每个目标订阅一行；旧日志打开时增量创建，不改写已有日志。更新校验租约并比较先前回执，旧 Worker 不能覆盖新回执。确认丢失或元数据提交结果不确定时，仍按稳定事件 ID 重放。

新建单 Broker 或 Controller 目标时可将 `messaging.rocketmqQueues` 设为 2–24。每个队列的首条记录都是归属清单。结构事件发往全部队列，BEGIN、ROW、COMMIT 按事务 ID 进入同一队列，快照按快照 ID 路由。只保证队列内发布顺序。独立组各读一份，同组工作者可按队列分工。结构副本和重投按事件 ID 去重。消费位点与发布回执独立。

`ROCKETMQ_QUEUES_V1` 逐队列记录归属清单位置、队列偏移、CommitLog 偏移和内容摘要。恢复时核对全部队列，整批成功才推进断点。变更布局需在事务边界停发并排空，保存消费位点和发布断点，初始化独立目标代次，对账完成前保留旧主题。Controller 模式下，发布端在同步副本上逐队列检查归属清单和已保存的回执，推进断点前复核主节点路由。离线追加和缺口通知仍需单队列。

`ROCKETMQ_OFFSET_V1` 绑定物理 Topic、队列偏移、CommitLog 字节偏移，以及稳定事件 ID 和正文的 SHA-256。重连和每批投递前，通过原生 `viewMessage` 直接读取 CommitLog 记录核验，避免把异步 ConsumeQueue 索引暂未追平误判为已确认数据丢失。已确认记录丢失、位置或内容改变时，以 `ROCKETMQ_CONFIRMED_HISTORY_*_REBUILD_REQUIRED` 阻止该目标继续投递或创建资源。正常重启复用回执。已有投递状态却缺少原生回执时，报 `PUBLICATION_TRANSPORT_UPGRADE_REQUIRES_PLAN`，不能为旧任务猜测一个新基线。

`target/rocketmq-native-progress-restore.log` 已实测通过：首次确认后停 Broker 复制非空数据卷，启动后确认新事件，再还原旧卷；验证首条仍存在、后续已确认事件缺失，并凭后来的回执拒绝续传。同时覆盖内容摘要不符拒绝、正确回执跨客户端重启。`target/messaging-native-progress.log` 进一步通过 53 项执行：实际发布 JAR、六种消息目标加 PostgreSQL、Worker 强杀及三轮全部 Broker 停止/恢复，包含原生回执恢复。

检查保护保存的确认记录，不等于对任意历史做全量校验，也不代表消费者业务已完成。仍需遵守归属、保留、存储要求，核对消费计数/顺序并归档。不能删除回执或强行降低偏移绕过故障；确认历史丢失时需核验恢复/重建计划。回执及其他元数据的物理空间须在逻辑事件配额外预留。

## Artemis Core 保留队列配置

### 读取 Artemis CORE 队列

在管理界面中为 ActiveMQ Artemis 连接开启**源端**能力，填写直连 CORE 地址、
Broker 名称和源端账号。测试连接后，在任务中选择已保存的连接修订，填写队列名称和可选的单条消息大小限制。
导出任务时会保存角色引用及队列设置。

在 V1 YAML 中设置 `source.type: ACTIVEMQ_ARTEMIS`、`databases: [artemis]`，并给 PostgreSQL 目标设置 `INCREMENTAL_ONLY` 模式。将 `source.artemis.url` 设为 `artemis://host:61616`，在 `source.artemis.queue` 填写预建队列，并通过受保护配置提供 `source.username` 和 `source.password`。将 `artemis` 映射到目标 schema。目标追加写入 `messages` 表，保留来源、队列身份、原生消息 ID 和消息字节。

预建持久、消费后删除、独占的 ANYCAST 队列。最多一个消费者，地址和队列同名。Broker 启用同步持久化和无限重投，关闭过期与自动删除。由单个有序生产者发送普通优先级的持久 CORE Bytes 消息。源检查 Broker 节点和原生队列 ID，先写入同步日志，再提交 Broker 事务确认。如果物理队列变化或消息 ID 倒退，拒绝继续。恢复时保留原 Broker 和日志数据目录。此档案使用专网直连。TLS 和其他高可用部署需单独验收。

原生验收使用 Artemis 2.57.0、CORE 客户端 2.19.1 和 PostgreSQL 17.12，核验 PostgreSQL 离线时的事务确认、原 Broker 和控制器重启后的交付，以及拒绝同名重建队列后原目标数据仍然保留。 [原生测试](../../tests/artemis-ingress-native.py)

`ACTIVEMQ_ARTEMIS` 与 ActiveMQ Classic 是独立产品。填写 `artemis://host:61616`、用户名/密码、逐库映射，以及作为队列前缀的 `messaging.stream`；前缀 1–48 位，首位字母，其余仅字母、数字、下划线、连字符。`messaging.broker` 可选核对 Broker 名称。首批限定单入口、`replicas: 1`，不接受令牌或额外 endpoints。物理队列为 `<前缀>.<64位任务/订阅/代次绑定哈希>`，代次初始化后界面展示实际名称。

通过独立 `rivomesh-artemis-transport` 使用 Core 协议。Rivomesh 固定 Core 客户端 2.19.1，并隔离 Netty 4.1.130、日志及 JSON 库。历史验收的 Broker 2.57.0 使用独立 JVM。当前 Worker 使用 Temurin 21。这是经过测试的兼容配置，不代表任意旧版客户端/Broker/安全设置均已支持。

Broker 必须开启持久化、事务和非事务 journal sync，准备阶段读取这些运行属性。配置文件须保留 `journal-datasync=true`；当前使用的管理属性**没有独立暴露并核验该字段**。[Broker 夹具](../../tests/artemis-broker.xml) 显式开启并使用 NIO，物理存储和断电保证需另外验收。Core 同步事务提交成功后才推进发布回执；确认丢失仍可能按相同事件 ID 重放。

为前缀单独配置地址策略，例如 `rivomesh.#`。业务地址关闭自动创建队列/地址及所有自动删除；服务显式创建首次专用队列。禁用过期（no-expiry=true，或所有过期延迟为 -1）、last-value/ring/purge 和投递丢弃（max-delivery-attempts=-1）。接受 PAGE/BLOCK/FAIL，拒绝 DROP。要求持久、非破坏 ANYCAST 队列，且地址只绑定这一个队列；已有不符资源会被拒绝。运行中不能擅自改动 datasync 和这些策略。

管理请求复用认证后的 Core 连接，不需要 HTTP 管理地址。临时非持久回复队列名为 `activemq.management.<uuid>`，需要管理权限及临时队列创建/删除、发送/消费/浏览授权，并允许该内部前缀清理。检查不创建业务对象，控制通道随后关闭；业务“禁止自动创建”策略不能套到回复前缀上。夹具已分开两类策略；已有部署应合并所需设置，不应直接覆盖整份 Broker 配置。

归属消息通过 `rivomesh_publication_manifest` 属性标识，消费者必须先过滤，再按通用 JSON 信封解释后续字节。数据属性包含 rivomesh_event_id、rivomesh_channel、rivomesh_key 和通用 header。普通消费确认不会从非破坏队列删除历史；重连可能再次收到旧事件，必须持久去重并保存业务断点。已实测 Core 字节消息消费；AMQP/JMS 消费变体仍需单独互操作验收。

准备完成后，服务在日志绑定持久 node ID 与 queue ID。已初始化队列丢失、身份改变、归属或队列配置不符，均在推进发布回执前阻止继续；首次创建中断留下的空专用队列可以完成准备，已初始化资源不能替换。投递前后核对身份。每批确认后，日志另存 `ARTEMIS_RECORD_V1`，包含物理队列、原生消息 ID、事件 ID，以及带长度前缀的事件/正文 SHA-256。续传与下一批发送前，通过过滤 Core 浏览器核对该持久记录及正文；即使旧非空备份保留相同 node/queue ID，也会因最新记录缺失/改变而阻止继续。此项核验最后保存的确认记录，不等于核验全部历史或下游业务断点。既有投递缺少原生回执时需要明确迁移/重建计划，不能清空元数据后继续。已初始化资源被空队列替换时拒绝处理，并且不写入新归属消息。

**为什么 ACK 不释放历史？** 当前配置刻意保留发布日志，需要规划磁盘、下游归档及显式重建/保留工作流。**能使用普通破坏队列吗？** 不能，会被配置校验拒绝。**能连接 Classic 吗？** 不能，Classic 是另一个尚待实现的协议配置。**检查为何提示权限不足？** 除数据权限外，还需要管理回复通道权限；接口不返回凭据或消息正文。

`target/artemis-transport-volume-fixed.log` 已通过 Java 8 客户端与当前 Broker 的确认发布、字节/键/通道一致、消费确认后保留、Broker/客户端重启身份保留、不安全队列拒绝、已初始化队列丢失保护。首次失败是隔离数据卷权限，不能计作协议通过。`target/artemis-wiring-unit.log` 44 项核心执行通过；`target/ui-artemis-fixed.log` 修复切换产品后账号字段错误隐藏后，17 项 DOM 通过。早期七种消息目标联合恢复因超时失败，不计作通过；后续定点重验已通过，见下文独立记录。集群、分页容量、TLS、断电和更多版本/安全配置仍需验收。[管理 API](https://artemis.apache.org/components/artemis/documentation/latest/management.html)、[持久化](https://artemis.apache.org/components/artemis/documentation/latest/persistence)、[地址策略](https://artemis.apache.org/components/artemis/documentation/latest/address-settings.html)。

`target/artemis-native-progress-final.log` 已通过实际发布 JAR 验收：首条确认后停隔离 Broker 复制数据卷，随后确认新记录，再还原旧非空卷；证明 node/queue ID 未变，并以较新回执拒绝续传。正确回执可恢复；摘要改变、格式错误和空替换队列均拒绝，空队列保持为空。`target/ui-artemis-native-progress.log` 17 项 DOM 通过。七种消息目标联合恢复在此前主机休眠期间出现源 SQL/HTTP 超时后另行重跑。上述结果不代表集群、TLS、分页压力或断电验收。

### 共享存储主备

为同一 Artemis 共享存储主备对配置一个稳定的 TCP 入口，只把新连接转发给当前接受 Core 连接的 Broker。两个实例共享 Bindings、消息日志、分页和大消息目录。发布端继续使用单个 `artemis://` 入口及原队列身份。[Artemis 共享存储主备](https://artemis.apache.org/components/artemis/documentation/latest/ha)

Artemis 2.57.0 双 Broker 实测使用一个本地命名卷和固定回环入口。主进程强制终止后，原备进程接管。入口中断期间发布确认留在原位。恢复转发后，发布端核对原生回执以及 Broker、队列身份，再确认同一个待重试事件。普通消费 ACK 后，两个事件仍在保留队列内。部署时需独立核验存储故障域、Broker 间 TLS、自动回切和容量。接管备节点上的已初始化队列被删除后，发布器保留末次回执并拒绝重建。 [主备切换](../verification/README.md#artemis-shared-store-primary-and-backup) · [队列丢失](../verification/README.md#artemis-promoted-backup-queue-loss)

## 管理接口重试诊断与定点恢复重验

`PULSAR_ADMIN_TIMEOUT` 表示客户端管理请求超时，`PULSAR_ADMIN_CONNECT_RETRY` 表示连接失败。SDK 可能把它们包成默认状态 500 的异常，即使并未收到 HTTP 500 响应；诊断服务端错误前应核对 Broker 访问日志。`PULSAR_ADMIN_REQUEST_FAILED` 保留无法确定的通用 SDK 失败，不虚构 HTTP 响应；实际 HTTP 错误仍保留状态码。凭据提供器/TLS 拒绝作为永久配置故障处理，这种分类本身不等于 TLS 互通已验收。

全量准备阶段现在也输出去重后的重试诊断，只记录异常类和堆栈位置，不记录异常消息、凭据、SQL 或行数据。瞬时网络故障保持 RUNNING 及原有故障代次，应自动重试，无需手动恢复。应检查宿主机/虚拟机负载、堆/直接内存、Broker 就绪、网络及请求超时配置，不能假设与硬件无关的启动/追平截止时间。

完整构建后可以复用已检查发布包和编译测试，定点重跑故障用例：

```bash
RIVOMESH_TEST_PREBUILT=1 bash tests/messaging-run.sh
```

检查器核对运行包、已编译输入和固定版本的 JUnit Console 校验和。此选项执行一项链路用例，默认命令会构建并执行更完整的测试。失败时在 `target/broker-tests/<project>/` 留存完整 Pulsar 日志及其他 Broker 的有界日志，清理范围限于该测试项目。可用 `RIVOMESH_TEST_JAVA_OPTIONS` 向 Temurin 21 的隔离测试进程和 Worker 添加 `-Xlog:gc` 等诊断参数。

历史定点验收 `target/messaging-pulsar-gc-diagnostics.log`：实际 Java 8 发布 JAR、256 MiB Worker 堆，**1 项真实链路用例通过、0 失败/跳过**。PostgreSQL 加 Kafka/RabbitMQ/NATS/Redis/Pulsar/RocketMQ/Artemis 完成全量/增量、Worker 强杀和三轮全部消息 Broker 停止/启动；Broker 停止期间 SQL 继续，重试诊断持久保留，自动追平后清除。最后删除已初始化 Artemis 队列，仅该目标暂停，其他订阅继续追平；原生回执跨重启恢复。在繁忙共享宿主机启用 Java 8 GC 诊断时约耗时 590 秒，没有增加堆或截止时间。这是 1 项定点用例，不等于完整 Maven 54 项重新通过，也不是通用容量或恢复时间承诺。

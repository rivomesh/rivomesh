# 多库、多目标运行手册

[English pipeline guide](../en/pipeline.md)

CLI 和控制台统一使用 `formatVersion: 1` 的任务 YAML。源连接类型通过 `source.type` 设置，默认值为 `MYSQL`。

## Web 向导和恢复

打开控制台并登录，选择“新建任务”：

1. 选择已保存的源连接，填写同步范围和复制客户端 serverId。
2. 逐库填写第一个目标的 schema/database；可添加更多目标，每个目标使用独立标识和逐库映射。选择本机日志或外部事务日志及容量。向导预览遮蔽全部密码和 JDBC URL 内的密码；保存后任务保持停止，检查后再启动。
3. 在详情中查看全量、积压及各目标确认序号。某目标 SQL 失败时，使用其“恢复此目标”，请求携带该目标的错误版本；全任务的“修复后恢复”使用全局错误版本，两者互不混淆。
4. “停止本机 Worker”只停止本机进程；“暂停共享任务”阻止备用节点接管，并尝试确认各目标的本地 fence。无法联系的目标显示隔离未确认，不冒充已完全静止。全局恢复不会清除其他目标的 SQL 暂停。

Web 的本机日志固定在控制目录的 `journals/<pipelineId>`，防止导入配置选择任意服务器路径。新建 YAML 的 `journal` 省略 `path`；带已有 CLI 本机日志路径的导入会拒绝，需先制定日志/目标状态迁移计划，不能简单删除旧状态。外部日志配置可直接导入。控制台重启保留任务及暂停意图、同一个托管日志目录和原快照/断点。

控制台提供本地账号与凭据轮换、任务授权、配置历史和安全审计。对账、事务修复和路由切换按连接器档案提供操作入口。浏览器已验证中英文布局、键盘操作及部署模式相关的控制入口。[托管校验](managed-validation.md) · [修复](managed-repair.md) · [失败事务诊断](failed-transactions.md)

## 配置和启动

参考 [pipeline-v1.yml](../../config/pipeline-v1.yml)。显式列出一个逻辑 MySQL 拓扑内的 `databases`；每个目标用 `mappings` 指定源 database → 目标 schema/database。不同目标可订阅不同子集，但每个源 database 必须至少有一个目标。事务目标包括 `GAUSS`、`POSTGRESQL`、`MYSQL`，以及首批实验配置的 [KINGBASE](kingbase.md)、[DM](dm.md)、[OCEANBASE](oceanbase.md)，以各产品验收边界为准；`KAFKA`、`RABBITMQ` 和 `NATS_JETSTREAM` 使用[消息投递协议](messaging.md)，映射值是消息命名空间。各目标独立线程，慢 I/O 不阻塞其他目标。MySQL 目标必须是独立实例；用实际 `server_uuid` 阻止源、日志或目标落在同一 MySQL 实例形成反馈。

```bash
export RIVOMESH_NODE_ID=node-a
export MYSQL_PASSWORD='source-password'
export POSTGRES_PASSWORD='target-password'
export GAUSS_PASSWORD='target-password'
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar check config/pipeline-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar run config/pipeline-v1.yml
```

`check` 读取源对象和目标连接，不初始化任务、不创建业务表，也不验证完整建表权限和源全量锁权限。运行时会创建管理表及缺失业务表。已有业务表默认仅接受结构匹配、无外键/触发器且为空的表；非空目标需要迁移计划，目前会阻断，绝不自动清空。

所有目标业务表由同步服务独占写入。源需开启 GTID、ROW/FULL、复制更新日志，关闭事务压缩和部分 JSON 行镜像；不接受 tagged/anonymous GTID。全量还需短时执行 `FLUSH TABLES WITH READ LOCK` 的权限。锁内建立 InnoDB 一致性视图、校验结构、记录 GTID 并打开读游标后释放锁；大表读取期间仍持有 MVCC 视图和表元数据锁，应监测源 undo 历史长度和业务 DDL 等待。

### 回执存储和业务索引

数据库目标用 `targets[].metadataSchema` 指定目标端的回执命名空间。MySQL 使用同一目标实例上的管理库。PostgreSQL 使用目标连接所选数据库内的 schema。数据库管理员可以预建命名空间，再授予同步账号创建、读取及更新回执对象所需的权限。业务数据和回执由事务型目标在同一事务提交，重启时用回执判断是否需要重放。各产品的授权和例外参见[版本与目标档案](compatibility.md)。

`targets[].uniquePolicy` 默认是 `DOWNGRADE_BUSINESS`。如果目标支持对应的普通索引，源表的业务二级唯一索引可转换为普通索引。例如，`UNIQUE(email)` 转成 `email` 的普通索引。主键和同步使用的记录身份继续保留。需要保留业务唯一约束时，请按产品档案确认是否支持 `PRESERVE`，并检查已有表。接管前校验数据，恢复业务写入需要的约束。[高斯数据库索引策略](gaussdb-index-policy.md)

在向导的每个数据库目标中可选择索引策略。ClickHouse、Doris、Hive 和 GBase 8a 使用各自的物化索引策略。单独运行**检查连接与对象**后，从任务历史打开**预检索引转换**，查看 JDBC 目标的索引保留、降级、GSI 转换和需要人工处理的项目。预检使用源端已取得的索引目录，检查范围过大时会截断结果。目标实际建表还受现场版本、分布方式和对象权限影响。

| 其他选项 | 默认和入口 |
| --- | --- |
| `source.expectedVersion` | 向导可选。省略时由源产品档案决定准入版本。 |
| `source.postgresql.failoverSlot` | 默认关闭。向导可启用，实际切主还需要同步的逻辑槽。 |
| `targets[].metadataSchema` | 向导提供回执命名空间。MySQL 对应管理库，消息目标隐藏。GBase 8s 按其单库档案使用映射的数据库。 |
| `journal.mode`、`journal.maxBytes` | 向导默认本地 H2 和 1 GiB 逻辑配额。外部数据库可选。 |
| `journal.replicateLocalJournal` | 默认关闭。已配置 Ratis 数据组的事务型任务可通过 YAML 导入。 |
| 分析库索引 | ClickHouse 默认 `NONE`，Doris 默认 `INVERTED`。Hive 向导须确认省略不支持的二级索引。 |

### 分片表汇总到分析库

为每个分片建立独立任务，并把任务映射到同一个分析库实例上的不同数据库或 schema。例如，两个订单分片分别写入 `shard_east.orders` 和 `shard_west.orders`。为报表提供独立的查询或视图。以下查询可以作为视图定义，库和列的标识符按目标方言书写。

```sql
SELECT 'east' AS source_shard, order_id, amount
FROM shard_east.orders
UNION ALL
SELECT 'west' AS source_shard, order_id, amount
FROM shard_west.orders;
```

两个分片的 `order_id` 可能重复。需要记录身份时使用 `(source_shard, order_id)`，并显式将各分片的列投影为兼容的类型。汇总查询保留两边的记录。对需要共同时间点的报表，先确认每个目标的全量已结束，并按目标可见进度选择比较范围。

任务登记会拒绝业务目标命名空间重叠。需要物理合并表时，由独立的分析作业负责该表的写入，并按分片身份处理更新、删除和重复处理。两条同步任务各自管理其分片回执。

## 全量、增量与恢复

界面区分源快照准备与目标投递。所有订阅确认当前源快照清单之前，阶段仍为 `TARGET_SNAPSHOT`。“源快照行数”统计源端制备的行；各目标单独显示已确认表数。消息确认仍不表示消费者处理完成。目标每完成一张表立即确认，所有目标均确认该表后即可回收其源快照分片。

源事务和采集位点在日志中原子提交。每表快照记录独立基线及有校验和的分片：完成分片集可复用；中断的未完成源快照重启后整体重新读取该表，不能恢复已丢失的 MVCC 视图。目标端已提交分片按目标断点继续，不重复写入。

无主键表保留每一个重复行出现次数，为每个出现分配内部 `_rivomesh_row_id`。该名称与源列冲突时拒绝。更新和删除依据完整旧镜像找到一个出现；源顺序中的身份变更和标准化事件一次提交，所有目标复用同一结果。慢目标重放不会再次变更身份集合。JSON 对象顺序和数字小数位差异按值比较；SQL NULL 与 JSON null 保持区别。

存储生成列使用日志中的值；虚拟生成列仅支持已列入白名单的确定性表达式，使用版本化表达式与日志内历史字段求值，绝不读取当前源行补历史数据。目标列为普通物化列。计算上下文固定为快照记录的 SQL mode 和 UTC；不在白名单的函数、缺失基础镜像或历史结构不匹配会停止推进。此模式不承诺复现任意客户端 SQL mode 下的临时查询结果。切换前需要规划原生生成列与业务写入语义。

每个事务型目标在一个本地事务中写业务数据和断点，并使用递增 epoch 隔离旧节点。多个目标独立确认，一个目标暂停时其他目标继续。目标可能已提交但响应丢失时，恢复先核对目标事务 ID 和内容哈希，再补日志确认。不同表的快照基线可能不同，共同追平后可作为跨表一致的业务接管点。支持共同断点的 MySQL 与事务型 SQL 档案提供独立的校验和修复入口。批准变更前，核对目标支持的操作。[共同屏障](reconciliation-workflow.md) · [托管校验](managed-validation.md) · [修复](managed-repair.md)

日志以最慢目标为回收边界，暂停目标也保留未确认历史。所有目标确认全量后回收快照分片，保留清单、基线和无主键身份；目标管理状态丢失后不能假装从已回收快照恢复，需要重建计划。运行参数中的 `maxBytes` 包含事件、标准化事件、快照及身份数据的逻辑负载，还包含尚未消耗的标准化工作空间预留。数据库索引、事务日志、元数据和空闲页另占空间。回收不等于物理文件立即缩小。超大目录分页、物理容量预警、历史去重回执压缩及超大事务分片仍待完成，不能把逻辑配额当作磁盘总上限。

未关闭的[事务缺口](transaction-skip.md)和待决跳过计划会保留该笔事务的原始和标准化事件。所有目标已确认的其他事务仍可回收。共同校验点的核验回执验证通过后，缺口解除保留。若需保留的事件占满日志，采集暂停等待，源断点保持，Worker 记录 `JOURNAL_BACKPRESSURE`。若建立新的共同校验点还需采集更多事务，应先增加逻辑配额。核验已有且有效的暂停校验点无需向日志增加事件负载。恢复时应同时保留原始证据和日志。

新采集事务在持久化原始事件时，同时预留其标准化副本、无主键身份及可能新增的身份负载；标准化与预留消耗在同一事务中提交，防止原始日志占满后无法再标准化。空间被慢目标占满时，采集等待，不推进未持久化 GTID；投递、回收、租约心跳继续。消费者恢复后自动释放空间并续传。等待期间不把本地主动背压误判为源心跳超时；暂停/关闭会先取消阻塞回调，再等待复制连接退出。

若单个事务及其工作空间本身超过总配额，报 `TRANSACTION_EXCEEDS_JOURNAL_QUOTA` 并保留旧源断点。快照/身份构建空间不足，或升级前没有预留的旧日志无法标准化时，报 `JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN`。当前全量先构建所有源快照，单表跨配额流式释放、部分全量重基线和超大事务分片仍未实现；这些情况需要扩容或专项计划。不能删表/分片来“腾空间”。配额调整不改变任务语义指纹：停止相关 Worker，调整并重载配置，再按当前全局错误版本恢复。UI 配置编辑流程仍待实现。

在配置和 Web 新建向导中使用 `source.type: MYSQL`。用 `source.clusterId` 标识逻辑源集群，`databases` 列出同步范围。需要固定版本时，可填写 `source.expectedVersion: "8.2.0"`；填写 `"8.2"` 匹配同一主次版本。连接候选源时校验服务版本，版本冲突会在预检阶段报告。留空时由服务探测版本。

### 按目标配置同步模式

**业务表初始化策略。** PostgreSQL 和 MySQL 的非分片目标可以在向导中选择 **使用已有结构**，或设置目标的 `businessStructurePolicy: USE_EXISTING`。同步方式独立选择。检查会拒绝缺表和不兼容结构。Worker 保留业务表和索引，并维护回执和归属表。新任务的全量写入已有空表，已有数据按对应档案接管。仅增量仍要求有一致基线。

创建任务时，每个目标可独立选择同步模式。向导给数据库和分析库预选“全量和增量”，给消息目标预选“仅增量”。V1 YAML 省略 `syncMode` 时沿用“全量和增量”，因此已有定义按原模式续传。

| `targets[].syncMode` | 行为 |
| --- | --- |
| `SNAPSHOT_AND_INCREMENTAL` | 投递全量分块，随后按原确认位点消费增量。 |
| `SNAPSHOT_ONLY` | 所有分块获目标确认后显示“全量已完成”，该目标不再参与增量投递或增量保留计算。同一任务若全是仅全量目标，Worker 完成后退出，重启时凭日志识别已完成状态。 |
| `INCREMENTAL_ONLY` | 消息目标先投递结构事件，在首次准备时冻结源事务边界，然后只投递该边界之后的事务。源快照仍用于跟踪表基线和无主键身份，消息中不会包含这些快照行。数据库目标支持 MySQL 或 PostgreSQL 同步到 PostgreSQL，以及 MySQL 同步到 MySQL 8.4。快照用于核验已有表，核验通过后应用增量。 |

以下片段把同一源库全量导出到 PostgreSQL，同时把冻结起点后的变更投递到 Redis Streams。

```yaml
targets:
  - id: end-of-day
    product: POSTGRESQL
    syncMode: SNAPSHOT_ONLY
    url: jdbc:postgresql://warehouse:5432/reporting
    username: writer
    password: ${RM_POSTGRES_PASSWORD}
    mappings: {sales: daily_copy}
  - id: sales-events
    product: REDIS_STREAMS
    syncMode: INCREMENTAL_ONLY
    url: redis://redis:6379/2
    mappings: {sales: sales_events}
    messaging: {stream: SALES_EVENTS}
```

增量起点绑定源身份、任务日志代次和目标 ID。界面单列原始起点及起点前已经处理的日志序号。Worker 或 Broker 重启后使用同一个边界。起点前的日志可参与其他目标投递，但对本目标只记游标，不产生 Broker 确认。其他数据库和分析库的仅增量仍待验收。

目标开始后，同步模式参与任务身份。改变模式需要新任务或受控迁移，不能直接沿用不匹配的日志。跨节点复制本地日志、独立写入者交接与 Kafka 首次发送证据档案当前要求全量和增量。

对于通过命令行管理且已停止的 MySQL 任务，当外部 PostgreSQL 日志和既有 PostgreSQL 目标共用数据库及账号，可执行 `java -jar rivomesh.jar add-target original.yml candidate.yml --confirm-offline` 追加一个 Redis Streams 仅增量目标。候选 YAML 必须保留原有源、日志和目标。原目标快照须已确认，且无活动写入者、采集积压或投递积压。命令原子记录新目标的采集起点，并保留原回执。重复执行返回原起点。准备好 Redis 地址和凭据后，使用候选 YAML 启动任务。新目标在投递时创建 Stream，发送表结构事件和起点之后采集的事务。已验证 PostgreSQL 17.12 与 Redis 8.0.2 组合。[实库夹具](../../tests/roles/TargetAdditionNative.java)

同一命令也可在该起点追加一个标准 Kafka 仅增量目标。设置专用主题和 `messaging.autoCreate: true`，关闭 Broker 自动建主题，并为 Worker 授予相应的主题创建及发布权限。离线命令只更新 PostgreSQL 中的状态。Worker 启动后创建主题，按顺序发布表结构事件和起点之后的事务，消息按至少一次语义投递。物理主题、发布尝试保留、首次发送历史和恢复通知档案仍需另行验收。PostgreSQL 17.12 与 Kafka 3.9.0 KRaft 已通过实测。[实库夹具](../../tests/roles/TargetAdditionNative.java)

已启用 `cluster.ratis.fixedKafkaRoutes: true` 的 Ratis 集群可在 **配置和历史 → 预览变化** 核对一个候选 Kafka 仅增量目标。保留原任务设置，为追加的预建 Topic 配置 `messaging.physicalTopic`、`autoCreate: false`、校验主机名的 TLS 和 SCRAM。设置 `messaging.kafkaAppend: true` 并在所属节点启用 `kafkaPhysicalOwnershipEvidence` 后，预检通过可在界面应用。保留物理分区的首次 `PUBLICATION_START` 和最近回执记录，让 topic 仅由对应任务生产。 [Kafka 物理 Topic 配置](messaging.md) · [实库夹具](../../tests/kafka-ratis-target-addition.py)

所属节点读取外部 PostgreSQL 日志切点、Kafka 原生集群与 Topic 身份，并核对分区 0 的最早和最新位点。未使用的专用 Topic 两个位点应均为 0。预检通过 Ratis 多数派查询已登记和进行中的物理归属，同一 Broker 的地址别名共用归属范围。账号需能读取相应目录，独立生产者权限仍按 Broker 策略核对。结果用于评审当时的情况。标准按名称的 Kafka 追加继续使用前述离线流程。

也可追加一个标准 ActiveMQ Artemis 仅增量目标。配置专用队列并启用 `messaging.autoCreate: true`，让 Worker 在首次投递前登记队列身份。已登记队列丢失时，投递会被阻断，原确认位点仍可用于故障核对。PostgreSQL 17.12 与 Artemis 2.57.0 已验证第一次发送前重连、原切点续传和队列丢失拒绝。[实库夹具](../../tests/roles/TargetAdditionNative.java)

单机离线命令也支持追加 Pulsar 4.0.14 的仅增量目标。使用同一直接代理的已认证管理和二进制入口、自动创建、单副本非分区持久化 Topic。协调器绑定 Topic 实例，Worker 核对原生账本回执。曾经使用的 Topic、同名替换或已绑定回执丢失时阻止继续。实测代理与 BookKeeper 强制重启后续传 7 条切点后的事件。 [实库夹具](../../tests/roles/TargetAdditionNative.java)

单机离线流程也可追加 RocketMQ 5.5.0。使用单 Broker、`SYNC_FLUSH`、单队列和原生 NameServer 地址。关闭 Broker 的自动建 Topic，设置 `messaging.autoCreate: true` 以允许 Worker 登记专用 Topic。保留物理 Topic 的 offset 0 归属记录和后续 CommitLog。旧历史、同名 Topic 替换和回执丢失都会阻断新目标。Broker 原卷重启后，实测确认序号从 1 续至 3。三节点 Ratis 可通过同一流程追加。所属节点在日志事务提交后重启时，可发布原配置与切点。RocketMQ Controller 档案仍需独立的追加验收。 [实库夹具](../../tests/rocketmq-target-addition.py)

追加 ActiveMQ Classic 仅增量目标时，为同一个使用 KahaDB 的 Broker 配置启用认证的 OpenWire 和 Jolokia 地址，并允许自动创建队列。Worker 按任务、目标和日志代次创建专用事件队列和回执队列。已有发布历史需要另行迁移。已登记的队列丢失或被替换后，保持任务停止，恢复原 Broker 存储再续传。PostgreSQL 17.12 与 Classic 5.19.12 已验证离线追加以及 Broker 重启后的积压投递。 [实库夹具](../../tests/roles/TargetAdditionNative.java)

还可追加标准 NATS JetStream 仅增量目标。使用专用流及 `messaging.autoCreate: true`。首次登记要求流从未接收消息；登记后会核对原流身份和最近确认的原生消息。缺流、同名替换或确认消息丢失时，投递停止且原位点保留。PostgreSQL 17.12 与独立 JetStream 2.11.8 已验证发布进程重连和这些拒绝条件。 [实库夹具](../../tests/roles/TargetAdditionNative.java)

在上述共置 PostgreSQL 档案中，先运行 `java -jar rivomesh.jar review-add-target original.yml candidate.yml`。结果为 `READY`、`BLOCKED` 或 `ALREADY_APPLIED`，包含原因和建议，以及可确认时的起始序号。预检通过 PostgreSQL 只读快照核对任务切点；正式添加仍会重验任务资格。Broker 身份在首次投递时检查。

单机控制台也可在 **配置和历史** 提交同一档案的候选配置。在高级配置保留原有设置，一次加入一个支持的仅增量目标。等待旧目标排空，停止任务并运行 **预览变化**，核对起始序号后选择 **应用新增目标**。提交后在任务详情查看操作回执。配置发布异常时，控制器重启会核对 PostgreSQL 中保存的切点并继续发布。任务在成功后保持停止，确认配置和权限再启动。

Ratis 集群可以从任一管理入口预检同一档案，所属节点在有界时间内核对日志，界面显示可观察的切点。对上述共置 MySQL → PostgreSQL 档案，可在界面追加一个已满足准入条件的仅增量目标。预览候选配置后选择 **应用新增目标**，确认任务已停止。在任一入口可查看命令回执。所属节点预留目标与日志资源、核对持久切点，再发布候选配置和回执。数据库提交后假如所属节点重启，同一命令会沿原切点继续发布。任务保持停止，直到再次启动。

- Redis Streams、ActiveMQ Classic、ActiveMQ Artemis Core 以及上述单 Broker RocketMQ 档案支持自动创建订阅对象。
- NATS JetStream 使用直连单副本档案，配置 `messaging.autoCreate: true`。Stream 名和每个映射的首段 Subject 都以 `_rmjs_` 开头，最多 8 个映射范围。Ratis 跨 Broker 地址核对占用。现有流或主题若重叠，预检和应用均会拒绝。传统命名仍可使用单机离线流程。 [实库夹具](../../tests/jetstream-ratis-target-addition.py)
- Pulsar 使用 `messaging.pulsarDedicatedTopic: true`、`autoCreate: true` 和 `replicas: 1`。配置 Topic 提供持久化 tenant/namespace 和描述性名称。实际 Topic 由任务、订阅和日志代次生成，首次初始化后在目标卡片查看。使用同一代理的管理和二进制入口，关闭命名空间自动建 Topic、地理复制和不活动 Topic 自动删除。传统命名可使用单机离线流程。 [实库夹具](../../tests/pulsar-ratis-target-addition.py)

#### 使用内嵌 H2 日志的 Redis Streams 任务

单机 MySQL 任务可保留原 `LOCAL` H2 文件和 1–4 个既有 Redis Streams 全量加增量订阅，随后停机追加一个仅增量 Stream。先用当前 Worker 正常启动一次，让日志补齐追加来源记录。等待现有目标完成全量及积压，至少有一个已确认事务后停止任务。预检绑定原文件、切点、原目标回执和新 Stream；保留原目录及文件标识。

使用同一 **配置和历史** 流程，或先运行 `review-add-target`，再运行 `add-target … --confirm-offline`。准备一条独立、未使用的 Redis Stream，Rivomesh 账号需有原子登记和验证落盘的权限，包括 WATCH/MULTI 和 WAITAOF。H2 提交前中断会回滚本次登记，提交后在控制台重开时恢复同一申请。Redis 写入第一条 `PUBLICATION_START` 后若 Worker 中断，重启时从原 AOF 核对 `1-0` 的精确内容，保存原回执并从原切点继续。 [实库夹具](../../tests/local-redis-target-addition.py)

ActiveMQ Classic 5.19.12 的三节点验收覆盖同一任务并发申请、共用 Broker 别名和前缀的独立任务、数据库提交后所属节点重启，以及 KahaDB 原存储重启后的积压追平。 [集群追加实库夹具](../../tests/roles/TargetAdditionNative.java)

JetStream 的 Ratis 预检可报告配置中可见的同名流和主题命名空间重叠。检查最多 16 个已应用的任务配置，覆盖已停止的任务及相同 Broker 的地址别名。未发现冲突时显示隔离待确认。实际追加按前述离线流程核对 Broker 上的流和主题范围。

### 从已准备的 Oracle SCN 开始

Oracle 26ai Free 23.26.4.0.0 → Redis Streams 7.4.2 已通过真库验收。使用 Oracle 单写主库、在线 LogMiner 字典和仅增量消息目标。为所有选定表提供主键。在计划的起点时刻，对未设置起点的任务运行 **检查**，在操作结果中复制 **已准备的 SCN 起点**。命令行 `check <任务 YAML>` 的结果包含 `oracleStartCut.scn` 和 `oracleStartCut.preparedCut`。连接检查读取当时的 SCN 和活动事务，记录源库、PDB、归档读取下界及表结构。

创建同一源库和同一组表的新任务，在向导中展开 **指定 Oracle 起点** 并粘贴原串。YAML 中设置 `source.oracle.startCut`，每个目标设置 `syncMode: INCREMENTAL_ONLY`。需要在保留窗口内选择更晚的位点时，填写向导的 **后续 SCN**，或把带引号的数字填入 `source.oracle.startScn`，所选 SCN 不能早于准备时的 SCN。保留从起点中记录的读取下界开始的完整归档，等包含起点的日志归档后再初次启动。消息包含提交 SCN 大于起点的完整事务，事务在起点之前已写入的变更也会随同投递。已启动任务重启时使用自己的持久日志和目标回执。

归档尚未封闭时检查返回 `ORACLE_HISTORICAL_START_NOT_ARCHIVED`。归档缺口返回 `ORACLE_ARCHIVE_LOG_GAP`。如果源库身份或表结构变化，需核对源端并重新准备起点。原串的摘要用于校验复制完整性。此档案需要在回放窗口内保持表定义稳定，并适用于 RivoMesh 预先记录的 SCN。 [Oracle LogMiner 提交与开始 SCN](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/V-LOGMNR_CONTENTS.html)

### 从 PostgreSQL 专用逻辑槽的确认 LSN 开始

创建新任务时可在源设置展开 **指定 PostgreSQL 起点**。适用于仅增量的消息目标，PostgreSQL 17.12 → Redis Streams 已通过真库验证。准备专用的持久 `pgoutput` 逻辑槽，查询 `pg_replication_slots.confirmed_flush_lsn`，并记录源库系统标识和时间线。用复制连接的 `IDENTIFY_SYSTEM` 核对身份。发布范围和表结构在历史重放窗口内应保持一致。[PostgreSQL 复制协议](https://www.postgresql.org/docs/17/protocol-replication.html)

在 V1 YAML 的 `source.postgresql` 添加以下字段，示例值替换为源库实测值。

```yaml
startLsn: "0/16B6E40"
startSlot: "orders_history"
startSystemId: "7651417602809248499"
startTimeline: "1"
```

首次启动要求指定 LSN 等于槽的确认位置。槽缺失、确认位置已推进、源身份不符或历史行结构不匹配时，任务会停止。正常重启使用已有任务日志和相同的专用槽，保留原订阅起点。[复制槽状态](https://www.postgresql.org/docs/17/view-pg-replication-slots.html)

### 按 MySQL 历史 GTID 向消息目标重放

创建新任务时，在源端填写 **历史 MySQL GTID**，或者在 V1 YAML 顶层配置可选字段 `mysqlStartGtidSet`。

```yaml
mysqlStartGtidSet: '08b4aaf0-1577-438e-81a2-fdb025556223:1-120'
source:
  expectedVersion: '8.4'
```

使用 MySQL 8.4 写入实例记录的 `@@GLOBAL.gtid_executed` 值。该值代表消费者已经处理的事务。单实例要求一个从 1 开始的连续无标签 UUID 区间。单主组复制请选择 **MySQL 拓扑 → 单主组复制**，填入可直连的候选节点及任务账号，也可在 YAML 中设置 `source.topology: GROUP_REPLICATION` 和 `source.nodes`。使用原任务确认的完整无标签 GTID 集，原切点必须能在当前主库保留日志中证明为完整事务前缀。

同步表须有主键，所有目标须为 `INCREMENTAL_ONLY` 消息目标。常规任务同时运行时，为重放消费者使用独立的主题或流。Worker 先发送表结构，随后发送起点之后的事务及事务边界。

首次投递前，Worker 核验写入实例、日志保留和结构窗口，并在 60 秒内读取到发现结构时的 binlog 位点。建议在写入量较低时初始化，避免未记入 binlog 的 DDL 和 GTID 重置。单主组实测覆盖多任主库依次写入，切换后保留同一组标识和已确认 GTID 集。各成员物理日志可能使用不同顺序。同一时间多主写入、跨组和跨 DDL 需要独立档案。初次启动常见诊断如下。

| 诊断码 | 处理方式 |
| --- | --- |
| `SOURCE_LOG_GAP` | 在原写入实例找回缺失日志，或者重建消费者基线后创建新任务。 |
| `MYSQL_HISTORICAL_DDL_REQUIRES_COMPATIBLE_WINDOW` | 在 DDL 之后建立消费者基线，或者使用独立验证过的、可识别历史表结构的归档重放。 |
| `MYSQL_HISTORICAL_PROOF_TIMEOUT` | 选择经过确认、日志范围更小的较晚起点。 |
| `MYSQL_HISTORICAL_CATALOG_WINDOW_CHANGED` | 等待 Worker 重试，或在写入量更低时初始化。 |
| `MYSQL_HISTORICAL_PRIMARY_KEY_REQUIRED` | 选择同步表都有主键的源库。 |
| `MYSQL_HISTORICAL_POSITION_NOT_ON_WRITER` | 核对原写入实例的 UUID 及记录的 GTID，并确认实例已提交到该位点。 |
| `MYSQL_HISTORICAL_GTID_ORDER_UNVERIFIED` | 核对保留日志的事务顺序。原顺序无法核验时，使用独立确认的消费者基线。 |
| `MYSQL_HISTORICAL_GTID_CUT_NOT_PREFIX` | 核对消费者确认的完整 GTID 集和当前主库日志，改用可验证的完整事务切点。 |
| `MYSQL_HISTORICAL_GROUP_BOUNDARY_UNVERIFIED` | 恢复可证明所选切点的保留日志，或为消费者建立更新的基线。 |
| `MYSQL_HISTORICAL_GROUP_CHANGED` | 从原组复制集群核对并恢复候选节点配置。 |

初始化后，Worker 重启使用原任务日志，从已持久化的采集点续传，并保留订阅的原始 GTID 起点。变更历史 GTID 时创建新任务。 [MySQL GTID 自动定位](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-auto-positioning.html)

### 核验已有目标后仅同步增量

使用 MySQL 或 PostgreSQL 源同步到 PostgreSQL 时，在目标向导选择 **仅增量**，或者在 PostgreSQL 目标的 V1 YAML 中配置 `syncMode: INCREMENTAL_ONLY`。预先创建并装载业务表，使用与源兼容的列和主键。已有表可通过表级路由映射到不同的 schema 或表名。核验要求 PostgreSQL 普通持久表、明确主键和 `DOWNGRADE_BUSINESS` 策略。表上的额外唯一约束、生成列、触发器或外键需要独立处理。

首次运行会把源端快照保存到任务日志。Worker 在目标写锁下按批核对行数、主键和列值，所有参与表同时确认后才开始投递。同步过程中由 Rivomesh 独占目标业务写入。该流程只写入管理回执和归属元数据，保留目标业务行。目标核验最长等待十分钟，目标单行校验上限为 4 MiB。任务按日志配额保留快照及后续事务。内嵌 H2 使用原持久卷续传，外部日志使用原日志库。

若目标缺表或行有差异，界面显示该目标暂停，其他目标可继续。修复到任务保存的每张表的原始快照状态后恢复该目标。Worker 复用原快照和增量位点，重启后也沿原回执继续。旧快照正文在所有需要它的目标确认后回收。

MySQL 源也可以使用独立的 MySQL 8.4 目标。预先创建目标数据库和 InnoDB 普通表，使用单列有符号 `BIGINT` 主键并保持列次序和数据类型兼容。允许普通索引。含分区、额外唯一约束、外键、检查约束、触发器、生成列或自动更新列的现有表需要单独处理。核验账号需要直接授予全局 `SELECT` 和 `TRIGGER` 来检查依赖，并有写入业务表与管理回执的权限。首次核验在同一事务中锁定完整主键范围并写入归属和基线回执。建议安排写入停机窗口，并在启用前核对日志配额。 [MySQL InnoDB 范围锁](https://dev.mysql.com/doc/refman/8.4/en/innodb-next-key-locking.html)

MySQL 源也可向已装载基线的 SQL Server 目标仅同步增量。预先创建兼容的普通行存表，显式声明主键，并使用 `DOWNGRADE_BUSINESS`。支持复合主键。目标账号除通常的写入权限外，还需要数据库级 `VIEW DEFINITION` 来检查策略和依赖。核验期间安排业务写入停机，表上的排他锁持续到归属和回执共同提交。有触发器、外键、额外唯一索引、检查约束、安全策略、计算列、自增列或被索引视图引用的表须单独评估。 [SQL Server 表锁](https://learn.microsoft.com/en-us/sql/t-sql/queries/hints-transact-sql-table?view=sql-server-ver17)

MySQL 8.4.13 → openGauss 7.0.0-RC3（f08516a2）已验证只同步增量。选择 `GAUSS` 目标和 **仅增量**。预先创建并装载有明确主键的普通持久行存表。目标账号应拥有业务表，或具备持有表锁、管理回执和写入业务行所需的权限。含分区、行级安全、继承、触发器、外键、额外唯一索引、检查约束、列默认值或生成列的表需要单独处理。首次核验会持有表锁，应安排业务写入停机窗口。预检先识别 openGauss 引擎，再允许初始化任务。 [openGauss 表锁](https://docs.opengauss.org/en/docs/7.0.0/sql_reference/lock.html)

MySQL 8.4.13 → 金仓 V009R001C001B0025 PG 模式已验证只同步增量。按 PostgreSQL 的既有表规则预先装载普通持久表，显式设置主键。首次核验完成并提交回执前保持表结构和基线一致。

MySQL 8.4.13 → GBase 8c V6 S1.3.0B19 PG 模式已验证仅增量。选择 **仅增量**。按 openGauss 的表结构要求预装载有主键的普通持久行存表。Worker 立即申请目标表锁，若应用事务仍持有冲突锁，等应用写入收尾后恢复该目标。

GBase 8s V8.8 AEE 3.6.3 的已有表仅增量使用同一个已启用事务日志的 SQLI 数据库。预装普通有主键的表和兼容元数据。RAW 表、LBAC、外键、触发器、额外唯一约束和默认值需要单独规划。Worker 以原生排他表锁核对快照及回执，包括空表。保留原日志和目标数据卷可在重启后续传。 [实库验收](../sdd/004-task-operations-and-routing/acceptance.md)

达梦 8.1.4.80 单实例也支持预装表接管。按对应手册预建业务表、回执及归属表，使用获授权的普通账号核验结构和数据。 [达梦接管说明](dm.md#接管已有表后仅同步增量)

### 配置表改名与跨库路由

PostgreSQL、MySQL、SQL Server 2025、ClickHouse 25.8.33.6、Doris 4.1.3、Hive 4.0.1、OceanBase CE 4.3.5.6 MySQL 模式、GBase 8a 9.5.3.28 FREE、达梦 8.1.4.80、Oracle 26ai Free 23.26.4.0.0、openGauss 7.0.0-RC3、金仓 V009R001C001B0025 和 GBase 8c V6 S1.3.0B19 PG 模式通过逐表路由的真库验证。商用分布式 GaussDB 的逐表路由仍需单独验收。打开新建任务中相应目标的 **表级路由**。每条规则登记源命名空间、源表、目标命名空间和目标表。源名称使用目录中的实际大小写。PostgreSQL、SQL Server、Oracle、openGauss 和金仓的目标命名空间是连接库内的 schema，Oracle 的目标 Schema 需预先创建并授权，MySQL、OceanBase、ClickHouse、Doris、Hive 和 GBase 8a 的目标命名空间是 database。

`mappings` 仍声明每个目标读取的源命名空间及其默认目标。显式表路由优先于默认命名空间。启用“仅同步已列出的表”后，只写入规则中的源表。需要跨 PostgreSQL 数据库时，给每个数据库配一个目标连接，分别选择所需表。各连接独立提交和确认，跨连接的故障按各自回执恢复。

```yaml
targets:
  - id: archive
    product: POSTGRESQL
    url: jdbc:postgresql://warehouse:5432/history
    username: writer
    password: ${RM_ARCHIVE_PASSWORD}
    mappings: {sales: sales_copy}
    explicitTablesOnly: true
    tableRoutes:
      - sourceDatabase: sales
        sourceTable: orders
        targetNamespace: history
        targetTable: completed_orders
```

GBase 8s V8.8 AEE 3.6.3 支持在同一个已启用事务日志的目标库内逐表改名。向导沿用目标映射库，YAML 的 `targetNamespace` 与该库及 `metadataSchema` 保持一致。

保存后执行 **检查连接与对象**，在操作记录中查看实际路由。预检会拒绝找不到的源表、目标名称冲突和保留的管理对象。快照和增量沿用同一套路由。规则参与任务身份，已开始的任务要通过新任务或受控迁移改变路由。现有表接管与预建外键档案暂不适用表级路由。

### 在维护窗口变更已运行任务的 PostgreSQL 路由

单机和 Ratis 控制台支持在任务停止后切换一张普通 PostgreSQL 表的路由。等待所有目标追平，在“配置和历史”只修改一条表路由，然后预览并点击“切换目标表路由”。控制台先保存候选配置，再修改数据库。Ratis 会预留目的命名空间，防止另一任务竞争使用。数据库已提交但控制台重启时，会核对原回执并继续发布配置。任务保持停止，确认操作成功后再启动。跨目标数据库、跨日志存储及已有分片规则需要独立验收迁移流程，并核对共同断点。

命令行可变更一个 PostgreSQL 目标中的一张普通表。同一任务可有多个 PostgreSQL 目标，所有目标须选择全量和增量，并与日志使用同一个 PostgreSQL JDBC URL 和账号。等待所有订阅追平并停止 Worker，复制原 YAML，只修改一个目标的一条表路由。使用候选配置进行连接和对象预检，再执行切换。

```sh
java -jar "$app" migrate-postgres-route original.yml candidate.yml --confirm-offline
java -jar "$app" status candidate.yml
```

表搬迁、归属、日志和所有订阅的配置指纹在同一个事务中提交，保留表 OID、依赖视图、原快照和增量回执。目标对象冲突时 PostgreSQL 会回滚。若调用后未收到回复，用原配置和候选配置重试同一命令。核对返回序号后，使用候选配置启动 Worker。需要回退时，先追平并停止 Worker，再交换两个配置文件的顺序执行切换。

同一 PostgreSQL 数据库内，还可以移动一个原生哈希父表或它的一批叶分区。两份配置用 `shardSchemas` 登记按余数排序的叶分区位置。单独移动父表时保留所有叶分区位置。只移动叶分区时保留父表及表名，并修改相应位置的 Schema，整批移动在一个事务内执行。两种档案均保留分片键、分片数、实际分区身份和日志。MySQL 8.4.13 → PostgreSQL 17.12 和三节点 Ratis 实测保留父表及子分区 OID、分区边界、依赖视图、原快照和回执，覆盖后续子分区失败及所属节点退出。

父表也可在同一个 Schema 内改名，派生的 `新表名_p<余数>` 子分区在各自原 Schema 一并改名。PostgreSQL 17.12 已通过单机和三节点 Ratis 实测，覆盖保留索引和约束身份、最后一个子分区改名时中断回滚，以及原所属节点重启后的原位点续传。改变分片键或执行下方档案之外的分片数量调整时，另行制定迁移计划。 [PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/17/sql-altertable.html)

### 将已有 PostgreSQL 哈希表调整为 2 至 32 个分区

离线切换适用于 MySQL → PostgreSQL 17 单目标任务，目标使用全量和增量模式，显式路由一张表。目标和 JDBC 日志使用同一个可写数据库及账号。保留原哈希键、父表名称及其 Schema。替换后的叶分区可放在同库的其他 Schema。新使用的 Schema 及其标准归属表须由目标账号拥有。缺少的 Schema 和归属表在切换事务内创建。使用专用的业务 Schema，避开系统、目标管理和日志 Schema。PostgreSQL 须启用 `fsync` 和 `full_page_writes`，切换使用 `synchronous_commit=on` 提交。

1. 等待任务追平，停止任务并等待 Worker 退出。结束目标库正在执行的业务事务，暂停业务读取、写入和结构变更，直到切换完成。切换前已取得快照的 PostgreSQL 事务可能读不到新叶分区中的行。数据库在重新分配数据时会排他锁定父表及原分区。其他会话持有冲突的锁时，等待其工作结束后重试。
2. 在 **配置和历史** 将分片数 `shardCount` 改为 `2` 至 `32` 范围内的另一个整数。若要跨 Schema 放置，从余数 0 开始为每个叶分区填写一项 `shardSchemas`。省略时，新分区全部放在父表的 Schema。预览后点击 **切换目标表路由**。CLI 使用 `migrate-postgres-route original.yml candidate.yml --confirm-offline`。
3. 在任务操作记录确认完成后启动。父表 OID、原快照和日志位点保持，替换后的分区使用新 OID。布局回执将新旧分区身份与切点绑定。PostgreSQL 在同一事务内撤销退役分区的表名归属，保留原 Schema。Ratis 切换中断时，由原所属节点核对并发布操作结果。发布完成才释放仅旧布局使用的 Schema，可随后复用这些 Schema 或启动任务。

复制上限为 100,000 行、64 列、256 MiB 叶分区及其索引存储、128 MiB 规范化行内容，单行最多 256 KiB。数据库阶段的连接时限为 30 秒。复制和重放核对期间，PostgreSQL 单条语句最长运行 25 秒，保留运维已配置的更短超时。这一档案使用长度可限制的标量字段。直连叶分区的视图、发布、叶级自定义设置、其他外部依赖、外键或已启用的数据库事件触发器需要单独处理。再次调整分区数或恢复旧分区数前，确认任务已停止且当前切点可用。 [真库 Worker 夹具](../../tests/postgres-hash-shards.py)

在 10 核、16 GiB 内存的 Apple M1 Pro 主机上，夹具将 100,000 行由两个叶分区扩到四个，核对约 82 MiB 规范化数据，切换后的 PostgreSQL 叶分区及索引占约 95 MiB。单机命令耗时 4.2 秒，含 JVM 启动。MySQL 8.4.13 在 Docker 运行，PostgreSQL 17.12 在宿主机运行。请用接近生产的行宽和网络延迟测量实际维护窗口。

### 在专用 PostgreSQL 17 目标库更换哈希分片键

单机 CLI 支持已停机的 MySQL 任务。目标和 JDBC 日志在同一 PostgreSQL 库，显式路由一张有两个叶分区的表。保留父表和叶分区的名称、Schema、数量及复合主键，新旧分片键都必须是复合主键中的 `BIGINT` 字段。支持 `BIGINT`、`BOOLEAN`、`DATE`、有界 `VARCHAR` 和固定精度 `NUMERIC`。复制上限为 10,000 行、64 列、64 MiB 关系存储、16 MiB 规范化数据和单行 256 KiB。父表、叶分区和主键索引换新 OID。额外索引、默认值、生成列、表级授权、视图、外键、发布及已启用的事件触发器需要单独的迁移方案。

目标和日志使用独占的非超级用户数据库所有者。停掉 Worker，关闭应用连接池，并在维护窗口暂停特权账号连接、应用后台任务和备用节点读取。使用无流复制备用节点的独立 PostgreSQL 主库。目标库使用默认数据库权限，也允许预先撤销 `PUBLIC` 的 `CONNECT` 权限。请数据库管理员在同实例的 `postgres` 库创建 `_rivomesh_rekey` Schema，归属同步账号，并在维护库和目标库都给该账号授予 `pg_catalog.pg_control_system()` 的执行权限。保留维护 Schema 和导出的计划直到操作确认。

候选配置只改 `shardKey`。维护连接直接指向同实例的 `postgres` 库，沿用目标和日志的账号密码。

```bash
rivomesh review-postgres-hash-key original.yml candidate.yml \
  --maintenance-url 'jdbc:postgresql://db.example:5432/postgres' \
  --operation rekey-orders-01 --export-plan rekey-orders-01.json
rivomesh apply-postgres-hash-key original.yml candidate.yml \
  --maintenance-url 'jdbc:postgresql://db.example:5432/postgres' \
  --plan rekey-orders-01.json --expect-plan-sha256 '<review-sha256>' \
  --confirm-offline-exclusive-database
```

同库执行后续操作时，预检用 `--previous-operation` 填入上一次已完成的操作 ID。中断后，用同一个计划重跑原命令。若能核对原切点，`--abort` 可恢复连接。若数据库已提交替换，恢复时会核对回执并报告已应用。结果不明确时仍暂停业务连接。收到 `POSTGRES_REKEY_APPLIED` 后，用候选配置启动 Worker。 [真库 Worker 夹具](../../tests/postgres-hash-shards.py) · [PostgreSQL 连接控制](https://www.postgresql.org/docs/17/sql-alterdatabase.html)

#### 在 Ratis 控制台核对并更换分片键

控制台使用同样的双叶分区档案和专用库权限。日志及目标配置同一个 PostgreSQL 角色和密码环境引用，MySQL 密码也使用环境引用。在 `workerSecretReferences` 为各个可接管该任务的执行节点授权这些引用，并注入对应变量。执行节点的租约时间须比心跳间隔长 6,000 毫秒以上。目标使用直连 JDBC 地址及 `sslmode=verify-full`，本地测试使用回环 IP 时可用 `sslmode=disable`。Rivomesh 用同一地址生成 `postgres` 维护连接。 [任务凭据引用](shared-access.md)

从任一 Ratis 入口打开已停止任务的 **配置和历史**。在 **更换 PostgreSQL 分片键** 中填入新键列名、PostgreSQL 所有者角色和维护密码的变量名。再次换键时同时填写上次完成的操作 ID。先核对原位点和行数，再确认维护窗口并提交。通过任务的操作历史跟踪同一请求。若 PostgreSQL 已提交而原执行节点退出，符合条件的接收节点会取回原审批，核对原生回执后恢复业务连接。确认操作成功后再启动任务。 [三节点实库夹具](../../tests/postgres-hash-shards.py)

### 分段扩大专用 PostgreSQL 17 库的哈希表

单机 CLI 支持超出一次性复制预算的一张表。停止并追平只有一个目标的 MySQL → PostgreSQL 任务，明确列出该表，并让任务日志与目标共用同一个专用数据库。候选配置只把 `shardCount` 从 `2` 改为 `4`。保留父表、Schema 和同一个单列有符号 `BIGINT` 主键。所有叶分区放在父表的 Schema。该档案最多允许 320,000 行、8 列、1 GiB 叶分区及其索引存储和 512 MiB 规范化数据，按最多 4,096 行、8 MiB 的区段核对，单行上限 256 KiB。

使用上一节的专用库权限和停机要求。日志与目标使用同一非超级用户所有者，Rivomesh 从目标 JDBC 地址派生同实例的 `postgres` 维护连接。保持 Worker 和自动重启停用，关闭应用连接池并保留 MySQL 原切点所需的 binlog。为暂存分区和 WAL 预留空间。

```sh
java -jar rivomesh-app.jar review-postgres-staged-reshape original.yml candidate.yml \
  --operation expand-orders-01 --export-plan expand-orders-01.json
java -jar rivomesh-app.jar apply-postgres-staged-reshape original.yml candidate.yml \
  --plan expand-orders-01.json --expect-plan-sha256 '<review-sha256>' \
  --confirm-offline-exclusive-database
```

同库已有完成的维护操作时，预检加上 `--previous-operation`。中断后用同一计划和摘要重跑。区段和对应回执一起提交。缺失回执、暂存内容变化或切点漂移会暂停操作并保持应用连接关闭。确认备份或原有对象后再恢复。若原切点和暂存状态核对一致，可加 `--abort` 撤销尚未发布的操作。恢复已提交的切换时，会先复核原审批及新布局，再开放连接。收到 `POSTGRES_STAGED_RESHAPE_APPLIED` 后，用候选配置启动，保留原快照和同步断点。真库验收覆盖 200,257 行、两次 PostgreSQL 紧急重启、缺失及变化证据拒绝和真实 Worker 续传。 [实库复现](../../tests/postgres-hash-shards.py)

### 停机交换两个独立 PostgreSQL 实例的分片

现有 MySQL → PostgreSQL 17 任务可在命令行交换两个数据库已分配的 `shardBucket`。任务必须只有两个全量加增量目标，且各自只映射同一张源表。`shardCount` 固定为 2，分片键是源表的单列有符号整数主键。外部 PostgreSQL 日志留在原来的其中一个目标库。候选配置只交换余数 0 和 1 的归属，沿用原源库、目标库、订阅和表名。

使用两个独立实例的直连地址。运行账号需要拥有业务表并且能执行 `pg_control_system()`。两个实例都须开启 `fsync`、`full_page_writes` 和预备事务。两边业务表的结构和约束须一致。交换最多扫描 10,000 行或 16 MiB 规范化行数据，单行上限 256 KiB。发布中的表、触发器、外键及超限数据需要分别迁移。

先让两个目标追平，再停止原 Worker。暂停两个目标库的应用读写与 DDL，等事务结束后开始评估。数据库按顺序确认提交，两边应用应在操作完成后一起恢复访问。

```sh
java -jar rivomesh-app.jar review-postgres-bucket-exchange original.yml candidate.yml
mkdir -m 700 ./bucket-exchange-state
java -jar rivomesh-app.jar apply-postgres-bucket-exchange original.yml candidate.yml \
  --review-sha256 "$REVIEW_SHA256" --operation "$OPERATION_UUID" \
  --state-directory ./bucket-exchange-state --confirm-offline-exclusive-readers-writers
```

将评估返回的 `reviewSha256` 设为 `REVIEW_SHA256`，并为本次操作生成独立的规范小写 UUID v4。保留只允许运行账号访问的状态目录。进程或数据库中断后，打开同一状态目录，用同一组参数重试。已登记提交决议时会继续提交，撤销申请会被拒绝。提交决议尚未登记时，恢复会回滚已准备的事务。也可加 `--abort` 明确申请撤销。完成回滚后，新切换需重新评估并使用新的操作 ID。

确认返回 `BUCKET_EXCHANGE_APPLIED` 或 `BUCKET_EXCHANGE_ALREADY_APPLIED` 后，用候选配置启用 Worker，沿原快照和位点写入。该流程是单机命令行档案。Ratis 控制台和变更分片数量属于单独验收范围。 [真库复现](../../tests/postgres-bucket-exchange-native.py)

### 在两个 PostgreSQL 实例上从两库扩至四库

单机 CLI 可将正在使用的 MySQL → PostgreSQL 17 分库任务从两个余数扩为四个。保留余数 0 和 1 的目标订阅、地址和业务表，以及原目标库中的 PostgreSQL 日志。给承载余数 0 的实例增加一个数据库目录放置余数 2，给承载余数 1 的实例增加一个目录放置余数 3。四个数据库名称须不同。

在两个新目录各预建一张空目标表。使用同一张源表、同一列有符号整数主键，以及与对应原表一致的列、约束和索引。保留原任务的全量加增量模式。四个目标的 `shardCount` 都改为 4。从原目标配置复制两个新目标，填写各自的 ID、地址、凭据和余数。新目录的目标管理 Schema 和业务归属表需留给 Rivomesh 创建。

数据库耐久性设置与前述分片交换一致。每个实例至少要给两个本次操作的事务留出 `max_prepared_transactions` 容量。适用上限为四库合计 10,000 行、16 MiB 规范化数据和单行 256 KiB。四个目录都要暂停应用读写和 DDL，排空事务并停止 Worker。

```sh
java -jar rivomesh-app.jar review-postgres-bucket-expansion original.yml candidate.yml
mkdir -m 700 ./bucket-expansion-state
java -jar rivomesh-app.jar apply-postgres-bucket-expansion original.yml candidate.yml \
  --review-sha256 "$REVIEW_SHA256" --operation "$OPERATION_UUID" \
  --state-directory ./bucket-expansion-state --confirm-offline-exclusive-readers-writers
```

评估返回四个余数对应的预计行数、原同步位点和 `reviewSha256`。保留该摘要、操作的规范小写 UUID v4 及私有状态目录。遇到中断时用原参数重跑。提交决议已登记后，工具继续提交并核对新目录的业务表、归属和原生回执，最后更新原日志。决议尚未提交时可恢复回滚，或者用 `--abort` 明确申请回滚。返回 `BUCKET_EXPANSION_APPLIED` 或 `BUCKET_EXPANSION_ALREADY_APPLIED` 后，可用候选配置启用 Worker，并从原快照和位点继续同步。其他分片数量和更换实例按各自拓扑单独验收。 [四库真库夹具](../../tests/postgres-bucket-exchange-native.py)

#### 在 Ratis 控制台提交四库扩容

管理员可从任一 Ratis 入口打开已停止任务的 **配置和历史**。在 **高级配置** 准备四个目标。保留原有目标的顺序、订阅 ID 与凭据占位，为末尾两个新目标分别填入其连接与凭据。选 **核对 PostgreSQL 四库扩容**，检查原位点及行数，确认四库的应用读写和 DDL 已暂停，再提交。

操作历史记录同一个扩容请求。若提交期间原执行节点退出，符合任务凭据和租约要求的接收节点从 Ratis 取得已批准的配置和提交记录，核对原生业务表和回执后恢复发布。四个目标均发布成功后启动任务。 [四库真库夹具](../../tests/postgres-bucket-exchange-native.py)

### 预检已有表的跨 PostgreSQL 数据库迁移

对于已停止、已排空的 MySQL → PostgreSQL 单表任务，可在候选 PostgreSQL 库预复制表，再从原配置和候选配置核对切点。当前预检档案要求外部日志与旧目标共库，使用有主键的普通表，保留原源端、日志和订阅 ID。

在单机或任一 Ratis 管理入口以管理员身份打开 **配置和历史**。填写新 PostgreSQL 地址、表 Schema、表名和管理 Schema，需要时更换目标凭据。点击 **预检 PostgreSQL 跨库迁移**。界面会显示核对节点、时间、当前日志序号、已核对行数和预检摘要。保持任务停止，用结果核对迁移准备。若需要导出制品或使用命令行，执行下方命令。

预检完成后可选择 **导出跨库预检计划**，下载原始计划 JSON。将界面显示的计划文件摘要随文件保存。单机离线命令可用该摘要重新核对计划和数据库状态。使用 CLI 时也可通过下方命令在服务器本地导出。

已存在跨库切换时，所属节点展示两端的原生占用、预备事务和提交凭证线索。通过任一授权 Ratis 入口可查看候选已提交、原端仍隔离等状态。单机界面操作使用原数据目录恢复，CLI 操作使用原计划和单机持久决策目录恢复。Ratis 操作按下文从共识记录恢复。 [恢复预检夹具](../../tests/postgres-cross-database-route-recovery.py)

```sh
java -jar "$app" review-postgres-cross-database-route original.yml candidate.yml
```

预检核对系统和数据库身份、表结构、原回执、快照和按主键排序的内容摘要，并通过新只读快照重验。同行数不同内容、地址不同但连接同库、候选表已登记或位点变化都会被拒绝。执行符合条件的离线切换前，使用结果核对预复制表和审批。 [PostgreSQL 双库夹具](../../tests/postgres-cross-database-route.py)

每次扫描最多核对 10,000 行标准化数据，总量上限 16 MiB，单行上限 256 KiB。整次预检时限为 20 秒。更大的表需使用独立的验收档案。

需要另一位操作员或新进程复核时，将预检导出到新的私有文件，并将输出的 `documentSha256` 随审批记录保存。复核会检查该摘要和两份配置指纹，再对原切点和候选表内容重新取证。

```sh
java -jar "$app" review-postgres-cross-database-route original.yml candidate.yml --export-plan plan.json
java -jar "$app" review-postgres-cross-database-route original.yml candidate.yml \
  --verify-plan plan.json --expect-plan-sha256 "$document_sha256"
```

### 从管理界面执行 PostgreSQL 双库切换

管理界面可在同一个 PostgreSQL 17 实例的两个数据库间切换，也支持两个独立 PostgreSQL 17 实例。沿用上述已停止的 MySQL → PostgreSQL 单表档案。日志留在原库，候选业务表需提前复制，候选专用管理 Schema 须尚未创建，非零切点对应的标准化事务须仍在日志中。两端 PostgreSQL 必须可写，启用 `fsync` 和 `full_page_writes`，WAL 级别高于 `minimal`，并留出预备事务容量。Ratis 任务需要已登记的所属节点，租约时长须大于心跳间隔加六秒。 [PostgreSQL 容量设置](https://www.postgresql.org/docs/17/runtime-config-resource.html#GUC-MAX-PREPARED-TRANSACTIONS)

1. 停止任务并等待 Worker 退出。在 **配置和历史** 修改目标，点击 **预检 PostgreSQL 跨库迁移**。
2. 出现 **执行跨库切换** 后，确认切换完成前两端都保持停写，再提交审批绑定的配置。配置、修订或审批账号权限变化后，重新预检。
3. 在任务操作记录跟踪结果。收到 `CROSS_DATABASE_ROUTE_APPLIED` 后，检查新配置并启动任务，从原位点续传。

切换中断时保持两端停写，在操作记录跟踪同一请求。Ratis 保存加密配置、决议和预备事务身份。原执行节点租约到期后，符合条件的执行节点继续同一请求，两端资源占用持续有效。接手节点需使用同版本，能访问两端 PostgreSQL，并提供配置引用所需的环境变量或凭据。恢复期间需要可用的 Ratis 多数派，任务完成前保持停止。接管恢复当前审批用到的两份配置，旧节点本地的其他历史版本需从备份恢复。单机以及升级前已提交并仍使用本地决议的请求使用原数据目录下的 `postgres-route-cutovers`。 [三节点恢复夹具](../../tests/postgres-cross-database-route.py)

如果数据库还未完成已登记的预备操作，且提交决定尚未形成，系统核对原生事务和回执后会回滚。看到 `CROSS_DATABASE_ROUTE_ABORTED` 可按原配置启动，或重新预检后再次申请切换。

### 单机离线应用 PostgreSQL 跨库路由

使用相同的 MySQL → PostgreSQL 单表显式路由档案，日志留在原库。候选业务表须提前复制并与预检一致，候选专用管理 Schema 须尚未创建。切点大于 0 时，日志须保留用来复核目标回执的标准化事务。切换前确认 MySQL 源库仍保留原位点所需的 binlog。

为任务安排独占维护窗口。执行及恢复期间停止相关控制器和 Worker，保持两端没有外部写入或其他管理操作。两端使用可写、具备预备事务容量和持久存储的 PostgreSQL 17。用作数据库故障切换的备库应将 `max_prepared_transactions` 设为不低于主库。账号需能锁定相关表并建立所需的管理对象和迁移回执。 [PostgreSQL 预备事务](https://www.postgresql.org/docs/17/sql-prepare-transaction.html) · [PostgreSQL 容量设置](https://www.postgresql.org/docs/17/runtime-config-resource.html#GUC-MAX-PREPARED-TRANSACTIONS)

准备一个操作员控制的持久本地 POSIX 目录，权限为 `0700`，父目录和挂载位置可信。每次重试使用相同的原配置、候选配置、导出计划、完整文件摘要和原决策目录。协调器在两端准备事务前先保留原任务日志，并在候选库的专用 `_rivomesh_cutover` Schema 中登记数据库占用。

```sh
java -jar "$app" apply-postgres-cross-database-route original.yml candidate.yml \
  --plan plan.json --expect-plan-sha256 "$document_sha256" \
  --state-directory "$cutover_state" --confirm-offline-exclusive-writers
```

进程或连接中断后，使用相同命令继续核对和恢复。提交决定落盘后，先提交候选库，重验业务表、归属、快照和事务回执，再更新原库日志指纹并隔离旧目标写入。收到 `CROSS_DATABASE_ROUTE_APPLIED` 后，用候选配置检查和启动，按原切点继续。提交决定形成前，可给同一命令加 `--abort`，复核并恢复原切点。收到 `CROSS_DATABASE_ROUTE_ABORTED` 后，使用原配置恢复。

决策文件缺失或变更、数据库身份无法复核、候选数据变化时，任务保持待恢复。保留两端数据库和原决策目录，确认原操作已完成后再允许写入。回退决策目录到旧备份或绕过协调器单独结束预备事务会破坏恢复证据。

MySQL 8.4.13 与两套 PostgreSQL 17.12 实测保留原 GTID 与快照，候选库重启后接续停机积压。普通日志回收可清除用于跨库写入复核的标准化内容。预检若显示投影回执不可复核，需先安排新的可验证切点。 [真实 Worker 夹具](../../tests/postgres-cross-database-route-mysql-native.py)

### 按行同步到 PostgreSQL 的分表、分 Schema 和分库

MySQL 源同步到 PostgreSQL 17 或更高版本时，在表级路由里展开 **按行分片**。选择源表主键中的一个非空有符号整数列，分片数可选 2–32。使用新的目标表，选择全量和增量或仅全量，并沿用默认业务唯一索引策略。连接预检会列出物理路由。

在同一个目标数据库中使用 PostgreSQL 原生哈希分区时，留空 **分库余数**。下面的逻辑表为 `curated.orders`，两个物理分区分别是 `curated.orders_p0` 和 `archive.orders_p1`。省略 `shardSchemas` 时，所有物理分区都在父表所在的 Schema 中。

```yaml
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: curated
    targetTable: orders
    shardKey: id
    shardCount: 2
    shardSchemas: [curated, archive]
```

更新分片键时，旧行和新行可在同一个目标事务内跨 Schema 移动。任何一个分区写入失败，整个事务都回滚，目标回执保留在原位点。Rivomesh 会记录父表和分区的身份，布局变化时暂停投递。 [PostgreSQL 原生分区](https://www.postgresql.org/docs/17/ddl-partitioning.html)

分库时，每个余数配置一个 PostgreSQL 目标数据库。各目标用不同的数据库名称，配置相同的源表、`shardKey` 和 `shardCount`。例如两个目标分别填写 `shardBucket: 0` 和 `shardBucket: 1`，省略 `shardSchemas`。Rivomesh 用有符号整数键除以分片数得到的非负余数路由，每个余数必须恰好配置一次。分为两库时，`-3` 和 `3` 都属于余数 1。

每个目标库独立提交并记录回执。改键跨库时，短时间内可能两库都有该行，也可能两库都查不到该行。若目标暂停，修复目标错误后恢复该订阅，Worker 会从该库原回执重试。全量进度按每个订阅读过的源行统计，各库只写自己的分片。

已运行任务可按前文的维护流程调整同库分区、停机交换两个独立实例的已有分片，或在原实例上把分库余数从 2 扩到 4。在分库路由中，一个数据库目录只能分配一个余数，使用不同 Schema 仍属于同一目录。其他分库余数、接管已有分片表、受审 DDL 和分库手工修复需要单独的迁移流程。


## 日志部署选择

Ratis 控制集群保存节点、任务配置、归属和命令。任务的快照和增量事件写入独立的同步日志。单机和多节点控制集群都可以选择默认的内嵌 H2，从原执行节点的持久卷续传。需要原卷丢失后从副本恢复时，可为已配置独立 Ratis 数据组的事务型任务导入 `journal.mode: LOCAL` 和 `journal.replicateLocalJournal: true`。也可按组织的运维要求选择外部数据库。 [内置日志复制档案](../sdd/003-ratis-control/plan.md)

`LOCAL` 使用内嵌 H2 2.2.224，`path` 是私有目录，相对路径以配置文件目录为基准。目录内保存敏感行数据，权限设为 0700。自动服务默认绑定回环地址，Worker 与同机 CLI 共享日志，无需外部主机名解析；它不是跨机器数据库部署。保留整个目录及卷，不要只复制运行中的 `.mv.db`。跨主机自动接管使用 `EXTERNAL` 事务数据库；不要把共享文件系统上的 H2 当作已验收的集群日志。

`JOURNAL_NAMESPACE_MIGRATION_REQUIRED` 表示该任务在同一个本地 H2 文件的其他命名空间中已有日志，或在省略外部日志命名空间时查到了属于该任务的旧日志。启动会在创建新日志前停止。显式填写原命名空间可沿保存位点恢复。计划迁移时，先停止 Worker、保留持久卷备份，再在隔离副本中核对代次、采集位点和目标确认。

`EXTERNAL` 可用 PostgreSQL、openGauss 或独立 MySQL。所有 Worker 使用相同日志实例/namespace/pipelineId 和目标配置，不同 nodeId；数据库时钟租约与 epoch 管理所有权。MySQL 日志需 InnoDB，服务重启不可丢失已确认提交。源与目标数据库的提升/隔离由外部高可用系统负责，Rivomesh 不提升数据库主库。RivoMesh 已通过 Worker 强制终止恢复、8.4 普通主从提升及 MGR 全量中途选主测试。各版本的拓扑和长稳测试范围见兼容矩阵。

新 V1 任务的本地和外部日志都默认使用 `sync_log`，目标管理命名空间默认使用 `sync_meta`。目标管理命名空间参与任务指纹。升级省略了这些字段的旧任务前，先在配置中显式保存原 `journal.namespace` 和 `targets[].metadataSchema`，并使用看得到旧日志对象的原日志账号核对。修改目标管理命名空间会触发已有日志的指纹保护，需要制定迁移计划。对 Schema 有专用约束的引擎仍须填写对应的实际命名空间。

ClickHouse、Doris 和 Hive 新建的物化数据表使用 `rm_data_`。已有任务从已保存的 Schema 记录定位物化表。恢复未完成的建表时，先核对已存在对象的归属和定义。新旧对象同时存在时停止该订阅，避免创建重复目标。 [ClickHouse](clickhouse.md) · [Doris](doris.md) · [Hive](hive.md)

### 迁移本地日志命名空间和物理对象

本地 H2 新建表、索引和约束使用 `rm_`。启动旧布局时会报告 `JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED`。迁移命令在副本中转换命名，并核对表、索引和约束的归属。只改物理对象名时，可沿用原命名空间，候选依然使用新路径。

新建任务向导和 V1 示例使用 `sync_log` 作为本地日志命名空间。本地 V1 任务文件省略 `journal.namespace` 时也采用该默认值。以前省略该字段且已写入 H2 的任务，应在原配置的维护副本中明确填入实际旧命名空间后再迁移。独立 CLI 任务可以把已存在的命名空间迁到新路径，保留源日志代次、采集位点和订阅回执。

先停止原 Worker。以原 V1 YAML 为基准制作 `candidate.yml`，只改 `journal.namespace` 和 `journal.path`。新路径必须尚未创建，父目录必须存在。若 Worker 已退出但原租约尚未过期，命令会拒绝迁移，可在租约过期后重试。使用支持硬链接的文件系统，命令会在同一父目录生成临时副本。

```sh
java -jar "$app" migrate-local-journal original.yml candidate.yml
java -jar "$app" status candidate.yml
```

命令使用 H2 的备份和 schema 改名能力，在副本中修改名称。它在发布副本前比较任务身份、采集断点、日志代次和订阅回执。输出的 `acknowledgments` 来自本地日志。切换前也核对各目标自身的持久回执。原日志仍可用于切换前回退。候选发生新投递后，以候选的当前断点为准。 [H2 BACKUP 与 ALTER SCHEMA](https://h2database.com/html/commands.html)

单机控制台发现任务使用旧命名空间或旧对象名时，会在停止后的任务详情中显示“迁移本地 H2 日志”。管理员点击“迁移并保留原文件”后，控制台使用原任务身份和当前配置的命名空间生成副本。通过位点核验后，以原文件所在目录的 `before-rename-<request-id>.mv.db` 保留旧日志，再原子切换。任务保持停止，核对目标确认位点后再启动。原版文件用于维护窗口内的冷备恢复，使用前需核对当前日志和目标回执是否已经推进。

集群托管任务、Ratis 数据组归档和外部共享日志使用各自的离线迁移流程。

### 外部 PostgreSQL 与 openGauss 日志对象改名

新建 PostgreSQL 和 openGauss 日志使用 `rm_` 前缀。配置的 schema 中存在旧日志时，启动和状态查询会报告 `JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED`。迁移沿用原数据库、schema、任务配置、日志代次与同步位点。

在单机控制台中，管理员可以迁移已停止的、独占一个外部 PostgreSQL 或 openGauss 日志 Schema 的任务。暂停所有打开该日志的 Worker 的自动重启，并备份日志和目标回执。然后在任务详情的迁移区点击“日志已备份，执行迁移”。迁移完成后任务保持停止，操作历史提供 `checkpointSha256` 和各订阅的确认位点。核对目标端的持久回执后再启动任务。共享 Schema 和集群托管任务继续使用下方的离线命令。商用分布式 GaussDB 需要在实际多协调节点档案中验证。

停止所有可打开日志的 Worker，在各执行节点暂停其自动重启，然后做备份。使用原 V1 任务配置及拥有日志对象的账号。数据库在同一事务中锁定并改名表、索引和约束，依赖视图仍引用原对象。有效租约、名称冲突或断点变化会使迁移失败。 [PostgreSQL 表锁](https://www.postgresql.org/docs/17/sql-lock.html) · [PostgreSQL 对象改名](https://www.postgresql.org/docs/17/sql-altertable.html) · [openGauss 对象改名](https://docs.opengauss.org/en/docs/latest/sql_reference/alter_table.html)

```sh
java -jar "$app" migrate-postgres-journal task.yml --confirm-offline
java -jar "$app" status task.yml
```

保留输出的 `checkpointSha256`。启动新版 Worker 前，将原确认位点与各目标自身的持久回执核对。任务仍停止且位点未发生变化时，可用迁移回执回退。回退之后使用与当前日志布局匹配的程序版本启动任务。

```sh
java -jar "$app" migrate-postgres-journal task.yml --confirm-offline --rollback "$checkpoint_sha256"
```

同一个 schema 包含多个任务时，迁移和回退都在 `--confirm-offline` 后加上 `--shared-schema`。命令在同一组表锁下检查所有任务及订阅位点，并返回受影响任务数。恢复前逐个核对目标回执。真库档案使用 PostgreSQL 17.12 和 openGauss 7.0.0-RC3。商用分布式 GaussDB、目标回执表和分析库物化对象有各自的迁移要求。

华为 GaussDB 开发版 Kernel 507.0.T1 的 B 兼容模式也通过了日志初始化和原位点重启续传。使用 GaussDB 驱动时，Rivomesh 先查目录，再在需要时创建日志 Schema。可以预建由日志账号拥有的 Schema，也可以在专用数据库授予日志账号创建 Schema 的权限。 [开发版夹具](../../tests/local-journal-migration.py)

演练分布式 GaussDB 日志迁移时，按实际引擎版本核对华为文档，在迁移前、回退后和再次迁移后分别检查 `PGXC_CLASS` 中的表身份、分布方式、分布列和节点分布。测试锁冲突及事务中首次改名后中断。在另一个协调节点验证对象可见性，核对依赖、索引定义、原采集位点和所有目标回执。日志的主键及唯一约束必须继续生效。华为对哈希分布表中不包含分布列的键有独立的索引规则。在隔离数据库演练并保留目录核对结果。 [GaussDB 分布目录](https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-1023.html) · [GaussDB 分布式 ALTER TABLE](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0509.html)

### 外部 MySQL 日志对象改名

外部 MySQL 日志的新建对象使用 `rm_` 前缀。在 MySQL 8.0.13 及以上，可离线原地改名独立 InnoDB 日志库。这个版本要求适用于日志迁移，源端版本见[兼容性矩阵](compatibility.md)。停掉日志库中的所有任务并暂停自动重启，备份日志和各目标回执。管理员要核对引用日志的视图及表级授权，迁移会拦截其账号可见的依赖视图。 [MySQL 表改名权限和锁](https://dev.mysql.com/doc/refman/8.4/en/rename-table.html) · [视图依赖可见性](https://dev.mysql.com/doc/refman/8.4/en/information-schema-view-table-usage-table.html)

```sh
java -jar "$app" migrate-mysql-journal task.yml --confirm-offline
java -jar "$app" status task.yml
```

单机控制台支持管理员迁移已停止的任务所独占的外部 MySQL 日志库。备份后在任务详情点击“日志已备份，执行迁移”。如果已提交表改名且索引仍为旧名，同一个入口会完成剩余改名。任务保持停止，核对回执后再启动。集群或共享日志仍按离线命令执行。

MySQL 在同一组锁中一次改名所有日志表，索引改名单独提交。若中断在两步之间，启动会报告 `JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED`。保持 Worker 停止并重跑原命令，核对输出的日志代次、采集位点、订阅确认和目标端回执后再开启任务。保留输出的 `checkpointSha256`，位点推进后旧回退凭证失效。

```sh
java -jar "$app" migrate-mysql-journal task.yml --confirm-offline --rollback "$checkpoint_sha256"
```

多个任务共用日志库时，迁移和回退命令均在 `--confirm-offline` 后加 `--shared-schema`。迁移受影响的任务数通过 `affectedTasks` 返回。重启前逐个核对目标回执。

### PostgreSQL 目标回执改名

新建 PostgreSQL 目标使用 `rm_sink_` 表。已有 `rm3_sink_` 回执表时，启动会提示 `POSTGRES_TARGET_MIGRATION_REQUIRED`。该命令使用原 V1 任务配置迁移 PostgreSQL 管理 schema。停止所有使用该 schema 的任务并暂停自动重启，等任务日志租约释放或到期后，备份回执和任务日志。若任务日志也使用旧布局，先完成日志迁移。

如果目标已接管写入权，先用原版本完成目标写入权回切。回执改名会拒绝仍有目标写入见证函数或写入权处于目标端的管理 Schema。

```sh
java -jar "$app" migrate-postgres-target task.yml pg --confirm-offline
```

将 `pg` 替换为目标 ID。命令在任务日志行锁和 PostgreSQL 表锁下，核对任务指纹、日志代次、目标确认和写入归属。回执、跳过、补偿、接管记录及所属索引和约束在同一事务中改名。启动前保留输出的 `checkpointSha256`。需要回退时，保持任务停止并使用原凭证。

```sh
java -jar "$app" migrate-postgres-target task.yml pg --confirm-offline --rollback "$checkpoint_sha256"
```

同一个管理 schema 持有多个订阅时，为每个额外订阅追加一个 `--peer`，并提供它的任务文件和目标 ID。同一任务有两个订阅时，可以重复使用同一个任务文件。首个目标连接的角色需要有改名共享回执、读取和锁定所有相关归属表的权限。命令验证清单覆盖全部实际回执、每个连接指向同一 PostgreSQL 数据库、每个任务日志与目标确认一致，然后在一次事务中改名。返回的 `affectedSubscriptions` 给出订阅数。 [PostgreSQL 数据库级咨询锁](https://www.postgresql.org/docs/17/view-pg-locks.html)

```sh
java -jar "$app" migrate-postgres-target orders.yml pg --confirm-offline --peer invoices.yml invoice_copy
java -jar "$app" migrate-postgres-target orders.yml pg --confirm-offline --peer invoices.yml invoice_copy --rollback "$checkpoint_sha256"
```

回退应提供相同的订阅清单。任一订阅关联的任务状态或回执变化都会使旧凭证失效。现有业务 schema 的归属记录纳入回执迁移校验。 [PostgreSQL 改名事务与锁](https://www.postgresql.org/docs/17/sql-altertable.html)

### PostgreSQL 业务 Schema 归属表改名

新版 PostgreSQL 目标将写入归属存入 `_rivomesh_owner`。业务 Schema 中存在旧版归属表时，启动会报告 `POSTGRES_OWNERSHIP_MIGRATION_REQUIRED`。停掉所有映射到该业务 Schema 的任务并等租约释放或到期，备份归属表、各目标回执及任务日志。若管理 Schema 仍使用旧回执名称，先完成回执迁移。

第三个位置参数是业务 Schema。添加 `--peer` 以提供所有其他受影响的目标和任务配置，即使它们使用不同的管理 Schema。主连接需要有锁定相关归属表与回执、执行改名的权限。命令核对每条归属记录与其订阅代次，在一个 PostgreSQL 事务中改名归属表及相关索引与约束。

```sh
java -jar "$app" migrate-postgres-ownership orders.yml pg shared_business --confirm-offline --peer invoices.yml invoice_copy
```

保留 `checkpointSha256`。回退使用相同的订阅清单并追加 `--rollback "$checkpoint_sha256"`。回退要求任务日志、目标回执和归属记录都保持原状态。回退归属表后，如还需回退同一次切换中的目标回执，再执行回执回退。迁移完成后启动任务。

### openGauss 和金仓目标回执与归属表改名

新建 openGauss、金仓 PG 模式和 GBase 8c PG 模式目标使用 `rm_sink_` 回执表和 `_rivomesh_owner` 归属表。升级已有任务时，先停止同一管理 Schema 和业务 Schema 的全部 Worker，暂停自动重启，并备份任务日志与目标回执。保留原 V1 任务配置、目标 ID 和映射。

控制台的 **检查连接与对象** 会先报告旧回执表。在回执已迁移、归属仍为旧布局时，会提示业务 Schema 还需迁移。预检读取系统目录并保留现有对象。

先迁移管理 Schema 的回执，再逐个迁移该目标原来使用的业务 Schema。把下面的 `gauss` 和 `routed_archive` 替换为配置中的目标 ID 和实际业务 Schema。如果多个订阅共享对象，按照上面的 `--peer` 规则列全涉及的订阅。

```sh
java -jar "$app" migrate-postgres-target task.yml gauss --confirm-offline
java -jar "$app" migrate-postgres-ownership task.yml gauss routed_archive --confirm-offline
```

两个命令分别返回 `checkpointSha256`。回退时保持任务停止，先回退业务归属表，再回退管理回执表。每条命令使用对应凭证和原订阅清单。活动租约、启用行级安全及对象名称冲突会阻止迁移。若尝试升级后的任务已暂停，在完成两项迁移后对该目标执行恢复，再核对原日志代次和确认位点。商用分布式 GaussDB 的目标回执迁移需单独验收。 [openGauss 表锁](https://docs.opengauss.org/en/docs/7.0.0/sql_reference/lock.html) · [openGauss 表改名](https://docs.opengauss.org/en/docs/latest/sql_reference/alter_table.html)

金仓真库验收使用 V009R001C001B0025、PG 模式和 UTF-8。使用相同的两个命令，把目标 ID 换成金仓订阅的 ID。 [金仓对象改名语法](https://help.kingbase.com.cn/v9/development/sql-plsql/sql-quick/SQL_Statements_1.html)

GBase 8c 的验收使用 V6 S1.3.0B19、PG 模式和 UTF-8。使用同样的两条命令并指定 GBase 8c 订阅。迁移使用普通写入账号，锁冲突时立即拒绝。每次回退使用对应的校验凭证。 [GBase 8c 真库验收](../sdd/004-task-operations-and-routing/acceptance.md)

### MySQL 目标回执和归属表改名

新 MySQL 目标使用 `rm_sink_` 回执表和 `_rivomesh_owner` 归属表。迁移适用于 MySQL 8.0.13 及以上版本的 InnoDB 目标。停掉相关任务并暂停自动重启，等租约释放或到期后备份任务日志、回执和归属记录，再执行改名。主连接需要有锁定及改名权限。可见依赖视图或目标重名会拒绝迁移。 [MySQL 原子 DDL](https://dev.mysql.com/doc/refman/8.4/en/atomic-ddl.html) · [MySQL 改名及权限](https://dev.mysql.com/doc/refman/8.4/en/rename-table.html)

```sh
java -jar "$app" migrate-mysql-target task.yml mysql --confirm-offline
java -jar "$app" migrate-mysql-target task.yml mysql --confirm-offline --rollback "$checkpoint_sha256"
```

共用回执库，或不同回执库共用业务归属表时，为每个额外订阅追加一个 `--peer 任务文件 目标ID`。命令核对实际记录与订阅清单、各日志位点与目标回执，以及所有目标是否在同一 MySQL 实例。回执库和各业务库的归属表通过一次改名切换。保留输出的 `checkpointSha256`，回退使用同一订阅清单。任一任务的日志或回执推进后，旧凭证失效。 [MySQL 实例级命名锁](https://dev.mysql.com/doc/refman/8.4/en/locking-functions.html)

### 迁移 SQL Server 目标回执和归属表

新 SQL Server 目标使用 `rm_sink_` 回执表和 `_rivomesh_owner` 归属表。有旧表时启动会报告 `SQLSERVER_TARGET_MIGRATION_REQUIRED`。停掉相关 Worker 并暂停自动重启，等租约释放或到期后备份目标数据库和任务日志。使用能查看对象并具有改名权限的账号，先检查动态 SQL 和外部系统对旧表名的引用。命令会拦截可见的依赖模块、外键、触发器和重名冲突。表及键在同一个 SQL Server 事务内改名。 [SQL Server 改名及权限](https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-rename-transact-sql?view=sql-server-ver17)

```sh
java -jar "$app" migrate-sqlserver-target task.yml sql --confirm-offline
java -jar "$app" migrate-sqlserver-target orders.yml sql --confirm-offline --peer invoices.yml sql
java -jar "$app" migrate-sqlserver-target orders.yml sql --confirm-offline --peer invoices.yml sql --rollback "$checkpoint_sha256"
```

共用管理 Schema 或归属表时，每个额外订阅都要添加一组 `--peer 任务文件 目标ID`。各连接必须指向同一个 SQL Server 数据库。命令核对任务日志、目标数据、订阅清单、代次和确认位点。保留返回的 `checkpointSha256`，回退使用同一订阅清单，要求所有任务仍暂停且各位点未推进。 [SQL Server 数据库级应用锁](https://learn.microsoft.com/en-us/sql/t-sql/functions/applock-test-transact-sql?view=sql-server-ver17)

### 迁移 Oracle 目标回执和归属表

新 Oracle 目标使用 `rm_sink_` 回执表和 `_rivomesh_owner` 归属表。检查和 Worker 启动发现旧表名时，会报告 `ORACLE_TARGET_MIGRATION_REQUIRED`。停止相关 Worker 并暂停自动重启，等租约释放或到期后备份目标库和任务日志。使用原任务配置。目标账号需要读取、锁定和修改相关表的权限，并能查询 `SYS.DBA_OBJECTS`、`SYS.DBA_DEPENDENCIES` 和 `SYS.DBA_SYNONYMS` 以检查重名和依赖。迁移期间暂停修改目标控制表，并检查外部系统和动态 SQL 中对旧表名的引用。 [Oracle 修改表](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/ALTER-TABLE.html) · [Oracle 锁表](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/LOCK-TABLE.html)

```sh
java -cp "$app:$oracle_driver" io.github.rivomesh.Main migrate-oracle-target task.yml ora --confirm-offline
java -cp "$app:$oracle_driver" io.github.rivomesh.Main migrate-oracle-target task.yml ora --confirm-offline --rollback "$checkpoint_sha256"
```

每个共用管理 Schema 的额外订阅添加一组 `--peer 任务文件 目标ID`。所有订阅须使用同一个主 PDB 和管理 Schema。归属表可以分布在路由到的业务 Schema 中。如果归属表还包含其他管理 Schema 的订阅，命令会拒绝迁移。Oracle 会逐条提交改名。命令中断后，保持原任务配置和 Worker 停止状态，重跑原命令。任务回执表在迁移时最后改名，在回退时最先改名。保留返回的 `checkpointSha256`，在日志或目标回执推进之前使用它回退。 [Oracle 改名行为](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/RENAME.html)

### MySQL 8.2.0 源端回归

运行 `tests/matrix.sh 8.2.0`，逐一测试 单机、GTID 主从和单主组复制。测试要求 Docker Compose，源镜像为 `mysql:8.2.0`，报告保存在 `target/mysql-matrix/8.2.0/`。源端使用 GTID、ROW binlog 和 FULL 行镜像。主从场景由夹具提升追平的副本，Rivomesh 校验所需历史并从原位置续传。

### MySQL 8.4 日志档案

MySQL 8.4 使用无标签 GTID、ROW binlog 和 FULL 行镜像。预检拒绝匿名事务模式、带标签的历史、部分 JSON 和事务压缩。采集中遇到部分 JSON 或压缩事件会在失败事务前停住。先检查所需历史日志及候选源，再决定恢复原日志还是建立新基线。

使用 `tests/mysql84-profile-run.sh` 复验日志准入和停止行为。该夹具创建带标签的测试事务并在结束时清理独立数据库容器。

[MySQL GTID format](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-concepts.html) · [Binary log options](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html)

### MySQL 8.4 主库故障后自动续传

设置 `source.topology: ASYNC`，在 `source.nodes` 中配置同一 GTID 复制拓扑的主库与备库。由数据库高可用服务隔离故障主库，提升已追平的备库。Rivomesh 核验新主可用的 GTID 历史并从持久断点恢复连接。备库仍为只读或复制出现 I/O 错误时，排查数据库拓扑并保留原日志和目标断点。

Java 21 实库档案使用 MySQL 8.4.13 异步 GTID 主备、外部 PostgreSQL 日志、两个管理入口和 PostgreSQL、MySQL 目标。强杀原主后，两入口显示采集中断，两个目标断点保持原值。外部流程完成提升后，Rivomesh 把新主的 GTID 自动投递到两个目标，并复用配置修订、日志代次和快照 ID。复现命令为 `python3 tests/global-control-pipeline.py --separate-execution --mysql-async-failover --source-expected-version 8.4.13 --artifact <发布包> --output target/mysql-async-proof`。[验收归档](../verification/README.md)

另一组 Temurin 21 实测使用同一发行包，以 PostgreSQL 17.12 为目标和日志库，分别运行 MySQL 5.7.44、8.0.46、8.2.0 和 8.4.13。用例终止原 Worker、制造真实复制 SQL 线程 1032 错误并拒绝不健康副本，再恢复复制并关停原主。外部提升后，核对原快照 ID 和新写入目标的行。清除尚未采集的 binlog 区间时，采集停在原日志断点。构建发行 JAR 和测试类后，用 `RIVOMESH_TEST_PREBUILT=1 SYNC_PIPELINE_HA_POSTGRES_ONLY=1 SYNC_MYSQL_IMAGE=mysql:8.2.0 bash tests/pipeline-ha.sh` 复现。5.7 另设 `SYNC_MYSQL57=1 SYNC_MYSQL57_IMAGE=mysql:5.7`。

### MySQL 8.4 单主组复制故障恢复

设置 `source.topology: GROUP_REPLICATION`，在 `source.nodes` 中配置同一个单主组的成员。MySQL 选举可写主库。Rivomesh 核验候选节点在线、可写且保留所需的 GTID 历史。旧主重启后应保持 MySQL 超级只读，直到重新入组。组复制要求被复制的表具备主键或等效唯一键。[单主模式](https://dev.mysql.com/doc/refman/8.4/en/group-replication-single-primary-mode.html) · [组复制要求](https://dev.mysql.com/doc/refman/8.4/en/group-replication-requirements.html)

Java 21 实库测试使用 MySQL 8.4.13、外部 PostgreSQL 日志和 PostgreSQL 17.12 目标。强杀主库后，MySQL 选出不同 UUID 的主库，同一个 Worker 自动投递后续两个事务。日志代次、两个快照 ID 和目标全表数据均核对一致。旧主以只读方式启动，缺少新主的组 GTID。MySQL 拒绝写入。发布包通过原地址连接旧主，核实服务器 UUID 和两个只读标志后，源端预检返回 `SOURCE_NO_PRIMARY`。旧主作为备库追平后，Worker 继续从已选主库采集。

使用 Java 21 JDK、Docker Compose 和本地 `mysql:8.4`、`postgres:17` 镜像复现。

```bash
python3 tests/mysql-group-failover-native.py --artifact rivomesh.jar \
  --java "$JAVA_HOME/bin/java" --output target/mysql-group-failover-proof
```

另一组 Temurin 21 档案用同一发布包验收 MySQL 5.7.44、8.0.46、8.2.0 和 8.4.13。原主在快照构建中途关闭。MySQL 选出新主后，Rivomesh 重建未完成快照。两个 SQL 目标收到切主前的更新和切主后的插入、删除及更新，两路 ACK 追平共享日志。编译好发布包和测试类后运行 `RIVOMESH_TEST_PREBUILT=1 SYNC_PIPELINE_GROUP_SQL_TARGETS=1 SYNC_MYSQL_IMAGE=mysql:8.2.0 bash tests/pipeline-group-replication.sh`。MySQL 5.7 使用 `SYNC_MYSQL57=1 SYNC_MYSQL57_IMAGE=mysql:5.7`。 [分版本验收记录](../verification/baseline.json)

### MySQL 采集和投递的 TLS 验证

在 `source.sslMode` 设置 `VERIFY_IDENTITY` 供 binlog 采集使用，在 `source.jdbcOptions` 加入 `sslMode=VERIFY_IDENTITY` 供发现和快照读取使用。每个 MySQL 目标单独设置 JDBC URL 和 TLS 参数。把签发证书的 CA 根证书加入执行 JDK 信任库，Agent 和它启动的 Worker 都应能读取。源候选节点和目标 URL 使用与证书匹配的 DNS 名称。binlog 的证书验证模式由 JDK 协商协议，可连接仅启用 TLS 1.3 的 MySQL。[Connector/J TLS 参数](https://dev.mysql.com/doc/connector-j/en/connector-j-connp-props-security.html)

MySQL 8.4.13 实测 binlog 和目标 JDBC 会话使用 TLS 1.3，预检拒绝错误的源域名。强杀重启后从原 GTID 和快照续传，目标数据逐行一致。复现命令为 `python3 tests/mysql-tls-run.py --java-home <Temurin 21 目录> --artifact <发布包> --output target/mysql-tls-proof`。[验收归档](../verification/README.md)

## 使用 PostgreSQL 日志接管独立 Worker

新建独立 MySQL 同步任务时，将 `journal.mode` 设为 `EXTERNAL`，`journal.product` 设为 `POSTGRESQL`，并为 `journal.writerAssignment` 生成新的 UUID。该流程支持最多八个 PostgreSQL/MySQL 目标和 256 张源表。两个 Worker 都应能连接原日志库、目标元数据和源日志。单独生成的校验报告保存在自己的私有目录中。

```bash
java -jar rivomesh.jar init-writer original.yml
java -jar rivomesh.jar run original.yml
```

`init-writer` 为新任务登记初始写入归属。重启时，Worker 打开已登记的日志。日志或归属记录缺失时需要恢复原状态。命令拒绝给此前创建的普通日志补登记。较早的程序版本会拒绝使用新格式的日志。

等待原快照及各目标确认位点追平，停止原 Worker，或者在故障后等数据库时钟判定其租约过期。用 `status original.yml` 查询 `generation`、`epoch` 和 `writerPlacement.assignment`。新 Worker 使用同一任务及目标配置，换主机时配置新 `nodeId`，并为 `journal.writerAssignment` 生成新的 UUID。确认新 Worker 可以读取原源日志及目标原生元数据。

```bash
java -jar rivomesh.jar transfer-writer candidate.yml "$previous_assignment" "$journal_generation" "$expected_epoch"
java -jar rivomesh.jar run candidate.yml
```

转移前会检查 GTID 历史、原快照 ID 和目标事务回执。租约仍有效、快照未完成、目标落后或暂停、跳过操作尚未结案时会拒绝执行。如果命令结果丢失，原样重试可读取持久回执。转移成功后，源位点和各目标确认位点保持原值。新 Worker 以更高的租约代次续传，原配置无法重新领取或续期。每次转移都使用新的 UUID，回到原主机也一样。暂停或未完成的任务应先在当前归属 Worker 上恢复。

集群控制台的 Agent 归属有独立管理流程。这个命令适用于独立 Worker、原外部日志和事务型目标。报告文件及 Agent 归属保留在原位置。

## 错误与恢复 FAQ

- **目标 SQL 错误**：该订阅进入 PAUSED，保存错误版本。修复目标权限、结构或数据原因后，使用 `status` 返回的 `errorGeneration` 恢复原事务。默认恢复不跳过、不修改 GTID。
- **连接中断、死锁**：暂时错误自动重试；旧 owner 不能越过目标本地 fence。源故障重连校验候选主库的 GTID 完整性及所有快照依赖；缺日志或多可写节点时等待/阻断，不能回退位点。
- **日志配额耗尽**：增量积压使用上述背压/自动续传；快照或单事务无法容纳时使用错误版本和扩容计划。已有快照加无主键身份可能占用多份源数据量，还需计算标准化预留及积压窗口。已永久丢失的磁盘或已被源清理的未读 binlog 不能靠背压重建。
- **运行中 DDL**：目前安全阻断；完整历史 DDL、在线结构演进及 DDL 跳过计划仍未完成。包括其他 database 的 SQL 事件也可能阻断，以防跨库引用漏判。
- **UNIQUE(email)**：`DOWNGRADE_BUSINESS` 把次级业务 UNIQUE 建为普通索引。源约束及仅同步服务写入、事务断点/幂等保证共同维持数据来源唯一；接管业务写入前必须校验并重建约束。主键、同步身份键和内部唯一性不能降级。
- **GSI**：模型中的业务 GSI 可替换普通索引，失去全局路由和全局唯一性；身份 GSI 必须先设计分布键，不会降级。既有目标的 GSI/UNIQUE 不自动 DROP。商业分布式 GaussDB 尚未实机验收。
- **表达式/前缀/倒序/特殊方法索引**：当前要求单独转换计划并暂停该目标，不静默省略。表缺失但带未支持索引时也会先阻断，等待计划。
- **类型范围**：已覆盖常见整数/unsigned、小数、浮点、文本/二进制、YEAR、DATE/DATETIME/TIMESTAMP、JSON。RivoMesh 已增加 MySQL TIME 带符号微秒时长采集，JDBC 快照与 TIME/TIME2 行事件统一规范文本；关系目标使用 INTERVAL/MySQL TIME(6)，分析及消息目标使用时长文本，首批实际链路验收范围见[金仓](kingbase.md)和[达梦](dm.md)手册。BIT、ENUM/SET、空间/零日期、非 InnoDB 和其他对象还需扩展与测试。

```bash
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar status config/pipeline-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar resume config/pipeline-v1.yml gauss 1
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar pause config/pipeline-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar resume-pipeline config/pipeline-v1.yml 1
```

恢复命令的 `1` 分别替换为订阅或全局的当前错误版本；旧版本请求会被拒绝。永久源错误持久为 ERROR，备用节点无法绕过；pause 输出各目标隔离确认结果。RBAC、本地账号、配置编辑与审计已实现；手工补数/跳过、行级校验修复、切换回退及其 Web 操作仍在实现范围内。

### LOCAL日志连接与控制器内存

控制器对已经打开的LOCAL日志保留稳定连接，包括任务暂停或停止期间；配置替换和控制器关闭时释放。重开控制器只连接已有日志文件，查看从未启动的任务不会创建日志库。这使同机CLI、校验证书检查和修复可以使用稳定的H2自动服务端点。

H2页缓存配置为每个已打开日志4MiB，另有表/索引元数据和连接线程开销；Worker堆、共享控制库连接和账号/审计状态单独占用内存。Docker、Linux和Helm控制器默认最大堆调整为512MiB；Helm可用`controllerHeapMiB`配置。按已初始化LOCAL日志数、表数量和实测堆占用规划容量；`maxTasks`是任务数量限制。大量日志可使用外部事务日志配置。

事务证据审阅采用可选控制协议5，支持管理员保存历史证据、原始/规范化事件分页及表格镜像；启用/升级及四类部署示例见[审阅手册](failure-review.md)。默认旧档案不自动升级。手工跳过、补偿和缺口台账仍未完成。

## openGauss 源与恢复

首个原生源档案使用 openGauss 7.0.0-RC3 单可写主库、PG 兼容模式和 UTF-8。使用内置 Gauss JDBC、显式发布和持久化 `pgoutput` 逻辑槽。RivoMesh 记录系统标识、时间线、数据库、逻辑槽和已确认 LSN。重启时沿用原库和原槽位。

1. 设置 `wal_level=logical` 和 `enable_subscription=on`，并在 `pg_hba.conf` 中允许专用采集账号建立复制会话。按数据库要求重启使相关设置生效。
2. 给采集账号授予 `REPLICATION`、Schema 的 USAGE 和发布表的 SELECT。为勾选范围建立显式发布。每张表设置 `ALTER TABLE sales.orders REPLICA IDENTITY FULL`。发布包含 INSERT、UPDATE、DELETE 和 TRUNCATE，以识别并拦截未经审阅的 TRUNCATE。
3. 在「连接」中保存 openGauss 地址并启用源端。新建任务时选择对应的连接、数据库、发布以及一致的 Schema 或表范围。给该任务保留专用槽名前缀。YAML 使用 `source.type: OPENGAUSS` 以及 `source.postgresql.url`、`publication` 和 `slotPrefix`。
4. 启动前运行检查。分区表、生成列、指定历史起点、自动切主和自动重放 DDL 需要单独档案。同产品的目标和外部日志应使用不同业务库。

在「连接 → 检查源端条件」中，主库状态、PG 兼容模式、UTF8、WAL 级别和逻辑订阅开关会逐项显示。失败项给出处理角色、验证 SQL 和修改示例。数据库运维修改 `wal_level` 或 `enable_subscription` 后需安排数据库重启。已有业务库使用其他兼容模式时，DBA 需先规划迁移，连接管理员再更新连接。完成修改后点击「重新检查」。选表读取权限、发布和实际增量采集应继续在同步任务中验证。

全量通过导出的快照确定每张表的读取边界。导入快照后移除辅助槽。完整事务写入日志后才向源确认位置。原逻辑槽或所需 WAL 缺失时，保留原日志和目标回执，按原库恢复或设计新的全量基线。

通过 `python3 tests/opengauss-source-native.py --artifact /path/to/rivomesh.jar --output target/opengauss-source-native` 复验导出快照、精确数值、无主键重复行、主键变更、原存储重启及逻辑槽缺失拒绝续传。 加 `--fanout` 可复验同时写 PostgreSQL、MySQL 和 openGauss。

[openGauss 逻辑解码](https://docs.opengauss.org/en/docs/latest/database_om_guide/logical_decoding_overview.html) · [CREATE PUBLICATION](https://docs.opengauss.org/en/docs/latest/sql_reference/create_publication.html)

## 集中式 GaussDB 增量实验档案

已有集中式商用实例，且具备独立测试库时，可以通过 V1 YAML 使用 `CENTRALIZED_SQL_LSN_EXPERIMENTAL`。此档案基于华为 10.x 的 `mppdb_decoding` SQL LSN 接口，代码通过模拟 JDBC 故障恢复测试。商用集中式实库验收完成前，仅用于受控验证。分布式 GaussDB 通过「连接」检查时会单独报告登录、数据库范围和采集支持。

- 连接集中式可写节点，使用 PG 模式、UTF8、逻辑 WAL 和专用复制账号。把数据库版本输出中的 Kernel 版本填入 `source.expectedVersion`。使用 `source.type: GAUSSDB`、`source.topology: SINGLE`、`source.postgresql.url`，以及 `source.gaussdbCdc.profile: CENTRALIZED_SQL_LSN_EXPERIMENTAL`。
- 由 DBA 在已经准备好的测试库中建立任务独占的 LSN 槽，例如 `SELECT * FROM pg_create_logical_replication_slot('rm_orders', 'mppdb_decoding', 0);`。把原槽名及返回的起点填入 `source.gaussdbCdc.slot` 和 `source.gaussdbCdc.startLsn`。每个目标使用消息产品与 `syncMode: INCREMENTAL_ONLY`。重复启动使用同一日志、同一任务配置和同一逻辑槽。
- 使用 `sourceTables` 显式选择常规行存表。选中的表需要主键、`REPLICA IDENTITY FULL` 和非空列，当前档案接收小整数、整数、长整数、布尔、VARCHAR 与 TEXT。验证期间冻结源库 DDL，包含 TRUNCATE。遇到不支持的记录、缺失旧像或槽领先于持久位点时会暂停并保留日志。
- 首次检查只读取目录与槽状态。启动后先将完整事务和位点持久化，再验证数据库槽的确认结果。连接中断后先重放未确认的提交，确认丢失不会重复写入任务日志。实例标识、数据库、槽、内核构建或时间线改变时暂停，需要 DBA 核实原始日志或建立新基线。

[华为集中式逻辑复制函数](https://support.huaweicloud.com/intl/en-us/centralized-ref-v10-gaussdb/gaussdb-38-0076.html) · [GaussDB 兼容模式](https://support.huaweicloud.com/intl/en-us/centralized-devg-v10-gaussdb/gaussdb-42-0050.html)

### 集中式 B 兼容 GaussDB 到 PostgreSQL

`CENTRALIZED_B_SQL_LSN_EXPERIMENTAL` 适用于 `505.2.1.SPC0800` 集中式 B/UTF8 主库。此档案在本地验证，商用 GaussDB 原生解码和确认行为待实库验收。使用单独的任务和日志目录，避免与已有全量任务共享表归属和位点。

- 源端配置沿用上节的专用 `mppdb_decoding` LSN 槽、`sourceTables` 和原始 `startLsn`，使用新的档案名和指定内核版本。DBA 准备有主键、`REPLICA IDENTITY FULL` 的常规行存测试表，测试表需要完整行可见性。
- PostgreSQL 先建好相同主键和字段的空目标表，任务设置 `syncMode: INCREMENTAL_ONLY` 和 `businessStructurePolicy: USE_EXISTING`。创建槽之前确保所选源表为空，并将源表写入保持暂停，直到任务验证空源表和空目标表及其基线回执。随后可在测试表验证插入、更新、删除及 Worker 重启。已有数据的基线切换需要独立流程。
- 在原有整数、布尔和文本字段基础上，增加 `TINYINT`、JSON/JSONB、时间戳和可空列。更新、删除需要完整旧行。对目标执行恢复时，保留原始日志、目标回执和逻辑槽。槽确认仅在事务持久化后推进。
- 在向导选择「仅增量 · 集中式 B（实验）」，或使用下方 V1 YAML。

```yaml
source:
  type: GAUSSDB
  topology: SINGLE
  expectedVersion: 505.2.1.SPC0800
  gaussdbCdc:
    profile: CENTRALIZED_B_SQL_LSN_EXPERIMENTAL
    slot: rm_gauss_test
    startLsn: "0/12345678"
sourceTables:
  test_schema: [events]
targets:
  - id: postgres
    product: POSTGRESQL
    syncMode: INCREMENTAL_ONLY
    businessStructurePolicy: USE_EXISTING
    mappings:
      test_schema: replica_schema
```

SQL 方式读取 LSN 复制槽时，可以在新建向导或「配置和历史」调整任务级超时。YAML 使用 `source.gaussdbCdc.captureQueryTimeoutSeconds` 和 `captureSocketTimeoutSeconds`，默认分别为 15 秒和 30 秒。逻辑槽查询超时用于读取日志及确认位点。JDBC 读取超时须高于逻辑槽查询超时。已有任务停止后可预览并保存这两项，从原断点重新启动。分布式 CN 的 CSN 流式复制使用独立的复制连接。

### 集中式首次全量后继续增量

在 GaussDB 源端选择「全量和增量 · 集中式 B（实验）」，或沿用上方档案并将所有 PostgreSQL 目标设为 `SNAPSHOT_AND_INCREMENTAL`。在暂停选中表的写入后准备新任务独占的空槽。首次启动前，目标表应为空或由任务创建。Worker 在读取前后确认槽仍处于原 LSN、WAL 已刷盘且没有选中表的变更。全部快照完成并保存切点后才开始确认增量。恢复写入应等到全量任务已建立该切点。已有全量任务的接管使用独立迁移流程。

### 分布式 GaussDB 协调节点 CSN（实验）

在 GaussDB 向导选择已保存的 CN 连接，选择「仅增量」或「全量和增量」。该档案适用于 505.2.1.SPC0800、GTM-lite、逻辑 WAL 的 UTF8 分布式实例。RivoMesh 用 SQL 端口读取目录和快照，连接同一主机的复制端口读取 CN 流。连接配置多个地址时，CN 增量固定使用第一个地址。复制端口默认使用 SQL 端口加 1，可覆盖。

对于 CN 复制连接故障，「检查采集恢复」展示最新的复制探测。修复连接后，可从原断点恢复。已有全量或增量断点的任务还可选择「对齐到新 CSN，仅继续增量」。确认后会跳过原位点到新位点之间的变更，并记录缺口和受影响订阅。选择「从新全量基线重新同步」时，使用新的专用槽、新任务日志和空目标 Schema 创建恢复任务。启动后会从头读取全部所选数据，再从新快照的 CSN 接上增量。当前重建向导支持已保存连接、普通 PostgreSQL 表映射和本地日志。

由 DBA 在对应数据库的 CN 上为本任务准备独占 CSN 槽，例如 `SELECT * FROM pg_create_logical_replication_slot('rm_orders_cn','mppdb_decoding',1);`。向导列出当前库的空闲候选槽，即使 CN 的 `confirmed_csn` 为空。各主 DN 均有空闲同名槽且初始 CSN 为相同的非零十进制值时，向导自动带入该值。采集账号需要连接复制端口，并通过 CN 执行固定的只读 DN 槽位查询。请 DBA 按实例权限模型审核这项权限。

- 所选表需要主键、完整行可见性及 `REPLICA IDENTITY FULL`。用于 PostgreSQL 目标。在首次校验仅增量的空源表、空目标表和专用槽期间暂停所选表写入。全量和增量用同一 CN 的只读事务读取所有表，以导出的快照 CSN 确定增量边界。
- YAML 使用 `source.gaussdbCdc.profile: DISTRIBUTED_CN_CSN_EXPERIMENTAL`、`slot` 和 `startCsn`（带引号的十进制值）。不同的复制端口通过可选 `replicationPort` 配置。增量使用 PostgreSQL 的 `INCREMENTAL_ONLY` 和 `USE_EXISTING`，全量和增量使用 `SNAPSHOT_AND_INCREMENTAL`。
- Worker 先保存完整事务和 CSN，之后向 CN 发送确认。恢复时校验所有主 DN 槽位和 CN 连接身份。跨 CN 切换、集群扩缩容、表结构变更和其他内核版本需分别验收。

[华为分布式逻辑解码](https://support.huaweicloud.com/intl/en-us/fg-gaussdb-dist-v8/gaussdb-18-0032.html) · [华为 JDBC 流式复制示例](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v3-gaussdb/gaussdb-12-0068.html)

#### 排查 CN 解码积压

租户管理员打开运行中或失败任务的「诊断记录」，在「分布式解码进度」中刷新采样。下载诊断日志时会附上本次成功采样。若连接失败，先核对 Worker 到 CN 的 SQL 地址、网络与认证，再核对复制端口。连接失败时无法据此判断分片进度。

- 比较两次采样的 CN 发送和确认 CSN、各分片接收 CSN、排队量与连接次数。队列有积压而发送停顿时，检查其他分片进度。连接次数增加只能证明发生过连接，断开原因需在同一时间段的 CN、DN 服务日志中确认。
- 在同一 DN 上比较 confirmed_csn、restart_lsn、解码 WAL 时间和槽状态。空闲、重连、正在追赶历史日志都可能出现短时停顿。不同 DN 的 LSN 不能直接比较。分片编号和节点名没有按显示顺序配对。目标待应用为零只说明已采集的事务没有排队。
- 同一诊断面板连续刷新两次，若 CN 发送和确认 CSN 均未变化，界面会列出两次均活跃且解码 WAL 时间推进的主 DN。此提示只反映扫描进度。
- 租户页面的「检查采集恢复」先显示 CN 断点摘要。点击「核对源位置和结构差异」才连接源端核对目录。摘要不证明源端仍保留该位置。审阅 DDL 时，页面显示后台核对耗时。同一租户、账号、任务修订和故障代次共用进行中的审阅，关闭窗口不会批准变更。
- 启动前已批准的 CSN 起点和无主键风险记录可随手动结构审阅一起核对。只允许序号 0 的有效回执，并要求已完成且目标已确认的快照、相同的结构版本、完整的投递确认和原始事务证明。支持可空列新增、字符列扩宽、列默认值和注释。方案摘要绑定回执，执行时重新核对。运行期间跳过的事务仍阻断。结构审阅不会补写历史业务行。
- GaussDB 到 PostgreSQL 可人工审阅同表依次新增可空 `nvarchar2(n)` 列、添加该列注释、以该列为首键创建非唯一 B-tree 部分索引的事务。仅支持整数或十进制列与零相等的过滤条件。审阅时请核对索引名、键顺序和过滤列。目标端在同一事务中建列、写注释和建索引，核验失败则回滚。CN 两路事务 ID 不同时仍须复核下一笔事务边界，禁止自动批准。
- 同一事务还可人工审阅两张订阅表的成对约束变更。第一张表新增非空 `int2` 列并设置默认值 0 和注释，第二张表已有同名整数列。两张表都增加仅允许 0 或 1 的检查约束，第二张表更新该列注释。须先追平目标回执。新增列所在表须有单列整数主键。审阅和应用时按主键顺序每批读取 4,096 行，计算覆盖所有主键的摘要，提交前逐行核对回填值为零。约束冲突或存量值不合格时，整个目标事务回滚。重启时，仅在结构版本和摘要匹配且目标部分索引定义复核通过后复用该索引。
- 仅人工审阅支持同表依次删除一列、重命名另一列、修改表注释和新列名对应的列注释。删除列会丢失该列所有值，批准前须核对备份和目标依赖。若 CN 两路 XID 不同，此组合的人工审阅可以追加两次无确认读取。同样的复核也适用于新增一个带注释的可空 JSONB 列，或在一张或多张表新增逐列附注释的可空 varchar、int4 列。支持同一条 ALTER TABLE 包含多个 ADD COLUMN。请在“检查采集恢复”中点击“审阅 GaussDB DDL”，核对每张目标表、列名、类型、长度和 CSN 后再点击“应用已审阅 DDL”。两路各自的事务内容和 XID 必须可复现，行流必须为空，两路下一条 BEGIN 必须为同一更大的 CSN。该证据仅核对订阅区间，不证明两个 XID 等价。摘要绑定复核证据，执行前重新读取。缺失下一条 BEGIN、混入行变更或任何证据变化均停止，不能据此跳过事务。自动处理不执行此组合。两路 XID 不同时，自动处理仅允许对全部属于订阅范围外的表注释和列注释进行上述四次核验。通过后只记录原始 DDL 摘要和断点，不修改目标结构。范围不明、包含订阅表或混入其他操作时仍阻断。
- 已处理的 CN DDL 在重连时仍需核对原始事务摘要。若所有主 DN 确认位置相同，且该位置不早于任务起点、早于持久 DDL 断点，则从共同确认位置打开复制流。中间仅允许空提交，不投递、不确认。若发现行变更、其他 DDL、越过预期边界或摘要不符，保留断点并报 `GAUSSDB_DDL_BOUNDARY_CHANGED`。修复后从原断点恢复，勿重复应用已处理的 DDL。
- `GAUSSDB_DDL_SOURCE_EXCLUSION` 表示订阅保留了历史采集排除记录。即使目标已确认所有已采集事务，仍须核对排除记录、受影响对象和源目标数据。保留原断点和回执，评估新基线，禁止通过删除记录绕过校验。
- CN 采集和 DDL 复核都使用 `skip-empty-xacts=false`。正常采集时，连续空事务只有收到对应的 COMMIT 才纳入合并。从首笔空提交开始计时。少于 256 笔时最多等待 10 秒，达到 256 笔时将等待上限缩短至 1 秒。达到 1024 笔时立即触发。仅在事务外将最后一个完整提交写入任务日志。后续业务提交可一并覆盖此前的空事务。日志持久化后才向源端确认。订阅确认序号会包含这些检查点，不能据此推算业务变更行数。DDL 审阅通过后，重读摘要匹配，或所有主 DN 已确认该断点且返回了更晚的提交，才恢复空事务合并。
- 恢复已有 CN 增量任务时，若 CN 槽空闲且所有主 DN 身份、断点及日志位置校验通过，但仍有 DN 占用槽，Worker 可在持有任务锁时处理已持久化的日志。每 5 秒复查一次，单轮最多等待 15 分钟。只有全部主 DN 释放且重新核验源身份后才打开复制流。若确认位置不再推进，请核查其他客户端，切勿直接删除槽。

- 遇到 `NESTED_BEGIN`，仅当未闭合事务没有行和 DDL 帧、两个 BEGIN 的 CSN 都严格向前、且无需重放已批准的 DDL 时，每个异常区间最多从持久化断点重读一次。只有下一条 BEGIN 对应的事务也已持久化后，才允许复核后续独立的异常区间。先核验所有主 DN 的复制槽，再依次复现缓存中的空事务、未闭合事务的空提交和下一条 BEGIN。复核期间不交付或确认事务。每分钟采样主 DN 读取位置。若内容变化、连接失败、连续 10 分钟未观察到同一 DN 的读取位置创新高或总计等待 45 分钟，保留原始错误并停止。
- CN 审阅 DDL 时，每轮重读约每分钟采样一次主 DN 的 `reader_lsn`。同一 DN 超过本轮历史最高读取位置时，重新计算 180 秒等待时间。首次采样、心跳、读取位置回退和缺失的统计都不会续期。手动审阅单轮最多 15 分钟，自动审阅单轮最多 45 分钟。读取位置仅用于判断扫描活动，不能用于合并事务或确认断点。超时诊断记录本轮耗时和观察到进展的采样次数。
- 每条 CN 流按主 DN 数设置 `logical-receiver-num`，最多 20。通过 `RIVOMESH_GAUSSDB_PARALLEL_DECODE_NUM` 设置并行解码线程（2 至 20，默认 2，开发环境试用 4）。增加前先确认各 DN 的 CPU 余量。刷新诊断页可对比同一 DN 的读取速度与 WAL 距离变化。距离减少表示正在追赶，包含其他业务日志。重连或读取位置回退时不计算速度。
- 新建全量加增量任务时，使用独立新槽和新目标基线。全量后在隔离验证表提交带唯一主键的插入、更新、删除，核对目标结果，暂停再恢复后再次核对。切换前冻结业务写入并按相同主键比较源目标和软删除标记，复核所有采集排除记录。仅有待应用为零或 DN 时间前进不能证明已追平。
- 遇到 `GAUSSDB_CDC_CSN_ORDER_INVALID`，在下载文件的 `failureContexts` 中检查 `gaussCnOrder`。NESTED_BEGIN 表示上一笔事务尚未结束，REPEATED_CSN 和 REGRESSED_CSN 分别表示序号重复和回退。对照 lastCsn、currentCsn、nextCsn 和 wirePosition 检查同一条流，旧版本未记录的字段无法补推。保留槽、断点和日志，核对相同主键的源端与目标端数据。不要跳过事务。
- CN 负责按 CSN 归并。CN 到 DN 已采用 CSN 顺序，设置 `output-order=1` 不会加速归并。虚拟事务、心跳中的下一 CSN、分片最近接收 CSN 均不可代替完整事务的持久断点。保留 `auto-advance=false`。
- 在隔离环境使用同一批 WAL 对比 `parallel-decode-num` 为 2 和 4 时的表现。一次仅改变一项，比较等量事务耗时、重连次数、资源占用及恢复后事务完整性。若版本支持，可按槽查看 `gs_logical_parallel_decode_status` 的网络等待、队列满次数和大事务落盘量。

[华为 GaussDB 分布式特性指南，解码参数](https://support.huaweicloud.com/fg-gaussdb-dist-v8/fg-gaussdb-dist-v8-pdf.pdf#page=52)

### 分布式 GaussDB 直连 DN（实验）

每个任务只绑定一个主 DN。将源地址设为直连该 DN 的 JDBC 地址，配置 `source.gaussdbCdc.profile: DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL`，并填写 `nodeName`、该节点专用的 `slot` 和原始 `startLsn`。显式选择源表，目标使用各 DN 独立的消息资源与 `INCREMENTAL_ONLY`。节点名、数据库、槽、构建、时间线和本节点 LSN 都参与恢复校验。DN 之间的 LSN 无法比较。直连档案输出各 DN 的局部事务，跨 DN 的事务合并和全局排序需要独立验证。商用 DN 原生解码与故障恢复待实库验收。

[华为分布式逻辑解码](https://support.huaweicloud.com/intl/en-us/fg-gaussdb-dist-v8/gaussdb-18-0032.html) · [华为分布式逻辑复制函数](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0391.html)

## Oracle 和 openGauss 外部同步日志

在任务向导选择外部同步日志、日志产品，以及启用目标角色的已保存连接。YAML 使用 `journal.mode: EXTERNAL`、`journal.product: ORACLE` 或 `OPENGAUSS`，并指定专用 `journal.namespace`。Ratis 控制状态使用独立存储。

- **Oracle。** 预建 AL32UTF8 PDB 的专用日志账号，授予 CREATE SESSION、CREATE TABLE 及所需表空间配额。日志命名空间填写该账号的大写 Schema。连接特定 PDB 时填写服务名。TCP 地址也支持 SID 和逗号分隔的多个服务入口。TCPS 使用 JVM 信任配置校验 DNS 主机身份。同步日志已在 Oracle Free 23.26.4.0.0 实测。
- **openGauss。** 日志账号需能在独立 Schema 下创建和写入日志表。同步日志已在 openGauss 7.0.0-RC3 实测，新任务使用显式 `OPENGAUSS`。已有任务仍可读取原 `GAUSS` YAML。

恢复时同时核对原日志 Schema、源日志保留范围和目标回执。Oracle 或 openGauss 作源时，同产品的外部日志请放在另一 PDB 或数据库。预检读取连接和配置，在实际部署中执行任务验证配额、权限和恢复。

华为分布式 GaussDB 可做身份与目录检查。PostgreSQL 分布模型覆盖哈希键和回执约束。商用 CN/DN 环境仍需分别验收原生源、目标和日志。

[Oracle JDBC 地址](https://docs.oracle.com/en/database/oracle/oracle-database/26/jjdbc/data-sources-and-URLs.html) · [GaussDB 分布式逻辑解码](https://support.huaweicloud.com/eu/fg-gaussdb-dist-v8/gaussdb-18-0033.html)

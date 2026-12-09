# 验收

| 验收项 | 验收条件 | 状态 |
|---|---|---|
| AC-DW-01 | 提供版本化的连接详情和对象目录 API。单机及 Ratis 按已保存连接修订、用途和执行节点读取。校验授权、分页和跨节点响应边界。 | DONE |
| AC-DW-02 | 以 MySQL、PostgreSQL 为首批实测，输出字段类型、注释、默认值、主外键、索引、约束和视图定义。PG 投影保留原生身份及转换结论。按其他数据库产品登记和验收覆盖。 | DONE |
| AC-DW-03 | 新建、API 与 YAML 使用连接引用。验证存量改绑、轮换和原回执。登记分用途的 TLS、Oracle SID/服务名、Wallet、Pulsar listenerName 与其他参数实测范围。 | DONE |
| AC-DW-04 | 对象浏览和建任务共用连接目录。产品选择带图标和搜索，字段状态、权限错误与预检可读。覆盖窄屏、键盘、深浅色及双语。 | DONE |
| AC-DW-05 | 先验证 PostgreSQL、MySQL 的只读执行、取消、结果限制、导出及审计。扩展已登记方言，并对 DML、DDL 分别验收审批和实际事务边界。 | DONE |
| AC-DW-06 | 目标独立选择数据同步方式和业务 DDL 策略。实测保留已有表结构、缺表或不兼容时拒绝、管理回执及原位点恢复。 | DONE |
| AC-DW-07 | 用原生 Kafka 验证按分区位点持久化、延迟确认、重投递和故障接管。Kafka 到 Kafka 保留键与载荷，Kafka 到 PostgreSQL 验证原始追加、去重和原位点。 | DONE |
| AC-DW-08 | 分别验证 Pulsar、RabbitMQ 队列和 Stream、RocketMQ、Redis Streams、JetStream、ActiveMQ Classic 与 Artemis 的持久订阅、起点、确认、并行和重放范围。 | DONE |
| AC-DW-09 | 提供定时与手动采集、权限、快照差异、搜索及血缘。验证分页、连接失联和节点恢复。 | DONE |
| AC-DW-10 | 验收资产发布、订阅申请、审批、交付任务、回执和授权撤销。 | DONE |
| AC-DW-11 | 对获准元数据生成可审核草稿与诊断，接入现有预检与权限。验证敏感数据排除、模型失败及用户确认。 | DONE |
| AC-DW-12 | 从保存的源连接读取 ACL 2.0 凭据，在 RocketMQ 5.5.0 验证错误凭据拒绝、日志先于位点确认及原存储接管。 | DONE |
| AC-DW-13 | RocketMQ 源同时投递 PostgreSQL 与 Kafka，在目标离线、Broker 重启和 Worker 接管后保留原载荷和事件标识。 | DONE |
| AC-DW-14 | 验证 RocketMQ 到预建 RabbitMQ Stream 的原生发布确认、原存储恢复、稳定事件标识，以及拒绝写入同名替换 Stream。 | DONE |
| AC-DW-15 | MySQL 8.4 到预建 Stream 可从当前位点开始同步。Broker 离线期间已写入日志的增量在原 Broker 和 Worker 重启后继续投递。 | DONE |
| AC-DW-16 | 验证 PostgreSQL 17/18 到预建 RabbitMQ Stream 的 pgoutput 增量、历史复制槽起点、目标离线后补发，以及原复制槽缺失时保留位点与回执。 | DONE |
| AC-DW-17 | 验证 SQL Server 2022/2025 到预建 RabbitMQ Stream 的仅增量同步、历史 LSN、目标离线后补发和 CDC 保留缺口保护。 | DONE |
| AC-DW-18 | 验证 Oracle 归档变更仅增量投递到预建 RabbitMQ Stream，保留 SCN 和 XID，Broker 离线时继续采集并在重启后补发。 | DONE |
| AC-DW-19 | 验证 TLS 专用 Stream 源端和目标端的证书及主机名校验、原位点恢复和积压补发。 | DONE |
| AC-DW-20 | 验证三个副本的原生 Stream 在原主节点离线时自动切换，源端和目标端重启后继续使用原位点与原回执。 | DONE |
| AC-DW-21 | 验证三分区 Super Stream 的独立源位点、同一事务路由到同一目标分区、原生回执、重启补发，以及拒绝分区缺失和同名替换。 | DONE |
| AC-DW-22 | 验证保存的 EMQX 目标连接、MQTT 5 QoS 1、TLS 主机名拒绝、无匹配订阅时保留位点、Broker 与 Worker 重启后补发。 | DONE |
| AC-DW-23 | 验证保存的 EMQX 源连接、日志先于 PUBACK、稳定事件 ID 去重、单 Broker 原持久会话重启续传，以及会话丢失时拒绝静默重建。 | DONE |
| AC-DW-24 | 用 IBM 官方开发 Broker 和 JMS 客户端验证 MQI、错误凭据、持久提交、回滚重投、原数据卷重启和 TLS 对端身份。 | DONE |
| AC-DW-25 | 核对 ApsaraMQ、华为云 DMS、腾讯云 TDMQ 和 Apusic ADMQ 的各子服务认证、发布回执、消费位点和原存储恢复。 | PARTIAL |
| AC-DW-26 | 基于原厂客户端验收 TongLINK/Q、BES MQ、InforSuite MQ、IBM MQ 和 Primeton MQ 的独立收发连接、端到端同步与原位点恢复。 | PARTIAL |
| AC-DW-27 | 验证保存的 IBM MQ 双向连接、原生持久收发、落日志后确认、原数据卷重启补发和同名队列替换保护。 | DONE |

## 原生验收记录

- DW-01 通过。验证 MySQL 8.4.13、PostgreSQL 17.12 的连接目录和关系详情、分页作用域、拒绝无权用途与过期修订，以及三节点 Ratis 上由节点 C 接受请求并由节点 B 执行。候选 JAR SHA-256 为 `a2d37830d75d182e512fe8652cd7fc547ef2b6e0c4b1af7541fc127d4f7508f2`。[PostgreSQL 实测](../../../tests/connection-workspace-native.py) · [MySQL 实测](../../../tests/connection-catalog-mysql-native.py) · [Ratis 实测](../../../tests/ratis-connection-binding-native.py)
- DW-02 已实测 MySQL 和 PostgreSQL 的表、列、主外键、索引、视图和 PostgreSQL 类型投影。后续产品按下文的版本和授权档案报告。
- DW-06 通过。MySQL 8.4.13 分别同步到 PostgreSQL 17.12 和独立 MySQL 8.4.13，验证缺表和类型不兼容拒绝、业务表与原有索引保留，以及使用 H2 日志与目标回执从原 GTID 位点恢复。业务 DDL 策略复用写入前的内部结构检查，可独立于对外对象目录的其他产品适配验收。候选 JAR SHA-256 为 `11b9d90877d462ed78bee93ef3c08934c1d060f6eed838c7beeb4ede1b6ae6ca`。[已有结构与恢复实测](../../../tests/local-state-restore-native.py)
- DW-07 通过。Kafka 3.9.2 双分区与 PostgreSQL 17.12 实测。覆盖入日志后才推进原生消费位点、回调失败重投递、最早/最新切点、位点已过保留期与同名 Topic 替换拒绝、原始键和载荷的 Kafka 转发、PostgreSQL 原始追加，以及目标中断、Broker 重启和原 Worker 被强制终止后由新 Worker 继续读取原日志。已验证使用 SASL_SSL 的已保存 Kafka 源目录和错误凭据拒绝。候选 JAR SHA-256 为 `4b487de177dadbc506d577e1734c744e25ea1e460d779e43bad5edf46a0663a5`。[Kafka 原生验收](../../../tests/kafka-ingress-run.py)
- DW-09 通过。对 PostgreSQL 17.12 和 MySQL 8.4.13 验证手动采集、分页、差异、权限、声明式表级血缘与控制节点重启后的历史快照。三节点 Ratis 实测指定执行节点停机时保留可查询快照，恢复后每分钟采集自动继续。采集任务和快照保存在所属控制节点的持久卷。血缘依据该节点上有权访问的当前任务配置。验收使用 DW-01 已验证的目录档案，可以独立于后续目录产品扩展。候选 SHA-256 为 `c8455213e19c86327f259fe2a3239bf07474cf7c55ed6f497a34e59e09d3faa0`。[PostgreSQL 与 Chrome](../../../tests/connection-workspace-native.py) · [MySQL](../../../tests/connection-catalog-mysql-native.py) · [Ratis](../../../tests/ratis-connection-binding-native.py)
- DW-02 补充原生验收。Oracle Free 23.26.4.0.0 使用服务名和 SID 验证库作用域、注释、默认值、虚拟列、键索引与视图定义。SQL Server 2025 17.0.5065.9 验证扩展属性、列宽、计算列、默认值、主外键、检查约束、索引、视图及无权表拒绝。[Oracle 验收](../../../tests/oracle/OracleExplorerNative.java) · [SQL Server 验收](../../../tests/sqlserver-permission-review-native.py)
- DW-05 在 PostgreSQL 17.12、MySQL 8.4.13 已验证独立只读账号、TLS、执行与取消、脱敏和审计。控制台可导出限额内的结果。其他方言与审批式写入继续单独验收。[PostgreSQL 验收](../../../tests/connection-workspace-native.py) · [MySQL 验收](../../../tests/connection-query-mysql-native.py)
- DW-11 通过。本机模型接口模拟器与真实控制台 API 验证了显式同意、固定连接修订、预检码白名单、格式拒绝、响应期间撤权、以及请求后任务列表无变化。控制台在用户确认后回填同步模式和建表策略。配置默认关闭。候选 SHA-256 为 `ab406ad69c5b6fa5cd13214458c9f2c9119e199ae6d273a96cd7724714cdd4ea`。验收复用连接目录与已有预检能力。线上模型按部署现场配置验证。
- 2026-12-09 移除了 OpenAI 兼容 API 和控制台入口。已有部署的 `workspaceAdvice` 配置块会被忽略，以兼容升级。[停用验收](../../../tests/h2-product-native.py)
- DW-10 通过单节点验收。使用已采集的 PostgreSQL 17.12 表发布资产、由有权用户申请订阅、管理员审批并绑定精确修订的单表任务。真实的新行写入独立 PostgreSQL 目标数据库，可读取目标原生全量回执。撤销以后拒绝新回执，重启保持撤销状态和已交付行。增量回执、共享目录与跨节点交换需分别验证。候选 SHA-256 为 `5ff362d080cbe8732b0190d02806e7afdf624802d18b49da6dba60c083134dba`。[原生交换验收](../../../tests/connection-workspace-native.py)
- DW-08 已验收 Redis Streams 7.4.2 与 Pulsar 4.0.14 追加到 PostgreSQL 17.12，覆盖日志先于原生确认、重投递、原服务数据卷重启和新 Worker 接管。Redis 使用专用消费组及待确认列表重放。Pulsar 使用非分区持久主题、独占订阅和逐条确认。[Redis](../../../tests/redis-ingress-run.py) · [Pulsar](../../../tests/pulsar-ingress-run.py)
- DW-08 已验收 NATS 2.11.8 同时写入 PostgreSQL 17.12 和 Kafka 3.9.2。两个目标离线期间可继续入日志并确认。恢复原 Broker 和目标数据后，新 Worker 从原日志继续，Kafka V1 事件保留消息字节、消息头和稳定事件 ID。候选 SHA-256 为 `3b127b995bb56577b14b140a79e2c1d20bcbe2074046e428f04936d82b749d77`。[原生转发测试](../../../tests/nats-ingress-run.py)
- DW-08 补齐 RabbitMQ 4.1.4 Quorum 队列、RabbitMQ 4.3.8 原生 Stream、RocketMQ 5.5.0 单队列 Pull、ActiveMQ Classic 5.19.12 OpenWire 与 Artemis 2.57.0 CORE。各档案均落到 PostgreSQL 17.12，验证日志先于确认、原存储重启与执行接管。队列档案使用任务专用的持久队列，按原生协议处理重投。Classic 与 Artemis 的保存连接和原生恢复各通过五项，候选 SHA-256 为 `c8a399889707d4114a19f03da0ee66fdb31d6037c377a78d7c6b34c3e149b22b`。本机首批档案可独立结项，连接认证的其他档案仍由 DW-03 追踪。共享、分区及跨故障域按产品单独验收。[队列](../../../tests/rabbit-queue-ingress-run.py) · [Stream](../../../tests/rabbit-stream-source-native.py) · [RocketMQ](../../../tests/rocketmq-ingress-run.py) · [Classic](../../../tests/classic-ingress-native.py) · [Artemis](../../../tests/artemis-ingress-native.py) · [档案边界](message-source-contract.md)
- DW-04 通过。固定 Chrome 候选验证登录续存、保存并选择源和目标连接、快捷浏览、源产品图标和键盘搜索、320/390 像素布局、深浅色及中英文状态。保存绑定后可下载不含地址和密码的连接引用 YAML。此界面复用已验收目录，其他连接专有参数可独立扩展。候选 SHA-256 为 `5d003537e4d6ac8b312ddc0fca1cd4e4727f4c01d9cf5eb1e0a9fa138dc46d79`。[浏览器验收](../../../tests/ui/browser-smoke.mjs)
- DW-05 通过首批 SQL 档案验收。MySQL 8.4.13 和 PostgreSQL 17.12 的只读查询、取消、审计、限额和结果导出通过。PostgreSQL 17.12 的批准式单行 INSERT、带旧值的 UPDATE 和新增一个可空列分别用独立数据库账号验证，包含审批跨重启、并发只提交一次、账号或结构漂移阻断，以及真实事务提交和回滚。写入无任意 SQL 入口。其他方言与变更类型按兼容档案扩展。候选 SHA-256 为 `54422b6eaeb5d57c46c8e160e594b6ae4ae2c37680d9f97755a2c64cbb0855ee`。[原生写入验收](../../../tests/workspace-write-postgres-native.py)
- DW-02 另通过 openGauss 7.0.0-RC3 A 模式、OceanBase CE 4.3.5.6 MySQL 用户租户、ClickHouse 25.8.33.6、Doris 4.1.3 和 Hive 4.0.1 的首批档案。ClickHouse 保留排序键与跳数索引，Doris 显示原生键模型，Hive 限定已保存库并按照 HiveServer2 授权探查分区与视图。各自限制见部署文档。[ClickHouse 验收](../../../tests/connection-catalog-clickhouse-native.py) · [对象目录档案](../../zh-CN/console-and-deployment.md)
- DW-02 补验 MySQL 5.7.44、8.0.46 和 8.2.0 同一 V1 目录的原生列类型、列注释、生成列、索引、外键、视图与权限。MySQL 5.7 的原生整数类型含显示宽度，PostgreSQL 投影保持 `numeric(20,0)`。[多版本测试](../../../tests/connection-catalog-mysql-native.py)
- DW-02 已补验 KingbaseES V009R001C001B0025、GBase 8c V6 S1.3.0B19、DM8、GBase 8a 9.5.3.28.12 和 GBase 8s V8.8。测试按产品覆盖范围确认对象权限、原生类型及投影。8a 显示 `GLOBAL HASH` 索引，视图定义需要 `SHOW VIEW`。8s 按对象所有者浏览并按权限列出默认值、约束、索引和视图。[GBase 实测](../../../tests/connection-catalog-gbase-native.py) · [对象目录档案](../../zh-CN/console-and-deployment.md)
- DW-02 完成。分布式 GaussDB 保存连接支持只读结构浏览及两种目录格式。使用 PostgreSQL 17.12 复现华为文档目录，验证多列分布键顺序、复制放置、普通索引、GSI、分区索引和 PostgreSQL 投影。也验证列级授权隐去无权详情、撤销目录读取权限后仍保留通用结构、跨库拒绝、数据节点身份拒绝及行预览禁用。候选 SHA-256 为 `46a78f230dcc9a6f4f243b88b68764cddf04f7e29fe85d658db31f19eb4eb41f`。本事项按文档模型范围验收，商用 CN/DN 权限、实际 GSI 状态和目标写入保留在上线计划。[可复验夹具，使用 `--verify-saved-catalog`](../../../tests/gauss/distributed-catalog-model.py) · [分布式连接目录](../../zh-CN/console-and-deployment.md#分布式-gaussdb-连接目录)
- DW-03 已实测 MySQL 8.4.13 源端强制加密时使用已保存的 `sslMode=REQUIRED` 连接做 binlog 采集，PostgreSQL 17.12 目标的原 GTID 恢复通过。候选 SHA-256 为 `b7baef79a06b5426853dd764b3a096340e1ea49bf75ebed1870310a0226a9538`。已保存连接的凭据和连接修订通过引用传入管理 API，执行节点需核对 JVM 信任库。现有 Worker 的私有执行配置仍可能包含解析后的凭据。[强制 TLS 实测](../../../tests/local-state-restore-native.py)
- DW-03 使用已保存连接的三个成员地址通过 MySQL 8.4.13 单主 Group Replication 验收。停止原主库后，`mysql-2` 自动当选，PostgreSQL 17.12 及独立 MySQL 8.4.13 目标从原 GTID 恢复，均收到切换后事务。候选 SHA-256 为 `3b127b995bb56577b14b140a79e2c1d20bcbe2074046e428f04936d82b749d77`。[组复制实测](../../../tests/pipeline-group-replication.sh)
- DW-03 原生验证了 PostgreSQL 17.12 的 `sslmode=verify-full` 和 `channelBinding=require`。三节点 Ratis 实测将已有任务改绑、独立轮换源角色、拒绝错误 CA 和主机名。目标角色和原快照、槽、LSN、代际均可继续使用，离线事务恢复后只落一次。候选 SHA-256 为 `c7298395ce8ec2f1a95fca23e359e367731276e7b3559a341adcc5bf31f5b5a1`。[TLS 与改绑实测](../../../tests/ratis-connection-binding-native.py)
- DW-03 在 Oracle Free `23.26.4.0.0` 和外置 JDBC `19.33.0.0` 验证保存的目标角色通过 TCPS 和 Wallet 做严格身份校验、登录及原生目录。连接可使用短 TCPS 服务名地址，错误主机与不受信任证书稳定拒绝。Oracle CDC 使用独立的 CDB/PDB 档案，放在后续版本与认证矩阵里验收。Pulsar 4.0.14 使用真实的已保存 `listenerName` 连接读写入 PostgreSQL 档案的原生链路。[Oracle 连接档案](../../zh-CN/console-and-deployment.md) · [Pulsar 实测](../../../tests/pulsar-ingress-run.py)

## 开发容器回归

只读 SQL 工作区的 TLS 信任设置改为可选。实际 PostgreSQL 17.12 与 MySQL 8.4.13 分别通过 TLS 关闭和严格校验；SQL Server 2025 分别通过默认服务端配置与强制 TLS。原查询权限、审计、行数、超时及字段遮盖检查通过。最终候选 `abfb6257fc4713de79d118f321c16fd5a51b2e840c15a00073430c739f7981d3` 的 Chrome 测试验证无信任文件的控制台可以打开查询工作区。[PostgreSQL](../../../tests/connection-workspace-native.py) · [MySQL](../../../tests/connection-query-mysql-native.py) · [SQL Server](../../../tests/connection-query-sqlserver-native.py)

分布式 GaussDB 目录候选 `46a78f230dcc9a6f4f243b88b68764cddf04f7e29fe85d658db31f19eb4eb41f` 通过 38 项 Java 用例、307 项界面用例和 20 项 Chrome 实测。真实产品 API 返回文档模型验收标记，对目标角色开放两种目录格式，行预览和任务写入仍受限。更新开发容器后对比了原有两条任务的绑定和断点。

集成候选 SHA-256 `52dbf445df8ebe2266813ad38ee35311e1a4d35c0b0510f212c4defb6e05739c` 通过构件检查、107 项 Java 用例和 306 项界面用例。另有 7 项需专用环境的 Java 用例在本次 Maven 运行中跳过。Chrome 对该构件通过 19 项实际操作，含 RocketMQ 已保存连接和仅增量任务。Docker 更新后原有两条任务的绑定和检查点均通过对比。GBase 8a、GBase 8s 与 DM 的外置驱动通过本地只读挂载加载。[浏览器验收](../../../tests/ui/browser-smoke.mjs) · [开发容器复验](../../../deploy/development/refresh.sh)

- DW-12 · RocketMQ 5.5.0 → PostgreSQL 17.12 的原生夹具验证了 ACL 2.0 登录、错误凭据拒绝、引用导出遮蔽、任务日志保护和 Worker 接管。 [Fixture](../../../tests/rocketmq-ingress-run.py)
- DW-13 · 带 ACL 2.0 的 RocketMQ 5.5.0 经原同步日志恢复后，同时续写 Kafka 3.9.2 和 PostgreSQL 17.12。Kafka 已提交事件保留原始字节、属性、队列位点和事件 ID。 [Fixture](../../../tests/rocketmq-ingress-run.py)
- DW-14 · RocketMQ 5.5.0 和 RabbitMQ 4.3.8 原生 Stream 实测通过。目标离线、Broker 重启和 Worker 接管后从原同步日志重投，保留原始载荷与事件 ID。原 Stream 被同名替换后，恢复检查阻断写入，回执保持在上一条已确认事件。 [Fixture](../../../tests/rocketmq-ingress-run.py)

- DW-15 · 原生测试使用 MySQL 8.4.13 和 RabbitMQ 4.3.8，验证保存连接、目标登录、增量起点、事务提交和积压补发。 [Fixture](../../../tests/rabbit-stream-target-native.py)
- DW-16 · PostgreSQL 17.12 与 18.7 从当前位点通过实测，17.12 另验证预建复制槽和历史 LSN。RabbitMQ 4.3.8 离线期间继续捕获并确认已写入同步日志的 WAL。原 Broker 与 Worker 重启后补发积压，保留事件 ID。删除隔离测试的原复制槽后，任务拒绝续传，保留源 LSN 和投递回执。 [Fixture](../../../tests/rabbit-stream-target-native.py)
- DW-17 · SQL Server 2022（16.0.4325.4）从当前 CDC 位点通过验收，SQL Server 2025（17.0.5065.9）从保留的提交 LSN 与原数据库 GUID 通过验收。RabbitMQ 4.3.8 离线时，新增后的更新和删除进入同步日志。原 Broker 和 Worker 重启后补发，保持事件 ID。清理测试实例中的所需 CDC 历史后，任务以 SQLSERVER_CDC_RETENTION_GAP 停止，保留原位点和回执。SQL Server 使用 ARM64 宿主机上的 linux/amd64 Docker 容器。 [Fixture](../../../tests/rabbit-stream-target-native.py)
- DW-18 · Oracle 26ai Free 23.26.4.0.0 单 PDB 与 RabbitMQ 4.3.8 通过实测。Stream 收到带原 SCN 和 XID 的提交事务。RabbitMQ 离线期间，Oracle 继续写入同步日志，PostgreSQL 17.12 同级目标继续写入。原 Broker、Controller 和 Worker 重启后，Stream 补发归档新增和删除，保留已发布事件 ID。Stream 的仅增量模式未发布快照。 [Fixture](../../../tests/oracle-source-probe.py)
- DW-19 · RabbitMQ 4.3.8 关闭明文 Stream 监听后，源端向 PostgreSQL 写入并在重启后使用原具名位点续传，仍拒绝同名替换流。目标端验证私有 CA、拒绝未知 CA 和错误主机名，以及 Worker 与 Broker 重启后补发 MySQL 8.4.13 增量。 [Source](../../../tests/rabbit-stream-source-native.py) · [Destination](../../../tests/rabbit-stream-target-native.py)
- DW-20 · 本机 Docker RabbitMQ 4.3.8 三节点均保留独立 Broker 数据卷。停原主节点后，实测原生 Stream 源继续写 PostgreSQL，MySQL 源继续向原生 Stream 发布。在原主节点仍离线时分别重启控制器和 Worker，原位点和事件 ID 保持一致。 [Source](../../../tests/rabbit-stream-source-native.py) · [Destination](../../../tests/rabbit-stream-target-native.py)

- DW-21 · 本机 Docker 的 RabbitMQ 4.3.8 验证 Super Stream 三分区。源端分别保存并恢复原生 offset，落库 PostgreSQL 17.12。目标端 MySQL 8.4.13 CDC 按事务 ID 路由，BEGIN、ROW、COMMIT 同分区，结构事件广播到各分区。Broker、Controller 和 Worker 重启后按分区续传，源目标分别在原主节点保持离线时完成接管。缺失分区或同名替换会按档案停住，保留原位点或发布回执。分区缺失另在三 Broker 档案验收，同名替换在单 Broker 档案验收。两条链路也分别在仅启用 TLS 的单 Broker 上通过。 [源端](../../../tests/rabbit-stream-source-native.py) · [目标端](../../../tests/rabbit-stream-target-native.py)

- DW-21 · Docker 跨主机模拟使用三个 RabbitMQ 4.3.8 Broker 容器，各挂独立命名卷。确认原主节点进程和卷保留而其他容器无法访问，观察多数派选主和 Worker 重启续传。原节点重入后突然停止当前主节点，两条链路仍可继续。RabbitMQ 到 PostgreSQL 17.12 核对三分区共 6 行和各自的原生 offset。MySQL 8.4.13 到 RabbitMQ 核对 22 个已提交事务、之前的稳定事件及新增发布回执。 [源端](../../../tests/rabbit-stream-source-native.py) · [目标端](../../../tests/rabbit-stream-target-native.py) · [复现步骤](../../zh-CN/messaging.md#在-docker-中模拟跨主机故障)

- DW-08、DW-21 消息产品复验 · RabbitMQ Quorum、Kafka、Redis Streams、Pulsar、NATS JetStream、RocketMQ、Artemis 和 ActiveMQ Classic 的已保存连接及原生源端接管档案全部通过。RabbitMQ AMQP 目标通过三 Broker 节点间双向 TLS、独立回执流、故障保留和恢复补发。Redis 目标通过 TLS、ACL、DB 编号及冷 AOF 恢复。Pulsar 通过私有 CA、JWT、错误主机名拒绝和原 Topic 回执恢复。能力页按实测档案显示 18 个已验证消息角色。Primeton 的 JMS 协议探针在 ActiveMQ Classic 5.19.12 对照环境通过，原厂 SDK 与 Broker 验收待补。EMQX 5.8.8 原生 MQTT 5 已通过密码与错误凭据、QoS 1、离线会话、重投和手动确认，RivoMesh 端到端适配单独验收。 [RabbitMQ 目标](../../../tests/rabbit-quorum-run.py) · [Redis TLS](../../../tests/redis-tls-run.py) · [Pulsar TLS](../../../tests/pulsar-tls-run.py) · [JMS 探针](../../../tests/jms/VendorQueueAcceptance.java) · [EMQX 探针](../../../tests/emqx-mqtt-qualification.py)

- DW-22 · EMQX 5.8.8 与 MySQL 8.4.13 通过 MQTT 和 MQTTS 两轮实测。通过保存连接创建任务，校验错误凭据和 TLS 主机名。无匹配订阅时保留位点，恢复订阅后继续，重启 Broker 和 Worker 后确认原日志中待投递的更新和删除。订阅端核对 QoS 1、JSON 消息信封及稳定事件 ID。 [实测夹具](../../../tests/emqx-target-native.py)

- DW-23 · EMQX 5.8.8 单 Broker 到 PostgreSQL 17.12 在 MQTT 和 MQTTS 下通过已保存连接、错误凭据、TLS 主机名、目标离线后的日志先于 PUBACK、原会话重启、重复 ID 和冲突 ID、丢失会话保留位点。 [原生验收](../../../tests/emqx-source-native.py)
- DW-24 · IBM MQ 9.4.5.1 开发镜像（Docker linux/amd64）与原厂 JMS 客户端通过错误凭据、持久提交、收发回滚、同一个数据卷重启、原消息 ID 重投和 TLS 对端 DN 拒绝。该实测使用开发应用账号。 [原厂探针](../../../tests/ibm-mq-jms-native.py)
- DW-25 · 公共探针通过 Apache Kafka 3.9.2 的双角色 SASL_SSL、持久发布确认、Broker 重启、Topic ID 和消费组位点。各厂商部署待实测。 [Docker 验收](../../../tests/kafka-ingress-run.py)
- DW-26 · 已补齐可跨原 Broker 重启的 JMS 合同测试及 IBM MQI 参数。原厂环境和 RivoMesh 各产品端到端接入覆盖见连接器路线图。 [连接器路线图](../../zh-CN/connector-roadmap.md#连接参数与恢复验收)
- DW-26 补验 · Apache ActiveMQ Classic 5.19.12 上验证 JMS 探针通过 JNDI 查找工厂，使用不同账号收发，拒绝错误凭据，原 Broker 重启后仍按同一 JMSMessageID 回滚重投和提交确认。 [JMS 探针](../../../tests/jms/VendorQueueAcceptance.java)
- DW-23 补验 · EMQX 5.8.8 明文和 MQTTS 均通过 Worker 在线时 Broker 重启自动续传。TLS 握手期间连接被中断时重试，证书和主机身份验证失败时保留位点。 [原生测试](../../../tests/emqx-source-native.py)
- DW-25 补验 · 本机 Apache Pulsar 4.0.14 验证持久发布、未确认重投、Broker 重启、相同 MessageId、ACK 回执和重连后消费位点。腾讯 TDMQ 自定义监听器配置通过连接表单和 API 回归。厂商实例与管理接口仍待验。 [原生测试](../../../tests/pulsar-ingress-run.py)
- DW-25 补验 · RabbitMQ 4.3.8 使用独立收发账号和 AMQPS 通过被动队列检查和持久发布确认。原 Broker 重启后按同一消息 ID 重投，手动 ACK 后重连确认队列为空。错误凭据和证书主机名不匹配均被拒绝。托管实例的队列身份、管理接口和保留策略待验。 [AMQP 探针](../../../tests/rabbit/VendorRabbitAcceptance.java)
- DW-27 · IBM MQ 9.4.5.1、PostgreSQL 17.12 和 MySQL 8.4.13 验证单 Queue Manager 双向端到端链路。TCP 和 TLS 分别覆盖登录、落日志后 MQCMIT、目标离线积压、原卷重启与同名队列替换保护。TLS 额外验证错误对端 DN 拒绝。开发镜像使用应用测试账号。 [原生测试](../../../tests/ibm-mq-pipeline-native.py)
- DW-27 补验 · IBM MQ 9.4.5.1 用本机隔离 OpenLDAP 认证同一连接的独立收发账号。源账号尝试写入源队列和目标账号尝试读取目标队列均被 Broker 拒绝。双向 TLS 链路通过旧数据卷重启、积压补发和队列替换保护。预拉取 `osixia/openldap:1.5.0` 和原厂开发镜像后，以 `--tls` 运行夹具。 [原生测试](../../../tests/ibm-mq-pipeline-native.py)

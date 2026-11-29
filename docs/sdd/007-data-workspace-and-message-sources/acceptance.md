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

## 原生验收记录

- DW-01 通过。验证 MySQL 8.4.13、PostgreSQL 17.12 的连接目录和关系详情、分页作用域、拒绝无权用途与过期修订，以及三节点 Ratis 上由节点 C 接受请求并由节点 B 执行。候选 JAR SHA-256 为 `a2d37830d75d182e512fe8652cd7fc547ef2b6e0c4b1af7541fc127d4f7508f2`。[PostgreSQL 实测](../../../tests/connection-workspace-native.py) · [MySQL 实测](../../../tests/connection-catalog-mysql-native.py) · [Ratis 实测](../../../tests/ratis-connection-binding-native.py)
- DW-02 已实测 MySQL 和 PostgreSQL 的表、列、主外键、索引、视图和 PostgreSQL 类型投影。后续产品按下文的版本和授权档案报告。
- DW-06 通过。MySQL 8.4.13 分别同步到 PostgreSQL 17.12 和独立 MySQL 8.4.13，验证缺表和类型不兼容拒绝、业务表与原有索引保留，以及使用 H2 日志与目标回执从原 GTID 位点恢复。业务 DDL 策略复用写入前的内部结构检查，可独立于对外对象目录的其他产品适配验收。候选 JAR SHA-256 为 `11b9d90877d462ed78bee93ef3c08934c1d060f6eed838c7beeb4ede1b6ae6ca`。[已有结构与恢复实测](../../../tests/local-state-restore-native.py)
- DW-07 通过。Kafka 3.9.2 双分区与 PostgreSQL 17.12 实测。覆盖入日志后才推进原生消费位点、回调失败重投递、最早/最新切点、位点已过保留期与同名 Topic 替换拒绝、原始键和载荷的 Kafka 转发、PostgreSQL 原始追加，以及目标中断、Broker 重启和原 Worker 被强制终止后由新 Worker 继续读取原日志。已验证使用 SASL_SSL 的已保存 Kafka 源目录和错误凭据拒绝。候选 JAR SHA-256 为 `4b487de177dadbc506d577e1734c744e25ea1e460d779e43bad5edf46a0663a5`。[Kafka 原生验收](../../../tests/kafka-ingress-run.py)
- DW-09 通过。对 PostgreSQL 17.12 和 MySQL 8.4.13 验证手动采集、分页、差异、权限、声明式表级血缘与控制节点重启后的历史快照。三节点 Ratis 实测指定执行节点停机时保留可查询快照，恢复后每分钟采集自动继续。采集任务和快照保存在所属控制节点的持久卷。血缘依据该节点上有权访问的当前任务配置。验收使用 DW-01 已验证的目录档案，可以独立于后续目录产品扩展。候选 SHA-256 为 `c8455213e19c86327f259fe2a3239bf07474cf7c55ed6f497a34e59e09d3faa0`。[PostgreSQL 与 Chrome](../../../tests/connection-workspace-native.py) · [MySQL](../../../tests/connection-catalog-mysql-native.py) · [Ratis](../../../tests/ratis-connection-binding-native.py)
- DW-02 补充原生验收。Oracle Free 23.26.4.0.0 使用服务名和 SID 验证库作用域、注释、默认值、虚拟列、键索引与视图定义。SQL Server 2025 17.0.5065.9 验证扩展属性、列宽、计算列、默认值、主外键、检查约束、索引、视图及无权表拒绝。[Oracle 验收](../../../tests/oracle/OracleExplorerNative.java) · [SQL Server 验收](../../../tests/sqlserver-permission-review-native.py)
- DW-05 在 PostgreSQL 17.12、MySQL 8.4.13 已验证独立只读账号、TLS、执行与取消、脱敏和审计。控制台可导出限额内的结果。其他方言与审批式写入继续单独验收。[PostgreSQL 验收](../../../tests/connection-workspace-native.py) · [MySQL 验收](../../../tests/connection-query-mysql-native.py)
- DW-11 通过。本机模型接口模拟器与真实控制台 API 验证了显式同意、固定连接修订、预检码白名单、格式拒绝、响应期间撤权、以及请求后任务列表无变化。控制台在用户确认后回填同步模式和建表策略。配置默认关闭。候选 SHA-256 为 `ab406ad69c5b6fa5cd13214458c9f2c9119e199ae6d273a96cd7724714cdd4ea`。验收复用连接目录与已有预检能力。线上模型按部署现场配置验证。[API 验收](../../../tests/workspace-advice-native.py)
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

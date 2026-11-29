# 验收

RM-SDD-004 · v0.1 · [任务](tasks.md)

既有功能可复用验收证据。每项以本表条件关闭。持久化命名变更与实库重启使用隔离数据。

| ID | 验收条件 | 状态 |
| --- | --- | --- |
| AC-UX-01 | 中英文界面与当前手册统一使用任务配置 V1，移除历史向导和错误提示中的版本表述，核对示例链接与导入格式。 | DONE |
| AC-UX-02 | 新建目标回执、日志及其他持久化对象使用无版本名称。遗留开发数据显式选择重建或迁移，验证原断点续传和内部格式状态机。 | DONE |
| AC-UX-03 | 中英文矩阵以方向、实测引擎版本、兼容模式、驱动和拓扑标注所有连接器，分别关联真实、模拟及未完成的实测范围。 | DONE |
| AC-UX-04 | 中英文文档提供 JDK 21、本地启动、Linux 手动、Docker、Helm 与原生 Kubernetes 路径，能够从控制进程和执行节点定位日志、轮转、权限及常见故障。 | DONE |
| AC-UX-05 | 列表和详情显示期望状态与实际状态、执行节点、采集和目标确认位点、积压、最后进展与阻塞原因。同步事件可按任务、目标、阶段和时间筛选，标明观测时间。 | DONE |
| AC-UX-06 | 已授权用户能看到每个目标是否支持跳过及当前阻塞原因。有效执行保留暂停、围栏、证据、确认和权限检查，并连接缺口、补数据、核验和恢复。 | DONE |
| AC-UX-07 | 保留目标端管理 schema 或管理数据库。按产品名称、角色和权限展示，只向适用的目标显示。交代业务唯一索引策略及可选值、索引预检和其他隐藏默认值。 | DONE |
| AC-UX-08 | 按项目设计语言逐页验收，长弹窗固定标题、关闭和底部操作区，支持内容滚动、窄屏、键盘导航、焦点恢复和操作状态。 | DONE |
| AC-UX-09 | 有权限的用户从任务详情导出可重新导入的 V1 YAML。凭据以环境引用表达，原始密钥、内部凭据引用和运行位点不进入可移植文件。验证跨入口权限和导入往返。 | DONE |
| AC-UX-10 | 在任务入口提供编辑、归档和恢复，保留修订、归属、审计和断点。删除有明确权限和确认条件，业务对象与外部数据清理是独立操作。 | DONE |
| AC-UX-11 | 支持只全量、只增量、全量加增量。新消息目标默认只增量，新数据库与分析库默认全量加增量。验证事务边界、历史保留、重启、切源及新增目标对现有订阅的隔离。 | DONE |
| AC-UX-12 | 支持按库、schema、表查看实际列、约束及索引，区分计划结构与现状，支持分页、刷新、读取时间和执行节点权限。 | DONE |
| AC-UX-13 | 采集、持久日志与各目标按实际可观测进度表现流动、追平、暂停、重试和阻塞。区分数据库提交、Broker 确认与分析库可见进度，支持减少动态效果。 | DONE |
| AC-UX-14 | 配置并预览表名改写、跨 schema 和跨数据库映射。验证快照与增量使用相同路由、目标归属、冲突，以及受支持的 DDL 和重启。 | DONE |
| AC-UX-15 | 通过确定性分片规则路由，测试分片键变化、局部提交、可重放性、身份冲突与无主键对象的能力边界。 | DONE |
| AC-UX-16 | 文档说明多个任务的目标归属冲突，提供每分片独立命名空间的汇总示例，说明键冲突、类型和可见性限制，以及物理合表的单一写入约束。 | DONE |

## 首批证据

- AC-UX-11 OceanBase CE 4.3.5.6 的直连租户实测自动提交模式先获取多表读锁，原生锁在回执事务提交和回滚期间持续阻断其他会话写入。两个预装业务表保留原数据，另一物理范围的同行数内容差异使两张表的归属和回执一并回滚。真实 OceanBase 与 H2 使用合成 MySQL 事务，独立 Worker JVM 重开原快照与切点，确认推进到 2。 [真库夹具](../../../tests/oceanbase-target-layout-native.py)
- AC-UX-11 MySQL 8.4.13 到 Oracle 26ai Free 23.26.4.0.0 的真实链路确认直接锁表权限和全局依赖目录检查。外键、触发器、行策略和同行数差异均阻止接管，其他目标仍能推进。释放竞争锁后以原快照接入，并在 Worker 重建后续传到 2。 [Oracle 夹具](../../../tests/oracle-target-run.py)
- AC-UX-11 ClickHouse 25.8.33.6 对只读 Backup 表核对原数据和备份标识。原生回执已写、H2 确认前强制退出后，原备份和新视图保持原标识。主键移动和删除在重启后正常显示，同名换备份拒绝续传。 [实库夹具](../../../tests/clickhouse-existing-baseline-native.py)
- AC-UX-11 ClickHouse 25.8.33.6 受限操作员将一张可写 Atomic MergeTree 原表捕获到本地原生 File 备份。已审核计划能拒绝提前替换的同名表，也能拒绝备份提交期间实际捕获的同名替换对象。丢失备份响应和服务器重启后复用原操作和清单，只读种子拒绝插入新键，后续写入保留在可写原表。Worker 在原生回执已提交、本地确认前中断后沿原切点续传。Temurin 21 验证产物清单 SHA-256 为 `86c1ee5bccaeead9b8018834343bad2c1feb022f3b784ba73f23713e74c2020b`。 [实库夹具](../../../tests/clickhouse-existing-baseline-native.py)
- AC-UX-11 Doris 原生构建 `doris-4.1.3-rc02-7126cf65d96` 的存储试验确认单条 OUTFILE 能从普通可写表捕获两行。原表新增第三行后，LOCAL 从文件系统只读挂载仍只读到原两行。原生 OUTFILE 与文件系统探针均无法写入只读挂载。已认证的种子视图读者也能在专用安全路径内直接执行 LOCAL，因此生产档案需隔离种子路径。证据清单 SHA-256 为 `f93d7b400e452d4749ff42ed8e9b27a8116c6dbba5c58a7072adf042a9a4e42a`。
- AC-UX-11 `doris-4.1.3-rc02-7126cf65d96` 普通写入账号将只读 Parquet 与原切点数据逐行核对，在独立受管分区复制并再次校验。Temurin 21 独立进程分别在复制中途和 Doris 已可见、H2 确认前中断。复制期间拒绝变更文件，完整可见后撤下文件仍沿原日志接续主键移动和删除至确认 2。同名同构原生分区替换被拒绝，原有可写表保持原位。证据清单 SHA-256 为 `b5cffd81138169a54c8e11486a4a74b37f273a25e8be6a2c331fcd4c52eaf4a1`。 [原生夹具](../../../tests/doris-parquet-baseline-native.py)
- AC-UX-11 GBase 8a 原生构建 `9.5.3.28.12509af275af` 使用 H2 保留的受控源切点核验只读导出。普通账号在复制尚未可见和原生已可见、本地尚未确认时分别中断，两次恢复均沿用原日志。复制中拒绝改过的文件，完成后撤下文件仍可恢复并处理主键移动。原生历史表 TABLE_ID 从 116 变为 118 后，即使同名、定义和归属注释一致也拒绝续传。原有可写表保留独立写入。证据清单 SHA-256 为 `b8552d97ac48d890751d57f8715737239c2fc30827d8cf89b065ec423d48c9d0`。 [原生夹具](../../../tests/gbase8a-export-baseline-native.py)
- AC-UX-11 GBase 8s V8.8 AEE 3.6.3 普通账号在启用日志的单数据库获取排他写入围栏，阻断空表并发写入。同行数差异、RAW 和 LBAC 均保持原状态。GBase 进程和 Worker 重启后复用原日志和回执续传到 2。验收使用合成 MySQL GTID。 [原生夹具](../../../tests/gbase8s/Gbase8sExistingBaselineNative.java)
- AC-UX-11 MySQL 8.4.13 和达梦 8.1.4.80 验证单实例已有表接管。普通任务账号先验证目录权限、跨 Schema 外键和同行数 JSON 差异，通过之后在共享行排他锁保护下登记两张表。竞争写入释放后增量推进，Worker 强制终止后复用原快照及日志代次续传到 2。 [实库夹具](../../../tests/dm/dm-existing-baseline-native.py)
- AC-UX-11 合并制品 `38f4c6e40ce221be57e485b70870779384b68c8a9a00f6cfe6c16d4551e2d8e8` 实测 Doris 4.1.3 和 GBase 8a 9.5.3 的维护窗口读名切换。Doris 在两条 DDL 之间重启后恢复原读名称，保留归档 Tablet，普通读者看到主键变更和删除，确认到 2。GBase 8a 通过新连接核对原归档 TABLE_ID 和完整数据，复用原读名并验证反向恢复。 [Doris 夹具](../../../tests/doris-parquet-baseline-native.py) · [GBase 8a 夹具](../../../tests/gbase8a-export-baseline-native.py)
- AC-UX-11 按华为分布式事务文档执行 PostgreSQL 17.12 接管模型。两个回环入口和两个哈希分区覆盖跨入口写入锁、同行数差异回滚、接管后缺失分区拒绝和两次真实 TCP 断连。模型通过比对原回执或新回执解决提交结果未知，数据库进程异常重启后保留原快照和确认 2。商用跨 CN/DN 事务与恢复待实机验收。 合并制品 `38f4c6e40ce221be57e485b70870779384b68c8a9a00f6cfe6c16d4551e2d8e8` 再次通过模拟，原快照和回执保留，重启后确认位点仍为 2。 [模型夹具](../../../tests/gauss/distributed-baseline-model.py)
- AC-UX-11 Hive 4.0.1 和 Hadoop 3.3.6 验证将已有 ACID 表逻辑导出到 HDFS 只读快照。导出查询同时记录实际写入 ID 列表和 HMS 表身份，保持提交后的更新、删除、NULL 和小数精度。既有表继续写入、Hive 与 HDFS 重启后，外表可读取原始快照。复用快照名和数据时，NameNode 记录不同的原生快照 ID。此演练使用合成源位点和独立 NameNode。 [原生夹具](../../../tests/hive/hdfs-acid-seed-native.py)
- AC-UX-11 MySQL 8.4.13、Hive 4.0.1 和 Hadoop 3.4.2 实测 HDFS 只读快照接入。TLS 证书错误、NameNode RPC 不符、旧快照 ID 和同行数内容差异拒绝。部分版本复制时查询入口保持隐藏。测试在 Hive 原生可见回执及日志确认之间中断，亦覆盖真实 MySQL 主键变更后强制停止 Worker。撤销外表和原 HDFS 快照后，Worker 保留原采集切点、快照及回执，发布停机期间提交的删除和插入，确认推进到 2。 制品 SHA-256 `bfa7acc5063a20319b6a8f0d61560f02cbab85c9c7b9b97ed7ee976c26994d3e`。 [真库 Worker 夹具](../../../tests/hive/hdfs-worker-seed-native.sh)
- AC-UX-11 GBase 8a 9.5.3.28.12 单协调节点及数据节点的真库探针确认另一个普通账号在持有 `LOCK TABLES ... WRITE` 的会话仍连接时提交插入。基于原切点的只读导出接入和原回执恢复在同一制品复验通过。 [真库夹具](../../../tests/gbase8a-export-baseline-native.py)
- AC-UX-11 ClickHouse 25.8.33.6 经 Atomic 数据库交换业务表与查询别名。旧名查询新管理视图，旧表的 UUID 和数据在保留名下可读。强制重启后的 UUID 与选读结果一致，原生回执、快照和 Rivomesh 管理视图保持，随后验证反向交换。制品 SHA-256 `354364577596113ebe99af0e3713ad1ca7e40c2051dbf528c20adf3c6260ea8d`。 [真库夹具](../../../tests/clickhouse-existing-baseline-native.py)
- AC-UX-11 RabbitMQ 4.1.4 起点核验配对 AMQP 和管理入口，使用专用 vhost 单连接上限证明排空，按原生偏移量读取起点标记。错误标记或可见额外历史会被拒绝。Broker 强制重启后复核原标记，流末尾不可证明时返回明确诊断。 [实库夹具](../../../tests/rabbit-offline-vhost-native.py)
- AC-UX-11 RabbitMQ 4.3.8 单 Broker 与共置 PostgreSQL 日志实测预置回执追加。Broker 主机 CLI 绑定唯一在途写入连接、权限和原生偏移。提交前错误回滚，提交后 Broker 下线时同一请求保持已登记切点。原存储重启后发送 7 条切点后事件，目标确认从 1 到 3，原 PostgreSQL 回执和快照保留。输入使用合成 MySQL GTID。 同一最新制品也通过单 Broker 回归，覆盖连接上限变化、延迟 SQL 提交失败、原位点及 7 条后续事件。验收清单 SHA-256 `3d4a27cc4a85edac04d0c0413c53ff39975e30321f640d8f73694b7c3997fc77`。 [实库夹具](../../../tests/rabbit-offline-vhost-native.py)
- AC-UX-11 RabbitMQ 4.3.8 单 Broker 专用 vhost 在三节点 Ratis 通过离线追加。跨节点审批绑定所属节点及原生流证明。URL 别名和备用端口无法绕过整 vhost 归属。Broker 在 PostgreSQL 提交前中断后，原请求在 Broker 恢复后自动重试。提交后再次终止 Broker 并重启所属节点，Broker 离线期间仍可核对已提交回执并发布配置。原存储启动后，真实发布端投递 7 条切点后事件，确认由 1 推进到 3，原快照保持。使用合成 MySQL GTID。 合并制品复验通过，SHA-256 `69cc7db9cc00efea12785b85f32eb712152988822520a5c115d9a0ba6fbe384c`。 [实库夹具](../../../tests/rabbit-offline-vhost-native.py)
- AC-UX-11 三 Broker RabbitMQ 4.3.8、PostgreSQL 17.12 与三节点 Ratis 实测已准备目标离线追加。维护期间，每个 Broker 均拒绝旧发布凭据的新投递。强制停止流 Leader 后从原生偏移 0 重新选主，原数据库切点保持，第三副本恢复后由同一申请自动重试。已提交后再次中断 Broker，Ratis 所属节点恢复原申请和配置。Classic 队列原卷启动后实际投递 7 条切点后事件，确认从 1 续至 3，旧目标回执和快照保留，三个 Stream 副本均确认原生偏移 2。测试在同一物理宿主机使用注入真实日志的规范化 MySQL GTID 事务。制品 SHA-256 `d0a19563d1e8c3635ca3de4973973294e6f2f433344c5f741bfd0292f5ba2ad3`，验收清单 SHA-256 `6496c97be725997118aa9208720638ff658a189cd73f07affd75319273b6b3a7`。 [实库夹具](../../../tests/rabbit-offline-vhost-native.py)
- AC-UX-11 Kafka 4.1.2、PostgreSQL 17.12 与三个 Ratis 服务验证固定 Topic ID 与 TLS/SCRAM、空分区、属主租约和 offset 0 的首次原生归属回执。原生 Broker 重启后由切点 1 续传到 3。清理原生回执会阻断继续。输入使用合成 MySQL GTID。 [Kafka 夹具](../../../tests/kafka-ratis-target-addition.py)
- AC-UX-11 内嵌 H2 文件和 Redis Streams 8.0.2 实测单机 CLI 与控制台追加。H2 提交前强制终止 JVM 回滚全部登记，控制台在 H2 提交后中断可重新发布同一申请。Redis 写入首条标记后、H2 保存回执前再次中断，Broker 原 AOF 能恢复同一单条标记。原回执保留，新目标从切点 1 续传到 3，源输入使用合成 MySQL GTID。 [实库夹具](../../../tests/local-redis-target-addition.py)
- AC-UX-11 MySQL 8.4.13 三节点单主组和 Redis 7.4.2 保留首次 GTID 切点、日志代次与原结构快照。真实 binlog 回放两任主库的历史事务。Worker 重启并再次切主后，确认从 2 到 4。非前缀切点、DDL 与清理后的日志缺口均在投递前阻断。 [主库切换夹具](../../../tests/mysql-group-failover-native.py)
- AC-UX-11 ClickHouse 25.8.33.6 单机 Atomic 档案从空视图开始，重启保留原回执，确认序号为 0、1、2。PostgreSQL 同伴独立完成快照和后续事务。既有外部业务表的标识和数据在拒绝接入后保持。 [ClickHouse 夹具](../../../tests/local-journal-migration.py)
- AC-UX-11 RocketMQ 5.5.0 单机与 PostgreSQL 17.12 使用合成 MySQL GTID 验证实际消息与日志回执。复用 offset 0 的归属记录，Broker 原卷重启后收到 7 条切点后事件。 [RocketMQ 夹具](../../../tests/rocketmq-target-addition.py)
- AC-UX-11 三节点 Ratis 验证 RocketMQ 单 Broker 追加。所属节点在日志已提交、配置未发布时重启恢复。两个 Broker 别名指向同一物理 Broker，独立任务拥有不同 Topic。Broker 使用原卷重启后，收到 7 条切点后事件。 [RocketMQ 夹具](../../../tests/rocketmq-target-addition.py)
- AC-UX-11 三节点 Ratis 和原生 NATS 2.11.8 验证保留 Stream 与 Subject 的全局占用，包括地址别名、停机任务、未发布的申请及原生通配主题冲突。所属节点恢复后，Broker 原存储重启并从确认 1 续传到 3。 [JetStream 夹具](../../../tests/jetstream-ratis-target-addition.py)
- AC-UX-11 三节点 Ratis 和原生 Pulsar 4.0.14 验证按任务生成的专用 Topic，拒绝并发外来生产者。所属节点恢复、Broker 原存储重启和积压续传保留原回执并推进到 3。普通命名 Topic 的集群追加仍使用只读预检。 [Pulsar 夹具](../../../tests/pulsar-ratis-target-addition.py)
- AC-UX-14 华为分布式目录模型使用 PostgreSQL 17.12 执行只读预检，验证显式改名、默认表、只同步列表内表、路由冲突及该目标的模拟 GSI。商用 GaussDB 的 Worker 写入仍待验收，模型覆盖目录与索引。 [模型夹具](../../../tests/gauss/distributed-catalog-model.py)
- AC-UX-14 MySQL 8.4.13 → 华为 GaussDB Developer Edition 507.0.T1 B 模式真库验证跨 Schema 改名与默认表映射。PK 保留，业务 UNIQUE 降为普通索引。目标和 Worker 重启后持久化回执从 1 推进到 2，原关系及索引 OID、快照和采集代次保留。 [开发版真库夹具](../../../tests/opengauss-index-native.py)

Temurin 21 构建的独立镜像 `rivomesh:sdd-004-candidate` 通过 `python3 tests/deployment-check.py --image rivomesh:sdd-004-candidate`。验证了非 root 启动、健康检查、认证、控制台资源一致、V1 任务的幂等创建、配置权限及容器重启后保留任务。应用 JAR SHA-256 为 `96e63d65dfcee085e21978da14fca97e8953c42b6142417df64f122ed342b29e`。

- AC-UX-01 通过当前中英文手册和控制台旧配置文案检查、Markdown 链接检查以及 17 个 `*-v1.yml` 文件解析。控制台 202 项测试通过，覆盖 V1 任务提交和导入。持久化命名继续由 UX-02 验收。
- AC-UX-01 控制台移除了遗留的向导样式标记，210 项测试通过。部署制品 `fd0e09c6fe8a0abeda2d4b1df1a4e45c328772f9c936f4e1084f0fcc5f52a75d` 通过 Docker 冒烟，并从实际 HTTP 页面核对。
- AC-UX-02 当前 MySQL 矩阵与四个流水线测试入口已改为无版本命名。核对 5.7 和 8.2 两条镜像参数路径及报告收集，Compose 配置解析通过。隔离演练中，H2 重命名保留源代次、规范化序号和目标确认位点，PostgreSQL 17 重命名及回滚保留目标回执、依赖视图和业务行。现有任务的持久对象迁移和原断点续传仍待验收。
- AC-UX-02 新建任务向导的首个和后续数据库目标均使用无版本的 `sync_meta` 表单默认值，配套 V1 示例已更新。现有任务中的物理对象命名和续传仍在本项验证范围内。
- AC-UX-02 本地 H2 在启动前检查同一文件中的任务身份。已有任务切换命名空间时拒绝创建空日志。JDK 21 下 18 项日志测试通过，覆盖拒绝、保留原采集和目标回执，以及同一文件中的独立任务。隔离 H2 文件的离线改名后，原代次和原目标回执保持，下一次采集分配序号 2。回滚命名后可继续读取该事务。
- AC-UX-02 命名空间保护已部署到开发容器。现有两条任务都恢复增量，确认位点为 1 和 564。开发 JAR SHA-256 `8a7fa76eee1529ab08d77e782f18dbb880752f2c80ead53ef94238a85d1a630c`。
- AC-UX-02 单机 CLI 的 `migrate-local-journal` 命令通过 19 项 JDK 21 日志测试。MySQL 8.4.13 → PostgreSQL 17.12 真库拒绝迁移正在使用的日志。停止 Worker 和租约过期后，副本保留日志代次及采集位点。停机期间写入的事务使目标确认序号由 1 推进到 2，目标行集为 1、2、3。新建向导和 17 份 V1 示例采用 `sync_log`。210 项控制台测试与 Docker 冒烟通过。 [Native fixture](../../../tests/local-journal-migration.py).
- AC-UX-02 迁移入口也检查日志序号边界。模拟下一个分配序号与已写入的日志发生冲突时，命令在输出前拒绝，原文件保留。
- AC-UX-02 本地 H2 使用 `rm_` 创建物理对象。旧 `rm3_` 布局在普通启动时拒绝初始化。28 项 JDK 21 定向测试覆盖表、索引、约束、保留同一命名空间和断点。MySQL 8.4.13 → PostgreSQL 17.12 原生夹具用上一版镜像建原日志，验证候选表和索引无版本命名，原日志目录保持旧对象，候选沿原代次投递停机事务，目标回执由 1 到 2。 [Native fixture](../../../tests/local-journal-migration.py).
- AC-UX-02 开发容器已部署本地 H2 改名后的 JAR `88c6fc2a4dc4d10bea763275eb28de3e91ee90f75b4d5ba30efc0070a1d6b82f`。两条现有预览任务的原日志文件已在同一卷备份，迁移保留回执 1 和 564。MySQL → PostgreSQL 恢复增量。SQL Server 预览任务的保存 LSN 为 `0x0000002E000007400003`，两个捕获实例的最小 LSN 均为 `0x00000030000062580003`。源端报 CDC 保留缺口，任务和目标回执已保留。 [SQL Server 缺口处理](../../zh-CN/sqlserver.md#cdc-保留缺口)
- AC-UX-02 无版本 H2 布局通过本地日志与 PostgreSQL 的配对备份恢复验收。冷备恢复保留快照、原 MySQL GTID 和目标回执，拒绝不匹配的目标数据库，恢复后只提交一次停机期间事务。 [备份恢复夹具](../../../tests/local-state-restore-native.py)
- AC-UX-02 外部 PostgreSQL 17.12 的单任务日志通过在原 schema 中改名、回退和续传。普通启动拒绝旧布局，迁移拒绝有效租约，索引重名会回滚已执行的 DDL。两类真库夹具覆盖普通任务和独立写入者注册。表、索引和依赖视图保留原数据库对象，目标回执从 1 推进到 2，回执推进后旧迁移凭证不能回退。JDK 21 定向测试共 36 项通过，包含 3 项 PostgreSQL 真库写入者切换事务测试。 [改名真库夹具](../../../tests/local-journal-migration.py) · [写入者交接夹具](../../../tests/standalone-writer-handoff.py)
- AC-UX-02 Maven 制品 `1748408aa479dce5244184963ffda33307996f0f8cc83fdf2c8879c866ce83cf` 通过制品检查、开发容器冒烟、210 项控制台测试和独立写入者迁移复测。三节点 Ratis 交接在第二目标故障及节点还原后重放同一请求，拦截旧写入者，新写入者沿原位点送达两个 PostgreSQL 目标。72 小时试验使用另一个固定候选。 [三节点交接夹具](../../../tests/ratis-worker-recovery.py)
- AC-UX-02 PostgreSQL 17.12 和 openGauss 7.0.0-RC3 真库分别通过多任务共享 schema 的原地改名、回退和续传。迁移先阻止有效租约，共享操作需要显式确认。任一同库任务推进原断点后，旧凭证会拒绝回退。两条 MySQL 8.4.13 → PostgreSQL 链路恢复后都包含预期的三行，回执均从 1 推进至 2。对应 Maven 制品 `01bdd4bf030f969fae45bd97a89a5603dfceba3661f6fda8c60df30bf52a1050` 通过开发容器部署验收。 [共享日志真库夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 外部 MySQL 8.0.46、8.2.0 和 8.4.13 真库通过日志改名、回退与断点续传。外部 MySQL 8.4.13 共享日志验证同行任务的租约及回退凭证，8.2.0 核对新任务以无版本表名与索引名完成快照。表名冲突、依赖视图、活动租约和旧凭证均阻止变更。模拟表已改名且索引未改名时，日常启动拒绝打开日志，重跑迁移补齐索引并验证原位点。目标回执从 1 推进至 2。 [外部 MySQL 真库夹具](../../../tests/local-journal-migration.py) · [MySQL 表改名](https://dev.mysql.com/doc/refman/8.4/en/rename-table.html)
- AC-UX-02 外部 MySQL 迁移制品 `567d5fe4e75556582a805593e04999655c54670253a49158997bf2e338b4a7e3` 通过 28 项 JDK 21 日志测试、210 项控制台测试、PostgreSQL 17.12 迁移回归及开发容器验收。现有 MySQL → PostgreSQL 预览任务部署后恢复 STREAMING。
- AC-UX-02 PostgreSQL 17.12 单订阅目标真库通过回执表、主键索引和约束原地改名。有效日志租约拦截迁移，索引冲突回滚所有改名。依赖视图、回执物理对象和写入归属保留。切换后目标从确认位点 1 推进到 2，旧凭证无法回退。外部 PostgreSQL 日志和目标回执也通过同一次停机切换，已有表接管继续通过真库验证。 [迁移和续传夹具](../../../tests/local-journal-migration.py) · [接管夹具](../../../tests/nonempty-target-preview.py)
- AC-UX-02 PostgreSQL 目标迁移制品 `3710947f68407e5202a927d70be9ab2923829de02ac07c48d857dcd2f3bdc82f` 通过 45 项 JDK 21 定向测试和 210 项控制台测试。开发容器首次迁移被有效租约阻止。停止演示任务并等租约到期后，原确认位点 1、回执物理对象和归属保留，任务恢复 STREAMING。
- AC-UX-02 PostgreSQL 17.12 共享目标通过两种真库场景。两个任务各有日志时，迁移拒绝任何有效租约，只有同一数据库的全量订阅清单且回执一致才能改名。另一场景用同一任务的两个订阅验证只锁一次任务日志。两种场景都保留各自代次、写入归属及对象身份，从确认位点 1 续传至 2。仅独立同伴任务推进后，旧回退凭证失效，主任务仍在位点 1。 [共享目标真库夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 制品 `93a794f193ba2d0a52b783ab9faef38eeda5e6a19149757a322da7f729e9aa85` 通过共享和单订阅目标回执真库测试及开发容器验收。交换主订阅和同伴订阅命令参数顺序后，回退凭证未变。开发 MySQL → PostgreSQL 任务更新后继续 STREAMING，确认位点为 1。
- AC-UX-02 PostgreSQL 17.12 上，两个不同管理 Schema 的任务共享业务 Schema 的归属表。有效租约、漏列订阅和索引重名均阻止改名。迁移保留主键、索引、视图和两个目标位点。仅同伴任务推进后原回退凭证失效，两个目标最终各自从位点 1 续传到 2。制品 `352a2de5995d9569486ef2f9376dff9430230f32a7af42031678ff186149aa2c` 通过回执联合迁移、已有表接管、45 项 JDK 21 测试及 210 项控制台测试。开发容器中的归属表改名保留了原 OID 16406，任务继续 STREAMING。 [真库迁移夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 制品 `26dc58f078fff0eab7fd7f7b17f464d7bacd782c4cc4293eb15cd11d01a900c2` 在 MySQL 8.0.46 和 8.4.13 真库上通过独占目标回执与归属表原子改名、回退和原位点续传。MySQL 8.4.13 也通过同一服务器独立日志库与目标库的组合。活跃租约、依赖视图、重名、其他任务的归属记录及过期回退凭证均被拒绝。49 项 MySQL 原生恢复测试和 210 项控制台测试通过。PostgreSQL 17.12 拦截仍有写入见证的回执改名，新见证的接管和回切通过真库。 [目标迁移夹具](../../../tests/local-journal-migration.py) · [写入权交接夹具](../../../tests/nonempty-target-preview.py)
- AC-UX-02 MySQL 8.4.13 同一目标库的共享回执，以及 MySQL 8.0.46 跨管理库共享业务归属均通过原子改名、回退与断点续传。漏列订阅、其他服务器、活动租约或不一致的回执会阻止切换。调换命令中的主订阅和同伴订阅后回退凭证一致。仅同伴任务推进会使旧凭证失效，两条订阅最终各自从 1 续传到 2。 [MySQL 迁移夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 SQL Server 2025（17.0.5065.9）通过独占目标回执、归属表及主键的事务改名。活动租约、依赖模块和晚发的主键重名均拦截迁移，重名测试验证已执行的改名一并回滚。保留对象身份及事务哈希后从确认位点 1 续传到 2。开发实例备份通过 `RESTORE VERIFYONLY`，改名保留了现有任务的目标回执 564，源端的 CDC 保留缺口继续单独处理。 [SQL Server 迁移夹具](../../../tests/sqlserver-target-migration.py) · [CDC 保留缺口](../../zh-CN/sqlserver.md#cdc-保留缺口)
- AC-UX-02 同一 SQL Server 2025 数据库使用独立 MySQL 源和日志的两个任务，分别验证共享回执 Schema 和跨管理 Schema 共享归属表。漏列同伴、活动租约、其他数据库及同行回执不一致均阻止改名。交换参数顺序仍可用同一凭证回退，同行单独推进会使该凭证失效。两条订阅最终各自从确认序号 1 续传至 2。制品 `ed33f96b0075d8421b95820fcdcf2efdeda22a77d2448d5e885e090e519d3f67` 通过独占及两种共享真库复测、65 项 JDK 21 定向测试、210 项控制台测试及开发容器部署检查。 [SQL Server 共享目标夹具](../../../tests/sqlserver-target-migration.py)
- AC-UX-02 华为 GaussDB 开发版 Kernel 507.0.T1（构建 `abb74b87`）B 模式拒绝通用日志初始化语句 `CREATE SCHEMA IF NOT EXISTS`。候选按目录检查并创建 Schema。MySQL 8.4.13 → PostgreSQL 17.12 在该开发版日志上通过快照、首条增量及 Worker 重启，目标从原代次的确认位点 1 续传至 2。制品 `de0f9d6396bac5a2b26eb5d5ad5ca2674d6a80e49944e63d975271cc4927094c` 通过制品与开发容器部署检查。 [日志夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 在同一个 GaussDB 开发版上，两个任务共享日志 Schema。夹具关闭两条链路，用原生 DDL 将完整日志改为旧布局，再运行迁移。活动租约和缺少共享确认会阻止切换，晚发索引冲突回滚前面所有改名。改名、回退并再次迁移保留表和索引身份及依赖视图，两条链路各自从原 GTID 续传至确认位点 2。商用多协调节点与数据节点故障域仍待验证。 [建模夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 V1 文件省略本地日志命名空间时，默认使用 `sync_log`。真实 MySQL 8.4.13 → PostgreSQL 17.12 夹具将旧 H2 日志迁到省略该字段的新配置。新布局保留代次和原 GTID，目标回执从 1 推进到 2。匹配冷备恢复再次通过，拒绝不同目标库后沿保存位点只投递一次。候选 `c5c17d59051b12ec2fdd773badfc9319686d2bd54493e1bba87cf3b02af53d4e` 通过 42 项 JDK 21 日志与配置测试。 [旧布局迁移](../../../tests/local-journal-migration.py) · [配对备份恢复](../../../tests/local-state-restore-native.py)
- AC-UX-02 两条开发任务原先省略了命名空间。首次部署时业务状态核对发现无法读取旧日志，回滚后用配置 API 在已有修订上显式保存实际命名空间，再部署同一候选。MySQL → PostgreSQL 恢复增量且保留确认位点 1。SQL Server 目标回执为 564，源端仍报告 CDC 保留缺口。
- AC-UX-02 外部 PostgreSQL 17.12、MySQL 8.4.13 和华为 GaussDB 开发版 Kernel 507.0.T1 的 B 模式均验证了默认日志命名空间保护。省略 `journal.namespace` 时，旧命名空间中属于任务的 `rm_job` 或 `rm3_job` 均会阻止空日志初始化。省略已有目标的管理命名空间会触发原任务指纹保护。显式填写原值后同一任务从确认位点 1 继续到 2，独立新任务成功创建 `sync_log` 和 `sync_meta`。中英文控制台测试 210 项通过。开发刷新检查核对了两条已有数据流的回执。 [外部日志场景夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 openGauss 本机原生档案也复测了新默认命名空间，确认旧任务得到等同的指纹和日志保护。
- AC-UX-02 ClickHouse 25.8.33.6 Atomic 回执表改名保留 UUID、原确认记录和业务视图定义。活动租约、表名冲突及过期凭证均拒绝切换。重复执行核对同一回执，回退后可再次迁移。模拟候选启动触发的订阅暂停，在迁移后按错误代次恢复，原链路推进至确认位点 3。 [回执表迁移夹具](../../../tests/local-journal-migration.py) · [ClickHouse 迁移手册](../../zh-CN/clickhouse.md#迁移-atomic-数据库中的回执表)
- AC-UX-02 Doris 4.1.3 单 FE、单 BE 真库从确认位点 1 完成回执表改名、回退和重复执行，原 Tablet 标识及视图定义均核对通过。恢复后确认位点到 2，旧回退凭证失效。随后模拟旧布局造成的暂停，经迁移和显式恢复到达确认位点 3。首轮 Doris FE 因 Docker 可用空间低于 JE 限制停止，清理空闲构建缓存后重测通过。 [回执表迁移夹具](../../../tests/local-journal-migration.py) · [Doris 迁移手册](../../zh-CN/doris.md#迁移-doris-回执表)
- AC-UX-02 ClickHouse 25.8.33.6 和 Doris 4.1.3 两套夹具验证了新旧物化数据表并存。单独新建的订阅创建 `rm_data_` 数据表和新的回执表。原订阅的视图仍引用原有数据表，迁移回执后连续确认三笔增量。 [原生夹具](../../../tests/local-journal-migration.py)
- AC-UX-02 ClickHouse Atomic 与 Doris 回执迁移制品 `8b3b12b603b562525b15aab152d44523ecefe1cb3a292615c65bb4a129a51eaf` 已通过开发容器健康检查和两条已有任务的回执比较。MySQL → PostgreSQL 恢复增量并保留确认位点 1。SQL Server 目标保留确认位点 564，源端 CDC 保留缺口仍在。
- AC-UX-02 ClickHouse 25.8.33.6 使用三数据副本和三 Keeper 节点验证回执改名。命令在一个数据副本离线时拦截迁移。副本恢复后改名保留三个节点上的 UUID，校验原位点、回退、重试和视图，并在旧布局暂停后续传至确认位点 3。独立新任务使用 `rm_ch_` 和 `rm_data_`。另一项原生 DDL 对照确认部分节点改名后，在落后的副本回放 DDL 之前不能确认完成。 [原生夹具](../../../tests/local-journal-migration.py) · [ClickHouse Replicated 数据库](https://clickhouse.com/docs/reference/engines/database-engines/replicated)
- AC-UX-02 HiveServer2 4.0.1 使用 Hive ACID、Derby Metastore 和持久化 Warehouse。真实改名保持原托管 ORC 表的资源标识、确认记录和业务视图。活动租约、同名对象和过期凭证均会拒绝迁移。回退和重复执行通过。旧布局暂停后显式恢复，确认位点达到 3。独立新任务创建 `rm_data_`，原任务的视图继续引用原有物化表。首轮 30 秒围栏在核验阶段阻止了改名。改用 Hive 查询与连接超时计算期限后复测通过。 [原生夹具](../../../tests/local-journal-migration.py) · [Hive 迁移手册](../../zh-CN/hive.md#迁移-hive-acid-回执表)
- AC-UX-02 制品 `72717ae7fa05a233c8609c0ff316be9fc438d2a113a3dac2230e8d9d9a3a6dcc` 通过 59 项 JDK 21 定向测试、210 项控制台测试、ClickHouse 三副本真库和开发容器健康检查。两条已有任务的回执核对通过。
- AC-UX-02 MySQL 8.4.11 → PostgreSQL 17.12 真库验证单机控制台迁移独占日志。操作者权限、有效租约和共享 Schema 均拦截迁移。改名事务处理中强制终止控制台，数据库回滚，控制台重启后自动继续。重复请求返回同一核验结果，任务保持停止。手动启动后保留原快照，确认位点从 1 推进至 2。候选制品 SHA-256 为 `361728b7dee654bc12f5e66a96de1796bce44ee6ac0c5252497b6b8152b5a533`，215 项控制台测试通过。 [真库夹具](../../../tests/postgres-hash-shards.py)
- AC-UX-02 使用独立 MySQL 8.4.11 InnoDB 日志和 MySQL 8.4.11 → PostgreSQL 17.12 链路，验证单机控制台迁移完整旧布局和两步 DDL 之间的中间布局。操作者权限、有效租约和共享日志均拦截。本机真库验证表标识不变、重复请求返回同一回执、原快照保留以及确认位点从 1 推进至 2。同一候选复测 PostgreSQL 日志及控制台崩溃恢复，并通过 55 项 JDK 21 定向测试和 216 项控制台测试。制品 SHA-256 为 `06575c8bd0ed9b250147af6abd9b9f0d222f6656705433ee768ddfba3ba8e1d7`。 [真库夹具](../../../tests/postgres-hash-shards.py)
- AC-UX-02 独立控制台使用 H2 2.2.224，将 MySQL 8.4.11 → PostgreSQL 17.12 任务的旧日志命名空间迁至 `sync_log`。拒绝有效租约和 H2 持有的文件锁。迁移前中断保留原文件，重复请求核对同一结果，切换后重启控制台仍可读取迁移记录。任务保持停止，手动启动后在原快照上由确认位点 1 续传至 2。 [真库夹具](../../../tests/postgres-hash-shards.py) · [H2 文件锁及迁移测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/JournalTest.java)
- AC-UX-02 openGauss 7.0.0-RC3 使用独立库的日志对象所有者执行控制台迁移。仅 PostgreSQL 档案设置 `lock_timeout`，openGauss 依靠 `NOWAIT` 表锁和语句超时。测试拒绝有效租约与共享日志，保留原表 OID、快照和回执。重复执行返回原核验结果，手动启动后由确认位点 1 续传至 2。制品 `8a8caebfc0edafab7d10dc9a1bfe5a8a1eab44924196511d25924d4718de65d2`。 [真库夹具](../../../tests/postgres-hash-shards.py)
- AC-UX-03 中英文[兼容矩阵](../../zh-CN/compatibility.md)分别登记源和目标。补齐 Oracle、SQL Server、GBase 8a 的实测版本、驱动和拓扑，以及商用未验证范围。仓库检查确认目录中的源、数据库目标及消息目标各有对应表格行。
- AC-UX-04 中英文[本地开发](../../zh-CN/local-development.md)和[部署手册](../../zh-CN/console-and-deployment.md)覆盖 JDK 21、本地、Linux、Docker 和两种 Kubernetes 部署方式。新增按 StatefulSet 任务执行节点定位原始与轮转日志的例子，核对了 systemd unit、Compose、原生清单和 Worker 的 8 MiB 日志轮转代码。部署检查通过 Helm lint 和原生 YAML 一致性检查。
- AC-UX-05 任务列表提示过期观测，详情分别显示期望状态、Worker、执行节点、阶段、采集进度、目标确认和最近观测时间。诊断日志支持按目标、阶段或目标事件、起始时间筛选，筛选在分页前应用。Temurin 21 单元测试、浏览器测试及开发容器的两条真实任务诊断 API 通过。待确认或无样本时，保留当前状态提示。
- AC-UX-06 失败目标卡片和事务审阅页提示产品和配置限制、部署开关、故障阶段、目标写入围栏、已提交和证据过期。有效证据可从目标卡片打开。控制台验证提示、权限和确认前无写入。MySQL 和 PostgreSQL 分别通过 61 个跳过及缺口核验、4 个手工补数据和 4 个补偿的原生测试。核对的制品 SHA-256 为 `7ec9dbfe4ba0404adfdbb28e39c75f494beba27c1f38b424433019903805076b`。 [复现工具](../../../tests/skip-recovery-native.py) · [跳过事务手册](../../zh-CN/transaction-skip.md)
- AC-UX-06 第二个 Temurin 21 候选通过 203 项控制台测试及独立 Docker 冒烟测试。部署到 `rivomesh-dev` 后，两条预览数据流恢复增量，目标确认位点未回退。预览 API 报告 PostgreSQL 支持受控跳过，SQL Server 当前档案不可用。部署 JAR SHA-256 为 `c5f7fc8d4ab08f9e2aa75f5a3f553605aa09b8a9a9be5633e4eeae5e0ec527d8`。
- AC-UX-07 向导按产品区分回执 schema、回执数据库与日志命名空间，消息目标隐藏回执字段。支持的 JDBC 目标可选择业务唯一索引策略。预检使用目标策略、复用高斯索引档案并标明需要人工处理与结果截断。真实 MySQL → PostgreSQL 预检验证同一二级唯一索引在两个目标中分别保留和降级。文档列出相关高级选项。部署 JAR SHA-256 为 `ae2f828b2c095e32baf82d1bdb3c526a2783597a1f445f2b97e9c7d0c44ebdc2`。
- AC-UX-07 同步日志选择明确展示内嵌 H2 默认值、外部数据库可选和 Ratis 独立数据组的适用范围。已同步更新中英文[日志部署说明](../../zh-CN/pipeline.md#日志部署选择)。
- AC-UX-08 本机 Chromium 在 1280×760、390×640 测试任务、节点和适配器页面。创建、配置、审计、节点设置、账号和动态对话框共用固定标题和操作区。长内容滚动、Tab 焦点范围、Escape 关闭以及任务卡片刷新后的焦点恢复均通过。
- AC-UX-09 管理员可从[配置和历史](../../zh-CN/configuration-editor.md)下载已保存的 V1 YAML。Temurin 21 验证了凭据重新绑定导入和从两个 Ratis 入口导出，拒绝查看者及含内嵌凭据的配置。Docker 冒烟测试与开发实例上的 MySQL → PostgreSQL、SQL Server 任务均通过导出核对，确认文件省略本地日志路径和内部凭据引用。
- AC-UX-10 配置编辑继续沿用原修订流程。Temurin 21 验证归档跨重启、恢复原日志、删除后拒绝复用任务 ID，以及三节点跨入口回执、权限和重复请求。MySQL 8.4.13 → PostgreSQL 17.12 验证归档期间写入的事务在恢复后沿原日志代次投递，删除保持业务行与回执。209 项控制台测试通过。最终开发镜像通过 Docker 冒烟验证，现有两条预览链路继续运行。JAR SHA-256 为 `f1cf3c8bbe900c9d2991a7983d7d0b0142dfa3c663f0b9980d87eeca7f3358b7`。
- AC-UX-02 openGauss 7.0.0-RC3 使用上一版 Worker 写出真实旧回执。新版启动会保留旧对象并暂停该订阅。迁移拦截活动租约、启用行级安全以及主键索引名冲突。离线改名、回退和再次迁移保留表和索引 OID、依赖视图、快照 ID、日志代次与目标归属。沿原位点从 3 续传到 4 后，旧回退凭证失效。独立新任务使用无版本对象名。最后构建通过 PostgreSQL 17.12 改名回归、72 项 JDK 21 定向测试和 211 项控制台测试。 [真库夹具](../../../tests/table-routing-native.py)
- AC-UX-02 金仓 V009R001C001B0025 PG/UTF-8 模式通过上一版真库回执和归属表改名。活动租约、行级安全与名称冲突均被阻止。改名与回退保留原 OID、依赖视图、两张表的快照和写入归属。源端停机期间的新事务沿原位点从 3 到 4，旧回退凭证失效。新任务在该模式使用无版本回执及归属表。 [真库夹具](../../../tests/table-routing-native.py)
- AC-UX-02 制品 `84af35a548e5ac4ed76694be622aad5ffbeb6ebe7ce375591d35e3d9e604d4ca` 的只读预检在 openGauss 7.0.0-RC3 与金仓 V009R001C001B0025 PG 模式先识别旧回执，再识别待迁移归属表。改名后通过预检。两条真库链路均保留表和索引 OID、依赖视图、原快照及目标归属，原确认位点从 3 推进至 4。独立新任务通过改名表的快照与首笔增量。 [真库夹具](../../../tests/table-routing-native.py)
- AC-UX-11 MySQL 8.4.13 → PostgreSQL 17.12 验证混合任务。仅全量目标完成后仍保留初始一行，增量目标跨 Worker 重启推进至确认位点 2，日志按增量目标回收。整个任务仅全量时释放快照负载并退出，源库停止后重启仍能读取完成状态。 控制台重启后恢复“全量已完成”，未重新启动已完成的 Worker。 [真库夹具](../../../tests/target-sync-modes.py)
- AC-UX-11 MySQL 8.4.13 → Redis Streams 7.4.2 验证仅增量。既有源表只产生结构事件，后续事务保留边界和行事件。Broker 与 Worker 重启后沿同一起点续传，PostgreSQL 在 Redis 停机期间仍可推进。日志单元测试验证起点前事务仅推进游标，缺少持久化起点时拒绝覆盖既有投递记录。 [真库夹具](../../../tests/target-sync-modes.py)
- AC-UX-11 MySQL 8.4.13 三节点单主组复制通过 Redis 仅增量与 PostgreSQL 混合真库。原主被强制停止后，新主持续送达原 Worker，PostgreSQL 确认序号从 1 推进到 2。旧主以只读副本重新加入后推进到 3，Redis 在三个提交点均保留同一初始起点，未投递快照。制品 `b5a772a47d3668a7af397accabe3c53c956ff6dfc0b7a9522b28e663e52a1319` 通过 55 项 JDK 21 定向测试、210 项控制台测试和两条已有开发任务回执核对。 [主备切换夹具](../../../tests/mysql-group-failover-native.py)
- AC-UX-11 MySQL 8.4.13 → PostgreSQL 17.12 的仅增量档案核验两个既有表，其中一张含复合主键、JSONB 和 NULL，另一张保持原行版本。缺表和同行数内容差异会暂停该目标，同时全量加增量目标推进。修正原始快照后，复用原位点重放同一笔插入、更新和删除。Worker 重启后在原快照 ID 下从位点 1 续传到 2，源快照正文已回收。Redis Streams 重启和仅全量回归通过。 [真库夹具](../../../tests/target-sync-modes.py)
- AC-UX-11 MySQL 8.4.13 三节点单主组复制搭配 PostgreSQL 17.12 仅增量。在预载业务表上核验两个原始快照，观察到已有行版本保持。强停原主后，同一 Worker 从 1 续传到 2。原主尚缺 GTID 时保持只读并被预检拒绝，作为副本重新加入后目标确认到 3。日志代次和原快照 ID 保留。制品 `8605df2b6a8ae0fd03646ff6ea8b5f83d49471c47de918d535300e3713e8be3f` 通过 72 项 JDK 21 测试、211 项控制台测试和两条开发任务的回执核对。 [主备切换夹具](../../../tests/mysql-group-failover-native.py)
- AC-UX-11 内嵌 H2 日志真库档案使用 MySQL 8.4.13 与 PostgreSQL 17.12。保留 H2 数据卷后重建 Worker，停机期间的事务让原 PostgreSQL 回执推进到 1，已有行版本和快照 ID 保留。 [内嵌日志夹具](../../../tests/target-sync-modes.py)
- AC-UX-11 PostgreSQL 17.12 → PostgreSQL 17.12 仅增量真库核验 JSONB 目标，保留已有行版本和原快照 ID。Worker 停机期间有新事务，重启沿原 pgoutput 复制槽续传至确认位点 1。最新制品 `1ab94b44478f3ea39e423f747bf95ef5ca1a091176e10a0d902e6030996d2ec9` 通过 72 项 JDK 21 定向测试和 211 项控制台测试。 [PostgreSQL 源夹具](../../../tests/target-sync-modes.py)
- AC-UX-11 MySQL 8.4.13 单写入实例向 Redis Streams 7.4.2 按显式历史 GTID 重放。既有行未投递，两个历史事务保留各自边界，Worker 重建后第三个事务沿原起点续传。DDL 和日志已清理时，消息流为空且采集点未写入。JAR `3455ba0483d92402129d448d32f9b30afdde06530a4d98ca14a1469caa0a5e86` 通过控制台和 Docker 验证。 [真库夹具](../../../tests/target-sync-modes.py) 进一步实测在保存一个结构条目后强制退出，采集点仍为空。重建 Worker 补齐目录，沿原始 GTID 起点重放且两张表的结构各发送一次。
- AC-UX-12 任务页提供只读结构浏览和独立的配置范围说明。MySQL 8.4.13 → PostgreSQL 17.12 三节点测试覆盖执行节点路由、表分页和实库字段。开发环境验证了 SQL Server 源和目标的查询。ClickHouse 25.8.33.6 原生测试覆盖分页、列、主键和跳数索引。Doris 4.1.3 原生测试覆盖分页、视图、列和倒排索引。 [Doris 索引查询](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/index/SHOW-INDEX/)
- AC-UX-12 最终开发镜像再次通过 210 项控制台测试和 Docker 部署检查。MySQL → PostgreSQL 和 SQL Server 预览任务重启后恢复增量，目标确认位点分别为 1 和 564。 JAR SHA-256 `7e18e65e2b4c5b03772e5edc35da77f58401e3d07ffa8ec869b4f2203801bfd6`.
- AC-UX-12 openGauss 7.0.0-RC3 真库读取库、表、列、主键、检查约束和索引。兼容高斯 JDBC 的空 catalog 字段和缺失的生成列标记。Oracle AI Database 26ai Free 23.26.4.0.0 的源和目标均通过读取表、列、主键、外键、检查约束和索引。这轮查询验证覆盖单机 openGauss，并保留商用分布式 GaussDB 的独立验收项。
- AC-UX-12 结构浏览候选的 JAR SHA-256 为 `c026e3be1b8f83fc88a4d813f7fc4cac2768e96f780585f01c4eabeee069eb67`。三节点验收通过跨入口读、两页目录、作用域拒绝及读取与内部对象同名的业务表。Docker 冒烟与两个现有预览任务的增量恢复均通过。
- AC-UX-12 HiveServer2 4.0.1 通过表和视图分页、分区列、DDL 后刷新及越界拒绝。金仓 V009R001C001B0025、达梦 8.1.4.80 和 OceanBase CE 4.3.5.6 MySQL 模式通过两页目录、表和视图列、主外键、检查约束和索引。金仓驱动允许同一数据库内元数据行的空 catalog，达梦从数据字典读取检查约束。开发容器的 JAR `1ddec288194546932befad665dcdc1384cd32ab11fb5c0ffc50ca5823987353a` 通过 Docker 冒烟。 [Hive 夹具](../../../tests/roles/HiveStructureAcceptance.java) · [JDBC 夹具](../../../tests/roles/JdbcStructureAcceptance.java)
- AC-UX-12 GBase 8c V6 S1.3.0B19 PG 模式和 GBase 8s V8.8 AEE 通过原生分页、表与视图、列、主外键、检查约束和索引。8s 根据 SQLI 的实际连接库核对范围，拒绝连接库不符并过滤同步回执表。最终开发制品 `927e5114e3a94e9f8d82a2dd4405b863df694296a72f64dd81b401477c358f47` 通过制品检查、210 项控制台测试及 Docker 冒烟。 [8s 夹具](../../../tests/gbase8s/StructureAcceptance.java) · [JDBC 夹具](../../../tests/roles/JdbcStructureAcceptance.java)
- AC-UX-12 华为 GaussDB Developer Edition 507.0.T1 B 模式在本地双入口模型通过复测。结构浏览按原顺序返回复合主键，且把模拟业务 GSI 转换后的 email 索引显示为非唯一。商用分布式拓扑的目录与路由仍以对应部署为验收范围。 [华为模型](../../zh-CN/gaussdb-index-policy.md) · [GSI 浏览夹具](../../../tests/gauss/ModeledGsiNative.java)
- AC-UX-12 GBase 8a 9.5.3.28.12509af27 FREE 使用 JDBC 9.5.0.7-build1，在本机 Docker 的 `linux/amd64` 环境通过原生浏览。测试实例有一个协调节点、一个数据节点和一个主分片。业务命名空间列出已发布视图，并按顺序返回三列。夹具还验证原 JDBC 日志丢失确认后的重放。 [GBase 8a 原生夹具](../../../tests/gbase8a/Gbase8aPublicationAcceptance.java)
- AC-UX-13 208 项控制台测试与 Chromium 验证通过。覆盖源快照、目标快照确认、超过 JavaScript 安全整数范围的位点、追平、重试、阻塞、缺口、陈旧观测和减少动态效果。MySQL → PostgreSQL 和 SQL Server 开发任务更新容器后继续运行，确认位置分别为 1、187，逐目标快照确认均为 1。通过 Temurin 21 Docker 冒烟验证的 JAR SHA-256 为 `ace6ab9f80dec5a6221ec9124bc15dc3eadabdc427be577d121b8cfbc9a81cc8`。
- AC-UX-14 MySQL 8.4.13 → 两个 PostgreSQL 17.12 数据库和一个 MySQL 8.4.13 实例通过表级路由验收。预检拦截默认映射和显式规则冲突。初始快照、混合事务和停机补写均命中正确的物理表，重启后各目标确认位点为 2。已经开始的任务直接改名会被日志身份检查拦截。改名 PostgreSQL 表通过 13 项审核 DDL 检查，包括事务回滚、JSONB、精确数值、索引和配对备份恢复。制品 `1b78ab4c143b16d34c008ca8888a2badbd062dd2c8bd4196cf2549fcf54bb318` 通过开发容器两条现有任务的回执核对。 [路由夹具](../../../tests/table-routing-native.py) · [DDL 夹具](../../../tests/mysql-schema-migration-run.py)
- AC-UX-14 SQL Server 2025（17.0.5065.9）在本机 Docker `linux/amd64` 开发测试实例通过同任务投递。独立测试库的 `archive.invoice_ledger` 完成快照，混合事务和停机写入沿原回执到序号 2。现有开发任务保留原回执，开发容器制品为 `e4f18feefe82403844a18dfdb7d48250e7d325b159e39642e87b0a1f3a02a765`。 [路由夹具](../../../tests/table-routing-native.py)
- AC-UX-14 制品 `4a24f4b213e446db19efc10e83f24166f83e7621f59d2a1ccc5713afd70f345f` 在 MySQL 8.4.13 同一源任务中投递到两个 PostgreSQL 17.12 数据库、MySQL 8.4.13、SQL Server 2025 和 openGauss 7.0.0-RC3。openGauss 在改名表上保留主键并把业务 UNIQUE 创建为普通索引。一个 PostgreSQL 目标遇到约束错误时停在 2，其余四个目标推进到 3。解除约束后按错误代次恢复，五个目标均确认到 3。通过 68 项 JDK 21 定向测试、211 项控制台测试和 Chromium 布局检查。 [路由夹具](../../../tests/table-routing-native.py)
- AC-UX-14 金仓 V009R001C001B0025 PG 模式通过新版显式路由：MySQL 的 `invoices` 快照和首笔增量写入 `fresh_archive.ledger`，确认位点由 0 到 1。管理回执与业务归属均使用无版本名称。制品 `a85b4d7c526752a3c37aacb4ef1f6f0ff2720d19b67810fbd2a82d34e7c7183d` 同时通过旧布局迁移、回退、原位点续传及 72 项 JDK 21 定向测试。 [真库夹具](../../../tests/table-routing-native.py)
- AC-UX-16 中英文[运行手册](../../zh-CN/pipeline.md#分片表汇总到分析库)已给出独立命名空间的汇总方法。两份示例查询用独立内存 SQLite 数据库执行，验证相同业务 ID 的两个分片记录都保留；这是文档查询验证。目标命名空间冲突约束依据当前 `TaskDefinition` 和 `TaskResourceClaims`。

- AC-UX-14 ClickHouse 25.8.33.6 验证两个目标数据库的物化视图改名、排除未列出的表、源端同一事务更新两张路由表。Worker 重建后仍使用原物化回执，PostgreSQL 同伴同时到序号 2。JAR `c8d4fc6b290c64b0c208a6f79faeba29e05814ca90031678aa0b3396d30ad4a9` 通过 48 项 ClickHouse 真库套件、212 项浏览器测试与开发容器验证。 [验收入口](../../../tests/clickhouse-pipeline-run.sh)

- AC-UX-14 Doris 4.1.3 使用不同数据库中的改名视图和默认映射表，通过快照、增量、Doris 停机追平、Worker 强制终止和原回执续传。PostgreSQL 同伴独立写入。JAR `ec298d905e9a3aae8989a3b37564c78f5f3c2fc98f2923efb65abab8dc2a91a3`。 [验收入口](../../../tests/doris-pipeline-run.sh)

- AC-UX-14 Hive 4.0.1 验证独立数据库中的改名视图及默认路由，覆盖快照、增量、HiveServer2 停机积压、重启追平与 Worker 原位点续传。JAR `ec298d905e9a3aae8989a3b37564c78f5f3c2fc98f2923efb65abab8dc2a91a3`。 [验收入口](../../../tests/hive-pipeline-run.sh) 追加核对原仓库位置和原生批次回执，PostgreSQL 约束失败、重放和缺视图时的隔离均通过。

- AC-UX-14 OceanBase CE 4.3.5.6 MySQL 租户验证跨库表改名、默认路由、全量和增量。停机窗口内 PostgreSQL 继续推进。重启后 OceanBase 在本机 Docker 和宿主机绑定目录档案中持续返回初始化中，等待就绪超时。目标追平、后续 Worker 重启与约束修复仍待验收。候选 JAR `d023549cecc1346de82fca6c1fbe183bfc50990d4980111ca216c4771c3f8f57`。 [验收入口](../../../tests/oceanbase-pipeline-run.sh)

AC-UX-15 在 macOS ARM64 使用 MySQL 8.4.11、MySQL 8.0.42 和 PostgreSQL 17.12。原生哈希分区在两个 Schema 中验证改键、回滚和重试，并拒绝已分离的分区，目标回执保持原位。分库测试验证负数键和局部提交，Worker 重启后修复目标约束，只重放尚未确认的分库事务。外部 PostgreSQL 日志和内嵌 H2 日志均通过。主键缺失、物理对象名冲突、不完整余数配置及重复数据库名均被拒绝。制品 `348544ef1d16ace629bdee8113480220103336aa6b81a8ceababc25b2c03ef06`，通过 68 项 JDK 21 回归及 213 项控制台用例。 [真库夹具](../../../tests/postgres-hash-shards.py)

AC-UX-14 MySQL 8.4.11 → PostgreSQL 17.12 同库日志真库验收。活动 Worker 被拒绝。目标索引冲突导致表改名和回执更新整体回滚。重试将表迁到目标 Schema，保留关系 OID、依赖视图、原快照 ID、采集代次及确认序号。使用相同参数重试返回已生效，旧配置被拒绝，新 Worker 从序号 1 续传到 2。制品 `d7bb21821ce837cb94b74f92db2a5693b01f57d43032c1c4826d3f6f09309135`。 [真库夹具](../../../tests/postgres-hash-shards.py)

AC-UX-14 GBase 8c V6 S1.3.0B19 PG 模式的跨 Schema 改名通过 MySQL 8.4.13 真库。验证类型、索引策略、全量、增量、停机追平、Worker 强制终止和约束修复。PostgreSQL 同伴独立推进。制品 `0ee247b50230eec1da47db8ce8f02a1651243bbf63ebfdd6168ef8751c22adbb`。 [真库入口](../../../tests/gbase8c-pipeline-run.sh)

AC-UX-14 达梦 8.1.4.80 原生模式通过 MySQL 8.4.13 跨 Schema 表改名和默认路由共存。真库验证精确类型与索引、目标故障追平、Worker 重启、约束修复和缺表隔离。制品 `862fc3e5816b2de075e39011ccc195f2edbd5e2bbcf07da95c44f7f8f856c545`。 [真库入口](../../../tests/dm-pipeline-run.sh)

AC-UX-14 MySQL 8.4.13 → Oracle 26ai Free 23.26.4.0.0 在独立 PDB 的两个 Schema 同时验证跨 Schema 改名和默认路由。精确数值、Unicode、JSON、无主键重复行、改键事务、Worker 重启保留同一快照及 Oracle 约束报错后的原回执重放均通过。制品 `2922bf10757ed52fbdd2b141f14d79a2f338e614710bb59bea48c94248256f63`。 [真库夹具](../../../tests/oracle-target-run.py)

AC-UX-11 MySQL 8.4.13 → MySQL 8.4.13 核验已有 InnoDB 目标，另一个 PostgreSQL 17.12 目标继续接收全量与增量。改名表的同行数 JSON 差异使 MySQL 暂停，并回滚全部业务表的归属与基线回执。修复后通过 `performance_schema.data_locks` 核对主键范围锁，验证归属提交前外部插入被阻止。两个目标追至序号 2 后强制重建 Worker，保持原快照 ID 并追至序号 3。制品 `ce63b1bbed63e402e11ca25181a488fb281dff7fc33490947cf6310c52468771`。 [真库夹具](../../../tests/target-sync-modes.py)

AC-UX-14 OceanBase CE 4.3.5.6 使用 OBD 在原容器和原数据目录内停启 observer。复测覆盖 MySQL 8.4.13 快照、跨库改名、停机期间 PostgreSQL 17.12 同伴推进、原回执追平、Worker 强制终止、约束失败后暂停和修复、缺表隔离。前次小规格档案在重启时返回 4030。此版将 OceanBase 过渡错误纳入重试，并用定向用例区分内存压力、业务约束和缺表。最终真库使用 8 GiB observer 上限和 3 GiB 测试租户。制品 `1e97bdaba6dd4cb70a9e687cc5f6b2ed1b5043599b836d6d12a928d183494eba`。 [真库夹具](../../../tests/oceanbase-pipeline-run.sh) · [OBD 命令](https://docs.oceanbase.com/obd/cluster-commands)

AC-UX-14 GBase 8a 9.5.3.28.12509af275af FREE 与 JDBC 9.5.0.7-build1 在一个协调节点、一个数据节点的原生实例通过跨库改名及默认映射。MySQL 8.4.13 Worker 验证全量、单事务更新两个目标库及重建原日志后续传。原生发布夹具还复现目标确认丢失，核对目标可见记录和同一事务回执恢复。制品与 OceanBase 复测一致。 [发布夹具](../../../tests/gbase8a/Gbase8aPublicationAcceptance.java)

AC-UX-14 GBase 8s V8.8 AEE 3.6.3 与 JDBC 3.6.3.32 接收 MySQL 8.4.13。控制台和 CLI 把表改名限制在同一个日志库，并保留默认路由。真库覆盖精确类型、生成列值、无主键重复、引擎停启、Worker 强制重启和约束错误后的原事务重放。制品 `e6327c9e2b9a998114495b2984dd43defc8efbf81e69c76e695f412d2b683d57`。 [真库夹具](../../../tests/gbase8s-pipeline.py)

AC-UX-14 MySQL 8.4.11 → PostgreSQL 17.12 两个订阅共用日志库与回执 Schema。人为降低同伴目标回执时拒绝改路由。修复后通过索引冲突回滚、正向切换、重试和反向回退。移动表及同伴表的 OID 保留，依赖视图与原快照继续可用，两条订阅均从原序号 1 续传到 2。制品 `d50de8da02c4ea1d2de4d46b6c2819612941441a466be6b4ddd6151b2d3a95ac`。 [真库夹具](../../../tests/postgres-hash-shards.py)

AC-UX-02 GBase 8c V6 S1.3.0B19 PG 模式用制品 `e6327c9e2b9a998114495b2984dd43defc8efbf81e69c76e695f412d2b683d57` 写出真实 `rm3_sink_` 回执和旧归属表。新版用普通同步角色识别旧对象、拒绝活动租约、改名和回退，保留回执 OID 与原快照。迁移后原任务从确认序号 1 续传到 2。新版制品 `d50de8da02c4ea1d2de4d46b6c2819612941441a466be6b4ddd6151b2d3a95ac`。 [真库入口](../../../tests/gbase8c-pipeline-run.sh)

AC-UX-14 单机控制台在 MySQL 8.4.11 → PostgreSQL 17.12 双目标档案切换同库表路由。仅允许有权限的管理员提交路由变更，拒绝混入其他配置修改。测试在 PostgreSQL 提交后、本地配置发布前强制重启。控制台通过原回执识别已提交的切换并发布候选配置，保留目标表 OID、同伴确认和快照。手动启动后由确认位点 2 续传到 3。制品 `5e23a776e3a03293f0482c3d59344f0bb2f70564d1a31ad580bfd08d36f4493a` 通过 219 项控制台测试。 [真库夹具](../../../tests/postgres-hash-shards.py)

AC-UX-11 SQL Server 2025 17.0.5065.9 → Redis Streams 7.4.2：使用 20 位十六进制 CDC 提交 LSN 和源库 GUID。测试只重放起点之后同一事务的两行，Worker 重启后从原日志续传第三行。错误库 GUID、超前于捕获和清理后不可恢复的起点均被拒绝，目标没有收到消息。通过 220 项控制台测试。制品 `8a8caebfc0edafab7d10dc9a1bfe5a8a1eab44924196511d25924d4718de65d2`。 [SQL Server 真库夹具](../../../tests/sqlserver-historical-start.py)

AC-UX-02 Ratis 集群控制台日志迁移使用制品 `4e9d1f341d35db35af22e86601eb7a9eddd83347d8e9357eaa62a3f79be5f205` 和 MySQL 8.4.13 → PostgreSQL 17.12。另一节点识别已停止任务的旧布局，所属节点挂起后第三节点提交迁移。所属节点重启后完成改名，其他入口重放同一持久回执。物理表 OID、目标确认位点和日志代次保持一致，新事务恰好推进一个序号。此项通过 `tests/ratis-worker-recovery.py --journal-migration` 复现。

AC-UX-14 使用制品 `cfeedaa6ba2ba57da6658f7f895572794e92014a580417456ce482130dd95f98` 验证从 Ratis 非所属节点预检并提交 PostgreSQL 同命名空间的表改名。测试拒绝会改变集群资源归属的路由，验证所属节点完成操作、远程配置更新、目标表 OID 不变和原位点续传。

AC-UX-15 使用同一制品复验 PostgreSQL 原生分表和双库分片。内嵌 H2 和外部 PostgreSQL 日志均通过改键、局部提交、重启和原回执重放。按行分片的验收条件保持不变。它复用已验证的新任务表级路由。已有表的在线路由切换和其他目标的路由兼容性继续由 UX-14 验收。

AC-UX-14 制品 `c3faa9b6589abfaff734a87047aab2d9861bbe87585d65220fbe52f35f204449` 在 MySQL 8.4.13 → PostgreSQL 17.12 完成 Ratis 跨 Schema 切换。目标被其他任务占用时拒绝切换。数据库回滚后释放本次操作的临时预留。目标在所属节点断线期间保持预留，竞争任务被拒绝，原节点重启后复用已接收命令完成切换。原表 OID、目标确认位点和日志代次均保留，恢复后恰好确认新增的一笔事务。已登记过的永久资源声明仍维持原有保留语义。

AC-UX-11 制品 `a4d8c2d6076f0be3430336ca1f517be341bad89a5deba47d737aecdbc9b575f9` 在 PostgreSQL 17.12 → Redis Streams 验证显式 LSN。专用 pgoutput 槽先保留确认点，之后的一个事务包含两行。任务仅投递起点后的完整事务，重启按原任务日志续传。测试拒绝错误系统标识或时间线、不存在的专用槽、未确认的上界、已超出保留窗口的起点和不匹配的历史行结构。普通自动建槽增量档案同时通过，224 项控制台测试通过。

AC-UX-11 制品 `3efa0baa14ab6d0bce6776c709a6b740536fccc43befe0ca6c22be8b6c9bba16` 使用 MySQL 8.4.13 → SQL Server 2025 17.0.5065.9 验证已有表仅增量。缺表或不兼容约束会阻断核验，同行数差异回滚全部归属与回执。PostgreSQL 同伴正常投递。持锁期间独立写入超时。修复后重放同一个跨表事务，随后日志回收快照正文。重建 Worker 后保留两个快照 ID 并沿原回执续传。 [真库验收](../../../tests/table-routing-native.py)

AC-UX-11 制品 `bc1243e437ceef28e59fbc370f09bb46baa5d3e4bc361bda57617ebbcde16210` 在 MySQL 8.4.13 → 金仓 V009R001C001B0025 PG 模式验收既有表仅增量。检测到行级安全或同行数数据差异时没有写入归属和基线回执，PostgreSQL 同伴可以继续。修复后只应用保留的跨表事务，重建 Worker 后保留两个快照 ID 并从原回执续传。 [真库验收](../../../tests/table-routing-native.py)

AC-UX-11 制品 `bc1243e437ceef28e59fbc370f09bb46baa5d3e4bc361bda57617ebbcde16210` 验收 MySQL 8.4.13 → openGauss 7.0.0-RC3（f08516a2）既有表仅增量。错误引擎连接预检拒绝。行级安全与同行数差异阻止归属与快照回执写入，PostgreSQL 同伴继续提交。修复后投递原跨表事务，重建 Worker 时保留原快照 ID 和回执。 [真库验收](../../../tests/table-routing-native.py)

AC-UX-11 制品 `bbe75ec3d6fc85886cb027d6915c21db1b5d99dfbc8551ee8559daf7106a0ac5` 验收 Oracle 26ai Free 23.26.4.0.0 → Redis Streams 7.4.2 的显式起点。连接检查准备归档读取下界，跨起点事务的两行在同一事务投递。后续手选 SCN 只收到该点之后的提交。重启复用原日志和消息 ID。验收覆盖早于准备位点、超前、尚未封闭归档、错误 PDB 标识、表结构变化和归档目录有记录但文件缺失的拒绝，归档恢复后重新通过检查。 [真库夹具](../../../tests/oracle-source-probe.py)

AC-UX-11 同一制品 `bbe75ec3d6fc85886cb027d6915c21db1b5d99dfbc8551ee8559daf7106a0ac5` 验收 MySQL 8.4.13 → GBase 8c V6 S1.3.0B19 PG 模式既有表仅增量。普通写入账号使用立即尝试的表锁完成两表核验，行级安全或同行数数据差异时不记录归属，PostgreSQL 同伴继续。修复只重放原跨表事务，重建 Worker 后保留两个快照 ID 和原回执。 [真库夹具](../../../tests/table-routing-native.py)

AC-UX-11 在 PostgreSQL 17.12 和 Redis 8.0.2 上向已有任务追加 Redis Streams 仅增量目标。夹具将标准化的 MySQL GTID 事务送入真实日志和投递器。命令拒绝活动写入者和积压，注入失败时回滚，保留旧目标快照及回执。新目标保留尚未读到的增量，重启仅收到切点之后的两笔事务及表结构事件，新旧目标均到达序号 3。重复命令返回原切点 1。[实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-11 在同一 PostgreSQL 17.12 日志档案离线追加标准 Kafka 3.9.0 KRaft 目标。真实 Broker 在迁移提交后仍没有主题，Worker 启动才创建专用主题并按顺序发送表结构及切点之后的两笔事务。验收活动租约、积压、事务回滚、旧回执、独立保留及重启。同一批次复验 Redis 8.0.2 通过。输入为送入真实日志的标准化 MySQL GTID 事务。[实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 的 PostgreSQL 切换预检及命令都会拒绝没有物理变更、涉及多目标物理迁移或更改源表范围的草稿。实际切换继续锁定日志并核对原始回执。31 项切换与配置测试通过。跨存储和既有分片表切换仍待单独验证。[聚焦测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/PostgresRouteCutoverTest.java)

AC-UX-02 的 `review-clickhouse-data-layout` 检查已停止的单机 Atomic 任务。真实 H2 日志和独立 HTTP 夹具验证原回执、视图定义、数据表 UUID、名称冲突、活动租约拒绝及重复检查。ClickHouse 25.8.33.6 Atomic 实库修正后台池限制后通过。旧物化表和业务视图保留原 UUID 及三行记录，原回执改名保留 UUID，再次预检发现目标名称占用及视图与元数据的迁移需求。发布沿原回执从 1 续传到 2。物化数据表实际改名仍待验收。[预检夹具](../../../runtime/src/test/java/io/github/rivomesh/cdc/ClickHouseDataLayoutReviewTest.java)

- UX-02 · MySQL 8.4.13 → Oracle 26ai Free 23.26.4.0.0 已验收同一管理 Schema 的两个订阅。迁移及回退可从中途继续，保留五张表和主键索引的对象标识、原目标快照与回执。Worker 重启后继续 CDC，回执推进后旧回退证明被拒绝。七项原生检查通过，临时夹具已移除。 [Oracle fixture](../../../tests/oracle-target-run.py)

AC-UX-11 在 PostgreSQL 17.12 共置日志上离线新增 Artemis 2.57.0 专用队列。实测发布端重新连接后从切点 1 投递表结构及两笔完整事务，保留原目标回执。投递前后分别验证已登记队列或回执丢失时拒绝投递。Redis 8.0.2、Kafka 3.9.0 回归通过。夹具向实际日志输入标准化 MySQL GTID 事件。[真库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-02 的单机 Atomic 预检生成确定性计划摘要，绑定回执边界、业务视图与数据表 UUID、定义、登记记录及冲突对象。九项 JDK 21 测试验证刷新、漂移和重启；实际改名仍需验证视图、数据表与元数据之间的可恢复切换。[预检测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/ClickHouseDataLayoutReviewTest.java)

AC-UX-11 为共置 PostgreSQL 17.12 日志离线追加独立 JetStream 2.11.8 目标。发布进程在投递前重连，沿切点 1 投递表结构及两笔完整事务，七条事件有序到达。验证缺失回执、丢失已登记流、同名流替换和曾经写入后清空的拒绝行为。输入为标准化的 MySQL GTID 事件，Broker 进程未重启。[实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-11 的 `review-add-target` 用 PostgreSQL 17.12 只读快照核对现有任务。实测目标回执行持锁、Broker 不可达、原元数据保持、输入错误脱敏及预检后 Worker 启动时正式操作拒绝。Redis 8.0.2 原切点续传回归通过。[实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 的配置预检细化共置 PostgreSQL、修改范围、分片及停止 Worker 的说明。迁移受阻时界面显示原因，原配置修订保持。跨存储及已分片对象的实际迁移仍需要恢复验收。[路由测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/PostgresRouteCutoverTest.java)

AC-UX-02 ClickHouse 25.8.33.6 Atomic 的独立实库实验验证了底层表改名、普通视图拒绝 `MODIFY QUERY`、视图原子交换及 SCHEMA 登记变更。改名与视图交换之间存在读取空档，任一中间阶段启动 Worker 都会拒绝推进。完整变更后，独立进程沿原回执从 1 续传到 2。上线前仍需验证持久化的中断恢复、回退与依赖对象。[实验夹具](../../../runtime/src/test/java/io/github/rivomesh/cdc/ClickHouseDataRenameExperiment.java) · [ClickHouse EXCHANGE](https://clickhouse.com/docs/reference/statements/exchange)

AC-UX-14 的三节点 Ratis 实库使用 MySQL 8.4.13 → PostgreSQL 17.12。已有分区父表移到同库另一 Schema，验收叶分区和候选命名空间的占用冲突、事务失败回滚、归属节点强制终止及原命令回执恢复。原分区边界、父表和叶分区 OID、业务视图、所有权、原快照和回执保持。复跑从原日志代次确认一笔增量。[集群夹具](../../../tests/ratis-worker-recovery.py)

AC-UX-11 单机控制台以 PostgreSQL 17.12 和 Redis 8.0.2 验收新增目标。覆盖预检起点和修订校验、越权和占用拒绝、提交后配置发布中断及从保存的原申请重放。原任务保持停止，旧目标快照及回执保持，重启投递时只收到七条切点后的结构与事务事件。该测试在同一 JVM 内重新打开控制器。 [原生夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-02 使用 ClickHouse 25.8.33.6 Atomic 真库和封存的预期对象，依次识别底层表、普通视图以及 SCHEMA 更新状态。暂停回执表后台合并可稳定验证 `MUTATION_PENDING`。CLI 判定临时视图清理后，独立发布进程沿原回执从 1 续传到 2。物理变更仍由实库夹具执行。 [实库夹具](../../../runtime/src/test/java/io/github/rivomesh/cdc/ClickHouseDataRenameExperiment.java)

AC-UX-11 三节点 Ratis 和 PostgreSQL 17.12 验证从 B 查询 A 的新目标预检，结果与 A 一致。原生表锁阻塞时，第三个节点仍可读取任务，预检在八秒预算内返回受阻状态。验证查看者、过期修订及集群应用拒绝，原存储元数据保持。 [实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-11 三节点 Ratis、PostgreSQL 17.12 和 Redis 8.0.2 验证集群应用。B 受理后 A 提交 PostgreSQL 切点，模拟配置发布不成功。C 上的竞争任务在恢复之前及之后都被拒绝。A 重启后从同一命令发布配置及回执，原目标快照和回执保持，新 Stream 收到七条切点后的记录。真实 Kafka 3.9.0 的两个入口能指向同一 Broker，因此只返回预检，应用令牌不签发。 [实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 PostgreSQL 17.12 验证单个及批量叶分区 Schema 搬迁。第二张表索引冲突时整批回滚。三节点 Ratis 验证失败释放预留、所属节点退出期间两个候选 Schema 仍被保护、恢复后沿原位点确认一次。单机控制台另行验收原生哈希父表及派生叶表一起改名，保留表、索引、约束和视图身份。意外新增索引时拒绝认领原迁移回执。 [集群夹具](../../../tests/ratis-worker-recovery.py) · [分区实库夹具](../../../tests/postgres-hash-shards.py)

AC-UX-02 使用多个 JVM 验证封存、创建并观察本地 H2 `MAINTENANCE`、拒绝源和目标恢复、解除门禁。真实 ClickHouse 25.8.33.6 验证写入账号禁止新登录后，已认证请求在 `system.processes` 为零时仍能继续提交。只读停写核查识别残留 HTTP/TCP/MySQL/PostgreSQL 连接、异步写入与未完成 mutation。精确对象、原回执及后台工作均符合时才返回 `OBSERVED_CLEAR`。物理变更继续单独验收。 [维护门禁测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/ClickHouseDataLayoutReviewTest.java)

AC-UX-02 独立 ClickHouse 25.8.33.6 Atomic 真库夹具使用由产品生成并封存的草稿，验证临时视图 UUID、七个可观察阶段、回退到原布局后解除维护，以及原确认序号和回执表身份保持。前向终态下产品继续保持维护。夹具内另行验证独立发布 JVM 沿原回执从 1 推进到 2，数据库重开后保留三行业务数据。 [ClickHouse 操作说明](../../zh-CN/clickhouse.md)

AC-UX-14 哈希父表改名档案在三节点 Ratis 完成 15 项实库检查。最后一个子分区改名时所属节点被终止，事务回滚。节点重启重放同一已受理命令，保留原表、分区边界、索引、约束、视图、快照和回执。通过原依赖视图核对一笔续传 CDC。 [集群夹具](../../../tests/ratis-worker-recovery.py)

AC-UX-11 以原生 PostgreSQL 17.12、Artemis Core 2.57.0 和三节点 Ratis 验证集群应用新目标。使用规范化 MySQL GTID 测试事务。覆盖所有者重启核对数据库提交、同 Broker 地址别名的队列隔离、Broker 进程强杀并从原存储重启、原回执确认、七条切点后事件，以及删除原生回执后的保护。 [实库夹具](../../../tests/roles/TargetAdditionNative.java)
AC-UX-02 达梦 8.1.4.80 实库使用原切点计划识别未改名、两种部分改名及完整名称布局。实际确认到原序号 2 后，旧计划被拒绝。`DDL_AUTO_COMMIT` 两种档案分别验证默认改名提交、静态模式最后一步回滚及前两次 DDL 之间的提交。实际名称变更由一次性测试夹具执行。 [达梦真库夹具](../../../tests/dm/DmTargetLayoutReviewNative.java)

AC-UX-11 三节点 Ratis、NATS JetStream 2.11.8 和 PostgreSQL 17.12 预检识别停止任务用其他入口配置的同名流和主题范围重叠。未发现冲突时保留待确认，且未创建 Broker 流或写入日志。独立三节点试验核对了别名无关的拟议资源记录和领导节点故障恢复。普通任务初次归属和存量回填还需统一接入权威清单后才能开放集群应用。 [新增目标夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 PostgreSQL 17.12 两个实际数据库通过跨库预检和导出计划复核。使用适配器写出的真实日志和回执。验证同行数不同内容、物理同库别名、错误归属、原回执变化和跨快照切点变化。独立 JVM 检查文件摘要、两份配置及最新切点，拒绝篡改、覆盖和过期计划。两端业务行与同步元数据保持。 [跨库夹具](../../../tests/postgres-cross-database-route.py)

AC-UX-02 达梦 8.1.4.80 夹具每次确认 DDL 后立即结束改名 JVM。三个独立观察进程读取同一计划识别各阶段，其中第一步后重启数据库并保留原数据卷。反向恢复保持原对象 ID、快照与回执。Worker 从原序号 1 推进到 2，之前的计划随即被拒绝。 [实库夹具](../../../tests/dm/DmTargetLayoutRestartNative.java)

AC-UX-11 单机 ActiveMQ Classic 5.19.12 使用真实 KahaDB。CLI 从原 PostgreSQL 切点新增订阅，并接续只创建了空事件队列的初始化。强制终止 Broker 后重启原存储，确认切点后的 7 个事件及对应 JMS 回执。已有历史、回执丢失和同名替换的情况均阻止追加或续传。原 PostgreSQL 快照和回执保持。 [新增目标夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 两套同一宿主机上的独立 PostgreSQL 17.12 实例验证预备事务实验。原端先准备或两端准备后可回滚至原切点。持久决定后两实例异常重启仍保留写入隔离。新端确认后再次重启可复核原生回执，再提交旧端并由实际适配器向新端从序号 1 续传到 2。正式切换入口仍等待持久决策与未决事务处理。 [独立实例夹具](../../../tests/postgres-cross-database-route.py)

AC-UX-11 PostgreSQL 17.12、三节点 Ratis 与 ActiveMQ Classic 5.19.12 实测集群应用。不同入口签名提交同任务及别名目标时，只有一个变更可进入。独立任务使用自己的事件及回执队列。数据库提交后所属节点重启，原切点和已有回执保留。KahaDB 原存储重启后，停机期间积压续传。 [集群夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 打包管理端在单机和三节点 Ratis 的纯投票入口执行 PostgreSQL 17.12 跨库只读预检。所属节点按已保存修订恢复凭据引用，报告和 CLI 完全一致。拒绝查看者与过期修订，业务行、原日志序号、候选元数据和已保存配置保持。 [管理端实库夹具](../../../tests/postgres-cross-database-route.py)

AC-UX-02 达梦原生验收验证可观察到新版回执、混合布局或归属名冲突时，Worker 在初始化旧命名前拦截。普通所有者无需新增原始目录授权，可使用原权限初始化和读取。最终委派分支使用打包制品在达梦真库复验。已有委派权限保持原回执，受限目录查不到占用时保存原运行方式，而授予保留名称视图的 SELECT 后触发拦截。 [实库夹具](../../../tests/dm/DmTargetLayoutAdmissionNative.java) · [授权兼容测试](../../../runtime/src/test/java/io/github/rivomesh/cdc/DmTargetLayoutAdmissionTest.java)

AC-UX-11 Kafka 4.1.2、PostgreSQL 17.12 和三节点 Ratis 以 SASL_SSL/SCRAM 只读账号预检固定物理 Topic。覆盖已有归属、清空后仍使用过的位点、同名替换、多个分区、越权、旧修订和伪造应用。核对时查询持久及暂存归属；Broker 和业务日志保持。 [原生夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 单机离线跨库命令在两套 PostgreSQL 17.12 实例通过 11 项原生验收。覆盖两端持久占用、双库重启、预备事务身份重用拒绝、双端准备后取消、决议缺失和篡改保护、提交结果丢失及旧暂停恢复请求。目标提交以后重新核对业务数据与原回执，再提交原库。实际日志和目标适配器从序号 1 续到 2 且只写候选表。此夹具的 MySQL 位置为合成输入。 [执行夹具](../../../tests/postgres-cross-database-route-execution.py)

AC-UX-14 制品 `e9bfb90db19e87e38aca86fdc42336dba121826cea219f4bb9c82daca9a81e6b` 使用真实 MySQL 8.4.13 和两套 PostgreSQL 17.12 跑通原 Worker → 隔离切换 → 候选 Worker。序号 1 的标准化内容按正常流程回收，原生回执保留。原 Worker 停在保留了可复核内容的序号 2。候选端提交后强制中止，MySQL 继续写入。候选库重启和切换重试后，原快照保持，真实 GTID 与序号推进到 4，新增和修改只进入候选表。 [真链路夹具](../../../tests/postgres-cross-database-route-mysql-native.py)

AC-UX-14 管理端跨库预检导出规范 JSON 和完整文件摘要。单机及三节点 Ratis 从 HTTP 获取原始字节，独立 CLI 使用同一摘要复核原切点和配置。Chrome 验证导出按钮的双语布局，DOM 验证文件名与文件内容。 [真库夹具](../../../tests/postgres-cross-database-route.py) · [浏览器](../../../tests/ui/browser-workspace-accessibility.mjs)

AC-UX-02 打包 Worker 使用真实 PostgreSQL 17.12 → 达梦 8.1.4.80。H2 已同步维护锁，原目标写入代次被隔离。故障夹具终止每一阶段的协调器并重启达梦，沿同一摘要依序恢复。原生表 ID、快照和回执保持，业务表同名替换、H2 代次变化和意图丢失均被拒绝。新布局下实际 CDC 从序号 1 续到 2。普通和委派账户的旧布局回归通过。 [原生执行夹具](../../../tests/dm/dm-target-layout-execution.py)

AC-UX-11 Pulsar 4.0.14 单机追加实测。原 PostgreSQL 快照和回执保留。强制替换 Broker 和 BookKeeper 进程后，原账本回执恢复，停机积压续传，共 7 条切点后事件。同名替换、已有历史、已登记 Topic 缺失及原生回执缺失均拒绝续传。 [实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-14 三节点 Ratis 使用真实 PostgreSQL 17.12 从纯投票入口请求所属节点的跨库恢复核查。候选已提交而原端仍受预备事务隔离时返回两侧证据，过期修订和查看者被拒绝。缺失凭证和其他迁移占用作为阻塞返回。执行仍由原单机协调器持久决策控制。 [实库夹具](../../../tests/postgres-cross-database-route-recovery.py)

AC-UX-02 OceanBase CE 4.3.5.6 MySQL 租户验证跨库三表 RENAME。最后一个名称冲突时原三表保持，成功改名及反向改名保持原生表、对象和 Tablet 标识。持有另一会话的行锁时需要等待。一次释放后继续，复测未在 20 秒内完成。因此保留能力证据，既有 Worker 的迁移准入维持原有规则。 [OceanBase RENAME 手册](https://en.oceanbase.com/docs/common-oceanbase-database-10000000000871598)

最终开发制品在两套 PostgreSQL 17.12 和三节点 Ratis 复跑跨库恢复。6 项场景通过，包含候选已提交而原端仍隔离、其他迁移占用、损坏凭证、旧修订和越权拒绝。 [实库夹具](../../../tests/postgres-cross-database-route-recovery.py)

AC-UX-14 三节点 Ratis 从纯投票入口提交了同一 PostgreSQL 17.12 实例内的离线双库切换。实测拒绝查看者、未确认停写和篡改审批。原节点在旧库 PREPARE 后遭强制终止，两侧占用保持并拒绝竞争任务。原节点挂载同一目录重启后核对同一请求、提交并发布候选配置，保留快照和日志代次。实库日志和目标适配器以合成 MySQL 位点从序号 1 续到 2，新记录仅写候选库。独立 PostgreSQL 实例的只读核对和单机离线恢复也通过回归。同版 `rivomesh-dev` 制品 `8ec7e2a22066b19c3e49d98d56ddca7686c3cfc8e594e97ab0a187d4a6313ffa` 在 JDK 21 复跑通过。 [实库夹具](../../../tests/postgres-cross-database-route.py)

AC-UX-14 两个独立 PostgreSQL 17.12 系统和三节点 Ratis 验证跨实例切换。分别在原端预备、候选提交后终止原执行节点并移除其数据目录。多数派把同一请求交给另一执行节点，两端占用持续有效，候选提交凭证和原端预备事务被正确识别。原快照及日志代次保留，按合成 MySQL 位点从确认 1 续传到 2，新记录只写新库。 [实库夹具](../../../tests/postgres-cross-database-route.py)

AC-UX-14 额外覆盖两种接手结果。候选预备事务编号已保存但原生 PREPARE 未完成时，另一执行节点回滚原端，从确认 1 在旧目标续到 2。命令已接受但未登记原生意图时，删除原节点目录并以同一 ID 重新登记，另一执行节点仍从已确认配置完成切换，在新目标续到 2。 [实库夹具](../../../tests/postgres-cross-database-route.py)

AC-UX-14 在真实 PostgreSQL 17.12 上验证了同一 Schema 内将两个测试叶分区扩为四个的可行性。既有叶级写入拒绝迁移锁。迁移期间父表和叶分区写入被拦截，无关表仍可写。复制完成后终止事务，原布局、行和夹具回执全部恢复。叶级视图依赖阻止替换。实测 `DROP RESTRICT` 会移除显式发布的成员资格，生产准入在替换前检查该依赖。成功提交后父表、视图和父索引 OID 与原数据保持，叶分区 OID 更新，夹具元数据原子写入。 [可行性夹具](../../../tests/postgres-hash-reshape-feasibility.py)

AC-UX-14 打包制品 `bfa7acc5063a20319b6a8f0d61560f02cbab85c9c7b9b97ed7ee976c26994d3e` 在 MySQL 8.4.13 和两个独立 PostgreSQL 17.12 实例间交换既有分片。CLI 使用普通建表账号，校验评估摘要，拒绝活动 Worker、冲突会话、决议文件缺失、已提交后撤销、篡改的原生见证以及远端数据和回执变更。准备和回滚中断后沿原状态恢复。远端先提交，两个 PostgreSQL 进程分别异常重启后恢复同一决议。表、索引、原日志切点及快照仍可用，候选 Worker 写入改键数据，经重启推进两个目标至确认 3。更广的分片拓扑与 Ratis 编排单独验收。 [打包制品真库夹具](../../../tests/postgres-bucket-exchange-native.py)

AC-UX-14 单机 CLI 四库扩容 `eb9a39f9f800a5ec4fbdc2e1bfa9af312f074892f3975dba8d4b32014edbb3af` 在原有两个 PostgreSQL 17.12 实例各增加一个数据库目录。MySQL 8.4.13 真库覆盖已有源位点和快照、四方准备和回滚中断、一个新目录提交后两个实例异常重启，以及同一决议恢复。评估拒绝已占用目录和同结构换表，恢复拒绝缺失的决议和篡改的见证，也拒绝内容相同但物理身份变化的回执表。释放前核对全部业务目标和回执。原日志在任一既有目录的场景均通过。已有任务保留原代次、对象和订阅，候选 Worker 跨库更新主键并在重启后让四个目标均续到确认 3。Ratis 编排另验。 [四库真库夹具](../../../tests/postgres-bucket-exchange-native.py)

AC-UX-14 三节点 Ratis 后端使用 MySQL 8.4.13 及两个 PostgreSQL 17.12 实例验证从两库扩至四库。纯投票入口提交绑定原修订的审批。已有源、日志及目标密码保持在原 `$rivomeshSecret` 路径，新目录使用各自的 SCRAM 账户。新目录提交一个后终止原执行进程并清空目录。竞争任务被拒绝，另一执行节点核对同一审批和八个原生阶段记录，原子发布新配置、资源摘要及审计回执。后续 `START` 和 `STOP` 正常，Worker 重启后四个目标从原快照及位点推进到确认 3。密封协调记录在终态发布后按命令修订清理。 制品摘要 `38f4c6e40ce221be57e485b70870779384b68c8a9a00f6cfe6c16d4551e2d8e8`。 [Ratis 真库 API 夹具](../../../tests/postgres-bucket-expansion-ratis.py)

AC-UX-14 PostgreSQL 17.12 原生 SQL 夹具把 257 行的哈希分片键由 `tenant_id` 改为 `customer_id`，维持逻辑表名和复合主键，记录新物理 OID。并发写入、视图、外键、发布及列授权拒绝交换。提交前终止会话恢复原状态。提交后确认前中断及 PostgreSQL 异常重启保留原采集切点、快照和已提交回执。旧读快照在更换父表或保留父表扩叶时均看到零行。专用库通过禁止新连接、等待既有读事务结束和保留唯一执行会话完成交换。异常重启仍拒绝新连接，由独立维护库恢复。夹具使用合成回执。 [可行性夹具](../../../tests/postgres-hash-key-replacement-feasibility.py)

AC-UX-14 单机 CLI 在 MySQL 8.4.11 → PostgreSQL 17.12 上更换真实任务的分片键。导出的审批绑定目标库、原快照、原回执和采集切点。真实主键更新通过新布局从确认 1 续到 2。提交前终止 CLI 并紧急重启 PostgreSQL，使用 `--abort` 核对原对象和数据后恢复连接。第二次在真实提交后、恢复连接前终止 CLI，数据库重启保留连接限制，重跑相同审批复核原生回执后恢复连接。257 行、逻辑名称、复合主键、日志位点和快照保持，父子表和索引 OID 更新。另用独立 JDBC 进程验证隐藏在活动视图之前的启动会话排空、复连窗口禁止业务账号、未完成预备事务拒绝及过期审批拒绝。制品摘要 `979a5209e7a8eb87b4f5a6447388a020e3bdab50e26025d2c4d2abd5cae3691f`。 [真实 Worker 夹具](../../../tests/postgres-hash-shards.py) · [连接恢复夹具](../../../tests/postgres-rekey-admission.py)

AC-UX-14 三节点 Ratis 执行专用 PostgreSQL 17 换键。纯投票节点将已停止任务的脱敏草稿送往原执行节点预检。伪造的审批被拒绝且目标保持开放。有效审批完成原生提交后、恢复连接前终止原节点并紧急重启 PostgreSQL。另一有凭据的执行节点自动领取同一请求，核对原位点和数据库回执，恢复连接并发布候选配置。原节点的数据目录保留。真实 MySQL 8.4.11 → PostgreSQL 17.12 Worker 保留快照，用新分片键从确认 1 续到 2。制品摘要 `afc27a12e6a9e82a7543525f968fc4236112058855d4cbf79888481abb527586`。 [真库 Worker 和投票入口夹具](../../../tests/postgres-hash-shards.py)

AC-UX-14 合并制品增验原执行节点目录不可访问。两名幸存投票者保留原审批，由可执行节点核对原生提交回执，恢复连接并发布变更。真实 Worker 沿原快照从确认 1 到 2。控制台专项测试核对预检、维护确认、编辑后弃用旧审批及丢失响应时复用请求。整套 288 项界面测试和打包 Chromium 冒烟通过。制品 SHA-256 `69cc7db9cc00efea12785b85f32eb712152988822520a5c115d9a0ba6fbe384c`。 [真库夹具](../../../tests/postgres-hash-shards.py) · [控制台测试](../../../tests/ui/console.test.mjs)

AC-UX-14 同一合并制品复验二十万行单机分段和四库扩容。分段分别执行撤销和发布，覆盖缺失回执、暂存变化、提交后数据库重启和确认 2。四库扩容验证部分提交后按原审批复核，MySQL Worker 沿原快照将四路确认推进到 3。RabbitMQ 4.3.8 的单 Broker Ratis 离线追加也以此制品完成回归。制品 SHA-256 `69cc7db9cc00efea12785b85f32eb712152988822520a5c115d9a0ba6fbe384c`。 [分段夹具](../../../tests/postgres-hash-shards.py) · [四库夹具](../../../tests/postgres-bucket-exchange-native.py)

AC-UX-14 MySQL 8.4.13 → PostgreSQL 17.12 单机及三节点 Ratis 实测两叶扩四叶，真实快照共 100,000 行，包含 NULL 和多字节文本。规范化字节数为 85,810,335，切换后叶分区及索引为 99,123,200 字节。第 100,001 行触发拒绝。回执写入失败回滚布局。三节点 Ratis 在 PostgreSQL 提交后终止所属节点，紧急重启数据库，在恢复发布前保留资源占用。两条配置路径均复核原快照、父表及数据，真实 Worker 沿确认 1 续到 2 并将主键更新写入新叶分区。在 10 核、16 GiB 内存的 Apple M1 Pro 主机上，单机命令耗时 4.181 秒，含 JVM 启动。制品摘要 `32dd0a26ec86fc61317a7e06cdb489fba984de86b70bd4e7c80a6364baff8b3d`。 [真库 Worker 夹具](../../../tests/postgres-hash-shards.py)

AC-UX-14 原生 PostgreSQL 17.12 分段演练将 200,257 行、151,080,863 字节的规范化数据写入四个候选分区。即时重启保留已提交的范围回执并撤销未提交区段，修改暂存行导致原回执核验失败。发布前崩溃时原父表仍挂载旧分区，候选区段仍可再次核对。成功发布后，异常重启保留父表、父索引、视图和合成的日志切点。在同一本机夹具中，末次 DDL 和切点提交耗时约 0.068 秒，整段维护窗口包括复制及核对。产品执行状态和真实 Worker 续传另验。 [原生分段夹具](../../../tests/postgres-hash-reshape-feasibility.py)

AC-UX-14 单机 CLI 在 MySQL 8.4.11 → PostgreSQL 17.12 实测同键 2 扩 4，真实 Worker 快照包含 200,257 行。第二个区段提交前杀死进程并紧急重启 PostgreSQL，已提交区段保留。删除区段回执及更改暂存行均被拒绝。原生发布完成后、恢复访问之前再次终止并重启。重试复核同一审批、分区及内容，再恢复连接。父表、索引和视图的原生身份保持，真实主键移动沿原快照和日志从确认 1 续到 2。另一次中断后明确撤销，验证关闭的数据库恢复访问、暂存对象移除、原 Worker 沿原布局续到确认 2。验收制品 SHA-256 为 `bb4e9b682f912fa61d6cb4770dc4c53c4dce6f51ffca2e0dac2c464547f8b1be`。 [真库 Worker 夹具](../../../tests/postgres-hash-shards.py)

AC-UX-14 在真实 MySQL 8.4.11 → PostgreSQL 17.12 链路中完成有界的既有哈希布局扩分区。拒绝并发叶级会话、叶级发布、直连视图、自定义列属性、占用分区名和超限复制。末尾回执冲突使 DDL、归属和指纹全部回滚。成功切换保留父表、父索引、视图、原快照及 257 行数据。重放核对新旧叶分区原生身份，并拒绝提交后数据变化。三节点 Ratis 从纯投票入口发起，PostgreSQL 提交时所属节点注册表暂不可写，数据库紧急重启后保留新布局。所属节点退出期间拒绝竞争任务。原节点重启后复核同一请求，真实 Worker 保留原快照，将更新后的键写入新叶分区并续到序号 2。制品摘要 `a58b55b649f95cd7828f13faa8665ad0ffba1d709442c01eccbf439e4d5906fd`。 [单机及三节点夹具](../../../tests/postgres-hash-shards.py)

AC-UX-14 MySQL 8.4.11 → PostgreSQL 17.12 同 Schema 分区数矩阵通过 2、4、8 之间全部六个方向。旧制品生成最初的 2 扩到 4 回执，新制品重放时复核成功。8 缩到 4 在末尾失败后恢复所有原叶分区及归属，真实八分区 Worker 续到序号 3，再取切点重试。另一个有相应权限的 Worker 使用了退役表名，重放保留新归属，后续扩容拒绝占用的名称。最后一次 8 缩到 2 经历 PostgreSQL 紧急重启及提交后所属节点退出，原 Ratis 节点恢复后发布已有请求，真实 Worker 保持原快照并续到序号 4。10 项路由单测通过。制品摘要 `d35102886eb67e61d3b30162b1a7ae600f7d90c82bfe2a82e73bbddf22c66ca8`。 [真库分区矩阵](../../../tests/postgres-hash-shards.py)

AC-UX-14 MySQL 8.4.11 → PostgreSQL 17.12 验证同库跨 Schema 的 2 扩到 8 和 8 缩到 2。系统核对新 Schema 及归属表的所有权。末尾回执失败时回滚新 Schema、归属及分区。真实 Worker 将主键更新写入跨 Schema 的叶分区，从原快照续到序号 4。三节点 Ratis 缩容在 PostgreSQL 提交后终止执行节点并紧急重启数据库，离线期间拒绝另一任务占用旧 Schema。原节点恢复后用同一请求发布新布局并释放仅旧布局的业务归属，另一任务随后成功占用。原 Worker 继续写入替换后的 Schema 并续到序号 5。12 项专门测试通过。制品摘要 `9c658863f8064da57288f4cb4b1d1e3846c15f4b730a5d45df3e9b0a9491dc55`。 [真库跨 Schema 夹具](../../../tests/postgres-hash-shards.py)

AC-UX-14 同键分区调整覆盖 2 至 32 的配置范围，拒绝 1 和 33。MySQL 8.4.11 → PostgreSQL 17.12 实测从 3 个叶分区扩至 32 个不同 Schema，保留父表、父表索引、视图和 257 行数据。末尾失败回滚新建 Schema 和归属。成功后 Worker 续到序号 2，并将主键更新写入新叶分区。三节点 Ratis 从 32 缩至 3 时，PostgreSQL 提交后终止执行节点并重启数据库，旧 Schema 在恢复发布前禁止竞争任务占用。恢复发布后另一任务成功占用退役 Schema，原 Worker 保留快照并续到序号 3。10 项路由单测通过。制品摘要 `872b0fe40bce81c6faafc3cc0a5dab9a22c5b4762e1ae9d17c05aad7785429a0`。 [真库上下界夹具](../../../tests/postgres-hash-shards.py)

AC-UX-02 GBase 8s 8.8 与 JDBC 3.6.3.32 实测新任务生成无版本回执和归属表，保留快照身份，从原回执 1 续写到 2，重放同一事务仍只有一份数据。只有身份匹配的旧任务可以重开原回执 37。第二次改名冲突后第一次改名即使回滚仍保留，Worker 会拒绝该混合布局。反向改名恢复原生表 ID、回执和依赖视图。 [GBase 8s 原生夹具](../../../tests/gbase8s-target-layout-native.py)

AC-UX-11 三节点 Ratis 和 PostgreSQL 17.12 实测 Pulsar 目标追加预检。入口和所属节点核对同一停机切点。另一任务使用 Broker 地址别名指向同名 Topic 时，预检返回物理归属待确认，拒绝签发批准及提交伪造请求。单机离线档案有独立验收。 [实库夹具](../../../tests/roles/TargetAdditionNative.java)

AC-UX-02 达梦 8.1.4.80 在库所有者及普通账号自有 Schema 创建无版本名回执。达梦重启后，独立 JVM 保持原快照身份，从序号 1 续传到 2。混合归属、回执表缺失，以及已获日志确认后丢失所有目标回执和归属均拒绝重新创建。普通和委派账户的旧布局回归通过。 [真库夹具](../../../tests/dm/DmTargetFreshLayoutNative.java)

AC-UX-02 在 ClickHouse 25.8.33.6 Atomic、Doris 4.1.3 和 Hive 4.0.1 ACID 实库验证显式重建。先保留原任务、原日志和读入口，为新任务使用独立任务 ID、日志及目标命名空间。切换读入口前，暂停源写入并核对同一 GTID 集、已完成快照、目标回执和实际业务数据。大表按稳定键分段比较，保留 NULL 和重复行计数。只有核对通过且新任务重启后仍可续传，才切换读入口。需要回退时先确认原目标已追到新的有效切点。夹具验证原回执 1 和原对象保持，新任务从自己的快照及回执 0 开始，重启后准确应用到 2。原物理行版本随原存储保留。 [隔离重建夹具](../../../tests/analytical_layout_rebuild.py)

开发 Docker 制品 `b950a96f373ac991151df8c7968fc2935af0b277675713bb689e96b8e81812de` 通过 58 项 JDK 21 回归、277 项界面测试和 Chrome 验收。核对两条存量任务的断点与连接绑定。 [开发验证](../../../deploy/development/verify.py)

GBase 8s 同库表路由在缺省映射和显式映射中均拒绝把新旧保留回执名或归属名当作目标业务表。源表使用保留名称时可显式改名到普通目标表。

OceanBase CE 4.3.5.6 MySQL 租户的首次集成在创建 `rm_sink_job` 时发生过 JDBC 读取超时。后续真库复验通过无版本回执和归属的创建、关闭重开、权限核查及事务重放。新任务从序号 0 推进到 2，重复投递后仍只有两条业务行。历史任务保留原序号、事务哈希和所有权。不同任务、大小写不同的标识、其他订阅、混合布局及回执丢失均被拒绝。历史数据迁移使用保留原对象的显式重建流程。 [实库夹具](../../../tests/oceanbase-target-layout-native.py)

AC-UX-02 按华为文档进行分布式日志迁移模型验收。PostgreSQL 17.12 使用 RivoMesh 实际迁移命令核对两项任务共享的 19 张日志表。锁定及后续名称冲突均留下原布局。改名、回滚和重试保留表身份、依赖视图、原位点、标准化日志和发布回执。独立按 `pipeline_id` 的哈希分布模型验证分布键必须进入本地唯一键，重复标识被拒绝。两个任务分别从 1 续传到 2，一项任务推进后旧回滚凭据失效。Developer Edition 507.0.T1 B 模式的原生记录另行验证原 MySQL GTID 及 CDC 续传。商用 CN/DN 仍按实际站点验收。 [本地模型夹具](../../../tests/gauss/distributed-journal-model.py) · [华为分布键设计规范](https://support.huaweicloud.com/intl/en-us/distributed-devg-v10-gaussdb/gaussdb-12-0052.html)

AC-UX-02 旧 `GAUSS` 目标在 Huawei Developer Edition 507.0.T1 B 模式及 PostgreSQL 17.12 兼容夹具通过。已知单机档案验证引擎、拓扑和原任务身份。旧任务保持原生表 ID、快照和回执，新任务创建无版本名称，两种档案均从序号 1 续传到 2。目录混用、对象替换及残留快照或归属的回执丢失均拒绝启动。显式商用分布式写入与日志迁移继续按实机准入。 [原生夹具](../../../tests/gauss/GaussLegacyLayoutNative.java)

AC-UX-02 结项制品 `ad4e6c572215d833a4f882933af2772e51f2473e71c75bdeec8864bc25ebf239` 通过 82 项 JDK 21 测试、277 项界面测试及 Chrome 验收。Temurin 21.0.13 使用同一制品复跑 OceanBase 的建表、精确身份、重放和续传，以及华为分布式日志文档模型。开发 Docker 更新核对两条存量任务的断点和连接绑定。 [OceanBase 夹具](../../../tests/oceanbase-target-layout-native.py) · [高斯模型](../../../tests/gauss/distributed-journal-model.py) · [部署验证](../../../deploy/development/verify.py)

AC-UX-14 合并制品通过三节点 Ratis 四库扩容验收。原节点在部分提交后退出且目录不可访问，另一节点使用同一审批恢复。竞争任务拒绝，新配置和资源归属同时发布，真实 Worker 重启后四个目标均续到确认 3。界面专项测试覆盖四目标预检、确认及响应丢失后复用同一请求。52 项 JDK 21 专项测试、289 项界面测试和打包 Chromium 冒烟通过。制品 SHA-256 `38f4c6e40ce221be57e485b70870779384b68c8a9a00f6cfe6c16d4551e2d8e8`。 [实库夹具](../../../tests/postgres-bucket-expansion-ratis.py) · [界面用例](../../../tests/ui/console.test.mjs)

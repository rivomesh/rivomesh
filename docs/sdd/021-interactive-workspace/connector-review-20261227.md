# 连接器复制和数据工作区复核 · 2026-12-27

12 月 28 日更换运行制品，见[新一轮逐路径复测](review-24d9d7fc/README.md)。以下统计仅适用于 12 月 27 日制品。

[逐产品清单](review-5473d858/README.md)按打包应用和开发环境驱动读取，覆盖 47 个连接器标识、46 个源角色、46 个目标角色。RabbitMQ 队列源使用 RABBITMQ_QUEUE，发布使用 RABBITMQ，控制台会合并展示。同步日志角色另计。每个角色都检查了中英文说明。

## 12 月 27 日制品与历史登记

12 月 27 日开发环境加载了当日矩阵。按每个角色的全部路径计算，源端通过 43/46，目标端通过 44/46。部署前后核对了 13 个任务和 13 组绑定，没有跳过或自动切换采集路径。历史登记和静态声明仅供对照。

|源端路径类别|已通过 / 总数|仍缺实库证据|
|---|---:|---|
|原生日志、逻辑复制、数据库 CDC 和变更流|17 / 20|Db2、GaussDB、PolarDB|
|事务变更表|12 / 13|Db2|
|有序变更记录|11 / 11|无|
|消息消费|11 / 11|无|
|仅全量|2 / 2|无|

- 事务变更表在 DM、GBASE_8C、GBASE_8S、KINGBASE、MARIADB、OCEANBASE、TIDB 上已有通过实测的原生替代路径。CLOUDBERRY、GREENPLUM、H2_DATABASE、IBM_DB2、OSCAR、SAP_HANA 在本批 JAR 内尚无已验证、可选择的原生替代路径。独立测试已验证 [Oscar 系统订阅和双分片 WAL 窗口](capture-5473d858/README.md)，不计入 JAR 的验证等级。
- 有序变更记录在 APACHE_AGE、HBASE、REDIS 上已有通过实测的原生替代路径。CLICKHOUSE、DORIS、ELASTICSEARCH、GBASE_8A、HIVE、OPENSEARCH、QDRANT、STARROCKS 在本批 JAR 内尚无已验证、可选择的原生替代路径。独立测试已验证 [Oscar 系统订阅和双分片 WAL 窗口](capture-5473d858/README.md)，不计入 JAR 的验证等级。

## OceanBase 修复版专项复测

上一版 13d723db 完成了 78 条路径。该版本的 OceanBase 原生读取器会将首次启动的空检查点加入待匹配集合，错误地报告 OBCDC_BOUNDARY。已在 [5473d858 修复版](review-5473d858/README.md) 修复。初次启动仍校验当前日志头和历史依赖，续传必须找到已保存的提交位置和前缀。未自动改变已有任务的采集路径。

[专项实测](review-5473d858/live/index.json)使用 OceanBase CE 4.4.2.1 ARM64 隔离租户，三条路径均完整通过。

- OBCDC_V1 使用相同版本的 libobcdc。跨分区写入后核对提交 SCN 前后镜像，排除回滚，按真实 SDK 提交边界分段回放到 PostgreSQL。验证首次快照、重启更新与删除、在线插入、后续提交、代次变化和历史改写拒绝。测试覆盖单表、受限列类型和保留前缀，未证明自动管理 SDK 进程、日志轮换或主备切换。需显式选择原生路径。
- TRANSACTIONAL_OUTBOX 以 PostgreSQL WAL 核对顺序、回滚排除和断档拒绝。
- TARGET_APPLY 使用 H2 TCP 作为源端，验证全量、插入、任务强停后的更新和删除回读。

[制品差异](review-5473d858/class-diff.json)按 JAR 条目内容比较。两个 Java 类有变化，另有控制台资源和 Maven 元数据差异。本批按新制品重新执行。历史报告仅用于对比。

## 本轮实测

[当前制品矩阵](review-5473d858/matrix.json)和[逐路径报告](review-5473d858/live/index.json)覆盖 103 条路径。已通过 97 条，其中源端 53 条、目标端 44 条。已覆盖上版通过的全部路径，新增 19 条。

- CLICKHOUSE · SINK · TARGET_APPLY
- DORIS · SOURCE · APPEND_FEED
- DORIS · SINK · TARGET_APPLY
- GAUSSDB · SINK · TARGET_APPLY
- GBASE_8A · SOURCE · APPEND_FEED
- GBASE_8A · SINK · TARGET_APPLY
- HIVE · SOURCE · APPEND_FEED
- HIVE · SINK · TARGET_APPLY
- IBM_MQ · SOURCE · MESSAGE_STREAM
- IBM_MQ · SINK · STREAM_PUBLISH
- OCEANBASE · SOURCE · OBCDC_V1
- ORACLE · SINK · TARGET_APPLY
- ORACLE · SOURCE · TRANSACTION_LOG
- SAP_HANA · SINK · TARGET_APPLY
- SAP_HANA · SOURCE · TRANSACTIONAL_OUTBOX
- SQLSERVER · SOURCE · DATABASE_CDC
- SQLSERVER · SINK · TARGET_APPLY
- STARROCKS · SOURCE · APPEND_FEED
- STARROCKS · SINK · TARGET_APPLY

SQL Server 2025 Developer 和 IBM MQ 9.4.5.1 使用本机 AMD64 模拟运行官方引擎。ClickHouse 目标端限定 25.8.33.6，25.3.14.14 仍未通过 FINAL 索引预检。命令与范围见[实测说明](native-release.md)。

## 上一版 13d723db 的实测记录

[历史矩阵](review-13d723db/matrix.json)仅对应旧制品。同一制品从 38 条增至 78 条，新增 40 条实测通过的路径。完整角色按同方向所有路径汇总。

|方向|路径|新增实测产品|
|---|---|---|
|目标端|TARGET_APPLY|GBASE_8S、OCEANBASE、APACHE_AGE、HBASE、CSV、DM、ELASTICSEARCH、GBASE_8C、KINGBASE、OPENSEARCH、OSCAR、PARQUET、QDRANT、REDIS|
|目标端|STREAM_PUBLISH|RABBITMQ、REDIS_STREAMS|
|源端|AGE_PGOUTPUT_V1|APACHE_AGE|
|源端|DM_LOGMNR_V1|DM|
|源端|GBASE8S_CDC_V66|GBASE_8S|
|源端|WAL_REPLICATION|HBASE|
|源端|APPEND_FEED|APACHE_AGE、HBASE、REDIS、ELASTICSEARCH、OPENSEARCH、QDRANT|
|源端|GBASE8C_MPPDB_V1|GBASE_8C|
|源端|KINGBASE_DECODERBUFS_V1|KINGBASE|
|源端|LOGICAL_REPLICATION|POSTGRESQL|
|源端|MESSAGE_STREAM|PULSAR、ROCKETMQ|
|源端|SNAPSHOT|CSV、PARQUET|
|源端|TICDC_OPEN_V1|TIDB|
|源端|TRANSACTIONAL_OUTBOX|GBASE_8S、OCEANBASE、DM、GBASE_8C、KINGBASE、OSCAR|

- 本次从 66 条增至 78 条。46 个源端角色中 34 个所有路径均通过，OceanBase 仅兼容路径通过，另 11 个待验。46 个目标端角色中 34 个通过。
- GBase 8s 和 OceanBase 兼容路径通过 PostgreSQL WAL 回读、回滚排除、代次变化和缺事务拒绝。MySQL 8.4.13 到 GBase 8s 验证主键更新、重复行删除、引擎重启、强停及约束失败回滚重放。OceanBase CE 4.4.2.1 目标端使用独立 MySQL 模式租户，验证全量、在线插入和离线更新删除。
- 达梦 8.1.4.80 单主 LogMiner 从保留归档重建基线，拒绝基线变化和缺失前缀。GBase 8s 8.8 单表 syscdcv1 从停写基线接续，拒绝代次变化和无效提交 LSN。两者均用打包任务回读 PostgreSQL，验证回滚排除、重启更新与删除。GBase 空闲日志尾部可能等待后续提交，本次以额外提交推进，不保证空闲时延。两种原生路径仍需显式选择。
- HBase 2.1.3 单 Region 原生 WAL 与发布流独立验收。AGE、Redis 的发布流使用独立上游镜像。三者均验证停机回放、代次与断档拒绝。HBase 目标端验证版本与删除，AGE 目标端回读图顶点。
- Redis、Qdrant、Elasticsearch 和 OpenSearch 从目标端回读全量、在线插入和停机期间更新删除。Redis Streams 和 RabbitMQ 通过消息 ID、事务提交记录与行内容验收发布，不证明队列能执行行级删除。
- PostgreSQL 17.12 的 pgoutput 通过重启复用复制槽、丢槽拒绝、双目标回滚排除和原始关系身份检查。TRUNCATE 只捕获并暂停待审核。
- TiDB 原生路径使用本机 TiKV、TiCDC 8.5.4 和 Kafka 双分区，验证打包任务全量接增量、回滚排除、离线更新和删除回放、绑定变化和过期位点拒绝。UniStore 的事务变更表单独验收。
- Pulsar 拒绝超前的订阅游标，RocketMQ 拒绝同位点消息身份变化。Elasticsearch、OpenSearch 和 Qdrant 验证上游发布流，不能据此认定支持底层日志 CDC。
- MariaDB 原生 Binlog 已验证跨日志轮转续传。新增事务变更表测试只覆盖兼容模式，不改变默认路径。Greenplum、Cloudberry 源端各自使用两个主分片，实测同事务变更表、回滚、断档拒绝及 PostgreSQL WAL 回读。
- JetStream 目标验证三副本换主和离线恢复。消息发布与消费分别验收，不据此认定消息工作区支持正文浏览或发布。
- Redis PSYNC 限 DB 3、Hash、主从。ClickHouse 限单节点两张分表组成的上游发布流。MongoDB 8.0.38 使用三个投票成员，目标验证选主和事务提交恢复，源端验证本地和 PostgreSQL 日志续传、真实 oplog 过期及同名集合重建拒绝，未证明源端选主恢复。
- [工作区断言](review-13d723db/workspace.json)涵盖 MongoDB 和 Redis 浏览器及接口、Elasticsearch 接口和四种消息产品的专项测试。[采集选择回归](review-13d723db/routes.json)区分优先路径、显式兼容路径和模拟结果。恢复测试 90 项，原生覆盖测试 9 项。重新计算摘要但少列重启检查的验收矩阵也会被拒绝。

使用本机临时副本集复测 MongoDB 时，将候选应用 JAR 同时传给 `tests/mongodb-target-provider.py` 的 `--core` 和 `--previous`。首次使用 `--three-voters --source-upgrade`，第二次在另一临时目录使用 `--three-voters --source-boundaries`。两次均需 `--java` 和独立的 `--output`。运行 `python3 tests/recovery/mongo_live.py JAR 首次目录 mongo.json 第二次目录` 后将结果交给 `tests/recovery/native_reports.py`。两个目录必须匹配同一制品、镜像、版本和成员数量。省略第二次目录时，源端身份和断档检查保持待验。

## 复制能力

35 个源支持全量。其中 CSV 和 Parquet 仅全量，另 33 个支持全量接增量。还有 11 个消息消费源，按位点和确认协议验收。所有 33 个数据源均声明增删改，但业务需要额外发布的变更不会自动出现。Db2 的原生日志路径只支持增量，不能用事务变更表的全量衔接结果替它背书。

|当前实际路径|产品|优先顺序和验收条件|
|---|---|---|
|只有原生路径|MySQL、Percona Server、PolarDB、Oracle、PostgreSQL、openGauss、GaussDB、SQL Server、MongoDB|维持原生采集。PolarDB 需专用主库，GaussDB 需分开验证集中式、分布式 CN 和直连 DN。全量成功不提升逻辑复制等级。|
|向导优先原生，保留兼容选项|MariaDB Binlog、TiDB TiCDC、KingbaseES decoderbufs、GBase 8c mppdb_decoding、Apache AGE pgoutput、HBase WAL、Redis PSYNC|新建任务使用唯一已安装且达到推荐级别的原生路径。验证复制权限、完整镜像、插件、基线及停写条件。Redis 的 Hash 与 String、HBase 的不同 Region 布局分开验证。|
|需显式选择原生|DM LogMiner、GBase 8s syscdcv1、OceanBase libobcdc、Db2 db2ReadLog|先验证真实归档或日志读取器、提交与回滚、事务跨页、断点恢复和日志过期。Db2 还需验证基线交接。通过后再列为首选。|
|原生订阅独立实测|Oscar V8.0.251217|CREATE CDC BY PRIMARY KEY，停写建订阅，按窗口锁定和对账。仅改主键可能不产生事件，窗口终态不符时拒绝推进。禁止直接沿用变更表检查点。|
|可安装触发器自动写入变更表|H2、Oscar、SAP HANA|[本轮三种实库通过](capture-5473d858/README.md)。源表 DML 自动生成记录，仍沿用原有事务变更表协议。需先核对版本和安装条件。|
|仅事务变更表可用于复制任务|Cloudberry、Greenplum|[双主分片 2PC 窗口已实测](capture-5473d858/README.md)。协调节点物理 WAL 决定提交顺序，逻辑槽提供分片事件。已验证逆序提交与恢复，尚未覆盖单阶段提交、分片迁移与生产连续采集。|
|只有上游发布|ClickHouse、Doris、StarRocks、Hive、GBase 8a、Elasticsearch、OpenSearch、Qdrant|分别验证更新与删除事件、顺序、保留期、快照衔接和缺口拒绝。普通查询轮询、文档更新时间或最新序号不足以证明删除可恢复。|

已有任务的路径和检查点保持不变。路径切换应新建任务、建立一致性基线并对账。显式路径不可用时停止，禁止改读另一条路径。API 未传路径时仍保留原有兼容行为。

## 工作区差距及实施顺序

运行 `python3 tests/fixtures/workspace/mongo_changes.py JAR CHROME` 可复测文档变更。使用临时 MongoDB 8.0 和控制节点，不复用业务库。运行 `python3 tests/recovery/check_capture_routes.py JAR` 可复测采集选择和混合事务保护。组合预检只说明产品能力相容，不能证明 44 个目标都完成实库测试。


|优先级|现状|下一步与通过条件|
|---|---|---|
|P0 组合准入，已修复|原先 16 个失败目标已登记行变更约束。PostgreSQL 全量接增量组合预检 44/46 通过，CSV、Parquet 按设计仅全量。JDBC 和分析目标先检查整笔事务，非行事件拒绝或走已有 TRUNCATE 审批。|本批混合事务测试覆盖 H2 检查点和分析发布入口，验证 INSERT 后跟 DDL 或 TRUNCATE 时阻断。按产品继续补真实目标重启与回读。|
|P1 MongoDB，已接入文档变更|支持集合目录、等值筛选、投影、规范 BSON、索引和最多 500 条输入的分组样本。普通集合支持按 Int32 或 ObjectId 主键新增、整文档替换和删除，需 Int64 版本字段。已测直接执行、申请审批、执行、只读拒绝、同名集合重建、版本过期和未加版本的外部修改。|补文档树、类型保真的游标分页和筛选器。无版本、超长或不可无损解析的文档保持只读。审批期间集合变更会在执行前复查，避免与删除重建集合并发操作。|
|P1 消息|Kafka、Pulsar、NATS JetStream、Redis Streams 可定位和受控发布。Kafka 有消费组位点调整。Pulsar 已有租户、命名空间、主题与分区，展示流入流出速率、吞吐、存储及主题级订阅的积压、未确认数、消费者数和重投速率。浏览器只返回元数据，底层正文测试不代表前端开放正文。其余 8 个标识只有目录。|补 Pulsar 每个分区下按订阅拆分的积压和消费明细。为 RabbitMQ、RocketMQ、IBM MQ、EMQX、ActiveMQ 分协议列出队列、主题、订阅、速率和积压。验证读取不确认消息、不改消费组。正文预览需脱敏、限长、审计和撤权测试。新增发布须具备可核验回执和不确定结果恢复。|
|P1 其他数据产品|Redis 有键和成员变更、指标、慢日志、逻辑库。Elasticsearch 已实测索引、聚合、节点和分片查询、文档新增、提交替换、过期删除拒绝及直接删除。HBase、OpenSearch、Qdrant 当前为查询。|验证 Redis 多库和过期冲突。为 OpenSearch 补版本条件写入和删除，为 HBase 补行条件更新，为 Qdrant 补集合约束与点版本冲突。预览、变更申请、审批、直接执行沿用连接权限。|
|P2 SQL 和文件|22 个产品注册表格修改与删除，只有 PostgreSQL 注册表格结构变更。5 个分析产品只有受限 SQL，CSV 和 Parquet 为文件预览。|分别验证唯一定位、真实写入语义、权限和并发保护。优先对可回读的主键表开放编辑。无可靠行身份的追加模型保留受限查询。文件补模式差异和分区统计。|

## 何时显示已验证

已部署的开发控制台优先展示当前制品实测结论。缺少本制品证据时保留原声明。用真实能力清单回归了 92 个角色和 103 条路径，97 条已验证。剩余 6 条分别为 GaussDB 源端实验性、Db2 原生日志及 PolarDB 两端模拟验证、Db2 事务变更表及目标端部分验证。

角色登记记录曾经验收的能力。复制路径按机制声明，混合等级汇总为部分验证。源端有 38 个已验证登记，其中 16 个路径汇总为部分、4 个为模拟。目标端有 30 个已验证登记，其中 16 个汇总为部分、1 个为模拟。旧版本实测、单次全量、工作区只读或条件写探针均不能证明一整条新版本复制路径。

当次制品以 SHA-256 固定验收矩阵。每条路径需要真实实例、任务执行、目标回读、重启，以及所有声明能力和操作。增量需回放，采集需拒绝断档和身份变化，全量接增量需交接，事务日志、逻辑复制、数据库 CDC 和事务变更表需回滚，声明故障切换的范围还需切换测试。一个角色的所有路径、所有已列版本和拓扑都通过，才显示该角色当前构建实测已验证。未关联矩阵时只展示既有登记和声明。验证范围不外推到其他实例。

运行 `tests/recovery/release.py` 生成矩阵，非零退出时检查未通过路径。再运行 `python3 tests/recovery/connector_review.py JAR matrix.json live/index.json README.md` 校验原始报告及制品、双语工作区描述和控制台状态，重建逐项清单。矩阵需通过 `rivomesh.qualification.matrix` 与 `rivomesh.qualification.sha256` 显式关联。

## 当前制品未完成实测的路径

### 源端

- DB2_READ_LOG_V1 · IBM_DB2
- LOGICAL_REPLICATION · GAUSSDB
- TRANSACTIONAL_OUTBOX · IBM_DB2
- TRANSACTION_LOG · POLARDB

### 目标端

- TARGET_APPLY · IBM_DB2、POLARDB

上述路径保留发布阻塞。仅对通过的版本、拓扑与操作范围展示已验证。

### 阻塞原因与复测条件

|产品|本轮本机隔离结果|解除条件|
|---|---|---|
|IBM Db2 Community 11.5.9.0|ARM64 主机模拟 AMD64，实例初始化重试仍报 `SQL1042C DB2_SYSTEM_CONTROLLER_EXITED`。SDK 记录解析测试通过，未能启动数据库。|在可正常启动的 Db2 实例上分别复测原生日志、事务变更表和目标端写入恢复。三条路径独立判定。|
|Huawei GaussDB 507.0.T1|B 模式目标端已通过。Developer 版创建逻辑复制槽返回 `Logical decoding is not supported in developer mode.`|使用支持逻辑解码的 GaussDB 主库验证快照衔接、日志恢复和断档拒绝。目标端结果不能证明采集能力。|
|PolarDB MySQL 8.0|本机无对应产品主库。MySQL 兼容测试不能证明 PolarDB 日志采集或目标端恢复。|使用专用 PolarDB 主库验证 Binlog 采集与目标端写入，分别留存重启后的回读证据。|

“已验证”限定于表内对应路径。Hive、Doris、GBase 8a 和 StarRocks 的 APPEND_FEED 依赖有序变更记录，SAP HANA 的 TRANSACTIONAL_OUTBOX 依赖事务变更表。这些方式不能归为原生日志采集。

### StarRocks 本轮实库环境

本机 Docker 磁盘不足以同时存放下载包和解压镜像。本轮将官方 `starrocks/allin1-ubuntu:3.5.8` 的 ARM64 清单和各层按 SHA-256 校验后拆分载入。报告的 `image` 字段对应本地基础镜像，完整引擎还需下列清单的后五层。

- ARM64 manifest 为 `sha256:7fdf1622ac4bbb8fbd7742ef3ff9daead0fe5832bac670092ea1a8ef9d93708c`，原始 config 为 `sha256:cfaa01a31b3fc2f59f3a36751e348786fd62548eacd57490a9533d53e324e952`。
- 基础镜像 `sha256:814c93bae0dbf16344b34392ef56c825d823ac82773de4ade362236c9df6c388` 使用前四层。在隔离容器内将后五层的 `data/deploy` 按顺序解压到 `/data/deploy` 临时内存盘，按最后一层删除被覆盖的配置片段，运行原始 `entrypoint.sh`。磁盘上限 12 GiB，容器内存上限 10 GiB。
- 复测可直接用完整官方镜像执行[实库验收命令](native-release.md)。前端元数据目录需至少 5 GB 可用空间。恢复测试重启的是复制进程，数据库保持运行。

目标端要求稳定主键和完整行镜像。本轮先在一个事务内更新一行并删除另一行，任务按设计暂停，诊断为 `STARROCKS_SINGLE_TABLE_INSERT_REQUIRED`，业务视图仍为原来的三行。正向恢复用例将这两个操作分别提交，再启动复制进程，核对剩余两行的主键、值和原复制槽。通过范围不包含混合批次。

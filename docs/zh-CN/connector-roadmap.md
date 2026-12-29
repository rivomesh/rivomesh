# 连接器评估

待规划和待评估产品统一维护在前端 `runtime/src/main/resources/console/connector-catalog.json`。能力页优先展示已注册的产品和角色，再展示待规划和待评估资料。候选卡片仅供查阅，不授予任何连接能力。实现后从静态目录移除条目，产品资料随 Provider JAR 发布，原评估记录归入产品文档。源端和目标端分别实施和验收。

## 数据库

关系数据库和分析数据库都优先评估双向支持。源端先确认能否获得一致性快照，再确认增量协议能否提供事务边界、稳定事件身份和可恢复位点。只有快照或分区导出能力的产品，可先评估独立的全量档案。目标端验证类型、建表和已有表接入、写入确认、故障重试与数据可见性。

| 产品 | 源端评估 | 目标端评估 |
|---|---|---|
| SAP HANA | 实验性 JDBC 全量到 PostgreSQL，已接入原生库表目录，待实库验收。增量需评估 SAP 的触发器式采集方案。 | JDBC 批写、MERGE、事务回执、精度和 LOB。[SAP HANA 采集](https://help.sap.com/docs/HANA_SMART_DATA_INTEGRATION/cc7ebd3f344a4cdda20966a7617f52d8/50d9bc0aa8164838aefa3a32ac496164.html) |
| Oscar | 神通原生引擎先做 JDBC 快照，向厂商确认受支持的增量接口。openGauss 版单列档案。 | 按引擎核对大小写、序列、类型、事务回执和重放。[神舟通用](https://shentongdata.com/) |
| PolarDB | MySQL 档案评估启用 binlog 后能否衔接快照，PostgreSQL 档案评估逻辑复制。PolarDB-X 单独验证分布式事务与位点。 | 按产品版本形态、兼容模式和写入端点验证 SQL、分布规则与回执。[产品概览](https://www.alibabacloud.com/help/en/polardb/product-introduction)、[MySQL binlog](https://www.alibabacloud.com/help/en/polardb/polardb-for-mysql/user-guide/enable-binary-logging)、[PostgreSQL 逻辑复制槽](https://www.alibabacloud.com/help/en/polardb/polardb-for-postgresql/subscription-management) |
| IBM Db2 | 优先验证 LUW 快照和 IBM Capture 变更表，IBM i 和 z/OS 单列档案。 | JDBC、MERGE、标识列、提交回执和 LOB。[IBM 源表登记](https://www.ibm.com/docs/en/idr/11.4.0?topic=sources-registering-db2-tables-as) |
| MariaDB | 评估 binlog 解析、GTID 域、主备切换和积压日志。MySQL 与 MariaDB 的 GTID 实现不兼容。 | 验证类型、DDL、生成列和重复回放。[MariaDB GTID](https://mariadb.com/docs/server/ha-and-performance/standard-replication/gtid) |
| Percona Server for MySQL | 先评估 MySQL binlog 解析复用，Percona XtraDB Cluster 单列档案验证集群事务和采集节点切换。 | 验证引擎限制、端点角色和提交后重放。[Percona 集群复制](https://docs.percona.com/percona-xtradb-cluster/8.4/faq.html) |
| Transwarp KunDB | 按兼容模式读取快照，向厂商确认分布式增量订阅。 | 单独验证分布式事务、分片键和故障回执。[星环数据库](https://www.transwarp.cn/product/database) |
| Transwarp Inceptor | 从一致性快照或分区导出入手，确认可用的增量协议。 | 验证批量装载、分区接管和回执可见性。[星环数据平台](https://www.transwarp.cn/product/tdh/) |
| Transwarp ArgoDB | 从一致性快照或分区导出入手，确认是否提供可恢复的增量。 | 验证分布键、批量装载、更新删除与提交可见性。[星环 ArgoDB](https://www.transwarp.cn/product/argodb/) |
| Apache HBase | 已验证 2.6.7 REST 在暂停写入后将选中表全量到 PostgreSQL 17，保留最新可见单元格及二进制值。支持本地和独立 PostgreSQL 日志恢复。增量 WAL 待适配。 | 评估行键、列族映射、单元格时间戳、Delete 语义和可幂等重试的写入档案。[Apache HBase 集群复制](https://hbase.apache.org/docs/operational-management/cluster-replication/) |

## 消息系统

中国信通院的安全可信评估描述厂商送检产品。RivoMesh 的兼容性需按实际协议、客户端和部署形态验证。[评估公告](https://m.thepaper.cn/newsDetail_forward_32195540)

| 产品 | 适配路径和主要验证点 |
|---|---|
| 东方通 TongLINK/Q | 厂商公开 JMS。优先评估厂商 Java 客户端、JMS API 依赖和部署许可。源端测试确认、重投和稳定消息 ID，目标端测试持久发送和提交结果。[东方通产品说明](https://www.tongtech.com/en/Application-Support/Application-Support-218.html) |
| 宝兰德 BES MQ | 官方产品页确认多语言客户端。先向厂商确认产品的可用协议、客户端坐标、Java 21 兼容性和分发条件，再决定复用通用客户端还是提供独立 SDK 适配。[宝兰德产品目录](https://www.bessystem.com/partinfo/101100/info?p=101) |
| 中创 InforSuite MQ | 厂商公开 JMS、AMQP、MQTT、STOMP。先确认 AMQP 线协议版本与交易、路由、持久确认的语义，再评估使用 JMS 或复用兼容客户端。[中创产品说明](https://www.inforbus.com/MQ/) |
| 阿里云 ApsaraMQ | Kafka、RocketMQ、RabbitMQ 按子服务尝试复用现有客户端。分别验证授权、偏移量或重投、发送确认、限流和管理接口。[阿里云子服务](https://www.alibabacloud.com/help/en/ram/services-that-work-with-sts) |
| 华为云 DMS | Kafka、RocketMQ、RabbitMQ 单独验收，覆盖认证、端点、消费恢复、发送确认、配额及管理 API 权限。[华为云 DMS](https://www.huaweicloud.com/product/dms) |
| 腾讯云 TDMQ | CKafka、RocketMQ、RabbitMQ、Pulsar 单独验收。MQTT 另评估 QoS、会话、离线保留和事件身份。[腾讯云子服务](https://cloud.tencent.com/document/product/597/122742) |

云消息服务可先从已创建的 Topic 或队列着手。验证收发后，还需要验证消费者或生产者进程重启、网络中断、代理恢复及重复确认。按子服务记录 Kafka 的位点、事务和 Topic 身份，RabbitMQ 的确认、队列属性和管理访问，RocketMQ 的客户端接入模式和提交回执，以及 Pulsar 的订阅、监听器、确认和重投。每条链路的恢复承诺以实测结果为准。

## 更多数据库与搜索系统

| 产品 | 源端评估 | 目标端评估 |
|---|---|---|
| TiDB | 全量与 TiCDC 的交接、Resolved TS、恢复位点和重投。 | 分布式事务、批量写入与重放。[TiCDC](https://docs.pingcap.com/tidb/stable/ticdc-overview/) |
| 崖山 YashanDB | JDBC 快照与 YStream，确认事务边界和位点保留。 | 优先评估 Oracle → YashanDB 的类型、写入与回执。[YStream](https://doc.yashandb.com/yashandb/23.4/zh/All-Manuals/Product-Security/High-Availability/Data-Synchronization.html) |
| 瀚高 HGDB | JDBC 快照，按部署形态确认逻辑解码。 | JDBC 批量写入、数据类型和事务回执。[瀚高 JDBC](https://www.highgo.com/document/zh-cn/application/jdbc.html) |
| 腾讯云 TDSQL MySQL 版 | 核对部署的分片、binlog 暴露方式及位点。 | 分片路由、跨分片事务和恢复。[腾讯云 binlog 文档](https://cloud.tencent.com/document/product/557/47582) |
| 腾讯云 TDSQL PostgreSQL 版 | 面向现有实例和私有化迁移，先评估快照及可用增量。 | 分布键、事务、目标回执和恢复。[腾讯云公有云公告](https://cloud.tencent.com/announce/detail/2330) |
| MongoDB | 集合快照、Change Streams、恢复令牌和变更事件。 | 文档 ID、BSON、更新删除、回执和重试去重。[MongoDB](https://www.mongodb.com/docs/manual/changestreams/) |
| StarRocks | 先评估全量读取，单独确认增量接口。 | 主键表、Stream Load 提交、更新删除与失败恢复。[StarRocks](https://docs.starrocks.io/docs/loading/Stream_Load_transaction_interface/) |
| Greenplum、Apache Cloudberry | 已验证 Greenplum 6.25.3 和 Cloudberry 2.2.0 普通表全量到 PostgreSQL。 | 已验证接收 PostgreSQL 全量和增量、原生日志库和重启续传。使用可写 UTF-8 协调节点，业务唯一索引转为普通索引。[Greenplum](https://github.com/greenplum-db/gpdb-archive) · [Cloudberry](https://cloudberry.apache.org/) |
| 阿里云 Hologres | 评估快照接续 binlog、保留范围与位点。 | 主键表批量写入、更新删除和故障恢复。[Hologres](https://help.aliyun.com/en/hologres/user-guide/subscribe-to-hologres-binary-logs) |
| OpenSearch 2.19.3 | 已验证选中实体索引的全量到 PostgreSQL 17.12，保留原文档 ID 和 JSON。 | 已验证 PostgreSQL 文档表全量、批次回执恢复和封存后发布查询别名。源表包含文本主键 `doc_id` 和非空 JSONB 对象列 `document`，沿用 PostgreSQL 源发布及完整行镜像要求。两端任务支持本地日志或独立 PostgreSQL 日志连接。工作区支持单索引只读 SELECT、索引列表和文档预览。 |
| Qdrant 1.16.3 | 已验证单节点、单稠密 Float32 向量及 Dot 度量全量到 PostgreSQL 17.12。全量期间暂停源集合写入。 | 已验证 PostgreSQL 源到 Qdrant 全量、点位和载荷读回及集合别名发布。源表使用文本主键 `point_id` 和非空 JSONB 列 `vector`、`payload`。支持本地和独立 PostgreSQL 日志，连接可保存各用途的 API Key，数据工作区支持列集合和预览点位。 |
| Apache AGE 1.6.0 | 已验证 PostgreSQL 16 上的整图快照到 PostgreSQL 17.12。保留顶点、边、属性和原图 ID。 | 已验证 `graph_entities` 全量到专用图，单事务发布，AGE 分配新 ID 并保留边的方向和端点。目标最多 5,000 个图实体。两种日志存储均已验证。 |
| Apache Parquet / DuckDB 1.5.6 | 已验证从执行节点 `RIVOMESH_PARQUET_ROOT` 下读取选定文件，连接地址为 `parquet://local/<目录名>`。文件使用 UTF8 字符串列 `record_id` 和 `document`，后者保存 JSON 对象。工作区可列出文件并执行单文件只读 SELECT。 | 已验证 PostgreSQL 17.12 文档表及带主键的关系表全量。关系档案保留列名、空值、布尔、整数、有限浮点数、定精度小数、日期、无时区时间戳、二进制与文本，JSON 保存为 UTF-8 文本。小数支持 1–38 位精度和非负小数位。完整文件发布为 `<前缀>__<表名>.parquet`，可在 SQL 工作区回读。支持本地日志及独立 PostgreSQL 日志库。目标目录须支持硬链接。 |
| Elasticsearch | 评估一致性导出及增量接口。 | 验证映射、文档 ID、逐条失败和重放。 [Elasticsearch Bulk API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk) |

## 更多消息系统

| 产品 | 源端和目标端评估 |
|---|---|
| IBM MQ | JMS 客户端、持久订阅、确认与重投，验证持久投递和提交后重连。[IBM MQ Java 接口](https://www.ibm.com/docs/en/ibm-mq/9.3.x?topic=overview-mq-java-language-interfaces) |
| 金蝶天燕 Apusic ADMQ | 按标准版和各兼容引擎评估协议、订阅、投递确认和恢复。[ADMQ 白皮书](https://docs.apusic.com/pages/admq/whitepaper/) |
| 普元 Primeton MQ | 官方示例使用 `com.primeton.pmq.PMQConnectionFactory` 和厂商客户端 SDK。核验 TCP 入口、独立收发凭据、队列、持久提交、回滚和重投。原厂实例与 SDK 待取得。 [普元 JMS 客户端](https://help.primeton.com/iPaaS/9.2/product-doc/3.5.7.2-cust-custom-protocol-primeton-mq.html) |
| EMQX（MQTT） | 已验证单 Broker MQTT 5 持久会话源和 QoS 1 目标。多 Broker 接管及共享订阅待验。 [同步配置](messaging.md#从-emqx-mqtt-持久会话落库) |

### 连接参数与恢复验收

| 连接器 | 已验证的可用档案 | 待实现或待现场验证 |
|---|---|---|
| KingbaseES | PG/UTF8 目标、保存连接、原生目录、SQL 工作区、外部同步日志和日志库绑定。 | 源端一致快照与逻辑位点、外部日志跨主机接管。 [金仓档案](kingbase.md) |
| 达梦 | 原生模式 0 / UTF8 目标、保存连接、原生目录和 SQL 工作区。 | DM 原生归档采集、外部日志事务与位点恢复。 [达梦档案](dm.md) · [达梦归档参考](https://eco.dameng.com/document/dm/zh-cn/pm/dm8-admin-manual-appendix2.html) |
| Doris、ClickHouse | Doris 4.1.3 OLAP 表及 ClickHouse 25.8.33.6 MergeTree 表已实测全量到 PostgreSQL。目标物化档案、保存连接、原生目录和 SQL 工作区可用。 | 原生增量采集及断点。同步任务使用本机或支持的事务数据库作为日志存储。 [Doris 档案](doris.md) · [ClickHouse 档案](clickhouse.md) · [Doris Changelog](https://doris.apache.org/docs/dev/data-operate/incremental/changelog/) |
| IBM Db2 LUW | 保存连接、原生目录、SQL 工作区、源端全量、目标写入和独立外部日志库。实测 Db2 全量写入另一 Db2 库，以及 MySQL 全量和增量写入 Db2 后重启续传。 | Db2 原生增量采集、其他源端组合和集群切换。 [SQL 工作区实测](../../tests/connection-workspace-db2-native.py) |
| SAP HANA、Oscar | 已接入连接和 SQL 工作区。SAP HANA 源端全量为实验性。 | 实库验收及目标事务回执、增量恢复和日志后端待完成。 [SAP HANA 测试环境](https://developers.sap.com/tutorials/hxe-ua-install-using-docker-xsa) |
| Primeton MQ、BES MQ、TongLINK/Q | 厂商 JMS 合同探针。 | 原厂 SDK 和可重启 Broker 的源端、目标端及连接参数。同步任务使用本机或支持的事务数据库存储日志。 [JMS 探针](../../tests/jms/VendorQueueAcceptance.java) |

Db2 连接使用 `jdbc:db2://db2.example:50000/APPDB`，在「连接」选择 IBM Db2 和「SQL 工作区」用途。工作区列出连接实际返回的当前数据库，并以保存的账号权限执行 SQL。TLS 地址在数据库名后附加 `:sslConnection=true;`。Db2 LUW 11.5 官方容器已验证受信证书登录和主机名不匹配拒绝。IBM i、z/OS 待单独验收。 [IBM JDBC TLS 配置](https://www.ibm.com/docs/en/db2/11.5.x?topic=dsdjsss-configuring-connections-under-data-server-driver-jdbc-sqlj-use-ssl)

Db2 源连接使用「源端」用途，填写数据库和业务 Schema 后选择全量模式。源账号需要读取选中的表。Db2 目标连接使用「目标端」用途，分别填写业务 Schema 和回执 Schema。外部日志可绑定独立保存的 Db2 目标角色连接，使用专属日志 Schema。目标账号和日志账号需要各自 Schema 的建表与读写权限。Db2 作为源时，目标与日志库使用不同于源的数据库名称。

### 消息产品的连接参数

| 产品 | 连接参数 | 现有实测和待验收内容 |
|---|---|---|
| 东方通 TongLINK/Q | 厂商 JMS SDK、Broker 入口、队列或主题、独立收发账号、TLS 或国密 | JMS 探针就绪。用原厂 SDK 执行持久提交、回滚重投及原存储恢复。 [厂商资料](https://www.tongtech.com/en/Application-Support/Application-Support-218.html) |
| 宝兰德 BES MQ | 厂商 SDK、线协议、监听入口、资源地址、账号及加密档案 | 已核对文件持久化和主从能力。实际客户端、稳定消息 ID、确认边界以及重放待原厂环境。 [厂商资料](https://www.bessystem.com/content/06315e1041b943b7ad2c17175c6a6df7/info) |
| 中创 InforSuite MQ | 优先 JMS SDK；也可核对 AMQP 版本或 MQTT 能力、资源地址、TLS 与权限 | JMS 探针就绪。其他协议须核对版本和回执语义，再实测原订阅恢复。 [厂商资料](https://www.inforbus.com/MQ/) |
| 阿里云 ApsaraMQ | Kafka：公网或 VPC 入口、SASL 账号、CA。RabbitMQ：实例 ID（视规格）、vhost 和静态凭据。RocketMQ：ACL、实例接入方式和消费组 | Kafka 公共探针已通过，原厂实例待验。RabbitMQ 管理权限、RocketMQ 5 客户端模式及各服务配额需分开验收。 [厂商资料](https://www.alibabacloud.com/help/en/ram/services-that-work-with-sts) |
| 华为云 DMS | Kafka：入口、安全协议、SASL、厂商 CA。RabbitMQ：AMQPS、vhost。RocketMQ：入口、ACL、组及主题 | Kafka 公共探针已通过，原厂实例待验。验证原位点、各协议权限、管理接口和限流后重试。 [厂商资料](https://www.huaweicloud.com/intl/en-us/product/dms.html) |
| 腾讯云 TDMQ | 按规格配置 CKafka、RocketMQ、RabbitMQ、Pulsar 或 MQTT。登记 ACL、租户、命名空间或 vhost、证书及网络 | CKafka 使用公共探针。Pulsar 先核对订阅模式和原 MessageId；MQTT 核对协议版本、原会话和离线保留。原厂实例待验。 [厂商资料](https://indonesia.tencentcloud.com/pt/document/product/597/73480) |
| IBM MQ | MQI 地址、Queue Manager、SVRCONN、MQCSP 凭据、队列、TLS CipherSuite 和对端证书 DN | 单 Queue Manager 双向通过 TCP、TLS、原卷恢复和积压补发。本机隔离 LDAP 档案验证独立收发账号、交叉权限拒绝和原卷重启续传。生产目录集成和多实例切换待验。 [原生测试](../../tests/ibm-mq-pipeline-native.py) · [厂商资料](https://developer.ibm.com/tutorials/mq-connect-app-queue-manager-containers/) |
| 金蝶天燕 Apusic ADMQ | 优先 Kafka 档案：bootstrap、SASL／SCRAM、TLS、租户、Topic 和 Group。其他协议与国密独立登记 | Kafka 公共探针已通过，原厂档案待验。须确认原生 Topic ID、管理配置权限和故障后原位点。 [厂商资料](https://docs.apusic.com/pages/admq/whitepaper/) |
| 普元 Primeton MQ | PMQ JMS SDK、`PMQConnectionFactory`、TCP 地址、独立收发账号和队列 | JMS 探针可直接装载公开示例中的工厂。原厂 SDK 和 Broker 待接入，验证 TLS 能力、稳定 ID、重投与原队列续传。 [厂商资料](https://help.primeton.com/iPaaS/9.2/product-doc/3.5.7.2-cust-custom-protocol-primeton-mq.html) |

#### 可重复执行的验收

- **Kafka 兼容子服务** · 使用专用、预建的空单分区 Topic 和未使用的消费组。配置 `RIVOMESH_KAFKA_BOOTSTRAP`、`RIVOMESH_KAFKA_SECURITY_PROTOCOL`、`RIVOMESH_KAFKA_SASL_MECHANISM`、可选 `RIVOMESH_KAFKA_CA_PEM`，以及分别接收 `SOURCE_USER`、`SOURCE_PASSWORD`、`SINK_USER`、`SINK_PASSWORD` 后缀的凭据环境变量（均以 `RIVOMESH_KAFKA_` 开头）。设置 `RIVOMESH_KAFKA_TEST_TOPIC`、`RIVOMESH_KAFKA_TEST_GROUP`、`RIVOMESH_KAFKA_TEST_EVENT` 和 `RIVOMESH_KAFKA_REPLICAS`。把探针与 RivoMesh JAR 一起编译并调用 `io.github.rivomesh.cdc.VendorKafkaAcceptance publish`。重启原 Broker 或切换到共享原日志的接入点后执行 `consume`。对比 Topic 身份哈希、发布回执、原始内容和消费组位点。Kafka 目标的实际检查要求可读取 Broker 和 Topic 配置。托管服务隐藏这些配置或不开放 Topic ID 时，该档案仍需适配。 [验收探针](../../tests/kafka/VendorKafkaAcceptance.java) · [Kafka Docker 测试](../../tests/kafka-ingress-run.py)
- **JMS 厂商队列** · 使用空测试队列。通过环境变量设置 `RIVOMESH_JMS_ENDPOINT`、`RIVOMESH_JMS_TEST_QUEUE`、`RIVOMESH_JMS_SOURCE_USER`、`RIVOMESH_JMS_SOURCE_PASSWORD`、`RIVOMESH_JMS_SINK_USER`、`RIVOMESH_JMS_SINK_PASSWORD`。可用 `RIVOMESH_JMS_TEST_BAD_PASSWORD` 验证认证拒绝。默认工厂是普元，其他 SDK 可用 `RIVOMESH_JMS_FACTORY` 指定接受地址字符串的 `javax.jms.ConnectionFactory` 包装类。探针既支持一次完成收发，也支持用相同 `RIVOMESH_JMS_TEST_EVENT` 先 `publish`，重启原 Broker，再用 `consume <message-id>` 核对身份和重投。 [JMS 探针](../../tests/jms/VendorQueueAcceptance.java)
- **IBM MQ Docker** · 以原厂 IBM MQ JMS 及 JMS API 作为 `--sdk-classpath`，将 JDK 21 目录传给 `--jdk`，运行 `python3 tests/ibm-mq-jms-native.py`。该夹具要求显式接受 IBM 开发许可，默认使用官方 9.4.5.1 开发镜像。原厂测试同时覆盖 MQI 登录、持久消息、原存储重启、TLS CipherSuite 和对端证书 DN。RivoMesh 源端和目标端的单 Queue Manager 档案见 [MQI 配置](messaging.md#ibm-mq-原生队列收发)。 [Docker 验收](../../tests/ibm-mq-jms-native.py)
- **Pulsar 兼容子服务** · 腾讯云 TDMQ 和采用 Pulsar 协议的 ADMQ 可使用专用持久非分区 Topic 和独立消费/生产令牌，验证实际二进制入口、可选 TLS CA 和监听器。腾讯云要求自定义监听器时，可填写 `custom:<实例>/<VPC>/<子网>`。使用 `RIVOMESH_PULSAR_ENDPOINT`、`RIVOMESH_PULSAR_TEST_TOPIC`、`RIVOMESH_PULSAR_TEST_SUBSCRIPTION`、`RIVOMESH_PULSAR_TEST_EVENT`、可选 `RIVOMESH_PULSAR_SOURCE_TOKEN`、`RIVOMESH_PULSAR_SINK_TOKEN`、`RIVOMESH_PULSAR_CA_PEM` 和 `RIVOMESH_PULSAR_LISTENER`。按 `publish`、`rollback <MessageId>`、重启原 Broker、`consume <MessageId>`、`confirmed` 验证持久收发。RivoMesh 任务还需单独验证原厂管理接口和保留策略。 [探针](../../tests/pulsar/VendorPulsarAcceptance.java) · [官方接入说明](https://intl.cloud.tencent.com/document/product/1110?lang=en)
- **JMS 工厂发现** · 对于提供 JNDI 的厂商 SDK，可指定 `RIVOMESH_JMS_JNDI_FACTORY` 和 `RIVOMESH_JMS_JNDI_NAME`，用 `RIVOMESH_JMS_ENDPOINT` 指定目录地址。如 JNDI 需要登录，设置 `RIVOMESH_JMS_JNDI_USER` 和 `RIVOMESH_JMS_JNDI_PASSWORD`。队列收发仍使用源端和目标端各自的凭据。 [JMS 探针](../../tests/jms/VendorQueueAcceptance.java)
- **RabbitMQ 兼容子服务** · 在 ApsaraMQ、华为云 DMS、腾讯云 TDMQ 或 ADMQ RabbitMQ 版预建专用空队列。阿里云开放认证实例使用实例的静态凭据。通过 `RIVOMESH_RABBIT_` 前缀设置 `ENDPOINT`（含 vhost）、`QUEUE`、`EVENT`、`SOURCE_USER`、`SOURCE_PASSWORD`、`SINK_USER` 和 `SINK_PASSWORD`。使用 JDK 21 运行 `java -cp rivomesh-app.jar tests/rabbit/VendorRabbitAcceptance.java publish`，随后用同一个事件 ID 执行 `requeue`、恢复原 Broker、`consume`、`confirmed`。TLS 使用 JVM 信任库并校验主机名。探针覆盖默认交换机路由、被动检查队列、持久发布确认、按原消息 ID 重投和消费 ACK。完整源任务还需验证实例开放队列身份和保留策略读取，并允许所需的重投设置。 [探针](../../tests/rabbit/VendorRabbitAcceptance.java) · [阿里云](https://www.alibabacloud.com/help/en/apsaramq-for-rabbitmq/developer-reference/use-open-source-sdks-to-access-apsaramq-for-rabbitmq-servers) · [华为云](https://support.huaweicloud.com/intl/en-us/usermanual-rabbitmq/rabbitmq-ug-180801004.html) · [腾讯云](https://cloud.tencent.com/document/product/1495/126273)

目前 RabbitMQ 源任务还要求管理 API 能核对同一 Broker、队列标记和保留规则。阿里云各规格有 ACK 时限和重投上限，核对能否满足该档案的无限重投要求，短测收发成功仍需继续核对长期恢复条件。 [阿里云 ACK 超时与重投说明](https://www.alibabacloud.com/help/en/apsaramq-for-rabbitmq/developer-reference/use-open-source-sdks-to-access-apsaramq-for-rabbitmq-servers#ack-timeouts-and-retry-behavior)

东方通提供资料中心的安装包申请入口，金蝶 ADMQ 的单机安装需要核心引擎包和许可证，普元提供 MQ 产品试用入口。中创的 HCMQ 宣称兼容 RabbitMQ 开发接口，验收时需登记实际使用的是 HCMQ、Cloud MQ 还是 InforSuite MQ。宝兰德 BES MQ、中创 InforSuite MQ 和普元 PMQ 的原厂 JMS 工厂、SDK 及可重启测试队列仍需厂商环境。 [东方通资料中心](https://www.tongtech.com/download.html) · [ADMQ 安装资料](https://docs.apusic.com/pages/admq/whitepaper/) · [中创 HCMQ](https://www.inforbus.com/HCMQ/) · [普元 MQ](https://www.primeton.com/products/mes)
- **EMQX** · 源端与目标端均通过本机原生验收。源端覆盖单 Broker 原持久会话及 PostgreSQL 落库。目标端覆盖 MySQL 到 EMQX 发布、TLS 和重启补发。 [源端配置](messaging.md#从-emqx-mqtt-持久会话落库) · [目标配置](messaging.md#写入-emqx-mqtt-目标)

## 湖仓与文件

| 产品或格式 | 源端和目标端评估 |
|---|---|
| Apache Iceberg | 快照与增量扫描区别追加和行级变更。写入侧评估提交、分区、更新删除和重试可见性。[Iceberg 写入](https://iceberg.apache.org/docs/latest/flink-writes/) |
| Apache Paimon | 评估快照、增量读取与变更日志。写入侧先验证主键表、分区和提交恢复。[Paimon 数据文件](https://paimon.apache.org/docs/master/concepts/spec/datafile/) |
| CSV · `CSV_UTF8_V1` | 已验证本地挂载 CSV 与 PostgreSQL 17.12 双向全量。保存文件连接后可浏览文件、预览 SQL 和绑定任务，支持本地及独立 PostgreSQL 日志。导出文件在封存后原子发布，回执中断后复用原文件。通过独立 Provider 提供，文件上限 32 MiB。[验收](../sdd/006-connector-architecture-and-console/acceptance.md#pe-22--独立-csv-全量连接器) |
| MinIO | 评估兼容 S3 的对象读取和批次上传。区分存储访问、文件格式和湖仓表提交，可在本地部署验收。[MinIO API](https://docs.min.io/aistor/developers/s3-api-compatibility/) |

## 图数据库、搜索与向量存储

NebulaGraph 3.8 已提供实验性图空间浏览、点边全量、上游发布增量和目标点标签投影。目标端不会重建原图。

以下条目记录源端和目标端的评估计划。先验证原生客户端与数据模型，再完成恢复场景并登记可支持的部署方式。

| 分类 | 候选产品 | 验证要点 |
|---|---|---|
| 图数据库 | Neo4j、Apache HugeGraph | 核对一致性快照或导出、顶点和边的标识、标签、属性、约束及重放顺序。各引擎的增量接口单独验证。 |
| 搜索与索引 | Apache Solr、Meilisearch、Typesense、Vespa | 核对一致性导出、文档唯一键、索引映射、逐条写入回执，以及更新和删除后的可见性。 |
| 向量与 AI 存储 | Milvus、Weaviate、Pinecone、Chroma、LanceDB | 核对命名空间、租户或集合、向量维度和距离度量、标量元数据、稳定 ID 和重试行为。传输时保留原向量，分别验证写入确认和查询可见性。 |

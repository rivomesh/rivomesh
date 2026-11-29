# 连接器评估

以下产品在「连接器能力」中按关系数据库、分析数据库、NoSQL 数据库、消息系统、搜索与索引、湖仓与文件筛选。每个候选分别标记源端和目标端为「规划中」。进入连接和任务配置前，两个方向分别实施和验收。产品版本和部署形态在验收时记录。

## 数据库

关系数据库和分析数据库都优先评估双向支持。源端先确认能否获得一致性快照，再确认增量协议能否提供事务边界、稳定事件身份和可恢复位点。只有快照或分区导出能力的产品，可先评估独立的全量档案。目标端验证类型、建表和已有表接入、写入确认、故障重试与数据可见性。

| 产品 | 源端评估 | 目标端评估 |
|---|---|---|
| SAP HANA | JDBC 快照，评估 SAP 已公开的触发器式采集方案及部署许可。 | JDBC 批写、MERGE、事务回执、精度和 LOB。[SAP HANA 采集](https://help.sap.com/docs/HANA_SMART_DATA_INTEGRATION/cc7ebd3f344a4cdda20966a7617f52d8/50d9bc0aa8164838aefa3a32ac496164.html) |
| Oscar | 神通原生引擎先做 JDBC 快照，向厂商确认受支持的增量接口。openGauss 版单列档案。 | 按引擎核对大小写、序列、类型、事务回执和重放。[神舟通用](https://shentongdata.com/) |
| PolarDB | MySQL 档案评估启用 binlog 后能否衔接快照，PostgreSQL 档案评估逻辑复制。PolarDB-X 单独验证分布式事务与位点。 | 按产品版本形态、兼容模式和写入端点验证 SQL、分布规则与回执。[产品概览](https://www.alibabacloud.com/help/en/polardb/product-introduction)、[MySQL binlog](https://www.alibabacloud.com/help/en/polardb/polardb-for-mysql/user-guide/enable-binary-logging)、[PostgreSQL 逻辑复制槽](https://www.alibabacloud.com/help/en/polardb/polardb-for-postgresql/subscription-management) |
| IBM Db2 | 优先验证 LUW 快照和 IBM Capture 变更表，IBM i 和 z/OS 单列档案。 | JDBC、MERGE、标识列、提交回执和 LOB。[IBM 源表登记](https://www.ibm.com/docs/en/idr/11.4.0?topic=sources-registering-db2-tables-as) |
| MariaDB | 评估 binlog 解析、GTID 域、主备切换和积压日志。MySQL 与 MariaDB 的 GTID 实现不兼容。 | 验证类型、DDL、生成列和重复回放。[MariaDB GTID](https://mariadb.com/docs/server/ha-and-performance/standard-replication/gtid) |
| Percona Server for MySQL | 先评估 MySQL binlog 解析复用，Percona XtraDB Cluster 单列档案验证集群事务和采集节点切换。 | 验证引擎限制、端点角色和提交后重放。[Percona 集群复制](https://docs.percona.com/percona-xtradb-cluster/8.4/faq.html) |
| Transwarp KunDB | 按兼容模式读取快照，向厂商确认分布式增量订阅。 | 单独验证分布式事务、分片键和故障回执。[星环数据库](https://www.transwarp.cn/product/database) |
| Transwarp Inceptor | 从一致性快照或分区导出入手，确认可用的增量协议。 | 验证批量装载、分区接管和回执可见性。[星环数据平台](https://www.transwarp.cn/product/tdh/) |
| Transwarp ArgoDB | 从一致性快照或分区导出入手，确认是否提供可恢复的增量。 | 验证分布键、批量装载、更新删除与提交可见性。[星环 ArgoDB](https://www.transwarp.cn/product/argodb/) |
| Apache HBase | 评估快照接续 WAL 复制、列族范围、Region 移动及断点恢复。 | 评估行键、列族映射、单元格时间戳、Delete 语义和可幂等重试的写入档案。[Apache HBase 集群复制](https://hbase.apache.org/docs/operational-management/cluster-replication/) |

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
| Greenplum、Apache Cloudberry | 两个产品分别验证 MPP 快照和并行导出。 | 并行装载、数据分布、行级更新删除和回执。[Greenplum](https://github.com/greenplum-db/gpdb-archive) · [Cloudberry](https://cloudberry.apache.org/) |
| 阿里云 Hologres | 评估快照接续 binlog、保留范围与位点。 | 主键表批量写入、更新删除和故障恢复。[Hologres](https://help.aliyun.com/en/hologres/user-guide/subscribe-to-hologres-binary-logs) |
| Elasticsearch、OpenSearch | 先评估一致性导出，增量来源单独确认。 | 分别验证映射、文档 ID、Bulk API 逐条失败和重放。[Elasticsearch](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk) · [OpenSearch](https://docs.opensearch.org/latest/api-reference/document-apis/bulk/) |

## 更多消息系统

| 产品 | 源端和目标端评估 |
|---|---|
| IBM MQ | JMS 客户端、持久订阅、确认与重投，验证持久投递和提交后重连。[IBM MQ Java 接口](https://www.ibm.com/docs/en/ibm-mq/9.3.x?topic=overview-mq-java-language-interfaces) |
| 金蝶天燕 Apusic ADMQ | 按标准版和各兼容引擎评估协议、订阅、投递确认和恢复。[ADMQ 白皮书](https://docs.apusic.com/pages/admq/whitepaper/) |
| 普元 Primeton MQ | 确认实际 AMQP 等协议档案，验证路由、确认、重投和重新投递的标识。[Primeton MQ 文档](https://help.primeton.com/pmq/) |
| EMQX（MQTT） | 核对 QoS、持久会话、共享订阅、离线消息、保留消息及发布确认。[EMQX MQTT](https://docs.emqx.com/en/emqx/latest/get-started/messaging/mqtt-concepts.html) |

## 湖仓与文件

| 产品或格式 | 源端和目标端评估 |
|---|---|
| Apache Iceberg | 快照与增量扫描区别追加和行级变更。写入侧评估提交、分区、更新删除和重试可见性。[Iceberg 写入](https://iceberg.apache.org/docs/latest/flink-writes/) |
| Apache Paimon | 评估快照、增量读取与变更日志。写入侧先验证主键表、分区和提交恢复。[Paimon 数据文件](https://paimon.apache.org/docs/master/concepts/spec/datafile/) |
| CSV、Apache Parquet | 提供批量导入和导出的评估入口。CSV 确认编码、引号和空值。Parquet 验证嵌套结构和分区，记录批次文件发布的恢复语义。[CSV](https://www.rfc-editor.org/rfc/rfc4180) · [Parquet](https://parquet.apache.org/) |
| MinIO | 评估兼容 S3 的对象读取和批次上传。区分存储访问、文件格式和湖仓表提交，可在本地部署验收。[MinIO API](https://docs.min.io/aistor/developers/s3-api-compatibility/) |

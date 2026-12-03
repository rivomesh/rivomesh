(() => {
'use strict';

const candidates = [
  {
    id:'SAP_HANA', name:'SAP HANA', category:'RELATIONAL',
    icon:'sap-hana.png', website:'https://www.sap.com/products/data-cloud/hana.html',
    zh:['先验证一致性快照，再评估 SAP 提供的触发器式变更采集。','评估 JDBC 批量写入、MERGE、事务回执和 LOB。'],
    en:['Qualify consistent snapshots, then evaluate SAP’s trigger-based capture.','Evaluate JDBC batch writes, MERGE, transaction receipts and LOBs.']
  },
  {
    id:'OSCAR', name:'Oscar', category:'RELATIONAL',
    icon:'oscar.png', wide:true, onDark:true, website:'https://shentongdata.com/',
    zh:['评估神通数据库 JDBC 快照，请厂商确认可用的增量接口。','按实际引擎验证批量写入、事务回执和类型映射。'],
    en:['Evaluate native JDBC snapshots and confirm supported change interfaces with the vendor.','Qualify bulk writes, transaction receipts and type mappings per engine.']
  },
  {
    id:'POLARDB', name:'PolarDB', category:'RELATIONAL',
    icon:'polardb.png', website:'https://www.alibabacloud.com/help/en/polardb/product-introduction',
    zh:['按 MySQL、PostgreSQL 和分布式档案分别验证 binlog 或逻辑复制。','按引擎和写入端点验证 SQL 语义、分布键和回执。'],
    en:['Qualify binlog or logical replication separately for MySQL, PostgreSQL and distributed profiles.','Qualify SQL semantics, distribution keys and receipts per engine and writer endpoint.']
  },
  {
    id:'IBM_DB2', name:'IBM Db2', category:'RELATIONAL',
    icon:'ibm-db2.png', website:'https://www.ibm.com/products/db2',
    zh:['Db2 LUW 全量快照、保存连接和 SQL 工作区已实测。','MySQL 全量和增量写入、外部日志及重启续传已实测。'],
    en:['Db2 LUW snapshots, saved connections, and native SQL are verified.','MySQL snapshots, CDC, an external journal, and Worker restart are verified.']
  },
  {
    id:'MARIADB', name:'MariaDB', category:'RELATIONAL',
    icon:'mariadb.png', website:'https://mariadb.com/products/community-server/',
    zh:['评估 binlog 事件和 MariaDB 自身的 GTID 域、位点及切换。','评估类型、DDL、生成列和重复回放行为。'],
    en:['Evaluate binlog events, MariaDB GTID domains, offsets and failover.','Evaluate type mapping, DDL, generated columns and replay behavior.']
  },
  {
    id:'PERCONA_SERVER', name:'Percona Server for MySQL', category:'RELATIONAL',
    icon:'percona-server.png', website:'https://www.percona.com/software/mysql-database/percona-server',
    zh:['以 MySQL binlog 为起点，单独验证扩展事件和集群故障切换。','评估 MySQL 方言、引擎差异和提交后重放。'],
    en:['Start with MySQL binlog. Qualify extension events and cluster failover separately.','Evaluate the MySQL dialect, storage engine differences and replay after commit.']
  },
  {
    id:'TRANSWARP_KUNDB', name:'Transwarp KunDB', category:'RELATIONAL',
    icon:'transwarp-kundb.png', website:'https://www.transwarp.cn/product/database',
    zh:['按兼容模式评估快照，向厂商确认分布式增量订阅。','评估分布式事务、分片键和回执重放。'],
    en:['Evaluate snapshots by compatibility mode and confirm distributed capture with the vendor.','Evaluate distributed transactions, shard keys and receipt replay.']
  },
  {
    id:'TRANSWARP_INCEPTOR', name:'Transwarp Inceptor', category:'ANALYTICAL',
    icon:'transwarp-inceptor.png', onDark:true, website:'https://www.transwarp.cn/product/tdh/',
    zh:['优先评估可重复读取的快照或分区导出，增量接口待确认。','评估批量装载、分区和失败重试后的可见性。'],
    en:['Start with consistent snapshots or partition exports. Confirm change interfaces.','Evaluate bulk loading, partition handling and visibility after retry.']
  },
  {
    id:'TRANSWARP_ARGODB', name:'Transwarp ArgoDB', category:'ANALYTICAL',
    icon:'transwarp-argodb.png', website:'https://www.transwarp.cn/product/argodb/',
    zh:['优先评估一致性快照和分区导出，确认是否提供可续传的增量。','评估批量装载、分布键、更新删除和提交可见性。'],
    en:['Start with consistent snapshots and partition exports. Confirm resumable change capture.','Evaluate bulk loading, distribution keys, row changes and commit visibility.']
  },
  {
    id:'HBASE', name:'Apache HBase', category:'NOSQL',
    icon:'hbase.png', wide:true, website:'https://hbase.apache.org/',
    zh:['评估快照与 WAL 复制的衔接、列族范围和 Region 迁移后的续传。','评估行键、列族、单元格时间戳和 Put / Delete 的重复回放。'],
    en:['Evaluate snapshot-to-WAL replication, column family scope and recovery after region moves.','Evaluate row keys, column families, cell timestamps and replay of Put and Delete mutations.']
  },
  {
    id:'TONGLINK_Q', name:'TongLINK/Q', category:'MESSAGING',
    icon:'tonglinkq.png', wide:true, website:'https://www.tongtech.com/pctype/26.html',
    zh:['厂商公开支持 JMS，评估专用客户端、确认和重投。','评估 JMS 持久发送、消息标识和断线后的回执。'],
    en:['The vendor documents JMS. Evaluate the vendor client, acknowledgments and redelivery.','Evaluate persistent JMS delivery, message IDs and receipts after reconnect.']
  },
  {
    id:'BES_MQ', name:'BES MQ', category:'MESSAGING',
    icon:'bes-mq.png', wide:true, onDark:true, website:'https://www.bessystem.com/partinfo/101100/info?p=101',
    zh:['厂商提供多语言客户端，先确认可用的 JMS、线协议或 SDK。','评估可用客户端的持久发送、失败重试和去重。'],
    en:['The vendor provides client libraries. Confirm JMS, wire protocols or SDKs.','Evaluate persistent delivery, retries and deduplication with the supported client.']
  },
  {
    id:'INFORSUITE_MQ', name:'InforSuite MQ', category:'MESSAGING',
    icon:'inforsuite-mq.png', wide:true, website:'https://www.inforbus.com/MQ/',
    zh:['厂商公开 JMS、AMQP、MQTT、STOMP。确认 AMQP 协议版本、订阅和确认语义。','按实际协议验证持久投递、路由和回执。'],
    en:['The vendor documents JMS, AMQP, MQTT and STOMP. Confirm the AMQP wire version, subscriptions and acknowledgments.','Qualify persistent delivery, routing and receipts for the selected protocol.']
  },
  {
    id:'APSARAMQ', name:'ApsaraMQ', category:'MESSAGING',
    icon:'apsaramq.png', website:'https://www.alibabacloud.com/help/en/ram/services-that-work-with-sts',
    zh:['按 Kafka、RocketMQ 和 RabbitMQ 子服务验证客户端、授权与消费位点。','按子服务验证发送回执、配置限制和重试行为。'],
    en:['Qualify client access, authorization and offsets per Kafka, RocketMQ and RabbitMQ service.','Qualify acknowledgments, service limits and retries per service.']
  },
  {
    id:'HUAWEI_DMS', name:'Huawei Cloud DMS', category:'MESSAGING',
    icon:'huawei-dms.png', website:'https://www.huaweicloud.com/product/dms',
    zh:['按 Kafka、RocketMQ 和 RabbitMQ 子服务验证接入认证与重连续消费。','验证各子服务的持久发送、确认及配额错误处理。'],
    en:['Qualify authentication and consumer recovery per Kafka, RocketMQ and RabbitMQ service.','Qualify persistent delivery, confirmations and quota handling per service.']
  },
  {
    id:'TENCENT_TDMQ', name:'Tencent Cloud TDMQ', category:'MESSAGING',
    icon:'tencent-tdmq.png', website:'https://cloud.tencent.com/product/message-queue-catalog',
    zh:['按 CKafka、RocketMQ、RabbitMQ 和 Pulsar 验证订阅恢复。MQTT 单独评估。','按协议验证生产确认、TLS、重试和服务限制。'],
    en:['Qualify subscription recovery for CKafka, RocketMQ, RabbitMQ and Pulsar. Evaluate MQTT separately.','Qualify producer confirmations, TLS, retries and service limits by protocol.']
  },
  {
    id:'TIDB', name:'TiDB', category:'RELATIONAL',
    icon:'tidb.png', website:'https://docs.pingcap.com/tidb/stable/ticdc-overview/',
    zh:['评估一致性快照接续 TiCDC，以及位点恢复与重投。','评估批量写入、更新删除和分布式事务重放。'],
    en:['Evaluate snapshot-to-TiCDC handoff, checkpoint recovery and redelivery.','Evaluate bulk writes, updates, deletes and distributed transaction replay.']
  },
  {
    id:'YASHANDB', name:'YashanDB', nameZh:'崖山数据库 YashanDB', category:'RELATIONAL',
    icon:'yashandb.png', wide:true, website:'https://www.yashandb.com/',
    zh:['评估 JDBC 快照及 YStream 增量位点与事务边界。','优先评估 Oracle 迁移、类型映射、更新删除和回执。'],
    en:['Evaluate JDBC snapshots, YStream offsets and transaction boundaries.','Start with Oracle migrations, type mapping, row changes and receipts.']
  },
  {
    id:'MONGODB', name:'MongoDB', category:'NOSQL',
    icon:'mongodb.png', website:'https://www.mongodb.com/docs/manual/changestreams/',
    zh:['评估集合快照接续 Change Streams、恢复令牌及变更事件。','评估 BSON、文档 ID、更新删除和重试去重。'],
    en:['Evaluate collection snapshots, change streams, resume tokens and events.','Evaluate BSON, document IDs, updates, deletes and retry deduplication.']
  },
  {
    id:'STARROCKS', name:'StarRocks', category:'ANALYTICAL',
    icon:'starrocks.png', website:'https://www.starrocks.io/',
    zh:['先评估全量读取及一致性导出，再确认增量接口。','优先验证主键表、Stream Load 提交恢复、更新和删除。'],
    en:['Start with full reads and consistent exports, then confirm change interfaces.','Start with primary-key tables, Stream Load recovery, updates and deletes.']
  },
  {
    id:'ELASTICSEARCH', name:'Elasticsearch', category:'SEARCH',
    icon:'elasticsearch.png', website:'https://www.elastic.co/elasticsearch/',
    zh:['评估索引快照式导出，单独确认可恢复的变更来源。','先评估批量建索引、文档 ID、逐条失败、更新与删除。'],
    en:['Evaluate consistent index export and a separate resumable change feed.','Start with bulk indexing, document IDs, item failures, updates and deletes.']
  },
  {
    id:'OPENSEARCH', name:'OpenSearch', category:'SEARCH',
    icon:'opensearch.png', website:'https://opensearch.org/',
    zh:['评估索引快照式导出，单独确认可恢复的变更来源。','先评估 Bulk API、映射、逐条回执和失败重放。'],
    en:['Evaluate consistent index export and a separate resumable change feed.','Start with the Bulk API, mappings, per-item results and replay.']
  },
  {
    id:'IBM_MQ', name:'IBM MQ', category:'MESSAGING',
    icon:'ibm-mq.png', website:'https://www.ibm.com/products/mq',
    zh:['原生 MQI 源端已验证单 Queue Manager 持久队列、同步日志落盘后确认及原卷恢复。','原生 MQI 目标端已验证持久提交、积压补发及同名队列替换保护。'],
    en:['Native MQI capture was verified against one queue manager, including persistent messages, journal-before-ACK and recovery on the original volume.','Native MQI delivery was verified for persistent commits, backlog recovery and detection of replaced queues.']
  },
  {
    id:'APUSIC_ADMQ', name:'Apusic ADMQ', nameZh:'金蝶天燕 Apusic ADMQ', category:'MESSAGING',
    icon:'apusic-admq.png', wide:true, website:'https://www.apusic.com/products',
    zh:['Kafka 兼容档案有 SASL_SSL 和消费位点探针。原厂环境待验。','Kafka 探针检查 Topic 身份、发布回执和配置权限。其他协议单独验收。'],
    en:['The Kafka profile has a SASL_SSL and offset probe. Vendor validation is pending.','The Kafka probe checks topic identity, publication receipt and config permissions. Qualify other protocols separately.']
  },
  {
    id:'PRIMETON_MQ', name:'Primeton MQ', nameZh:'普元 Primeton MQ', category:'MESSAGING',
    icon:'primeton-mq.png', wide:true, website:'https://help.primeton.com/pmq/',
    zh:['厂商文档提供 PMQ JMS 客户端、TCP 入口、凭据与队列。源端需用原厂 Broker 验证手动确认和重投。','需用原厂 SDK 和 Broker 验证持久投递、回滚、重连和发布回执。'],
    en:['The vendor documents a PMQ JMS client, TCP endpoint, credentials and queue. Verify manual acknowledgment and redelivery against a Primeton broker.','Verify persistent delivery, rollback, reconnection and receipts against the official client and broker.']
  },
  {
    id:'ICEBERG', name:'Apache Iceberg', category:'LAKEHOUSE',
    icon:'iceberg.png', website:'https://iceberg.apache.org/',
    zh:['评估快照读取和增量扫描，区分追加与更新删除。','先评估提交、分区、更新删除及重试后的可见性。'],
    en:['Evaluate snapshot reads and incremental scans for appends and row changes.','Start with commits, partitioning, row changes and visibility after retries.']
  },
  {
    id:'PAIMON', name:'Apache Paimon', category:'LAKEHOUSE',
    icon:'paimon.png', website:'https://paimon.apache.org/',
    zh:['评估快照、增量读取及变更日志的完整性。','先验证主键表更新删除、提交恢复和分区写入。'],
    en:['Evaluate snapshots, incremental reads and changelog completeness.','Start with primary-key updates and deletes, commit recovery and partition writes.']
  },
  {
    id:'HIGHGO', name:'HighGo HGDB', nameZh:'瀚高 HGDB', category:'RELATIONAL',
    icon:'highgo.png', wide:true, website:'https://www.highgo.com/',
    zh:['评估 JDBC 快照，确认各档案的逻辑解码与位点能力。','按部署形态验证类型、写入语义和事务回执。'],
    en:['Evaluate JDBC snapshots and confirm logical decoding and offset support by profile.','Qualify types, write semantics and transaction receipts by deployment.']
  },
  {
    id:'TDSQL_MYSQL', name:'TDSQL for MySQL', nameZh:'腾讯云 TDSQL MySQL 版', category:'RELATIONAL',
    icon:'tdsql.png', website:'https://cloud.tencent.com/product/dcdb',
    zh:['按部署形态验证快照、可访问的 binlog 与分布式位点。','验证分片键、跨分片事务、故障切换和回执。'],
    en:['Qualify snapshots, accessible binlogs and distributed offsets by deployment.','Evaluate shard keys, distributed transactions, failover and receipts.']
  },
  {
    id:'TDSQL_POSTGRESQL', name:'TDSQL for PostgreSQL', nameZh:'腾讯云 TDSQL PostgreSQL 版', category:'RELATIONAL',
    icon:'tdsql.png', website:'https://cloud.tencent.com/product/tbase',
    zh:['面向存量与私有化迁移，评估快照和可用的逻辑增量。','验证私有化及存量环境的分布键、事务和目标回执。'],
    en:['Evaluate snapshots and logical changes for existing and private deployments.','Qualify distribution keys, transactions and receipts in those deployments.']
  },
  {
    id:'GREENPLUM', name:'Greenplum', category:'ANALYTICAL',
    icon:'greenplum.png', wide:true, website:'https://github.com/greenplum-db/gpdb-archive',
    zh:['优先评估一致性快照与并行导出，增量协议单独确认。','评估并行装载、分布策略、更新删除和重试。'],
    en:['Start with consistent snapshots and parallel export. Confirm change interfaces separately.','Evaluate parallel loading, distribution, row changes and retries.']
  },
  {
    id:'CLOUDBERRY', name:'Apache Cloudberry', category:'ANALYTICAL',
    icon:'cloudberry.png', website:'https://cloudberry.apache.org/',
    zh:['评估 MPP 快照、分段导出与可用变更接口。','评估批量装载、分布规则与失败后的提交状态。'],
    en:['Evaluate MPP snapshots, segment exports and available change interfaces.','Evaluate bulk loading, distribution and commit state after failure.']
  },
  {
    id:'HOLOGRES', name:'Hologres', nameZh:'阿里云 Hologres', category:'ANALYTICAL',
    icon:'hologres.png', website:'https://www.alibabacloud.com/help/en/hologres/product-overview/what-is-hologres',
    zh:['评估全量读取接续 Hologres binlog、保留范围和位点。','评估批量写入、主键更新删除及恢复。'],
    en:['Evaluate snapshot-to-binlog handoff, retention and offsets.','Evaluate bulk writes, primary-key updates and deletes, and recovery.']
  },
  {
    id:'EMQX', name:'EMQX (MQTT)', category:'MESSAGING',
    icon:'emqx.png', website:'https://www.emqx.com/en',
    zh:['官方 Broker 已通过 MQTT 5 密码认证、QoS 1 离线会话与手动确认协议预检。RivoMesh 采集待端到端验收。','官方 Broker 已通过 QoS 1 发布确认。RivoMesh 投递、TLS 和 Broker 重启恢复待验收。'],
    en:['The official broker passed MQTT 5 password, QoS 1 offline session and manual ACK checks. RivoMesh capture awaits end-to-end qualification.','The official broker passed QoS 1 publish acknowledgment. RivoMesh delivery, TLS and broker restart recovery await qualification.']
  },
  {
    id:'CSV', name:'CSV', category:'LAKEHOUSE',
    website:'https://www.rfc-editor.org/rfc/rfc4180',
    zh:['评估全量导入、编码、列名、引号和空值。','评估批次导出、分片文件命名和失败后的重复发布。'],
    en:['Evaluate full imports, encoding, headers, quoting and null handling.','Evaluate batch export, shard filenames and safe publication after failure.']
  },
  {
    id:'PARQUET', name:'Apache Parquet', category:'LAKEHOUSE',
    icon:'parquet.png', website:'https://parquet.apache.org/',
    zh:['评估批量导入、嵌套类型、分区及跨文件结构一致性。','评估分区导出、类型映射和批次文件提交。'],
    en:['Evaluate bulk imports, nested types, partitions and cross-file schema consistency.','Evaluate partitioned exports, type mappings and batch file commits.']
  },
  {
    id:'MINIO', name:'MinIO (S3-compatible)', nameZh:'MinIO（兼容 S3）', category:'LAKEHOUSE',
    icon:'minio.png', website:'https://www.min.io/',
    zh:['评估通过对象目录读取文件、版本识别和重复发现。','评估对象上传、批次清单、重试去重和发布恢复。'],
    en:['Evaluate file discovery by object listing, version identity and duplicate discovery.','Evaluate object upload, batch manifests, idempotency and publication recovery.']
  },
  {
    id:'NEO4J', name:'Neo4j', category:'GRAPH',
    icon:'neo4j.png', website:'https://neo4j.com/',
    zh:['评估一致性图导出及 CDC 位点续读。','评估节点和关系标识、约束与重放。'],
    en:['Evaluate consistent graph exports and resumable CDC positions.','Evaluate node and relationship identity, constraints and replay.']
  },
  {
    id:'NEBULAGRAPH', name:'NebulaGraph', category:'GRAPH',
    icon:'nebulagraph.png', website:'https://www.nebula-graph.io/',
    zh:['评估 Space 导出、分区扫描和变更接口。','评估顶点 ID、边类型、Rank 和批量重试。'],
    en:['Evaluate graph space exports, partition scans and change interfaces.','Evaluate vertex IDs, edge types, ranks and bulk retries.']
  },
  {
    id:'APACHE_AGE', name:'Apache AGE', category:'GRAPH',
    icon:'apache-age.png', website:'https://age.apache.org/',
    zh:['评估 PostgreSQL 扩展中的顶点、关系与快照。','评估图标签、属性类型及 Cypher 写入。'],
    en:['Evaluate snapshots of vertices and edges in the PostgreSQL extension.','Evaluate graph labels, property types and Cypher writes.']
  },
  {
    id:'HUGEGRAPH', name:'Apache HugeGraph', category:'GRAPH',
    icon:'hugegraph.png', website:'https://hugegraph.apache.org/',
    zh:['评估图结构和顶点、边的分页导出。','评估图模式、批量导入及失败后重试。'],
    en:['Evaluate paged export of graph schema, vertices and edges.','Evaluate graph schema handling, bulk imports and retry after failure.']
  },
  {
    id:'SOLR', name:'Apache Solr', category:'SEARCH',
    icon:'solr.png', website:'https://solr.apache.org/', wide:true,
    zh:['评估按唯一键导出索引文档。','评估字段映射、批量更新、删除与提交可见性。'],
    en:['Evaluate export of indexed documents by unique key.','Evaluate field mapping, batch updates, deletes and commit visibility.']
  },
  {
    id:'MEILISEARCH', name:'Meilisearch', category:'SEARCH',
    icon:'meilisearch.png', website:'https://www.meilisearch.com/',
    zh:['评估索引文档、设置和导出期间的一致性。','评估文档主键、异步任务状态与失败重放。'],
    en:['Evaluate indexed documents, settings and consistency during export.','Evaluate document keys, asynchronous task status and failure replay.']
  },
  {
    id:'TYPESENSE', name:'Typesense', category:'SEARCH',
    icon:'typesense.png', website:'https://typesense.org/',
    zh:['评估集合模式、文档导出和分批恢复。','评估批量导入的逐行结果及覆盖写入。'],
    en:['Evaluate collection schemas, document exports and batch resume.','Evaluate per-row bulk import results and document upserts.']
  },
  {
    id:'VESPA', name:'Vespa', category:'SEARCH',
    icon:'vespa.png', website:'https://vespa.ai/', wide:true,
    zh:['评估按命名空间导出文档和断点恢复。','评估索引与向量字段类型、文档变更及批量确认。'],
    en:['Evaluate namespace-scoped document exports and resumable traversal.','Evaluate search and vector field types, document changes and batch acknowledgments.']
  },
  {
    id:'MILVUS', name:'Milvus', category:'VECTOR',
    icon:'milvus.png', website:'https://milvus.io/',
    zh:['评估集合、分区、向量和标量字段的批量读取。','评估向量维度、主键、批量写入及可见性。'],
    en:['Evaluate bulk reads of collections, partitions, vectors and scalar fields.','Evaluate vector dimensions, primary keys, bulk writes and visibility.']
  },
  {
    id:'QDRANT', name:'Qdrant', category:'VECTOR',
    icon:'qdrant.png', website:'https://qdrant.tech/',
    zh:['评估点、命名向量和载荷的可续读分页。','评估点 ID、载荷映射、批量写入确认和删除。'],
    en:['Evaluate resumable pagination of points, named vectors and payloads.','Evaluate point IDs, payload mapping, bulk write acknowledgment and deletes.']
  },
  {
    id:'WEAVIATE', name:'Weaviate', category:'VECTOR',
    icon:'weaviate.png', website:'https://weaviate.io/',
    zh:['评估集合、租户、对象和向量的一致性读取。','评估 UUID、命名向量、引用和逐对象批量结果。'],
    en:['Evaluate consistent reads of collections, tenants, objects and vectors.','Evaluate UUIDs, named vectors, references and per-object batch results.']
  },
  {
    id:'PINECONE', name:'Pinecone', category:'VECTOR',
    icon:'pinecone.png', website:'https://www.pinecone.io/',
    zh:['评估索引类型、命名空间及可用的列表或导出方式。','评估向量 ID、元数据、写入确认及最终可见性。'],
    en:['Evaluate index types, namespaces and available listing or export methods.','Evaluate vector IDs, metadata, write acknowledgment and eventual visibility.']
  },
  {
    id:'CHROMA', name:'Chroma', category:'VECTOR',
    icon:'chroma.png', website:'https://www.trychroma.com/',
    zh:['评估租户和集合下的文档、向量及元数据读取。','评估文档 ID、向量维度、批量 upsert 和删除。'],
    en:['Evaluate document, embedding and metadata reads across tenants and collections.','Evaluate document IDs, vector dimensions, bulk upserts and deletes.']
  },
  {
    id:'LANCEDB', name:'LanceDB', category:'VECTOR',
    icon:'lancedb.png', website:'https://lancedb.com/',
    zh:['评估表版本、Arrow 类型和指定版本快照。','评估 schema 演进、按键合并和失败后的提交结果。'],
    en:['Evaluate table versions, Arrow types and versioned snapshots.','Evaluate schema evolution, merge by key and commit outcomes after failure.']
  }
];

window.RivomeshAdapterRoadmap = candidates;
})();

# Connector evaluations

The Adapter capabilities page filters these candidates into relational databases, analytics databases, NoSQL databases, messaging, search and indexing, and lakehouse and files. Each candidate shows Planned for both source and destination. Implementation and qualification are separate for each role. Record product releases and deployment profiles during qualification.

## Databases

Evaluate both source and destination for existing and new database connectors where feasible. On the source, qualify a consistent snapshot, transaction boundaries, stable event identity and a resumable position. A product with reliable snapshot or partition export can start with a snapshot-only profile. On the destination, qualify type mapping, table creation and adoption, receipts, retry and visibility after commit.

| Product | Source evaluation | Destination evaluation |
|---|---|---|
| SAP HANA | JDBC snapshots and SAP's documented trigger-based capture, including deployment and licensing requirements. | JDBC batch writes, MERGE, transaction receipts, precision and LOBs. [SAP HANA capture](https://help.sap.com/docs/HANA_SMART_DATA_INTEGRATION/cc7ebd3f344a4cdda20966a7617f52d8/50d9bc0aa8164838aefa3a32ac496164.html) |
| Oscar | Native JDBC snapshots and vendor confirmation of change interfaces. Qualify the openGauss edition separately. | Identifier case, sequences, types, transaction receipts and replay by engine. [Shentong](https://shentongdata.com/) |
| PolarDB | MySQL binlog after activation and PostgreSQL logical replication. Evaluate PolarDB-X independently for distributed transactions and offsets. | SQL, distribution and receipts per engine, compatibility mode and writer endpoint. [Overview](https://www.alibabacloud.com/help/en/polardb/product-introduction), [MySQL binlog](https://www.alibabacloud.com/help/en/polardb/polardb-for-mysql/user-guide/enable-binary-logging), [PostgreSQL logical replication slots](https://www.alibabacloud.com/help/en/polardb/polardb-for-postgresql/subscription-management) |
| IBM Db2 | Begin with LUW snapshots and IBM Capture change tables. Qualify IBM i and z/OS separately. | JDBC, MERGE, identity columns, commit receipts and LOBs. [IBM source table registration](https://www.ibm.com/docs/en/idr/11.4.0?topic=sources-registering-db2-tables-as) |
| MariaDB | Binlog events, MariaDB GTID domains, failover and log retention. MariaDB and MySQL use incompatible GTID implementations. | Types, DDL, generated columns and replay behavior. [MariaDB GTID](https://mariadb.com/docs/server/ha-and-performance/standard-replication/gtid) |
| Percona Server for MySQL | Start with the MySQL binlog. Qualify XtraDB Cluster transactions and source member failover separately. | Engine boundaries, writer endpoint and replay after commit. [Percona cluster replication](https://docs.percona.com/percona-xtradb-cluster/8.4/faq.html) |
| Transwarp KunDB | Snapshots by compatibility mode and vendor confirmation of distributed change subscriptions. | Distributed transactions, shard keys and receipts after failure. [Transwarp databases](https://www.transwarp.cn/product/database) |
| Transwarp Inceptor | Consistent snapshots or partition exports first, with a separate assessment of incremental interfaces. | Bulk loads, partition adoption and commit visibility. [Transwarp Data Hub](https://www.transwarp.cn/product/tdh/) |
| Transwarp ArgoDB | Consistent snapshots or partition exports first. Confirm resumable capture interfaces. | Distribution keys, bulk loads, updates, deletes and commit visibility. [Transwarp ArgoDB](https://www.transwarp.cn/product/argodb/) |
| Apache HBase | Snapshot-to-WAL handoff, column family scope, region movement and resume. | Row keys, column family mapping, cell timestamps, deletes and idempotent retries. [Apache HBase cluster replication](https://hbase.apache.org/docs/operational-management/cluster-replication/) |

## Messaging

The CAICT security and trust assessment covers the submitted vendor products. RivoMesh compatibility requires qualification of each wire protocol, client and deployment profile. [Assessment announcement](https://m.thepaper.cn/newsDetail_forward_32195540)

| Product | Candidate integration and qualification |
|---|---|
| TongTech TongLINK/Q | The vendor documents JMS. Evaluate its Java client, API dependencies and deployment license. Verify acknowledgment, redelivery, stable message identity, persistent publish and commit outcome. [TongTech](https://www.tongtech.com/en/Application-Support/Application-Support-218.html) |
| BES MQ | The vendor lists multilingual clients. Confirm the product protocol, Java 21 support, SDK artifacts and redistribution terms before choosing a generic client or a dedicated SDK integration. [BES product catalog](https://www.bessystem.com/partinfo/101100/info?p=101) |
| InforSuite MQ | The vendor documents JMS, AMQP, MQTT and STOMP. Confirm the exact AMQP wire version and how transactions, routing and durable acknowledgments work before selecting a client. [InforSuite MQ](https://www.inforbus.com/MQ/) |
| Alibaba Cloud ApsaraMQ | Evaluate reuse of Kafka, RocketMQ and RabbitMQ clients per service. Qualify authorization, offsets or redelivery, acknowledgments, quotas and management APIs. [Alibaba Cloud service list](https://www.alibabacloud.com/help/en/ram/services-that-work-with-sts) |
| Huawei Cloud DMS | Qualify Kafka, RocketMQ and RabbitMQ separately, including authentication, endpoints, consumer recovery, publish confirmation, quotas and management API permissions. [Huawei Cloud DMS](https://www.huaweicloud.com/product/dms) |
| Tencent Cloud TDMQ | Qualify CKafka, RocketMQ, RabbitMQ and Pulsar separately. Evaluate MQTT QoS, session state, offline retention and event identity in its own profile. [Tencent Cloud service selection](https://cloud.tencent.com/document/product/597/122742) |

Begin managed broker qualification with a pre-created topic or queue. Exercise process restart, network interruption, broker recovery and duplicate confirmations. Record offsets, transactions and topic identity for Kafka, confirms, queue properties and management access for RabbitMQ, client transport and confirmations for RocketMQ, and subscriptions, listeners, acknowledgments and redelivery for Pulsar. Publish the recovery guarantees for each qualified service profile.

## Additional databases and search systems

| Product | Source evaluation | Destination evaluation |
|---|---|---|
| TiDB | Snapshot handoff to TiCDC, Resolved TS, recovery position and replay. | Distributed transactions, bulk writes and replay. [TiCDC](https://docs.pingcap.com/tidb/stable/ticdc-overview/) |
| YashanDB | JDBC snapshots, YStream, transaction boundaries and retained offsets. | Prioritize type mapping, writes and receipts for Oracle migrations. [YStream](https://doc.yashandb.com/yashandb/23.4/zh/All-Manuals/Product-Security/High-Availability/Data-Synchronization.html) |
| HighGo HGDB | JDBC snapshots and logical decoding per deployment. | Bulk JDBC writes, types and transaction receipts. [HighGo JDBC](https://www.highgo.com/document/zh-cn/application/jdbc.html) |
| Tencent Cloud TDSQL for MySQL | Accessible binlogs, shard topology and distributed positions. | Shard routes, distributed transactions and recovery. [TDSQL binlog](https://cloud.tencent.com/document/product/557/47582) |
| Tencent Cloud TDSQL for PostgreSQL | Evaluate snapshots and available changes for existing and private deployments. | Distribution keys, commits, receipts and recovery. [Tencent Cloud announcement](https://cloud.tencent.com/announce/detail/2330) |
| MongoDB | Collection snapshots, change streams, resume tokens and change events. | Document IDs, BSON, updates, deletes, receipts and replay deduplication. [MongoDB](https://www.mongodb.com/docs/manual/changestreams/) |
| StarRocks | Start with full reads. Qualify change interfaces separately. | Primary-key tables, Stream Load commits, updates, deletes and recovery. [StarRocks](https://docs.starrocks.io/docs/loading/Stream_Load_transaction_interface/) |
| Greenplum, Apache Cloudberry | Test MPP snapshots and parallel export for each product. | Parallel loading, distribution, row changes and receipts. [Greenplum](https://github.com/greenplum-db/gpdb-archive) · [Cloudberry](https://cloudberry.apache.org/) |
| Alibaba Cloud Hologres | Snapshot-to-binlog handoff, retention and offsets. | Primary-key bulk writes, row changes and failover. [Hologres](https://help.aliyun.com/en/hologres/user-guide/subscribe-to-hologres-binary-logs) |
| Elasticsearch, OpenSearch | Start with consistent index export. Qualify incremental inputs separately. | Test mappings, document IDs, bulk item failures and replay separately. [Elasticsearch](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk) · [OpenSearch](https://docs.opensearch.org/latest/api-reference/document-apis/bulk/) |

## Additional messaging systems

| Product | Source and destination evaluation |
|---|---|
| IBM MQ | JMS client, durable subscriptions, acknowledgments, redelivery, persistent publication and reconnection after commit. [IBM MQ Java interfaces](https://www.ibm.com/docs/en/ibm-mq/9.3.x?topic=overview-mq-java-language-interfaces) |
| Apusic ADMQ | Validate protocol, subscription, publish confirmation and recovery for each standard or compatible engine profile. [ADMQ white paper](https://docs.apusic.com/pages/admq/whitepaper/) |
| Primeton MQ | Confirm the deployed AMQP or other protocol. Test routing, acknowledgments, redelivery and message IDs. [Primeton MQ documentation](https://help.primeton.com/pmq/) |
| EMQX (MQTT) | QoS, persistent sessions, shared subscriptions, offline and retained messages, and publication confirmation. [EMQX MQTT](https://docs.emqx.com/en/emqx/latest/get-started/messaging/mqtt-concepts.html) |

## Lakehouse and files

| Product or format | Source and destination evaluation |
|---|---|
| Apache Iceberg | Distinguish append-only and row-change semantics in snapshots and incremental scans. Evaluate commits, partition handling, row changes and recovery after retry. [Iceberg writes](https://iceberg.apache.org/docs/latest/flink-writes/) |
| Apache Paimon | Snapshots, incremental reads, changelog completeness, primary-key writes, partitions and commit recovery. [Paimon data files](https://paimon.apache.org/docs/master/concepts/spec/datafile/) |
| CSV, Apache Parquet | Bulk imports and exports. Verify CSV encoding, quotation and nulls, plus Parquet nested types and partitions. Define batch file publication and recovery. [CSV](https://www.rfc-editor.org/rfc/rfc4180) · [Parquet](https://parquet.apache.org/) |
| MinIO | S3-compatible object reads and batch uploads. Qualify storage, formats and lake table commits independently against a local deployment. [MinIO API](https://docs.min.io/aistor/developers/s3-api-compatibility/) |

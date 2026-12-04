package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.ConnectorCapability.Mode;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.cdc.MessageConnectors;

import java.util.*;

/** Availability is explicit; planned connectors are never selectable as working adapters. */
public final class AdapterCatalog {
    private AdapterCatalog() {}
    public static List<Map<String,String>> entries() {
        List<Map<String,String>> rows=new ArrayList<>();
        add(rows,"MYSQL",Role.SOURCE,Status.AVAILABLE,"5.7.44, 8.0.46, 8.2.0 and 8.4.13 standalone, GTID promotion and single-primary Group Replication","5.7.44、8.0.46、8.2.0 和 8.4.13 已验证单机、GTID 主库提升和单主组复制。");
        add(rows,"OPENGAUSS",Role.SOURCE,Status.AVAILABLE,
                "7.0.0-RC3 PG/UTF8 single primary: exported snapshots, full row images and original-slot recovery verified with PostgreSQL, MySQL and openGauss destinations.",
                "7.0.0-RC3 PG/UTF8 单主已向 PostgreSQL、MySQL 和 openGauss 验证导出快照、完整行镜像与原槽位续传。");
        add(rows,"OPENGAUSS",Role.SINK,Status.AVAILABLE,"openGauss 7.0.0-RC3: PostgreSQL recovery verified in A, B, C and PG compatibility modes. B uses a dedicated Dolphin writer role. Oracle snapshot and original-SCN recovery verified in A.","7.0.0-RC3 的 A、B、C、PG 兼容模式已验证 PostgreSQL 源恢复。B 使用独立 Dolphin 写入角色。A 已验证 Oracle 全量与原 SCN 恢复。");
        add(rows,"GAUSSDB",Role.SOURCE,Status.AVAILABLE,
                "Read-only snapshots on standalone B (507.0.T1), centralized B/UTF8 primaries (505.2.1.SPC0800) and fixed distributed coordinators (505.2.1.SPC0800).",
                "支持 B 兼容单机（507.0.T1）、B/UTF8 集中式主库（505.2.1.SPC0800）及分布式固定协调节点（505.2.1.SPC0800）的只读全量。");
        add(rows,"GAUSSDB",Role.SINK,Status.AVAILABLE,
                "Standalone B (507.0.T1): MySQL snapshots, CDC, external journal and original receipts. Commercial distributed: coordinator catalog available, writes pending native validation.",
                "B 兼容单机（507.0.T1）已验证 MySQL 全量、增量、外部日志及原回执恢复。商用分布式可检查协调节点目录，写入待实库验收。");
        add(rows,"POSTGRESQL",Role.SINK,Status.AVAILABLE,"PostgreSQL 17.12 snapshot / CDC / restart / JSON verified","17.12 已验证全量、增量、重启续传和 JSON。");
        add(rows,"MYSQL",Role.SINK,Status.AVAILABLE,"Web/CLI: separate MySQL 8.4 instance; PG/Gauss/MySQL fan-out and both journal recovery modes verified","支持独立的 MySQL 8.4 目标。已验证 PostgreSQL、Gauss 和 MySQL 多目标投递，以及两种日志存储的恢复。");
        addVerifiedBroker(rows,"RABBITMQ","4.1.4: three-member quorum queues and optional receipt stream, native offset recovery and manual consumer ACK.","4.1.4 已验证三节点 quorum 队列、可选回执流、原位点恢复及消费者手动确认。");
        add(rows,"RABBITMQ_QUEUE",Role.SOURCE,Status.VERIFIED,
                "RabbitMQ 4.1.4, dedicated AMQP 0-9-1 quorum queue to PostgreSQL 17.12: saved connection, durable message IDs, journal-before-ACK, requeue and original-store takeover.",
                "RabbitMQ 4.1.4 AMQP 0-9-1 专用 Quorum 队列到 PostgreSQL 17.12 已验证保存连接、持久消息 ID、落盘后确认、退回重投和原存储接管。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"RABBITMQ_STREAM",Role.SOURCE,Status.VERIFIED,
                "RabbitMQ 4.3.8 to PostgreSQL 17.12: native Stream TLS, three-broker failover, and independent offsets and restart on three Super Stream partitions.",
                "RabbitMQ 4.3.8 到 PostgreSQL 17.12 已验证原生 Stream TLS、三 Broker 切换和 Super Stream 三分区独立位点及重启续传。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"RABBITMQ_STREAM",Role.SINK,Status.VERIFIED,
                "RabbitMQ 4.3.8: native confirmations. MySQL verifies TLS, three-broker failover, and Super Stream transaction routing and restart. Versions for other sources are listed in the compatibility guide.",
                "RabbitMQ 4.3.8 已验证原生发布确认。MySQL 源已验证 TLS、三 Broker 切换和 Super Stream 事务路由及重启补发。其他源版本见兼容矩阵。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"IBM_MQ",Role.SOURCE,Status.VERIFIED,
                "IBM MQ 9.4.5.1 to PostgreSQL 17.12 via MQI. Single queue manager: TCP and TLS, journal-first acknowledgment, original-volume restart and replacement queue refusal. External IBM Java client required.",
                "IBM MQ 9.4.5.1 原生 MQI 到 PostgreSQL 17.12 已验证单 Queue Manager 的 TCP、TLS、日志先于确认、原卷重启和同名队列替换保护。需要外装 IBM Java 客户端。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"IBM_MQ",Role.SINK,Status.VERIFIED,
                "MySQL 8.4.13 to IBM MQ 9.4.5.1 via MQI. Single queue manager: TCP and TLS, persistent broker commit, backlog recovery and replacement queue refusal. External IBM Java client required.",
                "MySQL 8.4.13 到 IBM MQ 9.4.5.1 已验证单 Queue Manager 的 TCP、TLS、持久提交、积压补发和同名队列替换保护。需要外装 IBM Java 客户端。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"EMQX",Role.SINK,Status.VERIFIED,
                "EMQX 5.8.8 MQTT 5 QoS 1 from MySQL 8.4.13. TLS, broker ACK and replay after broker or Worker restart verified.",
                "MySQL 8.4.13 到 EMQX 5.8.8 的 MQTT 5 QoS 1 已验证 TLS、Broker 确认及 Broker 或 Worker 重启后补发。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"EMQX",Role.SOURCE,Status.VERIFIED,
                "EMQX 5.8.8 single durable broker to PostgreSQL 17.12: MQTT 5 QoS 1, TLS, journal-before-PUBACK, event ID deduplication and original-session restart.",
                "EMQX 5.8.8 单 Broker 持久会话到 PostgreSQL 17.12 已验证 MQTT 5 QoS 1、TLS、同步日志写入后确认、事件 ID 去重和原会话重启续传。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"NATS_JETSTREAM","2.11.8: three file-stream replicas, confirmed sequence recovery and durable consumer ACK.","2.11.8 已验证三副本文件流、确认序号恢复和持久消费者确认。");
        add(rows,"NATS_JETSTREAM",Role.SOURCE,Status.VERIFIED,
                "NATS 2.11.8 file stream to PostgreSQL 17.12 and Kafka 3.9.2 RivoMesh events: durable pull, AckSync after journaling, replay and original stream recovery.",
                "NATS 2.11.8 文件 Stream 到 PostgreSQL 17.12 及 Kafka 3.9.2 的 RivoMesh 事件已验证持久拉取、日志写入后同步确认、重投和原存储接管。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"KAFKA","3.9.2: KRaft partition election, retained topic and original consumer offsets. 4.1.2: separately verified transactional gap Topic and internal mutual TLS.","3.9.2 已验证 KRaft 分区选举、保留主题和原消费者位点。4.1.2 另验证了事务缺口通知主题及内部双向 TLS。");
        add(rows,"KAFKA",Role.SOURCE,Status.VERIFIED,
                "Kafka 3.9.2: two partitions, durable offset acknowledgment, raw Kafka relay and PostgreSQL 17.12 landing survived Worker and broker restart. Dedicated group and stable topic required.",
                "Kafka 3.9.2 已验证双分区、持久化后确认位点、原始 Kafka 转发、PostgreSQL 17.12 落库，以及 Worker 和 Broker 重启。需要专用消费组和稳定的主题。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"REDIS_STREAMS","7.4.2: original AOF replica, external promotion, WAITAOF and pending consumer entry recovery.","7.4.2 已验证使用原 AOF 副本、外部提升、WAITAOF 及恢复待确认的消费记录。");
        add(rows,"REDIS_STREAMS",Role.SOURCE,Status.VERIFIED,
                "Redis 7.4.2 direct persistent stream to PostgreSQL 17.12: native pending replay, acknowledgement after journaling, AOF restart and worker takeover.",
                "Redis 7.4.2 直连持久流到 PostgreSQL 17.12 已验证待确认重放、日志持久化后确认、AOF 重启和 Worker 接管。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"PULSAR","4.0.14: two brokers, three BookKeeper nodes and ZooKeeper election, with original ledger entries and durable subscription ACKs.","4.0.14 已验证双 Broker、三 BookKeeper 节点和 ZooKeeper 选举，保留原账本记录及持久订阅确认。");
        add(rows,"PULSAR",Role.SOURCE,Status.VERIFIED,
                "Pulsar 4.0.14 to PostgreSQL 17.12: non-partitioned persistent topic, Exclusive subscription, native MessageId replay and original BookKeeper recovery.",
                "Pulsar 4.0.14 到 PostgreSQL 17.12 已验证持久非分区主题、独占订阅、原 MessageId 重投和原 BookKeeper 恢复。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"ROCKETMQ","5.5.0: Controller election, synchronized replica recovery, retained CommitLog and consumer group offsets.","5.5.0 已验证 Controller 选举、同步副本恢复，并保留 CommitLog 和消费者组位点。");
        var rocketSource = add(rows,"ROCKETMQ",Role.SOURCE,Status.VERIFIED,
                "RocketMQ 5.5.0 standalone Pull to PostgreSQL 17.12 and Kafka 3.9.2. Verified ACL 2.0 signing, journal-first offset acknowledgement and same-store takeover.",
                "RocketMQ 5.5.0 单 Broker Pull 到 PostgreSQL 17.12 和 Kafka 3.9.2，已验证 ACL 2.0 签名、日志先于位点确认和原存储接管。");
        rocketSource.put("verificationScope","LOCAL_MULTI_CONTAINER");
        rocketSource.put("transportSecurity","PLAINTEXT_OR_ACL2");
        addVerifiedBroker(rows,"ACTIVEMQ_ARTEMIS","2.57.0: shared-store Core failover, with original queue identity and receipt recovery.","2.57.0 已验证 Core 共享存储切换，保留原队列身份和回执。");
        add(rows,"ACTIVEMQ_ARTEMIS",Role.SOURCE,Status.VERIFIED,
                "Artemis 2.57.0 exclusive durable CORE queue to PostgreSQL 17.12: journal-first transaction ACK, original-store restart and recreated queue refusal.",
                "Artemis 2.57.0 独占持久 CORE 队列到 PostgreSQL 17.12 已验证日志持久化后的事务确认、原存储重启及拒绝重建队列。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        operational(add(rows, "CLICKHOUSE", Role.SINK, Status.AVAILABLE,
                "25.8.33.6 HTTP/HTTPS RowBinary, Atomic and single-shard Keeper. Native receipts, HTTPS replica failover and majority loss have separate validated profiles.",
                "25.8.33.6 可用 HTTP/HTTPS RowBinary、Atomic 和单分片 Keeper。已有原生回执、HTTPS 副本切换和多数派失联的验收档案。"),
                Status.VERIFIED, null);
        addVerifiedBroker(rows,"ACTIVEMQ_CLASSIC","5.19.12: shared KahaDB takeover through stable OpenWire and Jolokia entries, with original JMS IDs and bytes.","5.19.12 已验证通过稳定的 OpenWire 和 Jolokia 入口接管共享 KahaDB，保留原 JMS 消息 ID 及内容。");
        add(rows,"ACTIVEMQ_CLASSIC",Role.SOURCE,Status.VERIFIED,
                "Classic 5.19.12 KahaDB OpenWire queue to PostgreSQL 17.12: one sequenced publisher, journal-first transaction ACK, original-store restart and changed-marker refusal.",
                "Classic 5.19.12 KahaDB OpenWire 队列到 PostgreSQL 17.12 已验证单生产者序号、日志持久化后的事务确认、原存储重启及拒绝变更标记。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        operational(add(rows, "DORIS", Role.SINK, Status.AVAILABLE,
                "4.1.3 native Stream Load, durable receipts, three-BE majority and three-FE election profiles. Production TLS and cross-host capacity need qualification.",
                "4.1.3 可用原生 Stream Load 和持久回执。已验证三 BE 多数派恢复及三 FE 选举档案。生产 TLS 和跨主机容量待验证。"),
                Status.VERIFIED, null);
        add(rows,"POSTGRESQL",Role.SOURCE,Status.VERIFIED,"17.12 and 18.7 pgoutput: synchronized-slot failover and required-WAL loss verified on both. 18.7 preserves stored generated columns and refuses the old timeline. 17.12 has 18 version-specific native destination profiles.","17.12 和 18.7 的 pgoutput 已验证同步复制槽切换及所需 WAL 缺失时拒绝续传。18.7 保留存储生成列并拒绝旧时间线。17.12 已验证 18 种目标档案。");
        add(rows,"ORACLE",Role.SOURCE,Status.AVAILABLE,"19c, 21c XE and 26ai Free single-PDB Flashback and archived LogMiner preserve the original SCN. 26ai Free was tested across 18 target profiles. RAC, native binary JSON and complete LOB image capture require further qualification.","19c、21c XE 和 26ai Free 已验证单 PDB Flashback、归档 LogMiner 和原 SCN 恢复。26ai Free 已验证 18 种目标档案。RAC、原生二进制 JSON 和完整 LOB 镜像待验证。");
        add(rows,"SQLSERVER",Role.SOURCE,Status.VERIFIED,"SQL Server 2017, 2019, 2022 and 2025 CDC. Snapshot fence, original LSN recovery and CDC retention refusal verified.","2017、2019、2022 和 2025 已验证 CDC 全量边界、原 LSN 恢复，并在所需 CDC 历史已清理时拒绝续传。").put("verificationScope","LOCAL_DOCKER_AMD64");
        add(rows,"SQLSERVER",Role.SINK,Status.VERIFIED,"SQL Server 2017, 2019, 2022 and 2025 JDBC writer. Schema creation, atomic receipts and outage and SQL error recovery verified.","2017、2019、2022 和 2025 已验证 JDBC 建表、原子回执、目标故障及 SQL 错误恢复。").put("verificationScope","LOCAL_DOCKER_AMD64");
        add(rows,"ORACLE",Role.SINK,Status.AVAILABLE,"MySQL 8.4.13 to Oracle 26ai Free 23.26.4.0.0: native snapshots, CDC restart and atomic SQL rollback/retry passed. Oracle 19c and 21c pending.","MySQL 8.4.13 到 Oracle 26ai Free 23.26.4.0.0 已验证原生全量、增量重启和 SQL 原子回滚重试。19c 和 21c 目标待验证。");
        sourceVerified(rows,"OCEANBASE",
                "CE 4.3.5.6 MySQL-mode user tenant. Strong, repeatable-read snapshots to OceanBase and PostgreSQL verified. Source supports full loads.",
                "CE 4.3.5.6 MySQL 模式业务租户，已验证强一致、可重复读全量到 OceanBase 和 PostgreSQL。源端支持仅全量。");
        var oceanBase = add(rows,"OCEANBASE",Role.SINK,Status.VERIFIED,
                "CE 4.3.5.6 MySQL-mode user tenant. Native target delivery, saved SQL workspace, external journal restart and writer fencing verified. Oracle mode and clustered profiles need qualification.",
                "CE 4.3.5.6 MySQL 模式业务租户已验证目标投递、保存连接的 SQL 工作区、外部日志重开和旧写入者拒绝。Oracle 模式及集群待验收。");
        oceanBase.put("verificationScope","LOCAL_MULTI_CONTAINER");
        operational(oceanBase,Status.VERIFIED,Status.VERIFIED);
        sourceVerified(rows,"HIVE",
                "HiveServer2 4.0.1: native full loads from transactional tables to PostgreSQL verified.",
                "HiveServer2 4.0.1 已验证事务表按表全量到 PostgreSQL。");
        operational(add(rows,"HIVE",Role.SINK,Status.AVAILABLE,
                "4.0.1: native ACID ORC delivery and durable receipts. Use local journal or an independent transactional database.",
                "4.0.1 支持原生 ACID ORC 投递与持久回执。任务可使用本地日志或独立的事务数据库作为日志库。"),
                Status.AVAILABLE,null);
        add(rows,"KINGBASE",Role.SOURCE,Status.AVAILABLE,
                "KingbaseES V009R001C001B0025 PG/UTF8. Native JDBC per-table snapshots and restart verified. Snapshot only.",
                "金仓 V009R001C001B0025 PG/UTF8 已验证原生 JDBC 按表全量及重启恢复。源端仅支持全量。");
        add(rows,"DM",Role.SOURCE,Status.AVAILABLE,
                "DM8 8.1.4.80 native UTF8. Native JDBC per-table snapshots and restart verified. Snapshot only.",
                "达梦 8.1.4.80 原生 UTF8 已验证原生 JDBC 按表全量及重启恢复。源端仅支持全量。");
        add(rows,"KINGBASE",Role.SINK,Status.AVAILABLE,
                "V009R001C001B0025, PG/UTF8 with JDBC 9.0.1. Native target commits and reconnect, saved-role SQL workspace and external journal recovery and writer fencing verified on JDK 21. Other modes and clustered deployments need qualification.",
                "V009R001C001B0025 PG/UTF8（驱动 9.0.1）已在 JDK 21 验证目标事务和重连、SQL 工作区、外部同步日志续传及旧写入者拒绝。其他模式和集群仍待验收。");
        add(rows,"DM",Role.SINK,Status.AVAILABLE,
                "8.1.4.80 native mode, UTF8, blank padding mode 1 with JDBC 8.1.3.140. Native JDBC, MySQL snapshot and CDC, external DM journal restart, reconnect and SQL repair verified on JDK 21. Other modes and clustered deployments need qualification.",
                "8.1.4.80 原生模式、UTF8、补空格模式 1（驱动 8.1.3.140）已在 JDK 21 验证原生 JDBC、MySQL 全量与增量、达梦外部日志重启恢复、断线续传和 SQL 修复。其他模式和集群仍待验收。");
        sourceVerified(rows,"GBASE_8C",
                "V6_S1.3.0B19 PG/UTF8 native JDBC full loads to PostgreSQL verified.",
                "V6_S1.3.0B19 PG/UTF8 模式已验证原生 JDBC 按表全量到 PostgreSQL。");
        operational(add(rows,"GBASE_8C",Role.SINK,Status.AVAILABLE,
                "V6_S1.3.0B19 PG/UTF8: MySQL, PostgreSQL and Oracle delivery and original-cut restart validated.",
                "V6_S1.3.0B19 PG/UTF8 已验证来自 MySQL、PostgreSQL 和 Oracle 的投递及原位点重启。原生外部日志已验证重开和旧写入者隔离。"),
                Status.VERIFIED,Status.VERIFIED);
        sourceVerified(rows,"GBASE_8A",
                "9.5.3.28.12 FREE EXPRESS tables: native full loads to PostgreSQL verified.",
                "9.5.3.28.12 FREE 已验证 EXPRESS 表按表全量同步到 PostgreSQL。");
        operational(add(rows,"GBASE_8A",Role.SINK,Status.AVAILABLE,
                "9.5.3.28.12 FREE: two data nodes, commit-gated visibility and restart from the original journal.",
                "9.5.3.28.12 FREE 已验证双数据节点、提交后可见与原日志恢复。任务可绑定独立的事务日志库。"),
                Status.AVAILABLE,null);
        sourceVerified(rows,"GBASE_8S",
                "8.8 SQLI JDBC: owner tables in an unbuffered logged UTF-8 database, native snapshot to PostgreSQL verified.",
                "8.8 已验证使用 SQLI JDBC 从启用无缓冲事务日志的 UTF-8 库读取账号自有表，全量写入 PostgreSQL。");
        operational(add(rows,"GBASE_8S",Role.SINK,Status.AVAILABLE,
                "8.8 SQLI JDBC and one unbuffered UTF-8 logged database. Bounded MySQL snapshot and CDC. Use an independent journal database for external storage.",
                "8.8 通过 SQLI JDBC 投递到一个启用无缓冲日志的 UTF-8 库，支持已验收范围内的 MySQL 全量和增量。外部日志使用独立的事务数据库。"),
                Status.AVAILABLE,null);
        var searchSource = add(rows, "OPENSEARCH", Role.SOURCE, Status.VERIFIED,
                "OpenSearch 2.19.3 to PostgreSQL 17.12: consistent document-index snapshots and restart after capture from both local and PostgreSQL journals.",
                "OpenSearch 2.19.3 到 PostgreSQL 17.12 已验证实体索引的一致性全量，保留原文档 ID 和 JSON，支持从本地或 PostgreSQL 日志重启恢复。");
        var searchTarget = add(rows, "OPENSEARCH", Role.SINK, Status.VERIFIED,
                "PostgreSQL 17.12 document tables to OpenSearch 2.19.3. Verified bulk writes, sealing before alias publication and recovery after interrupted journal acknowledgments.",
                "PostgreSQL 17.12 文档表到 OpenSearch 2.19.3 已验证批量写入、索引封存后发布别名，以及日志确认中断后恢复。");
        var vectorSource = add(rows, "QDRANT", Role.SOURCE, Status.VERIFIED,
                "Qdrant 1.16.3 dense Dot collections to PostgreSQL 17.12. Native read-only key, paginated snapshots and restart after a durable capture were verified. Quiesce collection writes during full loads.",
                "Qdrant 1.16.3 稠密 Dot 向量集合到 PostgreSQL 17.12 已验证只读 API Key、分页全量，以及原日志重启恢复。全量期间需暂停集合写入。");
        var vectorTarget = add(rows, "QDRANT", Role.SINK, Status.VERIFIED,
                "PostgreSQL 17.12 keyed vector tables to Qdrant 1.16.3. Verified vector and payload readback, collection alias publication and journal recovery.",
                "PostgreSQL 17.12 向量表到 Qdrant 1.16.3 已验证向量和载荷回读、发布集合别名及日志恢复。");
        var ageSource = add(rows, "APACHE_AGE", Role.SOURCE, Status.VERIFIED,
                "Apache AGE 1.6.0 on PostgreSQL 16 to PostgreSQL 17.12. Verified vertex and edge export, original graph IDs and restart with local and PostgreSQL journals.",
                "PostgreSQL 16 上的 Apache AGE 1.6.0 到 PostgreSQL 17.12 已验证顶点、边、原图 ID，以及本地或外部 PostgreSQL 日志重启。");
        var ageTarget = add(rows, "APACHE_AGE", Role.SINK, Status.VERIFIED,
                "PostgreSQL graph entity tables to Apache AGE 1.6.0. Verified graph publication in one transaction, vertex properties, directed edges and restart.",
                "PostgreSQL 图实体表到 Apache AGE 1.6.0 已验证单事务发布、顶点属性、有向边和重启检查。");
        var parquet = io.github.rivomesh.cdc.SnapshotFiles.find("PARQUET");
        var parquetSource = add(rows, "PARQUET", Role.SOURCE, parquet == null ? Status.PLANNED
                : Status.valueOf(MountedFileWorkspace.status(parquet, io.github.rivomesh.api.SnapshotFileProvider.Role.SOURCE)),
                "DuckDB 1.5.6 reads mounted document Parquet files into PostgreSQL 17.12. Verified original IDs and JSON, single-file SELECT and restart with both journals.",
                "已用 DuckDB 1.5.6 验证挂载目录中的文档 Parquet 全量至 PostgreSQL 17.12，保留原 ID 和 JSON，支持单文件 SELECT 及两种日志重启恢复。");
        var parquetTarget = add(rows, "PARQUET", Role.SINK, parquet == null ? Status.PLANNED
                : Status.valueOf(MountedFileWorkspace.status(parquet, io.github.rivomesh.api.SnapshotFileProvider.Role.SINK)),
                "PostgreSQL 17.12 document and keyed relational tables to mounted Parquet files. The full-load profile preserves supported column types and nulls, with atomic publication and recovery using either journal.",
                "PostgreSQL 17.12 文档表和带主键的关系表可全量写入挂载目录中的 Parquet 文件，保留支持的列类型和空值。支持完整文件原子发布、原生回读及两种日志恢复。");
        for (var row : List.of(searchSource, searchTarget, vectorSource, vectorTarget,
                ageSource, ageTarget)) {
            operational(row, Status.VERIFIED, null);
            row.put("taskJournal", Status.VERIFIED.name());
            row.put("journalConnection", Status.VERIFIED.name());
        }
        for (var row : List.of(parquetSource, parquetTarget)) {
            Status status = Status.valueOf(row.get("status"));
            row.put("category", "LAKEHOUSE");
            if (parquet != null && parquet.logoUrl() != null) row.put("logo", parquet.logoUrl());
            row.put("connectionSetup", status.name());
            row.put("sqlWorkspace", status.name());
            row.put("taskJournal", status.name());
            row.put("journalConnection", status.name());
        }
        var hana = add(rows, "SAP_HANA", Role.SOURCE, Status.EXPERIMENTAL,
                "Native JDBC full loads from ordinary row and column tables to PostgreSQL. Connection, catalog, SQL and snapshot require native SAP HANA qualification.",
                "已接入原生 JDBC、库表目录、SQL 工作区及普通行存表和列存表全量到 PostgreSQL，待 SAP HANA 实库验收。");
        operational(hana, Status.AVAILABLE, null);
        add(rows, "SAP_HANA", Role.SINK, Status.PLANNED, "", "");
        mppSnapshotAndDestination(rows, "GREENPLUM", "6.25.3",
                "Greenplum 6.25.3 coordinator: verified SQL, regular-table full loads to PostgreSQL and journal recovery.",
                "Greenplum 6.25.3 已验证协调节点 SQL、非分区普通表全量到 PostgreSQL 及同步日志恢复。");
        mppSnapshotAndDestination(rows, "CLOUDBERRY", "2.2.0",
                "Cloudberry 2.2.0 with two primary segments: verified coordinator SQL, regular-table full loads to PostgreSQL and journal recovery.",
                "Cloudberry 2.2.0 已在双主 Segment 实例验证协调节点 SQL、非分区普通表全量到 PostgreSQL 及同步日志恢复。");
        analyticalSnapshot(rows, "STARROCKS", Status.VERIFIED,
                "StarRocks 3.5.8 FE: verified SQL, full loads from OLAP tables to PostgreSQL and journal recovery.",
                "StarRocks 3.5.8 已验证 FE SQL、内部 OLAP 表全量到 PostgreSQL 及同步日志恢复。");
        var starRocksSink = add(rows, "STARROCKS", Role.SINK, Status.VERIFIED,
                "PostgreSQL 17 full load to StarRocks 3.5.8. Verified staged primary-key tables, sealed read views, duplicate-row retention and recovery after interrupted receipt writes. Use local storage or a PostgreSQL journal.",
                "已验证 PostgreSQL 17 全量到 StarRocks 3.5.8、完成后通过业务视图读取、保留重复行，以及日志回执写入中断后恢复。同步日志可使用本地存储或 PostgreSQL。");
        operational(starRocksSink, Status.VERIFIED, null);
        starRocksSink.put("taskJournal", Status.VERIFIED.name());
        starRocksSink.put("journalConnection", Status.VERIFIED.name());
        starRocksSink.put("verificationScope", "LOCAL_MULTI_CONTAINER");
        analyticalSnapshot(rows, "MONGODB", Status.VERIFIED,
                "MongoDB 8.0: selected replica-set collections to PostgreSQL using canonical Extended JSON. Verified a shared snapshot cut, transaction-preserving change capture with pre- and post-images, and Worker restart from the journaled resume token.",
                "MongoDB 8.0 已验证副本集选定集合全量和增量到 PostgreSQL。使用统一全量起点和规范扩展 JSON，基于前后镜像保留事务边界，Worker 重启可从日志中的令牌续传。");
        var mongoSink = add(rows, "MONGODB", Role.SINK, Status.VERIFIED,
                "Verified PostgreSQL 17 keyed tables to MongoDB 8.0 BSON collections, with full loads, transactional changes, pause fencing and commit recovery. Use local or PostgreSQL journal storage.",
                "已验证 PostgreSQL 17 有主键的表全量及增量写入 MongoDB 8.0 集合，支持事务回执、暂停隔离与提交恢复。同步日志可使用本地存储或 PostgreSQL。");
        operational(mongoSink, Status.VERIFIED, null);
        mongoSink.put("taskJournal", Status.VERIFIED.name());
        mongoSink.put("journalConnection", Status.VERIFIED.name());
        mongoSink.put("verificationScope", "LOCAL_MULTI_CONTAINER");
        var hbase = add(rows, "HBASE", Role.SOURCE, Status.VERIFIED,
                "Verified HBase 2.6.7 REST catalog and row queries, quiesced full loads to PostgreSQL 17, binary cell values, and restart with local or PostgreSQL journals.",
                "HBase 2.6.7 已验证 REST 目录及行查询、暂停源表写入后的全量到 PostgreSQL 17、二进制单元格，以及本地和 PostgreSQL 日志恢复。");
        operational(hbase, Status.VERIFIED, null);
        hbase.put("taskJournal", Status.VERIFIED.name());
        hbase.put("journalConnection", Status.VERIFIED.name());
        add(rows, "HBASE", Role.SINK, Status.PLANNED, "", "");
        var redisSource = add(rows, "REDIS", Role.SOURCE, Status.VERIFIED,
                "Verified Redis 7.4.2 standalone string snapshots to PostgreSQL 17 using an ACL reader. Preserves binary keys, binary values and expiry timestamps. Local and PostgreSQL journals and restart from the saved snapshot were verified.",
                "已验证使用只读账号从 Redis 7.4.2 单实例全量读取字符串键到 PostgreSQL 17，保留二进制键值和过期时间。支持本地及 PostgreSQL 同步日志，已验证从原快照恢复。");
        operational(redisSource, Status.VERIFIED, null);
        redisSource.put("taskJournal", Status.VERIFIED.name());
        redisSource.put("journalConnection", Status.VERIFIED.name());
        redisSource.put("verificationScope", "LOCAL_MULTI_CONTAINER");
        var redisSink = add(rows, "REDIS", Role.SINK, Status.VERIFIED,
                "Verified PostgreSQL 17 full loads and changes to JSON row keys on Redis 7.4.2 standalone. Includes AOF restart, commit recovery, and local or PostgreSQL journal storage.",
                "已验证 PostgreSQL 17 全量及增量写入 Redis 7.4.2 单实例 JSON 键值，以及 AOF 重启、回执恢复、本地和 PostgreSQL 同步日志。");
        operational(redisSink, Status.VERIFIED, null);
        redisSink.put("taskJournal", Status.VERIFIED.name());
        redisSink.put("journalConnection", Status.VERIFIED.name());
        redisSink.put("verificationScope", "LOCAL_MULTI_CONTAINER");
        var oscar = add(rows,"OSCAR",Role.SOURCE,Status.PLANNED,
                "Direct native JDBC connection and SQL workspace. Snapshot, delivery and journal need native qualification.",
                "已接入原生 JDBC 连接与 SQL 工作区。源端全量、目标投递和日志库待实库验收。");
        oscar.put("connectionSetup",Status.AVAILABLE.name());
        oscar.put("sqlWorkspace",Status.AVAILABLE.name());
        add(rows,"IBM_DB2",Role.SOURCE,Status.AVAILABLE,
                "Db2 LUW 11.5.9.0. Repeatable-read snapshot to an independent Db2 database, external journal and restart verified. Snapshot only.",
                "Db2 LUW 11.5.9.0 已验证可重复读快照写入另一 Db2 库、外部日志和重启恢复。源端仅支持全量。");
        add(rows,"IBM_DB2",Role.SINK,Status.AVAILABLE,
                "Db2 LUW MySQL snapshot, CDC insert, update and delete, and Worker restart against the original Db2 journal verified.",
                "已实测 MySQL 全量、增量插入更新删除，以及 Worker 使用原 Db2 日志重启续传。");
        mysqlVariant(rows, "POLARDB", Status.AVAILABLE,
                "PolarDB for MySQL: read-only InnoDB full loads over a stable endpoint. Managed-cluster qualification pending.",
                "PolarDB MySQL 版可通过稳定入口读取 InnoDB 全量。商用集群待实库验收。",
                Status.AVAILABLE, "Use the primary endpoint for JDBC writes, transactional receipts and external journals. The console checks the journal database and writable endpoint. Managed-cluster qualification pending.",
                "目标写入、事务回执和外部日志库使用主地址。控制台可检查日志库与可写主节点。商用集群待实库验收。", Status.AVAILABLE);
        mysqlVariant(rows, "MARIADB", Status.VERIFIED,
                "MariaDB 11.4.13 InnoDB snapshot to PostgreSQL 17.12. Snapshot-only source.",
                "MariaDB 11.4.13 已验证 InnoDB 全量到 PostgreSQL 17.12，源端仅全量。",
                Status.VERIFIED, "MariaDB 11.4.13 received snapshots and GTID row changes with original external journal recovery.",
                "MariaDB 11.4.13 已验证全量、GTID 行级增量及原外部日志重启续传。", Status.VERIFIED);
        mysqlVariant(rows, "PERCONA_SERVER", Status.VERIFIED,
                "Percona Server 8.4.13-13 JDBC snapshot and GTID changes. Use ROW/FULL and a separate journal server for CDC.",
                "Percona Server 8.4.13-13 已验证 JDBC 全量与 GTID 行级增量。增量使用 ROW/FULL 及独立日志实例。",
                Status.VERIFIED, "Percona Server 8.4.13-13 target on an independent server: JDBC snapshot, GTID changes and external journal restart verified.",
                "Percona Server 8.4.13-13 独立目标实例已验证 JDBC 全量、GTID 行级增量和外部日志续传。", Status.VERIFIED);
        mysqlVariant(rows, "TIDB", Status.VERIFIED,
                "TiDB 8.5.4 on local UniStore: repeatable-read full load to PostgreSQL 17.12. Snapshot-only source.",
                "TiDB 8.5.4 本地 UniStore 已验证可重复读全量到 PostgreSQL 17.12，源端仅全量。",
                Status.VERIFIED, "TiDB 8.5.4 local UniStore: pessimistic JDBC writes, GTID changes and original external journal recovery. A TiKV cluster still needs qualification.",
                "TiDB 8.5.4 本地 UniStore 已验证悲观事务写入、GTID 行级增量及原外部日志续传。TiKV 集群待验收。", Status.VERIFIED);
        sourceVerified(rows, "DORIS", "Doris 4.1.3 read-only OLAP full load over FE SQL to PostgreSQL 17.12.",
                "Doris 4.1.3 已验证经 FE SQL 端口读取 OLAP 表的全量同步到 PostgreSQL 17.12。");
        sourceVerified(rows, "CLICKHOUSE", "ClickHouse 25.8.33.6 MergeTree full load over HTTP to PostgreSQL 17.12.",
                "ClickHouse 25.8.33.6 已验证通过 HTTP 将 MergeTree 表全量同步到 PostgreSQL 17.12。");
        for (var connector : MessageConnectors.entries()) {
            String product = connector.profile().product();
            if (MessageConnectors.externalProduct(product)) {
                if (rows.stream().anyMatch(row -> product.equals(row.get("id"))))
                    throw new IllegalStateException("MESSAGE_CONNECTOR_PRODUCT_RESERVED " + product);
                add(rows,product,Role.SINK,connector.problem()==null ? Status.AVAILABLE : Status.PLANNED,
                        "Configured provider profile " + connector.profile().profile() + ". Confirmed message delivery.",
                        "已装配档案 " + connector.profile().profile() + "，按消息确认回执推进。");
            }
            for (var row : rows) if (product.equals(row.get("id"))) {
                row.put("name",connector.profile().name());
                row.put("category","MESSAGING");
                if (connector.logoUrl()!=null) row.put("logo",connector.logoUrl());
            }
        }
        for (var connector : io.github.rivomesh.cdc.JdbcTargets.entries()) {
            String product = connector.profile().product();
            if (!io.github.rivomesh.cdc.JdbcTargets.external(product)) continue;
            if (rows.stream().anyMatch(row -> product.equals(row.get("id"))))
                throw new IllegalStateException("JDBC_TARGET_PRODUCT_RESERVED " + product);
            var row = add(rows, product, Role.SINK, connector.problem() == null ? Status.AVAILABLE : Status.PLANNED,
                    "Configured transactional JDBC profile " + connector.profile().id() + ".",
                    "已装配事务型 JDBC 档案 " + connector.profile().id() + "。");
            row.put("name", connector.profile().name());
            row.put("category", "RELATIONAL");
            if (connector.logoUrl() != null) row.put("logo", connector.logoUrl());
        }
        for (var connector : io.github.rivomesh.cdc.AnalyticalTargets.entries()) {
            if (!connector.external()) continue;
            String product = connector.profile().product();
            if (rows.stream().anyMatch(row -> product.equals(row.get("id"))))
                throw new IllegalStateException("ANALYTICAL_TARGET_PRODUCT_RESERVED " + product);
            var row = add(rows,product,Role.SINK,connector.problem()==null?Status.AVAILABLE:Status.PLANNED,
                    "Configured native analytical profile " + connector.profile().id() + ".",
                    "已装配原生分析目标档案 " + connector.profile().id() + "。");
            row.put("name",connector.profile().name());
            row.put("category","ANALYTICAL");
            if (connector.logoUrl()!=null) row.put("logo",connector.logoUrl());
        }
        for (var connector : io.github.rivomesh.cdc.SnapshotFiles.entries()) {
            String product = connector.profile().product();
            if (io.github.rivomesh.cdc.SnapshotFiles.legacy(product)) continue;
            if (rows.stream().anyMatch(row -> product.equals(row.get("id"))))
                throw new IllegalStateException("SNAPSHOT_FILE_PRODUCT_RESERVED " + product);
            for (var role : List.of(Role.SOURCE, Role.SINK)) {
                var providerRole = io.github.rivomesh.api.SnapshotFileProvider.Role.valueOf(role.name());
                var status = Status.valueOf(MountedFileWorkspace.status(connector, providerRole));
                var row = add(rows, product, role, status,
                        "Mounted file full snapshots using " + connector.profile().id() + ".",
                        "通过 " + connector.profile().id() + " 同步挂载目录中的文件，仅全量。");
                row.put("name", connector.profile().name());
                row.put("category", "LAKEHOUSE");
                if (connector.logoUrl() != null) row.put("logo", connector.logoUrl());
                if (status != Status.PLANNED) {
                    row.put("connectionSetup", status.name());
                    row.put("sqlWorkspace", status.name());
                    row.put("taskJournal", status.name());
                    row.put("journalConnection", status.name());
                }
            }
        }
        for (var connector : io.github.rivomesh.cdc.NativeSnapshots.entries()) {
            String product = connector.profile().product();
            if (rows.stream().anyMatch(row -> product.equals(row.get("id")))) continue;
            for (var role : List.of(Role.SOURCE, Role.SINK))
                add(rows, product, role, Status.AVAILABLE, "Native snapshot profile " + connector.profile().id() + ".",
                        "原生全量档案 " + connector.profile().id() + "。");
        }
        for (var row : rows) {
            String product = row.get("id");
            String problem = NativeSnapshotWorkspace.providerProblem(product);
            if (problem == null) continue;
            row.put("status", Status.PLANNED.name());
            row.put("providerProblem", problem);
            row.put("note", "Install a compatible native snapshot provider on the controller and execution node.");
            row.put("noteZh", "请在控制器和执行节点安装兼容的原生全量连接器。");
            for (String field : List.of("connectionSetup", "sqlWorkspace", "taskJournal", "journalConnection"))
                row.remove(field);
        }
        return rows;
    }

    private static void sourceVerified(List<Map<String,String>> rows, String id, String note, String noteZh) {
        add(rows, id, Role.SOURCE, Status.VERIFIED, note, noteZh).put("verificationScope", "LOCAL_MULTI_CONTAINER");
    }

    private static void mppSnapshotAndDestination(List<Map<String,String>> rows, String product, String version,
                                                  String sourceNote, String sourceNoteZh) {
        sourceVerified(rows, product, sourceNote, sourceNoteZh);
        var target = add(rows, product, Role.SINK, Status.VERIFIED,
                version + " UTF-8 coordinator. PostgreSQL full load, incremental insert/update/delete and restart with native external journal verified.",
                version + " UTF-8 协调节点已验证 PostgreSQL 全量、增量插入更新删除，以及使用原生外部日志停机续传。");
        operational(target, Status.VERIFIED, Status.VERIFIED);
        target.put("verificationScope", "LOCAL_MULTI_CONTAINER");
    }

    private static void analyticalSnapshot(List<Map<String,String>> rows, String product, Status status,
                                           String note, String noteZh) {
        var entry = add(rows, product, Role.SOURCE, status, note, noteZh);
        operational(entry, status, null);
        entry.put("taskJournal", status.name());
        if (status == Status.VERIFIED && Set.of("STARROCKS", "MONGODB").contains(product))
            entry.put("journalConnection", status.name());
        if (status == Status.VERIFIED) entry.put("verificationScope", "LOCAL_MULTI_CONTAINER");
        if (!Set.of("STARROCKS", "MONGODB").contains(product)) add(rows, product, Role.SINK, Status.PLANNED, "", "");
    }

    private static void mysqlVariant(List<Map<String,String>> rows, String id, Status source, String sourceNote,
                                     String sourceNoteZh, Status sink, String sinkNote, String sinkNoteZh, Status journal) {
        if (source == Status.VERIFIED) sourceVerified(rows, id, sourceNote, sourceNoteZh);
        else add(rows, id, Role.SOURCE, source, sourceNote, sourceNoteZh);
        var target = add(rows, id, Role.SINK, sink, sinkNote, sinkNoteZh);
        if (sink == Status.VERIFIED) target.put("verificationScope", "LOCAL_MULTI_CONTAINER");
        operational(target, source, journal);
    }

    private static void operational(Map<String,String> row, Status workspace, Status externalJournal) {
        row.put("connectionSetup", workspace == Status.VERIFIED ? Status.VERIFIED.name() : Status.AVAILABLE.name());
        row.put("sqlWorkspace", workspace.name());
        row.put("taskJournal", (externalJournal == null ? Status.AVAILABLE : externalJournal).name());
        row.put("externalJournal", externalJournal == null ? "UNSUPPORTED" : externalJournal.name());
        if (externalJournal != null) row.put("journalConnection", externalJournal.name());
    }

    private static void addVerifiedBroker(List<Map<String,String>> rows,String id,String note,String noteZh) {
        add(rows,id,Role.SINK,Status.VERIFIED,note,noteZh).put("verificationScope","LOCAL_MULTI_CONTAINER");
    }
    private static Map<String,String> add(List<Map<String,String>> rows,String id,Role role,Status status,String note,String noteZh) {
        var capability=new ConnectorCapability(id,role,status,note,nativeProfiles(id,role));
        Map<String,String> row=new LinkedHashMap<>();
        row.put("id",capability.product());
        row.put("role",capability.role().name());
        row.put("status",capability.status().name());
        row.put("note",capability.evidence());
        row.put("noteZh",noteZh);
        row.put("connectorSpiVersion",Integer.toString(ConnectorProtocol.SPI.version()));
        if(!capability.profiles().isEmpty()){
            row.put("nativeProfiles",String.join("; ",capability.profiles().stream()
                    .map(profile->profile.version()+" / "+profile.topology()+" / "+String.join(",",
                            profile.modes().stream().map(Enum::name).toList())).toList()));
        }
        if(capability.status()!=Status.PLANNED){
            var protocol=capability.role()==Role.SOURCE?ConnectorProtocol.SOURCE_POSITION:ConnectorProtocol.TARGET_RECEIPT;
            row.put(capability.role()==Role.SOURCE?"sourcePositionVersion":"targetReceiptVersion",Integer.toString(protocol.version()));
        }
        if(role==Role.SINK){
            boolean reviewedSql="POSTGRESQL".equals(id)||"MYSQL".equals(id);
            row.put("transactionSkip",reviewedSql?"REVIEWED_LOCAL_TRANSACTION":"UNAVAILABLE");
            row.put("transactionCompensation",reviewedSql?"REVIEWED_BEFORE_IMAGES":"UNAVAILABLE");
            row.put("rebuildMode",status==Status.PLANNED?"UNAVAILABLE":"MANUAL_NEW_BASELINE");
            row.put("failureReceiptReview",switch(id){
                case "KAFKA"->"NATIVE_KAFKA_PRECEDING_COMMIT";
                case "RABBITMQ"->"OPTIONAL_RABBIT_RECEIPT_STREAM";
                case "CLICKHOUSE","DORIS","HIVE"->"NATIVE_MATERIALIZED_PRECEDING_COMMIT";
                case "ACTIVEMQ_ARTEMIS","ACTIVEMQ_CLASSIC","ROCKETMQ","REDIS_STREAMS","NATS_JETSTREAM","PULSAR"->"NATIVE_BROKER_PRECEDING_COMMIT";
                default->"UNAVAILABLE";
            });
            row.put("gapNotification","KAFKA".equals(id)?"MANAGED_PHYSICAL_KAFKA":"UNAVAILABLE");
        }
        rows.add(row);
        return row;
    }

    private static List<Profile> nativeProfiles(String product,Role role){
        if(role==Role.SOURCE){
            return switch(product){
                case "MYSQL" -> List.of("5.7.44","8.0.46","8.2.0","8.4.13").stream()
                        .flatMap(version->java.util.stream.Stream.of(profile(version,"STANDALONE"),
                                profile(version,"ASYNC_GTID_PROMOTION"),profile(version,"SINGLE_PRIMARY_GROUP_REPLICATION")))
                        .toList();
                case "OPENGAUSS" -> List.of(profile("7.0.0-RC3","SINGLE_PRIMARY_PG_UTF8"));
                case "GAUSSDB" -> List.of(new Profile("507.0.T1", "DEVELOPER_STANDALONE_B", List.of(Mode.SNAPSHOT)),
                        new Profile("505.2.1.SPC0800", "DISTRIBUTED_FIXED_COORDINATOR", List.of(Mode.SNAPSHOT)),
                        new Profile("505.2.1.SPC0800", "CENTRALIZED_PRIMARY_B_UTF8", List.of(Mode.SNAPSHOT)));
                case "MARIADB" -> List.of(snapshot("11.4.13", "SINGLE_INNODB"));
                case "PERCONA_SERVER" -> List.of(profile("8.4.13-13", "SINGLE_PRIMARY_GTID"));
                case "TIDB" -> List.of(snapshot("8.5.4", "LOCAL_UNISTORE"));
                case "GBASE_8A" -> List.of(snapshot("9.5.3.28.12", "FREE_EXPRESS"));
                case "GBASE_8C" -> List.of(snapshot("V6_S1.3.0B19", "PG_UTF8"));
                case "GBASE_8S" -> List.of(snapshot("8.8", "SINGLE_LOGGED_UTF8_DATABASE"));
                case "HIVE" -> List.of(snapshot("4.0.1", "HIVESERVER2_TRANSACTIONAL_TABLES"));
                case "GREENPLUM" -> List.of(snapshot("6.25.3", "COORDINATOR_REGULAR_TABLES"));
                case "CLOUDBERRY" -> List.of(snapshot("2.2.0", "TWO_PRIMARY_SEGMENTS_REGULAR_TABLES"));
                case "STARROCKS" -> List.of(snapshot("3.5.8", "SINGLE_FE_BE_OLAP"));
                case "REDIS" -> List.of(snapshot("7.4.2", "STANDALONE_STRINGS_POSTGRESQL"));
                case "HBASE" -> List.of(snapshot("2.6.7", "STARGATE_QUIESCED_LATEST_CELLS_POSTGRESQL"));
                case "OPENSEARCH" -> List.of(snapshot("2.19.3", "REST_INDEX_TO_POSTGRESQL"));
                case "QDRANT" -> List.of(snapshot("1.16.3", "STANDALONE_QUIESCED_DOT_TO_POSTGRESQL"));
                case "APACHE_AGE" -> List.of(snapshot("1.6.0", "POSTGRESQL16_GRAPH_TO_RELATIONAL_ENTITIES"));
                case "PARQUET" -> List.of(snapshot("DuckDB 1.5.6", "MOUNTED_DOCUMENT_FILES_TO_POSTGRESQL"));
                case "MONGODB" -> List.of(snapshot("8.0", "REPLICA_SET_SELECTED_COLLECTIONS"),
                        profile("8.0", "REPLICA_SET_PRE_POST_IMAGES_POSTGRESQL"));
                case "OCEANBASE" -> List.of(snapshot("4.3.5.6", "CE_SINGLE_OBSERVER_MYSQL"));
                case "DORIS" -> List.of(snapshot("4.1.3", "SINGLE_FE_BE_OLAP"));
                case "CLICKHOUSE" -> List.of(snapshot("25.8.33.6", "SINGLE_MERGETREE"));
                case "POSTGRESQL" -> List.of(profile("17.12","SYNCHRONIZED_SLOT_PROMOTION"),
                        profile("18.7","SYNCHRONIZED_SLOT_PROMOTION"));
                case "ORACLE" -> List.of(profile("19.3.0.0.0","SINGLE_PDB_ARCHIVED_LOGMINER"),
                        profile("21.3.0.0.0","SINGLE_PDB_ARCHIVED_LOGMINER"),
                        profile("23.26.4.0.0","SINGLE_PDB_ARCHIVED_LOGMINER"));
                case "SQLSERVER" -> sqlServerProfiles();
                case "KAFKA" -> List.of(broker("3.9.2","LOCAL_TWO_PARTITIONS"));
                case "REDIS_STREAMS" -> List.of(broker("7.4.2","STANDALONE_AOF"));
                case "PULSAR" -> List.of(broker("4.0.14","STANDALONE_EXCLUSIVE"));
                case "IBM_MQ" -> List.of(broker("9.4.5.1","STANDALONE_PERSISTENT_MQI"));
                case "EMQX" -> List.of(broker("5.8.8","STANDALONE_DURABLE_MQTT5_QOS1"),
                        broker("5.8.8","STANDALONE_DURABLE_MQTT5_QOS1_TLS"));
                case "NATS_JETSTREAM" -> List.of(broker("2.11.8","STANDALONE_DURABLE_PULL"));
                case "RABBITMQ_QUEUE" -> List.of(broker("4.1.4","STANDALONE_QUORUM_QUEUE"));
                case "RABBITMQ_STREAM" -> List.of(broker("4.3.8","STANDALONE_NATIVE_STREAM"),
                        broker("4.3.8","STANDALONE_NATIVE_STREAM_TLS"), broker("4.3.8","THREE_BROKER_NATIVE_STREAM"),
                        broker("4.3.8","SUPER_STREAM_FIXED_PARTITIONS"), broker("4.3.8","THREE_BROKER_SUPER_STREAM"));
                case "ROCKETMQ" -> List.of(broker("5.5.0","STANDALONE_SINGLE_QUEUE_PULL"));
                case "ACTIVEMQ_ARTEMIS" -> List.of(broker("2.57.0","STANDALONE_EXCLUSIVE_CORE_QUEUE"));
                case "ACTIVEMQ_CLASSIC" -> List.of(broker("5.19.12","STANDALONE_EXCLUSIVE_KAHADB_QUEUE"));
                default -> List.of();
            };
        }
        return switch(product){
            case "MYSQL" -> List.of(profile("8.4.13","STANDALONE"));
            case "POSTGRESQL" -> List.of(profile("17.12","STANDALONE"));
            case "SQLSERVER" -> sqlServerProfiles();
            case "ORACLE" -> List.of(profile("23.26.4.0.0","FREE_WRITABLE_PDB"));
            case "OPENGAUSS" -> List.of("A","B_DOLPHIN","C","PG").stream()
                    .map(mode->profile("7.0.0-RC3",mode)).toList();
            case "GAUSSDB" -> List.of(profile("507.0.T1","DEVELOPER_STANDALONE_B"));
            case "OCEANBASE" -> List.of(profile("4.3.5.6","CE_SINGLE_OBSERVER_MYSQL"));
            case "KINGBASE" -> List.of(profile("V009R001C001B0025","PG_UTF8"));
            case "DM" -> List.of(profile("8.1.4.80","NATIVE_UTF8_BLANK1"));
            case "GBASE_8C" -> List.of(profile("V6_S1.3.0B19","PG_UTF8"));
            case "GREENPLUM" -> List.of(profile("6.25.3", "UTF8_COORDINATOR_NATIVE_JOURNAL"));
            case "CLOUDBERRY" -> List.of(profile("2.2.0", "TWO_PRIMARY_SEGMENTS_NATIVE_JOURNAL"));
            case "GBASE_8S" -> List.of(profile("8.8","SINGLE_LOGGED_UTF8_DATABASE"));
            case "GBASE_8A" -> List.of(profile("9.5.3.28.12","FREE_TWO_DATA_NODES"));
            case "MARIADB" -> List.of(profile("11.4.13", "SINGLE_INNODB"));
            case "PERCONA_SERVER" -> List.of(profile("8.4.13-13", "INDEPENDENT_TARGET_INSTANCE"));
            case "TIDB" -> List.of(profile("8.5.4", "LOCAL_UNISTORE_PESSIMISTIC"));
            case "CLICKHOUSE" -> List.of(profile("25.8.33.6","ATOMIC"),
                    profile("25.8.33.6","SINGLE_SHARD_KEEPER"));
            case "DORIS" -> List.of(profile("4.1.3","THREE_FE_THREE_BE"));
            case "STARROCKS" -> List.of(snapshot("3.5.8", "SINGLE_FE_BE_OLAP"));
            case "MONGODB" -> List.of(profile("8.0", "REPLICA_SET_POSTGRESQL_KEYED_TABLES"));
            case "REDIS" -> List.of(profile("7.4.2", "STANDALONE_AOF_POSTGRESQL_KEYED_TABLES"));
            case "OPENSEARCH" -> List.of(snapshot("2.19.3", "POSTGRESQL_DOCUMENT_TABLE_TO_SEALED_INDEX"));
            case "QDRANT" -> List.of(snapshot("1.16.3", "POSTGRESQL_VECTOR_TABLE_TO_DOT_COLLECTION"));
            case "APACHE_AGE" -> List.of(snapshot("1.6.0", "RELATIONAL_ENTITIES_TO_POSTGRESQL16_GRAPH"));
            case "PARQUET" -> List.of(snapshot("DuckDB 1.5.6", "POSTGRESQL_DOCUMENT_TABLE_TO_MOUNTED_FILES"));
            case "HIVE" -> List.of(profile("4.0.1","ACID_ORC_POSTGRESQL_METASTORE"));
            case "IBM_MQ" -> List.of(broker("9.4.5.1","STANDALONE_PERSISTENT_MQI"));
            case "EMQX" -> List.of(broker("5.8.8","STANDALONE_MQTT5_QOS1"),
                    broker("5.8.8","STANDALONE_MQTT5_QOS1_TLS"));
            case "RABBITMQ" -> List.of(broker("4.1.4","THREE_BROKER_QUORUM"));
            case "RABBITMQ_STREAM" -> List.of(broker("4.3.8","STANDALONE_NATIVE_STREAM"),
                        broker("4.3.8","STANDALONE_NATIVE_STREAM_TLS"), broker("4.3.8","THREE_BROKER_NATIVE_STREAM"),
                        broker("4.3.8","SUPER_STREAM_FIXED_PARTITIONS"), broker("4.3.8","THREE_BROKER_SUPER_STREAM"));
            case "NATS_JETSTREAM" -> List.of(broker("2.11.8","THREE_FILE_STREAM_REPLICAS"));
            case "KAFKA" -> List.of(broker("3.9.2","KRAFT_PARTITION_ELECTION"),
                    broker("4.1.2","FIXED_TOPIC_TLS"));
            case "REDIS_STREAMS" -> List.of(broker("7.4.2","AOF_REPLICA_PROMOTION"),broker("8.0.2","STANDALONE_AOF"));
            case "PULSAR" -> List.of(broker("4.0.14","TWO_BROKERS_THREE_BOOKKEEPERS"));
            case "ROCKETMQ" -> List.of(broker("5.5.0","CONTROLLER_SYNC_REPLICA"));
            case "ACTIVEMQ_ARTEMIS" -> List.of(broker("2.57.0","CORE_SHARED_STORE"));
            case "ACTIVEMQ_CLASSIC" -> List.of(broker("5.19.12","KAHADB_SHARED_STORE"));
            default -> List.of();
        };
    }

    private static List<Profile> sqlServerProfiles(){
        return List.of("2017","2019","2022","2025").stream().map(version->profile(version,"LOCAL_DOCKER_AMD64")).toList();
    }

    private static Profile snapshot(String version, String topology) {
        return new Profile(version, topology, List.of(Mode.SNAPSHOT));
    }

    private static Profile profile(String version,String topology){
        return new Profile(version,topology,List.of(Mode.SNAPSHOT,Mode.INCREMENTAL));
    }

    private static Profile broker(String version,String topology){
        return new Profile(version,topology,List.of(Mode.INCREMENTAL));
    }
}

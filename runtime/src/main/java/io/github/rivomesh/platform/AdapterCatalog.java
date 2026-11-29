package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.ConnectorCapability.Mode;
import io.github.rivomesh.api.ConnectorCapability.Profile;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.ConnectorCapability.Status;
import io.github.rivomesh.api.ConnectorProtocol;

import java.util.*;

/** Availability is explicit; planned connectors are never selectable as working adapters. */
public final class AdapterCatalog {
    private AdapterCatalog() {}
    public static List<Map<String,String>> entries() {
        List<Map<String,String>> rows=new ArrayList<>();
        add(rows,"MYSQL",Role.SOURCE,Status.AVAILABLE,"5.7.44, 8.0.46, 8.2.0 and 8.4.13 standalone, GTID promotion and single-primary Group Replication","5.7.44、8.0.46、8.2.0 和 8.4.13 已验证单机、GTID 主库提升和单主组复制。");
        add(rows,"OPENGAUSS",Role.SINK,Status.PARTIALLY_VERIFIED,"openGauss 7.0.0-RC3: PostgreSQL recovery verified in A, B, C and PG compatibility modes. B uses a dedicated Dolphin writer role. Oracle snapshot and original-SCN recovery verified in A.","7.0.0-RC3 的 A、B、C、PG 兼容模式已验证 PostgreSQL 源恢复。B 使用独立 Dolphin 写入角色。A 已验证 Oracle 全量与原 SCN 恢复。");
        add(rows,"GAUSSDB",Role.SINK,Status.PLANNED,"Distributed Huawei GaussDB coordinator identity can be checked. Destination writes require native validation of distribution keys, UNIQUE and global indexes, and transactional receipts.","可核对华为分布式 GaussDB 协调节点身份。目标写入的分布键、UNIQUE、全局索引和事务回执待原生验收。")
                .put("connectionProbe","NATIVE_ENGINE_IDENTITY");
        add(rows,"POSTGRESQL",Role.SINK,Status.AVAILABLE,"PostgreSQL 17.12 snapshot / CDC / restart / JSON verified","17.12 已验证全量、增量、重启续传和 JSON。");
        add(rows,"MYSQL",Role.SINK,Status.AVAILABLE,"Web/CLI: separate MySQL 8.4 instance; PG/Gauss/MySQL fan-out and both journal recovery modes verified","支持独立的 MySQL 8.4 目标。已验证 PostgreSQL、Gauss 和 MySQL 多目标投递，以及两种日志存储的恢复。");
        addVerifiedBroker(rows,"RABBITMQ","4.1.4: three-member quorum queues and optional receipt stream, native offset recovery and manual consumer ACK.","4.1.4 已验证三节点 quorum 队列、可选回执流、原位点恢复及消费者手动确认。");
        add(rows,"RABBITMQ_QUEUE",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "RabbitMQ 4.1.4 quorum queue to PostgreSQL 17.12: durable message IDs, manual ACK, requeue and original-store takeover.",
                "RabbitMQ 4.1.4 Quorum 队列到 PostgreSQL 17.12 已验证持久消息 ID、手动确认、退回重投和原存储接管。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"RABBITMQ_STREAM",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "RabbitMQ 4.3.8 native Stream to PostgreSQL 17.12: retained offsets, broker tracking and original-store takeover.",
                "RabbitMQ 4.3.8 原生 Stream 到 PostgreSQL 17.12 已验证保留位点、Broker 位点记录和原存储接管。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"NATS_JETSTREAM","2.11.8: three file-stream replicas, confirmed sequence recovery and durable consumer ACK.","2.11.8 已验证三副本文件流、确认序号恢复和持久消费者确认。");
        add(rows,"NATS_JETSTREAM",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "NATS 2.11.8 file stream to PostgreSQL 17.12 and Kafka 3.9.2 RivoMesh events: durable pull, AckSync after journaling, replay and original stream recovery.",
                "NATS 2.11.8 文件 Stream 到 PostgreSQL 17.12 及 Kafka 3.9.2 的 RivoMesh 事件已验证持久拉取、日志写入后同步确认、重投和原存储接管。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"KAFKA","3.9.2: KRaft partition election, retained topic and original consumer offsets. 4.1.2: separately verified transactional gap Topic and internal mutual TLS.","3.9.2 已验证 KRaft 分区选举、保留主题和原消费者位点。4.1.2 另验证了事务缺口通知主题及内部双向 TLS。");
        add(rows,"KAFKA",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "Kafka 3.9.2: two partitions, durable offset acknowledgment, raw Kafka relay and PostgreSQL 17.12 landing survived Worker and broker restart. Dedicated group and stable topic required.",
                "Kafka 3.9.2 已验证双分区、持久化后确认位点、原始 Kafka 转发、PostgreSQL 17.12 落库，以及 Worker 和 Broker 重启。需要专用消费组和稳定的主题。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"REDIS_STREAMS","7.4.2: original AOF replica, external promotion, WAITAOF and pending consumer entry recovery.","7.4.2 已验证使用原 AOF 副本、外部提升、WAITAOF 及恢复待确认的消费记录。");
        add(rows,"REDIS_STREAMS",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "Redis 7.4.2 direct persistent stream to PostgreSQL 17.12: native pending replay, acknowledgement after journaling, AOF restart and worker takeover.",
                "Redis 7.4.2 直连持久流到 PostgreSQL 17.12 已验证待确认重放、日志持久化后确认、AOF 重启和 Worker 接管。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"PULSAR","4.0.14: two brokers, three BookKeeper nodes and ZooKeeper election, with original ledger entries and durable subscription ACKs.","4.0.14 已验证双 Broker、三 BookKeeper 节点和 ZooKeeper 选举，保留原账本记录及持久订阅确认。");
        add(rows,"PULSAR",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "Pulsar 4.0.14 to PostgreSQL 17.12: non-partitioned persistent topic, Exclusive subscription, native MessageId replay and original BookKeeper recovery.",
                "Pulsar 4.0.14 到 PostgreSQL 17.12 已验证持久非分区主题、独占订阅、原 MessageId 重投和原 BookKeeper 恢复。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        addVerifiedBroker(rows,"ROCKETMQ","5.5.0: Controller election, synchronized replica recovery, retained CommitLog and consumer group offsets.","5.5.0 已验证 Controller 选举、同步副本恢复，并保留 CommitLog 和消费者组位点。");
        var rocketSource = add(rows,"ROCKETMQ",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "RocketMQ 5.5.0 standalone Pull to PostgreSQL 17.12: native offsets after journaling, replay and original-store takeover. Plaintext without ACL.",
                "RocketMQ 5.5.0 单 Broker Pull 到 PostgreSQL 17.12 已验证日志写入后的原生位点、重放与原存储接管。当前档案为无 ACL 的明文直连。");
        rocketSource.put("verificationScope","LOCAL_MULTI_CONTAINER");
        rocketSource.put("transportSecurity","PLAINTEXT_NO_ACL");
        addVerifiedBroker(rows,"ACTIVEMQ_ARTEMIS","2.57.0: shared-store Core failover, with original queue identity and receipt recovery.","2.57.0 已验证 Core 共享存储切换，保留原队列身份和回执。");
        add(rows,"ACTIVEMQ_ARTEMIS",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "Artemis 2.57.0 exclusive durable CORE queue to PostgreSQL 17.12: journal-first transaction ACK, original-store restart and recreated queue refusal.",
                "Artemis 2.57.0 独占持久 CORE 队列到 PostgreSQL 17.12 已验证日志持久化后的事务确认、原存储重启及拒绝重建队列。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"CLICKHOUSE",Role.SINK,Status.PARTIALLY_VERIFIED,"25.8.33.6 HTTP/HTTPS RowBinary: Atomic and single-shard Keeper profiles. Verified TLS identity rejection, HTTPS replica failover, original receipt recovery, both majority outages and older nonempty backup refusal.","25.8.33.6 已验证 HTTP/HTTPS RowBinary、Atomic 和单分片 Keeper。覆盖 TLS 身份拒绝、HTTPS 副本切换、原回执恢复、两类多数派失联及拒绝过旧非空备份。");
        addVerifiedBroker(rows,"ACTIVEMQ_CLASSIC","5.19.12: shared KahaDB takeover through stable OpenWire and Jolokia entries, with original JMS IDs and bytes.","5.19.12 已验证通过稳定的 OpenWire 和 Jolokia 入口接管共享 KahaDB，保留原 JMS 消息 ID 及内容。");
        add(rows,"ACTIVEMQ_CLASSIC",Role.SOURCE,Status.PARTIALLY_VERIFIED,
                "Classic 5.19.12 KahaDB OpenWire queue to PostgreSQL 17.12: one sequenced publisher, journal-first transaction ACK, original-store restart and changed-marker refusal.",
                "Classic 5.19.12 KahaDB OpenWire 队列到 PostgreSQL 17.12 已验证单生产者序号、日志持久化后的事务确认、原存储重启及拒绝变更标记。")
                .put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"DORIS",Role.SINK,Status.PARTIALLY_VERIFIED,"4.1.3 on Temurin 21: native Stream Load, durable receipts, three-BE majority recovery, three-FE election and stable ingress recovery verified. Production TLS and cross-host capacity need qualification.","4.1.3 在 Temurin 21 上已验证原生 Stream Load、持久回执、三 BE 多数派恢复、三 FE 选举及稳定入口恢复。生产 TLS 和跨主机容量待验证。");
        add(rows,"POSTGRESQL",Role.SOURCE,Status.VERIFIED,"17.12 and 18.7 pgoutput: synchronized-slot failover and required-WAL loss verified on both. 18.7 preserves stored generated columns and refuses the old timeline. 17.12 has 18 version-specific native destination profiles.","17.12 和 18.7 的 pgoutput 已验证同步复制槽切换及所需 WAL 缺失时拒绝续传。18.7 保留存储生成列并拒绝旧时间线。17.12 已验证 18 种目标档案。");
        add(rows,"ORACLE",Role.SOURCE,Status.EXPERIMENTAL,"19c, 21c XE and 26ai Free single-PDB Flashback and archived LogMiner preserve the original SCN. 26ai Free was tested across 18 target profiles. RAC, native binary JSON and complete LOB image capture require further qualification.","19c、21c XE 和 26ai Free 已验证单 PDB Flashback、归档 LogMiner 和原 SCN 恢复。26ai Free 已验证 18 种目标档案。RAC、原生二进制 JSON 和完整 LOB 镜像待验证。");
        add(rows,"SQLSERVER",Role.SOURCE,Status.VERIFIED,"SQL Server 2017, 2019, 2022 and 2025 CDC. Snapshot fence, original LSN recovery and CDC retention refusal verified.","2017、2019、2022 和 2025 已验证 CDC 全量边界、原 LSN 恢复，并在所需 CDC 历史已清理时拒绝续传。").put("verificationScope","LOCAL_DOCKER_AMD64");
        add(rows,"SQLSERVER",Role.SINK,Status.VERIFIED,"SQL Server 2017, 2019, 2022 and 2025 JDBC writer. Schema creation, atomic receipts and outage and SQL error recovery verified.","2017、2019、2022 和 2025 已验证 JDBC 建表、原子回执、目标故障及 SQL 错误恢复。").put("verificationScope","LOCAL_DOCKER_AMD64");
        add(rows,"ORACLE",Role.SINK,Status.PARTIALLY_VERIFIED,"MySQL 8.4.13 to Oracle 26ai Free 23.26.4.0.0: native snapshots, CDC restart and atomic SQL rollback/retry passed. Oracle 19c and 21c pending.","MySQL 8.4.13 到 Oracle 26ai Free 23.26.4.0.0 已验证原生全量、增量重启和 SQL 原子回滚重试。19c 和 21c 目标待验证。");
        add(rows,"OCEANBASE",Role.SINK,Status.EXPERIMENTAL,"CE 4.3.5.6 ARM64 MySQL-mode tenant: Temurin 21 native snapshots, CDC and restart from MySQL, PostgreSQL and Oracle. MySQL also passed target outage and isolated SQL repair. Oracle mode and clustered profiles pending.","CE 4.3.5.6 ARM64 的 MySQL 模式租户已用 Temurin 21 验证 MySQL、PostgreSQL 和 Oracle 源的全量、增量与重启。MySQL 源另验证了目标故障和隔离修复。Oracle 模式及集群待验证。");
        add(rows,"HIVE",Role.SINK,Status.PARTIALLY_VERIFIED,"4.0.1 on Temurin 21: ACID ORC history/views, external PostgreSQL Metastore, HDFS replica recovery and direct binary TLS verified in separate profiles. Use disabled query-results cache and native batch receipts.","4.0.1 在 Temurin 21 上分别验证了 ACID ORC 历史与视图、外部 PostgreSQL Metastore、HDFS 副本恢复和直连二进制 TLS。请关闭查询结果缓存，保留原生批次回执。");
        add(rows,"KINGBASE",Role.SINK,Status.EXPERIMENTAL,"V009R001C001B0025 PG/UTF8 / Java8 driver9.0.1: native transactions and actual MySQL8.4+PostgreSQL17 snapshot/CDC, signed microsecond TIME/keyless, target outage, worker kill, SQL repair and missing-table isolation verified; first profile only, other modes/RAC/distributed/security/capacity pending","V009R001C001B0025 PG/UTF8（驱动 9.0.1）已验证原生事务、MySQL 8.4 和 PostgreSQL 17 全量与增量、带符号微秒 TIME、无主键表及故障隔离。其他模式、RAC、分布式、安全与容量待验证。");
        add(rows,"DM",Role.SINK,Status.EXPERIMENTAL,"DM8.1.4.80 native0/UTF8/blank1 with Java8 driver8.1.3.140: native transactions, reviewed JSON/wide-decimal text, empty-layout guards and actual MySQL8.4+PostgreSQL17 snapshot/CDC/TIME/text-key/outage/worker-kill/SQL-repair/missing-table isolation verified; other modes/clusters/security/capacity pending","DM 8.1.4.80 native0/UTF8/blank1（驱动 8.1.3.140）已验证原生事务、JSON 和宽精度十进制转文本、空目标守卫，以及 MySQL 8.4 和 PostgreSQL 17 的全量、增量与故障隔离。其他模式、集群、安全和容量待验证。");
        add(rows,"GBASE_8C",Role.SINK,Status.EXPERIMENTAL,"V6_S1.3.0B19 PG/UTF8 with vendor JDBC 3.0.0B02. MySQL, PostgreSQL and Oracle snapshots, CDC and original-cut restart verified. The MySQL profile also covers target outage, isolated SQL repair and missing-table isolation.","V6_S1.3.0B19 PG/UTF8（驱动 3.0.0B02）已验证 MySQL、PostgreSQL 和 Oracle 全量、增量和原位点重启。MySQL 源也已验证目标故障、隔离 SQL 修复和缺表隔离。");
        add(rows,"GBASE_8A",Role.SINK,Status.PARTIALLY_VERIFIED,"GBase 8a 9.5.3.28.12 FREE with JDBC 9.5.0.7-build1: two data nodes, commit-gated visibility, distribution-key changes and original-journal recovery verified.","9.5.3.28.12 FREE（驱动 9.5.0.7-build1）已验证双数据节点、提交后可见性、分布键变更和原日志恢复。").put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"GBASE_8S",Role.SINK,Status.EXPERIMENTAL,"V8.8 with external SQLI JDBC and one unbuffered UTF-8 logged database. Bounded MySQL snapshot and CDC profile; dedicated cluster qualification required.","8.8 使用外置 SQLI 驱动和一个启用无缓冲日志的 UTF-8 数据库。已验证有限的 MySQL 全量和增量档案，集群待专项验证。");
        return rows;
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
                case "POSTGRESQL" -> List.of(profile("17.12","SYNCHRONIZED_SLOT_PROMOTION"),
                        profile("18.7","SYNCHRONIZED_SLOT_PROMOTION"));
                case "ORACLE" -> List.of(profile("19.3.0.0.0","SINGLE_PDB_ARCHIVED_LOGMINER"),
                        profile("21.3.0.0.0","SINGLE_PDB_ARCHIVED_LOGMINER"),
                        profile("23.26.4.0.0","SINGLE_PDB_ARCHIVED_LOGMINER"));
                case "SQLSERVER" -> sqlServerProfiles();
                case "KAFKA" -> List.of(broker("3.9.2","LOCAL_TWO_PARTITIONS"));
                case "REDIS_STREAMS" -> List.of(broker("7.4.2","STANDALONE_AOF"));
                case "PULSAR" -> List.of(broker("4.0.14","STANDALONE_EXCLUSIVE"));
                case "NATS_JETSTREAM" -> List.of(broker("2.11.8","STANDALONE_DURABLE_PULL"));
                case "RABBITMQ_QUEUE" -> List.of(broker("4.1.4","STANDALONE_QUORUM_QUEUE"));
                case "RABBITMQ_STREAM" -> List.of(broker("4.3.8","STANDALONE_NATIVE_STREAM"));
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
            case "OCEANBASE" -> List.of(profile("4.3.5.6","CE_SINGLE_OBSERVER_MYSQL"));
            case "KINGBASE" -> List.of(profile("V009R001C001B0025","PG_UTF8"));
            case "DM" -> List.of(profile("8.1.4.80","NATIVE_UTF8_BLANK1"));
            case "GBASE_8C" -> List.of(profile("V6_S1.3.0B19","PG_UTF8"));
            case "GBASE_8S" -> List.of(profile("8.8","SINGLE_LOGGED_UTF8_DATABASE"));
            case "GBASE_8A" -> List.of(profile("9.5.3.28.12","FREE_TWO_DATA_NODES"));
            case "CLICKHOUSE" -> List.of(profile("25.8.33.6","ATOMIC"),
                    profile("25.8.33.6","SINGLE_SHARD_KEEPER"));
            case "DORIS" -> List.of(profile("4.1.3","THREE_FE_THREE_BE"));
            case "HIVE" -> List.of(profile("4.0.1","ACID_ORC_POSTGRESQL_METASTORE"));
            case "RABBITMQ" -> List.of(broker("4.1.4","THREE_BROKER_QUORUM"));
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

    private static Profile profile(String version,String topology){
        return new Profile(version,topology,List.of(Mode.SNAPSHOT,Mode.INCREMENTAL));
    }

    private static Profile broker(String version,String topology){
        return new Profile(version,topology,List.of(Mode.INCREMENTAL));
    }
}

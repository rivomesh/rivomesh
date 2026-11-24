package io.github.rivomesh.platform;

import java.util.*;

/** Availability is explicit; planned connectors are never selectable as working adapters. */
public final class AdapterCatalog {
    private AdapterCatalog() {}
    public static List<Map<String,String>> entries() {
        List<Map<String,String>> rows=new ArrayList<>();
        add(rows,"MYSQL","SOURCE","AVAILABLE","5.7.44, 8.0.46, 8.2.0 and 8.4.13 standalone, GTID promotion and single-primary Group Replication");
        add(rows,"GAUSS_POSTGRESQL","SINK","PARTIALLY_VERIFIED","openGauss 7.0.0-RC3: PostgreSQL recovery verified in A, B, C and PG compatibility modes. B uses a dedicated Dolphin writer role. Oracle snapshot and original-SCN recovery verified in A. Distributed GaussDB requires native acceptance.");
        add(rows,"POSTGRESQL","SINK","AVAILABLE","PostgreSQL 17.12 snapshot / CDC / restart / JSON verified");
        add(rows,"MYSQL","SINK","AVAILABLE","Web/CLI: separate MySQL 8.4 instance; PG/Gauss/MySQL fan-out and both journal recovery modes verified");
        addVerifiedBroker(rows,"RABBITMQ","4.1.4: three-member quorum queues and optional receipt stream, native offset recovery and manual consumer ACK.");
        addVerifiedBroker(rows,"NATS_JETSTREAM","2.11.8: three file-stream replicas, confirmed sequence recovery and durable consumer ACK.");
        addVerifiedBroker(rows,"KAFKA","3.9.2: KRaft partition election, retained topic and original consumer offsets. 4.1.2: separately verified transactional gap Topic and internal mutual TLS.");
        addVerifiedBroker(rows,"REDIS_STREAMS","7.4.2: original AOF replica, external promotion, WAITAOF and pending consumer entry recovery.");
        addVerifiedBroker(rows,"PULSAR","4.0.14: two brokers, three BookKeeper nodes and ZooKeeper election, with original ledger entries and durable subscription ACKs.");
        addVerifiedBroker(rows,"ROCKETMQ","5.5.0: Controller election, synchronized replica recovery, retained CommitLog and consumer group offsets.");
        addVerifiedBroker(rows,"ACTIVEMQ_ARTEMIS","2.57.0: shared-store Core failover, with original queue identity and receipt recovery.");
        add(rows,"CLICKHOUSE","SINK","PARTIALLY_VERIFIED","25.8.33.6 HTTP/HTTPS RowBinary: Atomic and single-shard Keeper profiles. Verified TLS identity rejection, HTTPS replica failover, original receipt recovery, both majority outages and older nonempty backup refusal.");
        addVerifiedBroker(rows,"ACTIVEMQ_CLASSIC","5.19.12: shared KahaDB takeover through stable OpenWire and Jolokia entries, with original JMS IDs and bytes.");
        add(rows,"DORIS","SINK","PARTIALLY_VERIFIED","4.1.3 on Temurin 21: native Stream Load, durable receipts, three-BE majority recovery, three-FE election and stable ingress recovery verified. Production TLS and cross-host capacity need qualification.");
        add(rows,"POSTGRESQL","SOURCE","VERIFIED","17.12 and 18.7 pgoutput: synchronized-slot failover and required-WAL loss verified on both. 18.7 preserves stored generated columns and refuses the old timeline. 17.12 has 18 version-specific native destination profiles.");
        add(rows,"ORACLE","SOURCE","EXPERIMENTAL","26ai Free single PDB: Flashback and archived LogMiner preserve the original SCN across all 18 implemented target profiles. RAC, native binary JSON and complete LOB image capture require further qualification.");
        add(rows,"SQLSERVER","SOURCE","VERIFIED","SQL Server 2017, 2019, 2022 and 2025 CDC. Snapshot fence, original LSN recovery and CDC retention refusal verified.").put("verificationScope","LOCAL_DOCKER_AMD64");
        add(rows,"SQLSERVER","SINK","VERIFIED","SQL Server 2017, 2019, 2022 and 2025 JDBC writer. Schema creation, atomic receipts and outage and SQL error recovery verified.").put("verificationScope","LOCAL_DOCKER_AMD64");
        add(rows,"ORACLE","SINK","PARTIALLY_VERIFIED","MySQL 8.4.13 to Oracle 26ai Free 23.26.4.0.0: native snapshots, CDC restart and atomic SQL rollback/retry passed. Oracle 19c and 21c pending.");
        add(rows,"OCEANBASE","SINK","EXPERIMENTAL","CE 4.3.5.6 ARM64 MySQL-mode tenant: Temurin 21 native snapshots, CDC and restart from MySQL, PostgreSQL and Oracle. MySQL also passed target outage and isolated SQL repair. Oracle mode and clustered profiles pending.");
        add(rows,"HIVE","SINK","PARTIALLY_VERIFIED","4.0.1 on Temurin 21: ACID ORC history/views, external PostgreSQL Metastore, HDFS replica recovery and direct binary TLS verified in separate profiles. Use disabled query-results cache and native batch receipts.");
        add(rows,"KINGBASE","SINK","EXPERIMENTAL","V009R001C001B0025 PG/UTF8 / Java8 driver9.0.1: native transactions and actual MySQL8.4+PostgreSQL17 snapshot/CDC, signed microsecond TIME/keyless, target outage, worker kill, SQL repair and missing-table isolation verified; first profile only, other modes/RAC/distributed/security/capacity pending");
        add(rows,"DM","SINK","EXPERIMENTAL","DM8.1.4.80 native0/UTF8/blank1 with Java8 driver8.1.3.140: native transactions, reviewed JSON/wide-decimal text, empty-layout guards and actual MySQL8.4+PostgreSQL17 snapshot/CDC/TIME/text-key/outage/worker-kill/SQL-repair/missing-table isolation verified; other modes/clusters/security/capacity pending");
        add(rows,"GBASE_8C","SINK","EXPERIMENTAL","V6_S1.3.0B19 PG/UTF8 with vendor JDBC 3.0.0B02. MySQL, PostgreSQL and Oracle snapshots, CDC and original-cut restart verified. The MySQL profile also covers target outage, isolated SQL repair and missing-table isolation.");
        add(rows,"GBASE_8A","SINK","PARTIALLY_VERIFIED","GBase 8a 9.5.3.28.12 FREE with JDBC 9.5.0.7-build1: two data nodes, commit-gated visibility, distribution-key changes and original-journal recovery verified.").put("verificationScope","LOCAL_MULTI_CONTAINER");
        add(rows,"GBASE_8S","SINK","EXPERIMENTAL","V8.8 with external SQLI JDBC and one unbuffered UTF-8 logged database. Bounded MySQL snapshot and CDC profile; dedicated cluster qualification required.");
        return rows;
    }
    private static void addVerifiedBroker(List<Map<String,String>> rows,String id,String note) {
        add(rows,id,"SINK","VERIFIED",note).put("verificationScope","LOCAL_MULTI_CONTAINER");
    }
    private static Map<String,String> add(List<Map<String,String>> rows,String id,String role,String status,String note) {
        Map<String,String> row=new LinkedHashMap<>();row.put("id",id);row.put("role",role);row.put("status",status);row.put("note",note);
        if("SINK".equals(role)){
            boolean reviewedSql="POSTGRESQL".equals(id)||"MYSQL".equals(id);
            row.put("transactionSkip",reviewedSql?"REVIEWED_LOCAL_TRANSACTION":"UNAVAILABLE");
            row.put("transactionCompensation",reviewedSql?"REVIEWED_BEFORE_IMAGES":"UNAVAILABLE");
            row.put("rebuildMode","PLANNED".equals(status)?"UNAVAILABLE":"MANUAL_NEW_BASELINE");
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
}

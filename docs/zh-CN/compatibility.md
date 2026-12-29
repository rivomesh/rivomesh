# 连接器、Java 与 API 兼容档案

[English](../en/compatibility.md)

先选源版本和拓扑，再选目标产品与模式、Java 运行时。每行记录已实测范围或待验收事项。上线验收前，到[验证基线](../verification/README.md)和[机器可读记录](../verification/baseline.json)核对对应包的 SHA-256。

先按源端和目标端分别选版本。表内服务端版本是实测补丁版本，适配器的准入版本范围另列。相同大版本的其他补丁、其他兼容模式和不同拓扑需按现场组合复验。

- [源库版本](#源版本和坐标)
- [关系库与分析库目标](#temurin-21-目标产品实测档案)
- [消息目标版本](#消息目标版本)
- [仅模型验证与待验收目标](#未验收产品的实库准入)

### 能力状态

控制台及 `GET /api/capabilities` 按连接器和角色返回状态。下表的版本和恢复记录说明具体已验证的范围。

| 标记 | 含义 |
|---|---|
| `VERIFIED` | 已验收指定档案。八种消息目标的标记覆盖本机多容器拓扑。 |
| `AVAILABLE` | 已开放使用，列出的实库档案有证据。MySQL 源及 MySQL、PostgreSQL 目标使用该标记。 |
| `PARTIALLY_VERIFIED` | 已验收指定版本和场景，仍有其他兼容模式或生产部署组合待验收。 |
| `EXPERIMENTAL` | 已实现，已有表中限定实库档案，现场使用须核对模式、数据类型和恢复边界。 |
| `PLANNED` | 对应角色的同步能力尚未开放。连接和 SQL 工作区可有各自的状态。 |

## 生产使用范围

Rivomesh 处于首版开发阶段。实库验收记录的是具体候选包、数据库版本、目标模式及故障场景。生产验收以现场运行的包 SHA-256、实际拓扑、数据类型、权限、备份和恢复目标为准。

| 范围 | 当前可用的验收基础 | 生产范围还缺什么 |
|---|---|---|
| PostgreSQL 源 | 优先以 17.12 或 18.7 开展生产预演。已实测 `pgoutput`、同步逻辑槽切主、原位点续传和所需 WAL 缺失保护。17.12 对当前已实现目标有原生组合记录。 | 用具体目标和业务数据复验切主、日志保留、对账与故障恢复时间。18.7 的目标组合以各自记录为准。 |
| Oracle 源 | Oracle Free 26ai 单 PDB 已验证 Flashback 快照、LogMiner 归档增量和原 SCN 续传，包含同实例中断恢复。 | RAC、Data Guard 自动切换、原生二进制 JSON、完整 LOB 采集仍待实现或验收。按实际 Oracle 版本、日志配置和字段范围预检。 |
| 国产事务库 | openGauss、达梦、金仓、GBase 8c、GBase 8s 和 OceanBase MySQL 模式已有具体版本的实库记录。 | 商用分布式 GaussDB 多 CN/DN、OceanBase Oracle 模式和 GBase 8s 主备需要在相应部署上验收。按引擎确认索引与约束、目标重试，以及跳过和补偿支持范围。 |
| 分析库 | ClickHouse 25.8.33.6、Doris 4.1.3 和 Hive 4.0.1 的 SDD 生产档案已结项。实测覆盖原生写入、回执、重启、旧备份拒绝、指定的副本故障与 TLS。 | 用现场运行包和部署拓扑复验跨主机故障、权限、TLS、容量及数据可见水位。Hive 已实测 Metastore 进程切换、NameNode 人工提升和 PostgreSQL 目录物理备库提升。 |
| 消息目标 | 八类实现均有经确认的至少一次投递档案，具体 Broker 集群和恢复场景见各产品记录。 | 现场验收发布确认、积压、原消息保留、消费去重和故障域。消费者以稳定事件 ID 和业务端提交回执判定完成。 |

[原生验收基线](../verification/README.md) · [SDD 验收状态](../sdd/001-control-recovery-compatibility/acceptance.md)

## 源版本和坐标

| 配置 | 能力标记 | 实库范围 | 配置与恢复 |
|---|---|---|---|
| `MYSQL` 5.7.44 | `AVAILABLE` | Temurin 21 单机及三节点单主组复制到 MySQL 与 PostgreSQL。异步 GTID 升主及缺失日志拒绝通过 PostgreSQL 目标验收。 | [同步配置](pipeline.md)、[日志缺失恢复](capture-recovery.md) |
| `MYSQL` 8.0.46 | `AVAILABLE` | Temurin 21 单机及三节点单主组复制到两个 SQL 目标。异步 GTID 升主通过 PostgreSQL 目标验收。 | [同步配置](pipeline.md)、[恢复手册](reconciliation-workflow.md) |
| `MYSQL` 8.2.0 | `AVAILABLE` | Temurin 21 单机及三节点单主组复制到两个 SQL 目标。异步 GTID 升主通过 PostgreSQL 目标验收。 | [版本专项命令](pipeline.md) |
| `MYSQL` 8.4.13 | `AVAILABLE` | Temurin 21 单机、异步 GTID 升主及三节点单主组复制到两个 SQL 目标。binlog 准入、旧主只读返回、按历史 GTID 回放到 Redis 后持续切主均有实库验证。 | [8.4 binlog 档案](pipeline.md) |
| `POSTGRESQL` 17.12 | `VERIFIED` | Temurin 21 已验收档案。同步槽切主后自动续传，误指回旧时间线时拒绝。PostgreSQL 和 MySQL 两个目标通过同一 WAL 切点对账，并从原逻辑槽续传。 | [源指南](postgresql-source.md)、[任务样例](../../config/postgresql-source-v1.yml) |
| `POSTGRESQL` 18.7 | `VERIFIED` | Temurin 21。PostgreSQL 17.12 目标以普通列保存已发布的存储型生成列。已实测原逻辑槽切主、旧时间线与所需 WAL 丢失时保留原断点。 | [源指南与发布](postgresql-source.md) |
| `KAFKA` 3.9.2 | `VERIFIED` | Temurin 21 原生双分区，Kafka 转发保留原始键、字节、空载荷及有序消息头；PostgreSQL 17.12 原始追加使用原位点恢复。验证日志持久化后提交消费位点，以及 Worker 强制终止、原 Broker 重启和目标中断。 | [原生验收](../../tests/kafka-ingress-run.py) |
| `REDIS_STREAMS` 7.4.2 | `VERIFIED` | 单个持久 Stream 和任务专用消费组，追加写入 PostgreSQL，日志成功后 XACK。已验证原 AOF 重启、待确认列表重放和接管。TLS 连接配置需按部署环境验证。 | [消息源范围](../../docs/sdd/007-data-workspace-and-message-sources/spec.md) |
| `PULSAR` 4.0.14 | `VERIFIED` | 持久非分区主题和独占订阅，追加到 PostgreSQL 17.12。验证日志落盘后单条确认、原始 MessageId 重放、原 Broker/BookKeeper 重启、Worker 接管与主题身份变化拒绝。 | [Pulsar 源指南](pulsar-source.md) |
| `RABBITMQ_QUEUE` 4.1.4 | `VERIFIED` | 专用持久 Quorum 队列到 PostgreSQL 17.12。已验证稳定 Message ID、日志落盘后手动确认、原生退回重投、重复消息复用回执、原队列存储重启和新 Worker 接管。替换队列实例时拒绝续传。 | [RabbitMQ Queue 源](rabbitmq-queue-source.md)、[原生验收](../../tests/rabbit-queue-ingress-run.py) |
| `RABBITMQ_STREAM` 4.3.8 | `VERIFIED` | 使用预建 Stream 或固定分区的 Super Stream，把原始消息追加到 PostgreSQL 17.12。本机实测覆盖独立分区位点、TLS、重启、三 Broker 切换以及分区缺失或替换保护。 | [RabbitMQ Stream 源](messaging.md#读取-rabbitmq-stream-源) |
| `EMQX` 5.8.8 | `VERIFIED` | MQTT 5 QoS 1 单 Broker 持久会话到 PostgreSQL 17.12，已验证 TLS、日志先于 PUBACK、去重和原会话重启。 | [配置](messaging.md#从-emqx-mqtt-持久会话落库) |
| `IBM_MQ` 9.4.5.1 | `VERIFIED` | 单 Queue Manager 持久本地队列到 PostgreSQL 17.12。已验证 TCP、TLS、日志先于 MQCMIT、原卷重启和同名队列替换保护。 | [配置](messaging.md#ibm-mq-原生队列收发) |
| `ROCKETMQ` 5.5.0 | `VERIFIED` | 单 Broker 同步刷盘、单队列、专用 Pull 消费组到 PostgreSQL 17.12 和 Kafka 3.9.2。已验证 Remoting TCP 的 ACL 2.0、日志落盘后确认位点、原 CommitLog 重放、拒绝超前位点及原存储重启和 Worker 接管。 | [RocketMQ 源](rocketmq-source.md)、[原生验收](../../tests/rocketmq-ingress-run.py) |
| `ACTIVEMQ_CLASSIC` 5.19.12 | `VERIFIED` | 单个 KahaDB 持久队列和有序 OpenWire 生产者追加到 PostgreSQL 17.12。验证目标离线时先写日志再确认、Broker 和控制器重启，以及使用原标记文本的同名重建队列被拒绝。 | [Classic 源档案](classic.md#读取-classic-openwire-队列) |
| `ACTIVEMQ_ARTEMIS` 2.57.0 | `VERIFIED` | 单个独占持久 CORE 队列追加到 PostgreSQL 17.12。验证目标离线时先写日志再提交事务确认、Broker 和控制器重启以及拒绝同名替换队列。 | [Artemis 源档案](messaging.md#读取-artemis-core-队列) |
| `NATS_JETSTREAM` 2.11.8 | `VERIFIED` | 文件持久化 Limits Stream 使用专用持久 Pull 消费者，实测同时落库 PostgreSQL 17.12 和转发 Kafka 3.9.2。Kafka 独立增量订阅发送 RivoMesh V1 事件信封，补投可用稳定事件 ID 去重。已验证先落日志再确认、重投、保留期拒绝、两端原数据卷重启和新 Worker 续传。 | [NATS 源指南](nats-jetstream-source.md)、[原生转发验收](../../tests/nats-ingress-run.py) |
| `OPENGAUSS` 7.0.0-RC3 | `AVAILABLE` | PG/UTF8 单主，导出快照与 pgoutput，原逻辑槽续传。 | [配置](pipeline.md#opengauss-源与恢复) |
| `GAUSSDB` 507.0.T1 | `AVAILABLE` | 构建 abb74b87，B 兼容单机，仅全量源端。开发版内核禁用 WAL 采集。 | [V1 样例](../../config/gaussdb-source-v1.yml) |
| `GAUSSDB` 集中式和分布式 | `AVAILABLE` | 集中式逻辑复制槽、分布式 CN CSN 和直连 DN 支持实验性增量。集中式 B 和 CN 可全量接增量，需按版本、拓扑和目标验证。 | [增量配置](pipeline.md#集中式-gaussdb-增量实验档案) |
| `DM` 8.1.4.80 | `AVAILABLE` | 原生 UTF-8，已验证 JDBC 按表全量和重启恢复。所有目标须设为「仅全量」。 | [达梦源端配置](dm.md) |
| `KINGBASE` V009R001C001B0025 | `AVAILABLE` | 金仓 PG/UTF-8，已验证 JDBC 按表全量和重启恢复。所有目标须设为「仅全量」。 | [金仓源端配置](kingbase.md) |
| `OSCAR` | `PLANNED` | 通过厂商驱动提供原生 JDBC 连接、目录查询及 SQL 工作区。全量、增量采集、目标投递和外部日志库档案待实库验收。 | [连接范围](connector-roadmap.md#连接参数与恢复验收) |
| `IBM_DB2` LUW 11.5 | `PARTIALLY_VERIFIED` | 可重复读全量快照到独立 Db2 库，已用外部 Db2 日志验证重启。原生增量采集待适配。 | [连接范围](connector-roadmap.md#连接参数与恢复验收) |
| `ORACLE` 19c 19.3.0.0.0 | `AVAILABLE` | 已实测单 PDB Flashback、归档 LogMiner、进程强制终止后沿原 SCN 重放。 | [单 PDB 验收记录](../verification/first-release-connectors.json) |
| `ORACLE` 21c XE 21.3.0.0.0 | `AVAILABLE` | 已实测单 PDB Flashback、归档 LogMiner、进程强制终止后沿原 SCN 重放。 | [单 PDB 验收记录](../verification/first-release-connectors.json) |
| `ORACLE` 26ai Free 23.26.4.0.0 | `AVAILABLE` | Temurin 21，需单独提供 Oracle JDBC 驱动。单 PDB Flashback 和归档增量已实测 PostgreSQL、MySQL、OceanBase MySQL 模式、openGauss A 模式、金仓、达梦、GBase 8c、ClickHouse、Doris、Hive、Kafka、NATS JetStream、RabbitMQ、ActiveMQ Classic、Artemis、Pulsar、RocketMQ 和 Redis Streams。RAC 和源切主待验收。 | [预检权限与恢复](oracle-source.md)、[V1 样例](../../config/oracle-source-v1.yml) |
| `SQLSERVER` 2017 / 2019 / 2022 / 2025 | `VERIFIED` | Microsoft JDBC 13.2.1 与本机 Docker 档案覆盖 CDC 快照切点、跨表事务、无主键重复行、原 LSN 恢复和 CDC 清理越界拒绝。Always On 单独验收。 | [逐版补丁、配置和边界](sqlserver.md) |

**配置如何校验版本**

- MySQL 源使用 Connector/J 8.4.0，CDC 使用 binlog 客户端 0.30.3。源端支持从 5.7 起的版本探测。用 `source.expectedVersion: "8.4.13"` 固定补丁，或用 `"8.4"` 固定系列。表外的版本需带上 GTID、ROW/FULL、binlog 特性和实际故障转移方式一起验收。
- PostgreSQL 源使用 pgJDBC 42.7.14，只准入 17、18 两个主版本。用 `source.expectedVersion: "17.12"` 固定补丁。17.12 有 18 个实库目标组合，18.7 的存储生成列和切主证据对应 PostgreSQL 17.12 目标。
- Oracle 源可固定 `"19"`、`"21"`、`"23.26"` 系列或 `"23.26.4.0.0"` 这样的完整版本。19c 19.3.0.0.0、21c XE 21.3.0.0.0 和 26ai Free 已通过单 PDB 归档采集验收。RAC 和 Data Guard 需按各自拓扑验收。
- 源和目标的版本资格独立。比如 MySQL 5.7.44 已做源端验收，MySQL 目标的实测补丁为 8.4.13。PostgreSQL 18.7 已做源端验收，PostgreSQL 目标的实测补丁为 17.12。目标查询连接通过后，再运行原断点续传、类型及索引验收。

MySQL 坐标使用逻辑源集群 ID 与无标签 GTID 集合。PostgreSQL 坐标使用逻辑源 ID、system ID、timeline、slot 和 LSN。Oracle 预检使用 DBID、resetlogs SCN、PDB GUID 和 SCN。`SourcePosition.formatVersion` 当前为 1，由 `sourceType` 对应的适配器解释。在同一来源身份和协议内比较坐标。[多库样例](../../config/pipeline-v1.yml)使用 `formatVersion: 1`、`source.clusterId`、`databases` 以及每个目标的显式 `mappings`。独立 MySQL 集群分别使用独立配置。

## 目标产品和一致性

| 目标标识 | 范围与投递语义 | 手册 |
|---|---|---|
| `MYSQL`、`POSTGRESQL` | MySQL 8.4 和 PostgreSQL 17.12 事务档案已实测。业务写入和目标断点在同一事务提交。 | [关系型目标](pipeline.md) |
| `OPENGAUSS` | 核验原生引擎后使用已有 openGauss 写入档案。openGauss 7.0.0-RC3 已通过 Oracle 源的 A 模式及 PostgreSQL 源的 A、PG、C、B 模式档案。B 模式使用专用 Dolphin 写入角色。 | [高斯索引策略与接管](gaussdb-index-policy.md) |
| `GAUSSDB` | 507.0.T1 构建 abb74b87 的 B 兼容单机支持 MySQL 全量、增量目标及外部同步日志。商用分布式协调节点支持目录检查。 | [高斯索引和拓扑档案](gaussdb-index-policy.md) |
| `GAUSS` | 存量任务兼容标识，沿用对应引擎的存储和回执命名。华为开发版 507.0.T1 B 模式已验证单机恢复、原生 UB-tree 和双入口切换模拟。 | [高斯索引策略与接管](gaussdb-index-policy.md) |
| `DM`、`KINGBASE`、`GBASE_8C` | 首批历史事务档案使用 Java 8。GBase 8c B19 PG/UTF8 已在 Temurin 21 通过 PostgreSQL 和 Oracle 源续传。确切版本、模式、驱动、类型转换和恢复范围见各产品手册。 | [达梦](dm.md)、[金仓](kingbase.md)、[GBase 8c](gbase8c.md) |
| `GBASE_8S` | 本机限定档案已通过原生验收。 | [首批写入档案](#gbase-8s-首批写入档案) |
| `SQLSERVER` | `VERIFIED`。2017、2019、2022、2025 的 CDC 源和 JDBC 目标均通过首版本机 Docker 功能验收。部署平台与拓扑范围见 SQL Server 指南。 | [SQL Server 源与目标](sqlserver.md) |
| `ORACLE` 目标 | `AVAILABLE`。26ai Free 23.26.4.0.0 已通过 MySQL 全量、增量、重启和失败事务回滚重试。19c 和 21c 待实库验收。 | [Oracle 目标](oracle-target.md) |
| `GBASE_8A` | `PARTIALLY_VERIFIED`。9.5.3.28.12 FREE 双数据节点通过分布键变更、提交视图和原日志恢复。 | [GBase 8a](gbase8a.md) |
| `OCEANBASE` | CE 4.3.5.6 MySQL 模式通过 Temurin 21 上的 MySQL、PostgreSQL 和 Oracle 源全量、增量和重启。MySQL 源档案还覆盖独立 SQL 修复。Oracle 模式和集群另行验收。 | [OceanBase](oceanbase.md) |
| `CLICKHOUSE`、`DORIS`、`HIVE` | 已验收的生产档案采用版本化物化与回执。数据可见性、重放和现场资格按引擎区分。 | [ClickHouse](clickhouse.md)、[Doris](doris.md)、[Hive](hive.md) |
| `KAFKA`、`PULSAR`、`RABBITMQ`、`ROCKETMQ`、`ACTIVEMQ_CLASSIC`、`ACTIVEMQ_ARTEMIS`、`REDIS_STREAMS`、`NATS_JETSTREAM` | 限定 broker 档案，确认式至少一次投递。消费端按稳定事件 ID 去重，独立记录业务消费进度。 | [消息目标](messaging.md)、[ActiveMQ Classic](classic.md) |
| `RABBITMQ_STREAM` | `VERIFIED`。通过原生协议写入 RabbitMQ 4.3.8 预建的任务专用 Stream 或固定分区 Super Stream。仅增量档案支持 MySQL、PostgreSQL、Oracle、SQL Server 和 RocketMQ 源。 | [RabbitMQ Stream 原生目标](messaging.md#写入-rabbitmq-stream-原生目标) |
| `EMQX` | `VERIFIED`。MySQL 增量发布至单一 MQTT 主题，以 QoS 1 PUBACK 推进位点。 | [EMQX 配置](messaging.md#写入-emqx-mqtt-目标) |
| `IBM_MQ` | `VERIFIED`。MySQL 增量写入专用的持久本地队列，MQCMIT 成功推进位点。 | [配置](messaging.md#ibm-mq-原生队列收发) |

任务向导读取 `GET /api/capabilities` 判断源类型可用性，并按源引擎限制目标产品。PostgreSQL 和 Oracle 使用各自的版本、源身份、命名空间和凭据表单。部署前按目标手册核对拓扑、权限、保留与备份边界。

### 适配器验收与实库组合

MySQL、PostgreSQL 和 Oracle 将同一套带类型的表结构、快照和已提交事务写入日志库。日志库保留原生位点，并在分发前为无主键重复行分配稳定身份。关系库、分析库和消息目标读取共享模型，各自维护提交或投递回执。

扩展适配器时，通用行为复用事件和类型映射测试。新源用实库验收快照、日志解码、恢复和切主，再选代表性目标做端到端验证。新目标用统一事件和代表性源，实测存储、类型、行身份、提交回执和重试。转换规则、物理约束或恢复规则同时依赖源和目标时，再补对应组合，例如源小数精度超过目标上限，或目标排序规则可能合并原本不同的主键。实库清单记录已运行的具体版本和组合。 [实库验收记录](../verification/README.md)

## 首版 Java 运行时

**构建、运行和验收仅支持 Eclipse Temurin 21 LTS。** 发布包使用 Java 21 字节码。Linux、Docker 和 Kubernetes 的 Controller、Agent 和 Worker 都使用 Temurin 21。实库档案记录实际 JVM 版本、架构和包 SHA。新增源、目标、日志和恢复组合按对应的 Temurin 21 用例验收。[复现命令](performance.md)

源和目标的兼容性结果对应各自的制品与实测环境。首版构建和运行统一使用 Temurin 21。 [验收清单](../verification/baseline.json)


### Java 21 外置 JDBC 驱动

五个已核验驱动包的入口类及基础字节码最高主版本为 52，对应 Java 8 的 class 文件格式。Rivomesh 固定使用 Temurin 21，服务加载和 URL 匹配均在该运行时验证。请在实际使用驱动的 Controller、Agent 或 Worker 上，以同一 classpath 执行连接检查。 [JVM class 文件版本](https://docs.oracle.com/javase/specs/jvms/se21/html/jvms-4.html#jvms-4.1) · [外置驱动打包](release-inventory.md)

| 诊断码 | 排查项 |
|---|---|
| `JDBC_DRIVER_UNAVAILABLE` | 检查驱动 JAR、读取权限、驱动类及构造器访问权限。 |
| `JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED` | 更换为能够在 Temurin 21 加载的驱动或依赖构建。 |
| `JDBC_DRIVER_LINKAGE_INVALID` | 核对驱动依赖是否齐全，并检查 classpath 上的重复或冲突版本。 |

已验收外置 Connector/J 8.4.0 的 MySQL 8.4 TLS 1.3，以及 pgJDBC 42.7.14 的 PostgreSQL 17.12 域名与 CA 验证。两种档案在重启后均沿用原 CDC 断点。金仓 9.0.1 另有原生认证、精度和回执续传证据。各产品手册列出实际验证的服务端和客户端安全配置。 [MySQL TLS](pipeline.md) · [PostgreSQL TLS](postgresql-source.md) · [金仓 JDBC](kingbase.md)

### Temurin 21 目标产品实测档案

下表登记数据库或 Broker 版本、内置客户端或外置驱动及已验收的恢复操作。各行的制品和验收范围以产品手册和证据清单为准。

| 目标 | 能力标记 | 服务端与客户端 | 原生验收 |
|---|---|---|---|
| `MYSQL` | `AVAILABLE` | 8.4.13 · Connector/J 8.4.0 | 原生事务、全量与增量、JSON、无主键、GTID 续传及 SQL 修复 |
| `POSTGRESQL` | `AVAILABLE` | 17.12 · pgJDBC 42.7.14 | 原生事务、JSONB、无主键、证书校验和 SQL 修复 |
| `OPENGAUSS` | `AVAILABLE` | openGauss 7.0.0-RC3 A/B/C/PG · gsjdbc4 1.1 | 已有写入档案通过真库验证。单元测试验证独立标识、引擎准入和原指纹、回执布局。 |
| `GAUSSDB` | `AVAILABLE` | 华为 GaussDB 开发版 507.0.T1 构建 abb74b87 · B 兼容单机 | MySQL 8.4 全量、增量写入，数据库与 Worker 重启后恢复原事务回执和外部日志。 |
| `GAUSSDB` | `PLANNED` | 商用分布式协调节点 | 商用 CN/DN 目录、真实全局索引和写入能力需在分布式实例验收。 |
| `GAUSS` | `PARTIALLY_VERIFIED` | 华为 GaussDB 开发版 507.0.T1 B · gsjdbc4 1.1 | 单实例双入口、原生 UB-tree 和原存储续传。 |
| `DM` | `PARTIALLY_VERIFIED` | 8.1.4.80 UTF-8 · 8.1.3.140 | 外置驱动、JSON 文本、宽数值、无主键、目标重启、Worker 重启与隔离修复 |
| `KINGBASE` | `PARTIALLY_VERIFIED` | V009R001C001B0025 PG/UTF8 · 9.0.1 | 外置驱动鉴权、原生 JSON、精确数值、原回执和目标重启 |
| `IBM_DB2` | `PARTIALLY_VERIFIED` | Db2 LUW 11.5 · JCC 4.33.31 | Db2 全量源、MySQL 全量与增量目标、外部日志和 Worker 重启续传 |
| `GBASE_8C` | `EXPERIMENTAL` | V6_S1.3.0B19 PG/UTF8 · 3.0.0B02 | 真实 MySQL 全量与增量、JSON、无主键、精确数值、重启续传和独立 SQL 修复 |
| `OCEANBASE` | `EXPERIMENTAL` | CE 4.3.5.6 MySQL · Connector/J 8.4.0 | 真实 MySQL 全量、增量、单观察节点预装表接管、JSON、无主键、精确数值、重启续传和独立 SQL 修复 |
| `CLICKHOUSE` | `PARTIALLY_VERIFIED` | 25.8.33.6 · HTTP / RowBinary | 原生物化回执、原卷续传、旧备份拒绝、单机 Atomic 新建仅增量视图，以及三数据副本和三节点 Keeper |
| `GBASE_8S` | `EXPERIMENTAL` | V8.8 AEE 3.6.3 · SQLI JDBC 3.6.3.32 | MySQL 8.4 同步到单个带日志的 UTF-8 库。普通索引、快照、增量、原存储重启与重试。 |
| `DORIS` | `PARTIALLY_VERIFIED` | 4.1.3 · Connector/J 8.4.0 / Stream Load | 原生写入与回执、断点恢复，故障前确切批次核验 |
| `HIVE` | `PARTIALLY_VERIFIED` | 4.0.1 · Hive JDBC 4.0.1 | 外置 PostgreSQL Metastore、ACID ORC、快照和增量、Worker 原断点重启与原生回执，外置目录旧备份拒绝续写 |
| `ORACLE` | `AVAILABLE` | Oracle 26ai Free 23.26.4.0.0 · Oracle JDBC 23.26.4.0.0 | 单可写 AL32UTF8 PDB。实测 MySQL 全量、增量、23 系列 PDB 预装表接管、无主键、SQL 回滚重试；19c 和 21c 的目标档案待实测。[目标指南](oracle-target.md) |
| `ORACLE` ADB Free ATP | `PARTIALLY_VERIFIED` | 26.9.4.1-26ai · Oracle 23.26.3.3.0 · ARM64 · Oracle JDBC 23.26.4.0.0 | 双向 TLS、限定 Schema 写入、业务数据与回执回滚、独立 JVM 从原回执续传。 [ADB Free 档案](oracle-source.md#autonomous-ai-database-free-验收) |
| `SQLSERVER` | `VERIFIED` | 2017 14.0.3570.2、2019 15.0.4510.2、2022 16.0.4325.4、2025 17.0.5065.9 · Microsoft JDBC 13.2.1 | 本机 Docker linux/amd64 档案覆盖 DDL、原子回执、目标离线恢复和 SQL 重试。宿主机采用 ARM64 模拟。[逐版本档案](sqlserver.md) |
| `GBASE_8A` | `PARTIALLY_VERIFIED` | FREE 9.5.3.28.12 · JDBC 9.5.0.7-build1 | 两协调节点、两数据节点原生档案覆盖提交视图、分布键变更和原确认位置续传；PostgreSQL 模拟另列。[原生和模拟范围](gbase8a.md) |

Oracle 19c、21c XE 和 26ai 的源端单 PDB 实测档案使用外置 Oracle JDBC。驱动校验值和原生归档恢复结果见[连接器证据](../verification/first-release-connectors.json)。商用分布式 GaussDB 的多 CN/DN 与真实 GSI 兼容性待商用实例验收。华为开发版实测和 PostgreSQL 分布键模拟各自保留结果。[高斯档案](gaussdb-index-policy.md)

同一 ADB Free ATP 镜像公布的服务属于 `MYATP` PDB。源端归档 CDC 预检拒绝该连接的根库身份与日志条件。普通 Oracle Free、19c、21c 源端档案的结果见各自记录。

### 消息目标版本

各 `VERIFIED` 标记对应具体的本机多容器档案。各版本的 Broker、存储拓扑、原生回执和消费边界见实测记录。

| 目标 | 能力标记 | 服务端与客户端 | 原生验收 |
|---|---|---|---|
| `KAFKA` | `VERIFIED` | 3.9.2 / 4.1.2 · Kafka clients 3.9.2 / 4.1.2 | 3.9.2 验证 KRaft 选主和原生 ACK。4.1.2 通过 TLS、事务缺口通知和三节点 Ratis 固定 Topic 追加。 |
| `PULSAR` | `VERIFIED` | 4.0.14 · Pulsar SDK 4.0.14 | 私有 CA/JWT、多 Broker/BookKeeper、保留原 Ledger 和 Entry、三节点 Ratis 专用 Topic 追加 |
| `RABBITMQ` | `VERIFIED` | 4.1.4 · AMQP client 5.36.0 | 多数派选主、PostgreSQL 原 WAL 与 Oracle 原 SCN 续传、队列丢失拒绝续写及消费 ACK 后的可选原生回执流 |
| `RABBITMQ_STREAM` | `VERIFIED` | 4.3.8 · Stream client 1.13.1 | MySQL 8.4.13、PostgreSQL 17.12/18.7、Oracle 26ai Free 23.26 和 SQL Server 2022/2025 增量、RocketMQ 转发、原生发布确认、原存储恢复和拒绝同名替换 Stream。MySQL 另验证 TLS、三 Broker 主节点切换和 Super Stream 三分区事务路由与恢复 |
| `EMQX` | `VERIFIED` | 5.8.8 · MQTT 5 / Paho 1.2.5 | MySQL 8.4.13 增量，QoS 1、已保存连接、TLS 主机名校验、无匹配订阅保护和 Broker / Worker 重启补发。 |
| `IBM_MQ` | `VERIFIED` | 9.4.5.1 · IBM MQ Java client 9.4.4.0 | MySQL 8.4.13 增量、TCP、TLS、专用本地队列、持久提交、原卷恢复和替换拒绝。 |
| `ROCKETMQ` | `VERIFIED` | 5.5.0 · RocketMQ client 5.5.1 | 本地同步刷盘、原生提交日志回执、单机和三节点 Ratis 离线追加、独立 Controller 副本升主档案 |
| `ACTIVEMQ_CLASSIC` | `VERIFIED` | 5.19.12 · OpenWire client 5.16.8 | KahaDB 共享存储主备及原生前序回执 |
| `ACTIVEMQ_ARTEMIS` | `VERIFIED` | 2.57.0 · Core client 2.19.1 | 主备共享存储、非破坏队列原生前序回执 |
| `REDIS_STREAMS` | `VERIFIED` | 7.4.2 / 8.0.2 · Jedis 8.0.2 | 7.4.2 有多容器 AOF 和升主档案。8.0.2 单独验收单实例 AOF 和重启。 |
| `NATS_JETSTREAM` | `VERIFIED` | 2.11.8 · jnats 2.26.4 | 客户端 TLS、路由双向 TLS、三副本多数派、原生序列回执和三节点 Ratis 保留流追加 |

商业分布式 GaussDB 和 OceanBase Oracle 租户需要单独的原生验收。GBase 8s 已有下列本机档案，主备另验。更多存储、安全和生产集群组合由各产品的 SDD 事项跟踪。 [证据清单](../verification/baseline.json) · [验收档案](../sdd/001-control-recovery-compatibility/acceptance.md)

GBase 8a、8s 和 8c 使用各自的服务端和驱动。GBase 8a 的限定 FREE 档案记录了厂商介质和驱动的校验值。8s 可从 Maven Central 取得外置 JDBC，另有可做本机验证的社区镜像。[GBase 8a FREE](https://www.gbase.cn/activity/97) · [GBase 8s JDBC](https://central.sonatype.com/artifact/com.gbasedbt/jdbc)

### 国产事务库按模式恢复

修复 SQL 错误后，使用暂停订阅的当前错误版本重试原事务。下列模式允许将符合策略的业务次级 UNIQUE 和简单 GSI 映射为普通索引，主键、行身份键和内部回执键保留唯一性。受控事务跳过、补偿和手工纠正目前适用于 `MYSQL` 和 `POSTGRESQL`。OceanBase MySQL 模式租户选择 `OCEANBASE` 适配器，按该产品流程重试原事务。[受控跳过](transaction-skip.md) · [手工纠正](manual-correction.md)

| 目标模式 | 索引与分布范围 | 恢复验收 |
|---|---|---|
| openGauss A | 核对原生目录中的普通索引、业务主键和回执主键。Oracle 源使用已验收的 A 模式档案。 | 同一目标入口重启，保留原快照和原生回执。[高斯档案](gaussdb-index-policy.md) |
| openGauss B / C / PG | PostgreSQL 档案保留主键和获准的二级索引。B 模式使用 UTF-8 数据库和专用写入角色。 | Worker 重启保留原逻辑槽和快照。B 模式发现未经审阅的 UNIQUE 时停在原回执。[高斯档案](gaussdb-index-policy.md) |
| 达梦模式 0 UTF-8 | 初始化前核对大小写及补空格参数。CLOB/BLOB 索引需要专门评审。 | 独立 SQL 错误修复后重试原事务，数据库重启后重新连接。[达梦档案](dm.md) |
| 金仓 PG/UTF8 | 单实例按普通索引策略处理，分布式布局的目录和键另行核验。 | 保留原生回执并通过目标重启验收。[金仓档案](kingbase.md) |
| GBase 8c PG/UTF8 | 已实测单实例。分布式约束和分布键需按部署档案核对。 | 独立 SQL 修复，MySQL、PostgreSQL 和 Oracle 各自的实测档案保留原快照续传。[GBase 8c 档案](gbase8c.md) |
| GBase 8s V8.8 SQLI | 业务行和回执写入同一个带日志的 UTF-8 库。保留数值身份键，符合策略的业务索引可降级。 | 原存储及 Worker 重启，修复后重试原事务。[GBase 8s 档案](#gbase-8s-首批写入档案) |
| OceanBase MySQL 租户 | 每个物理连接核对租户模式和强一致读。托管表保留原业务身份键。 | MySQL 档案通过原事务 SQL 修复，PostgreSQL 和 Oracle 分别通过原逻辑槽和 SCN 重启。[OceanBase 档案](oceanbase.md) |

#### 未验收产品的实库准入

用实际产品和版本的外置 JDBC 驱动，在专用测试租户、库或用户下执行。记录引擎版本、兼容模式、部署拓扑、驱动摘要和 Temurin 21 版本。若驱动声明支持事务，先验证实际表上的业务行与回执能一起提交、一起回滚。

| 目标档案 | 原生准入条件 |
| --- | --- |
| 商用分布式 GaussDB | 用实际多 CN/DN、兼容模式和 GTM 模式核对业务表与回执表分布、主键和真实 GSI 目录。验证 CN 断开、DN 故障与不确定提交后沿原回执续传。原接口的开发版和 PostgreSQL 模型分别保留独立结果。[华为 GSI 语法](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0250.html) · [高斯原生准入](gaussdb-index-policy.md) |
| OceanBase Oracle 租户 | 使用具备 Oracle 兼容能力的独立版或企业版租户。验证实际 JDBC 模式和强一致读，再确认用户/schema 映射、DDL 提交边界、NUMBER 精度、空字符串与 SQL NULL、RAW 以及目标回执事务。当前 MySQL 写入器只准入 MySQL 模式。[OceanBase 部署说明](https://docs.oceanbase.com/obd/deploy-oceanbase-cluster) · [Oracle 模式提交规则](https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000004476146) |
| GBase 8a | 记录实际版本、存储表类型和分布键。使用 8a 安装包及配套 JDBC。MPP 档案验证持久分析回执、分布键变更、批次可见性及协调节点故障。接入事务档案前须证明业务行与回执在实际引擎上一起提交和回滚。[GBase 8a 产品文档](https://www.gbase.cn/product/gbase-8a) · [8a 下载中心](https://www.gbase.cn/download/gbase-8a) |
| GBase 8s | 记录实际版本、数据库日志模式、主从或共享存储拓扑。检查 JDBC 事务隔离、业务键和回执主键、失败后的精确回滚及主备切换。使用 8s 安装包和对应客户端 JDBC。[GBase 8s 安装包](https://www.gbase.cn/download/gbase-8s-1?category=INSTALL_PACKAGE) · [8s JDBC 指南](https://cdn.gbase.cn/products/27/duljCAzDVSy_SLTpy7j1l/GBase%208s%20V8.8%20JDBC%20Driver%20%E7%A8%8B%E5%BA%8F%E5%91%98%E6%8C%87%E5%8D%97.pdf) |

在专用临时 schema 中预建两个空表。按产品使用待验收的事务表类型、分布及日志配置，并授予测试账号 SELECT、INSERT 和 DELETE。

```sql
CREATE TABLE rm3_probe_rows (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
CREATE TABLE rm3_probe_receipts (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
```

通过环境变量传入 `RIVOMESH_TEST_JDBC_URL`、`RIVOMESH_TEST_JDBC_USER`、`RIVOMESH_TEST_JDBC_PASSWORD`。需要显式加载驱动时配置 `RIVOMESH_TEST_JDBC_DRIVER`。在 Temurin 21 上运行事务探针。

```sh
java --class-path "$DRIVER_JAR" tests/roles/JdbcAtomicReceiptAcceptance.java
```

探针用第二个 JDBC 连接核对未提交隔离、双表提交、主动回滚、回执主键冲突后的回滚以及新连接读回。通过后再执行正式写入器的全量、增删改、目标离线积压、故障注入和原断点续传。保留业务行摘要、快照 ID、原生回执和故障前后位点。隔离测试覆盖不了节点切换时，另测原连接中断后的提交结果核验。

#### 本机镜像和文档模型

| 档案 | 本机执行方式和边界 |
| --- | --- |
| 商用分布式 GaussDB | 华为开发版实测原生 JDBC、普通索引和入口恢复。PostgreSQL 哈希分区模拟分布键和全局查找。真实 CN/DN 与 GSI 目录由商用实例验收。[高斯档案](gaussdb-index-policy.md) |
| OceanBase Oracle 模式 | 厂商提供集中式版试用安装包。社区镜像覆盖 MySQL 租户。Oracle Free 上模拟定点 NUMBER、RAW、空字符串与 NULL、回执冲突回滚及 DDL 提交边界。[集中式版试用](https://www.oceanbase.com/docs/common-oceanbase-database-standalone-1000000003577351) · [SQL 模型](oceanbase.md#oracle-模式-sql-模型) |
| GBase 8a | 厂商提供 9.5.3 FREE 安装包。PostgreSQL 模型模拟禁止直接修改分布列，验证同一事务删除旧键、插入新键和写入回执。在模型里，回执冲突会回滚整笔迁移。8a 写入器使用独立的提交标记和确认协议，首次通过 PostgreSQL 模型，随后用厂商 MPP 引擎验证原日志重放。[8a FREE](https://www.gbase.cn/activity/97) · [分布键约束](https://www.gbase.cn/news/3570) · [SQL 模型](../../tests/fixtures/gbase8a-distribution-model.sql) |
| GBase 8s | `liaosnet` 发布的 ARM64 社区镜像配合独立驱动 `com.gbasedbt:jdbc:3.6.3.32`，通过带日志库、行锁、提交、回滚和原存储重启测试。实机写入器已接入 MySQL 8.4 快照、CDC、故障与原存储重试。[社区镜像](https://hub.docker.com/r/liaosnet/gbase8s) · [JDBC](https://central.sonatype.com/artifact/com.gbasedbt/jdbc/3.6.3.32) · [复验脚本](../../tests/gbase8s-native-contract.py) |

取得 GBase 8s 夹具中固定摘要的镜像后，提供外置 JDBC 和新的输出目录。内部 Docker 网络和临时容器随夹具清理。

```sh
python3 tests/gbase8s-native-contract.py --jdbc-driver "$GBASE8S_JDBC_JAR" \
  --output target/gbase8s-native-contract
```

#### GBase 8s 首批写入档案

使用 GBase V8.8 AEE 3.6.3、`com.gbasedbt:jdbc:3.6.3.32` 和 Java 21。先用 `CREATE DATABASE rivosync WITH LOG` 建一个专用 UTF-8 库。SQLI 连接地址里的库名、唯一的目标映射和 `metadataSchema` 都填写 `rivosync`。Rivomesh 在该库自动创建业务表和回执表，并启用行锁。为写入账号授权目录查询、建表及 DML。备份时保持 LOCAL 日志和目标库处在同一个同步切点。控制台选择 MySQL 和 GBase 8s 后，只需填写一次目标库名。[配置示例](../../config/gbase8s-v1.yml)

首批档案支持原生数值、布尔、精度 32 以内的定点数，以及源长度不超过 63 字符的 UTF-8 字符串。支持数值身份键和无主键重复行。支持范围内的生成列以普通列存储其值。启用 `DOWNGRADE_BUSINESS` 后可将业务 UNIQUE 降为普通索引，同步期间由同步服务独占写入，业务接管前恢复约束。空字符串、文本身份键、JSON、LOB 和目标触发器、外键需单独制定处理方案。若遇到空字符串，写入器停在原回执，避免把空字符串改写为 SQL NULL。

新任务创建 `rm_sink_job`、`rm_sink_table` 和 `_rivomesh_owner`。已有任务按原身份核对并沿对应的 `rm3_sink_*` 回执续传。重启时配对保留原日志、业务数据和完整回执。GBase 8s 的多表改名会留下中间状态，遇到新旧布局混用时保持停写，核对原始对象后再恢复。 [实库验收夹具](../../tests/gbase8s-target-layout-native.py)

GBase 8s 临时进入静态模式时，Worker 等库恢复在线后自动重连。遇到目标 SQL 约束错误，先核对失败事务并修复原因，再使用原错误代次恢复。事务跳过、托管补偿、非空目标接管、源 DDL 自动执行和厂商主备需要另外验收。

```sh
python3 tests/gbase8s-pipeline.py --artifact "$RIVOMESH_JAR" \
  --jdbc-driver "$GBASE8S_JDBC_JAR" --mysql-driver "$MYSQL_JDBC_JAR" \
  --output target/gbase8s-native-pipeline
```

在验收命令中加入 `--routed`，可验证同一日志库内的改名、引擎停启、Worker 重启和故障重放。

[外置 JDBC 启动](release-inventory.md) · [GBase 8s 运行模式](https://www.gbase.cn/news/4073)

## 管理端请求

CLI 通过 Bearer 凭据访问，浏览器使用 HttpOnly 会话。浏览器写操作提供匹配的 Origin 与 `X-CSRF-Token`。VIEWER 按授权读取状态，OPERATOR 在授权范围内发出常规命令，ADMIN 配置任务、审阅敏感证据和批准恢复。[浏览器会话](browser-sessions.md) · [任务授权](task-authorization.md)

| 接口 | 请求与结果 |
|---|---|
| `/api/session`、`/api/session/logout`、`/api/nodes`、`/api/tasks` | 查询身份权限、节点和归属、分页任务。全局模式创建任务包含 `ownerNodeId`。[控制台接口](console-and-deployment.md) |
| `/api/tasks/{id}/configuration`、`/api/tasks/{id}/actions` | 变更绑定当前 `expectedRevision` 和原始 `X-Request-ID`。本地创建返回 201，本地更新配置返回 200，全局变更与操作受理返回 202。随后读取持久化回执。[配置编辑](configuration-editor.md) · [操作生命周期](execution-lifecycle.md) |
| `/api/tasks/{id}/capture-recovery`、`/api/tasks/{id}/capture-exclusions`、`/api/tasks/{id}/failure-evidence` | 读取保留的采集故障代次和经授权的目标证据。[源审阅](capture-recovery.md) · [事务证据](failure-review.md) |
| `/api/tasks/{id}/recovery-plans`、`/api/tasks/{id}/gaps`、`/api/tasks/{id}/gap-verifications`、`/api/tasks/{id}/corrections`、`/api/tasks/{id}/validations` | 先检查证据和不可变计划引用，再提交对应操作和代次。[跳过](transaction-skip.md) · [缺口核验](gap-verification.md) · [手工补录](manual-correction.md) · [对账修复](managed-repair.md) |
| `/api/accounts`、`/api/audit` | ADMIN 账号目录与经授权的审计查询。[账号](account-management.md) · [审计](security-audit.md) |

停止示例：

```sh
curl --fail-with-body -X POST "$RIVOMESH_ORIGIN/api/tasks/orders/actions" \
  -H "Authorization: Bearer $RIVOMESH_TOKEN" \
  -H "X-Request-ID: orders-stop-001" -H 'Content-Type: application/json' \
  -d '{"action":"STOP","expectedRevision":"replace-with-current-revision"}'
```

从 `GET /api/tasks/orders` 获取版本。使用同一个请求 ID 和相同内容重试未确认的动作，并查询其回执。计划 ID、哈希、报告 ID、命令回执和管道或订阅故障代次都绑定于已审阅的源、目标及配置。[恢复手册](reconciliation-workflow.md)包含请求示例和完成判据。

400 表示输入无效，401 表示身份缺失或无效，403 表示权限或浏览器请求校验失败，404 表示任务不存在或不可访问。409 时按返回的冲突码重新核对版本或故障代次。503 表示共享权威或审计存储不可用。重试同一操作和相同请求内容时使用原请求 ID。[全局控制](global-control.md)

## 升级和切换

更换 JDK、驱动或部署配置前，记录包哈希、实测档案、活动配置版本和最近确认的断点。恢复或变更拓扑前停止相关操作，检查目标回执、日志保留和每处持久化存储。参见[首版基线](first-release.md)、[部署指南](console-and-deployment.md)和[切换手册](reconciliation-workflow.md)。新增或修改字段后，同步更新中英文档和对应配置或 API 样例。

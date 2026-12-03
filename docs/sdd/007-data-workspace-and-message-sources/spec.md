# RM-SDD-007 v0.1 · 数据工作台与消息源

沿用已有 V1 任务格式、连接修订和执行节点授权。按产品、版本、角色和运行档案登记能力。

| ID | 优先级和状态 | 标题 | 验收条件 |
|---|---|---|---|
| DW-01 | P0 / DONE | 连接目录 API | 提供版本化的连接详情和对象目录 API。单机及 Ratis 按已保存连接修订、用途和执行节点读取。校验授权、分页和跨节点响应边界。 |
| DW-02 | P0 / DONE | 原生对象详情与 PostgreSQL 风格投影 | 以 MySQL、PostgreSQL 为首批实测，输出字段类型、注释、默认值、主外键、索引、约束和视图定义。PG 投影保留原生身份及转换结论。按其他数据库产品登记和验收覆盖。 |
| DW-03 | P0 / DONE | 连接专有参数与凭据归属 | 新建、API 与 YAML 使用连接引用。验证存量改绑、轮换和原回执。登记分用途的 TLS、Oracle SID/服务名、Wallet、Pulsar listenerName 与其他参数实测范围。 |
| DW-04 | P0 / DONE | 连接与新建表单优化 | 对象浏览和建任务共用连接目录。产品选择带图标和搜索，字段状态、权限错误与预检可读。覆盖窄屏、键盘、深浅色及双语。 |
| DW-05 | P1 / DONE | SQL 查询与受控写入 | 先验证 PostgreSQL、MySQL 的只读执行、取消、结果限制、导出及审计。扩展已登记方言，并对 DML、DDL 分别验收审批和实际事务边界。 |
| DW-06 | P1 / DONE | 已有业务表结构策略 | 目标独立选择数据同步方式和业务 DDL 策略。实测保留已有表结构、缺表或不兼容时拒绝、管理回执及原位点恢复。 |
| DW-07 | P0 / DONE | Kafka 消息源、转发与落库 | 用原生 Kafka 验证按分区位点持久化、延迟确认、重投递和故障接管。Kafka 到 Kafka 保留键与载荷，Kafka 到 PostgreSQL 验证原始追加、去重和原位点。 |
| DW-08 | P1 / DONE | 多产品消息消费档案 | 分别验证 Pulsar、RabbitMQ 队列和 Stream、RocketMQ、Redis Streams、JetStream、ActiveMQ Classic 与 Artemis 的持久订阅、起点、确认、并行和重放范围。 |
| DW-09 | P1 / DONE | 元数据采集任务与数据目录 | 提供定时与手动采集、权限、快照差异、搜索及血缘。验证分页、连接失联和节点恢复。 |
| DW-10 | P2 / DONE | 数据资产交换 | 验收资产发布、订阅申请、审批、交付任务、回执和授权撤销。 |
| DW-11 | P2 / DONE | AI 表单与诊断辅助 | 对获准元数据生成可审核草稿与诊断，接入现有预检与权限。验证敏感数据排除、模型失败及用户确认。 |
| DW-12 | P1 / DONE | RocketMQ 源端 ACL 2.0 | 从保存的源连接读取 ACL 2.0 凭据，在 RocketMQ 5.5.0 验证错误凭据拒绝、日志先于位点确认及原存储接管。 |
| DW-13 | P1 / DONE | RocketMQ 到 Kafka 转发 | RocketMQ 源同时投递 PostgreSQL 与 Kafka，在目标离线、Broker 重启和 Worker 接管后保留原载荷和事件标识。 |
| DW-14 | P1 / DONE | RabbitMQ Stream 原生目标 | 验证 RocketMQ 到预建 RabbitMQ Stream 的原生发布确认、原存储恢复、稳定事件标识，以及拒绝写入同名替换 Stream。 |
| DW-15 | P1 / DONE | MySQL 到 RabbitMQ Stream | MySQL 8.4 到预建 Stream 可从当前位点开始同步。Broker 离线期间已写入日志的增量在原 Broker 和 Worker 重启后继续投递。 |
| DW-16 | P1 / DONE | PostgreSQL 到 RabbitMQ Stream | 验证 PostgreSQL 17/18 到预建 RabbitMQ Stream 的 pgoutput 增量、历史复制槽起点、目标离线后补发，以及原复制槽缺失时保留位点与回执。 |
| DW-17 | P1 / DONE | SQL Server 到 RabbitMQ Stream | 验证 SQL Server 2022/2025 到预建 RabbitMQ Stream 的仅增量同步、历史 LSN、目标离线后补发和 CDC 保留缺口保护。 |
| DW-18 | P1 / DONE | Oracle 到 RabbitMQ Stream | 验证 Oracle 归档变更仅增量投递到预建 RabbitMQ Stream，保留 SCN 和 XID，Broker 离线时继续采集并在重启后补发。 |
| DW-19 | P1 / DONE | RabbitMQ 原生 Stream TLS | 验证 TLS 专用 Stream 源端和目标端的证书及主机名校验、原位点恢复和积压补发。 |
| DW-20 | P1 / DONE | RabbitMQ 原生 Stream 三 Broker 切换 | 验证三个副本的原生 Stream 在原主节点离线时自动切换，源端和目标端重启后继续使用原位点与原回执。 |
| DW-21 | P1 / DONE | RabbitMQ Super Stream 分区与恢复 | 验证三分区 Super Stream 的独立源位点、同一事务路由到同一目标分区、原生回执、重启补发，以及拒绝分区缺失和同名替换。 |
| DW-22 | P1 / DONE | EMQX MQTT 5 目标与回执恢复 | 验证保存的 EMQX 目标连接、MQTT 5 QoS 1、TLS 主机名拒绝、无匹配订阅时保留位点、Broker 与 Worker 重启后补发。 |
| DW-23 | P1 / DONE | EMQX MQTT 5 持久会话源 | 验证保存的 EMQX 源连接、日志先于 PUBACK、稳定事件 ID 去重、单 Broker 原持久会话重启续传，以及会话丢失时拒绝静默重建。 |
| DW-24 | P1 / DONE | IBM MQ 原厂 JMS 协议验收 | 用 IBM 官方开发 Broker 和 JMS 客户端验证 MQI、错误凭据、持久提交、回滚重投、原数据卷重启和 TLS 对端身份。 |
| DW-25 | P1 / PARTIAL | 托管消息子服务协议验收 | 核对 ApsaraMQ、华为云 DMS、腾讯云 TDMQ 和 Apusic ADMQ 的各子服务认证、发布回执、消费位点和原存储恢复。 |
| DW-26 | P1 / PARTIAL | 商用消息源与目标接入 | 基于原厂客户端验收 TongLINK/Q、BES MQ、InforSuite MQ、IBM MQ 和 Primeton MQ 的独立收发连接、端到端同步与原位点恢复。 |
| DW-27 | P1 / DONE | IBM MQ 原生队列源端与目标端 | 验证保存的 IBM MQ 双向连接、原生持久收发、落日志后确认、原数据卷重启补发和同名队列替换保护。 |
元数据采集和数据交换的验收记录用于说明当时的行为。两项功能的退役和实时目录的交付范围见 [RM-SDD-008](../008-connection-first-console/spec.md)。

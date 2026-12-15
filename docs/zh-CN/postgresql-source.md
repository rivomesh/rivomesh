# PostgreSQL 源端

[English](../en/postgresql-source.md)

PostgreSQL 17.12 和 18.7 的源端档案已通过实库验收。两个版本均验证同步逻辑槽切主及所需 WAL 缺失保护，17.12 覆盖当前 18 种已实现目标。 [验收记录](../sdd/001-control-recovery-compatibility/acceptance.md)

以一个 PostgreSQL 可写主库为源，通过原生 `pgoutput` 读取已提交事务。一个任务配置一个 PostgreSQL 数据库，`databases` 选择其中的 schema。目标映射通过 `targets[].mappings` 显式声明。

## 配置与运行

1. 在源实例启用 `wal_level=logical`，为任务的持久槽和导出快照的临时槽预留容量。源账号需要 `LOGIN`、`REPLICATION` 和已发布表的 `SELECT` 权限。
2. 创建明确列出同步表的发布，包含 INSERT、UPDATE、DELETE 和 TRUNCATE。对这些表设置 `REPLICA IDENTITY FULL`，以获取包括无主键行在内的完整前镜像。保持发布的表、列和行范围稳定，结构变更先暂停并审阅。
3. 按[示例配置](../../config/postgresql-source-v1.yml)设置源库、发布和目标。使用 PostgreSQL 目标时，连接角色需要读取 `pg_control_system()` 以核对物理连接身份。源库与目标库采用独立数据库。
4. 使用发布包执行 `check <配置文件>` 验证连接和发布范围，再以 `run <配置文件>` 启动。在管理界面可导入 任务配置，也可从新建任务选择 **源类型 → PostgreSQL**，填写一个数据库、源 Schema、发布名和逻辑槽前缀。向导提供 PostgreSQL、MySQL、Gauss JDBC 系列、金仓、达梦、ClickHouse、Doris、Hive 及消息目标选项。保存后在选定 Agent 上执行 **检查**，通过后再 **启动**。

数据库会在创建逻辑复制槽时提供一致位置。Rivomesh 导入导出的 MVCC 快照读取表数据，按原 LSN 捕获快照期间及之后的事务。提交已写入 Rivomesh 日志后才确认源槽。每个任务使用与日志世代绑定的槽名。[PostgreSQL 复制协议](https://www.postgresql.org/docs/17/protocol-replication.html) · [pgJDBC 复制 API](https://jdbc.postgresql.org/documentation/server-prepare/)

PostgreSQL 源使用 pgJDBC 42.7.14，并关闭驱动自动推进确认位置。普通保活和发布范围外的 WAL 不改变持久断点。发布表长时间无事务时，监控复制槽占用的 WAL 空间。[pgJDBC 下载](https://jdbc.postgresql.org/download/) · [复制流配置](https://github.com/pgjdbc/pgjdbc/blob/REL42.7.14/pgjdbc/src/main/java/org/postgresql/replication/fluent/ChainedCommonStreamBuilder.java)

## 支持边界与故障处理

- 初始类型包括有符号整数、布尔、有明确精度的小数、文本、JSON/JSONB 和 BYTEA。表可有主键，也可使用完整行身份的无主键表。
- PostgreSQL `BYTEA` 映射为 PostgreSQL `BYTEA` 和 MySQL `LONGBLOB`。逻辑连接使用 hex，兼容源库默认 `escape`。原生夹具可加 `--source-image postgres:17.12 --bytea-values`，对 escape 档案另加 `--bytea-escape-output`，核对全量、CDC 和重启时的 SQL `NULL`、空字节串、原始字节和无主键重复数，同时校验未修改的外置 TOAST 字段及 16–32 KiB 内容。[PostgreSQL 二进制类型](https://www.postgresql.org/docs/17/datatype-binary.html)
- PostgreSQL UUID 以小写标准格式写入目标 `VARCHAR(36)`。PostgreSQL 17.12 到 PostgreSQL 17.12 档案已验证 NULL 和 UUID 主键变更。夹具追加 `--uuid` 可复现。[PostgreSQL UUID 格式](https://www.postgresql.org/docs/17/datatype-uuid.html)
- PostgreSQL `DATE` 在 PostgreSQL 和 MySQL 目标上均映射为 `DATE`。支持 1000-01-01 至 9999-12-31，保留 SQL `NULL`。快照和 pgoutput 共用 ISO 格式，日期不因 Worker 时区或公历切换而改变。[PostgreSQL 日期时间](https://www.postgresql.org/docs/17/datatype-datetime.html) · [MySQL DATE 取值范围](https://dev.mysql.com/doc/refman/8.4/en/datetime.html)
- PostgreSQL 的 `TIME WITHOUT TIME ZONE` 在 PostgreSQL 和 MySQL 目标均使用 `TIME(6)`，区分 `00:00:00` 和一天结束时的 `24:00:00`，并保留微秒及 SQL `NULL`。`TIMETZ` 仍不支持。[PostgreSQL 日期时间类型](https://www.postgresql.org/docs/17/datatype-datetime.html) · [MySQL TIME 精度](https://dev.mysql.com/doc/refman/8.4/en/date-and-time-type-syntax.html)
- PostgreSQL 的两种时间戳均保留微秒精度。无时区的时间戳保留本地钟面值，包括夏令时跳过的时间。有时区的时间戳转换为对应 UTC 钟面值。PostgreSQL 目标使用 `TIMESTAMP(6) WITHOUT TIME ZONE`，MySQL 目标使用 `DATETIME(6)`。下游需要还原为绝对时间时，应按 UTC 读取相应列。两种目标共用范围 `1000-01-01 00:00:00` 至 `9999-12-31 23:59:59.499999`。[PostgreSQL 时间戳语义](https://www.postgresql.org/docs/17/datatype-datetime.html) · [MySQL DATETIME 取值范围](https://dev.mysql.com/doc/refman/8.4/en/datetime.html)
- PostgreSQL 18 的存储型生成列可发布到目标普通列。对发布设置 `ALTER PUBLICATION rivomesh_capture SET (publish_generated_columns=stored)`，表保留 `REPLICA IDENTITY FULL`。PostgreSQL 17 生成列、PostgreSQL 18 虚拟生成列、行或列过滤、分区路由和自动 DDL 迁移需要独立档案。遇到不支持的类型或关系结构，预检或采集会给出明确错误。
- 原实例、时间线、槽和日志完好时，重启复用持续的 LSN 和已有快照。目标 SQL 错误可在修复目标原因后恢复该订阅。
- 显示 `POSTGRESQL_REQUIRED_WAL_UNAVAILABLE` 时，记录最后采集 LSN 并保留旧日志。评估原槽和所需 WAL 是否可恢复，必要时用新任务和经审阅的目标范围重建基线。
- PostgreSQL 与 MySQL 目标支持下文的同一切点对账。其他目标需要单独验收源与目标组合。历史 DDL 执行由 LG-08 跟踪。

任务中的 **检查连接与对象** 和映射预览显示所选表的发布范围。对于显式指定的历史复制槽，预检核对槽的库、插件、选项、源时间线、活动状态、WAL 保留及已确认 LSN。运行时自动生成的槽在任务具备日志代次后确定。PostgreSQL 17.12 实测覆盖缺槽、被占用、时间线变化和实际 WAL 丢失。预检读取目录，不创建复制槽或推进位点。 [真库夹具](../../tests/postgresql-permission-review-native.py) · [PostgreSQL 复制槽目录](https://www.postgresql.org/docs/17/view-pg-replication-slots.html)

### 其他目标及二级索引

PostgreSQL 17.12 同时写入 PostgreSQL、ClickHouse 25.8.33.6 和 Redis Streams 7.4.2 已通过实库验收。全量和增量保留 JSON 大整数、原字节及定点数精度。主键变更、无主键重复行只删除一次、强杀后原 WAL 槽和快照续传均通过。Redis 保留原事件、消息位点及有类型的 PostgreSQL 源坐标。使用夹具的 `--redis-clickhouse` 参数复现。其他消息产品的运行条件分别验收。

`--doris` 实库夹具验证 PostgreSQL 17.12 同时写入单节点 Doris 4.1.3 和 PostgreSQL。Doris 保留 DECIMAL 与 JSON 数值精度，字节以 Base64 存储。实测主键变更、只删除一条重复行，并在强制重启后核对目标回执、原 WAL 槽和 PostgreSQL 快照。 [Doris 目标配置](../../config/doris-v1.yml)

`--kafka` 实库夹具验证 PostgreSQL 17.12 同时写入 Kafka 4.1.2 和 PostgreSQL。消息保留 JSON 大整数、精确 DECIMAL、BYTEA 和无主键重复行的独立身份。跨两个命名空间的同一事务保留原 LSN 和事务标识。Worker 强制重启后沿用原 WAL 槽、快照和 Kafka 消息位置。Kafka 停机期间 SQL 订阅继续同步，Broker 恢复后 Kafka 从保留的日志追平。 [实库验收](../verification/README.md#postgresql-to-native-kafka)

`--jetstream` 实库夹具验证 PostgreSQL 17.12 同时同步到三节点 NATS 2.11.8 文件流和 PostgreSQL。实测精确值、无主键重复行身份，以及 Worker 强制重启后的原 WAL 槽、快照和流序号。强杀流主节点后重新选主。仅剩一个节点时，JetStream 停在最后确认的事务，SQL 订阅继续。恢复一个原节点及其原卷后，JetStream 补齐待投递事务。 [实库验收](../verification/README.md#postgresql-to-native-jetstream)

PostgreSQL 17.12 也已通过同一任务投递 SQL 目标和 RabbitMQ 4.1.4 三副本 Quorum 队列的验收。失去多数派后 RabbitMQ 保留原回执，SQL 目标继续同步。Worker 重启保留原逻辑槽和两侧快照，原副本恢复后确认积压的 WAL 事务。消费者在手动确认前核对 AMQP 原始字节。[实库验收](../verification/README.md#postgresql-to-native-rabbitmq)

ActiveMQ Classic 5.19.12 和 Pulsar 4.0.14 分别通过 PostgreSQL 17.12 同时投递单节点持久化 Broker 和 PostgreSQL 的实测。Worker 重启保留原逻辑槽、快照、双 schema 事务 LSN 和无主键重复行的独立身份。Broker 停机期间 SQL 订阅继续，使用原存储重启后消息订阅补发积压，原 JMS ID 或 ledger/entry ID 与消息字节摘要保持一致。[ActiveMQ Classic 实库验收](../verification/README.md#postgresql-and-oracle-to-native-activemq-classic) · [Pulsar 实库验收](../verification/README.md#postgresql-to-native-pulsar)

PostgreSQL 17.12 也分别通过 Artemis 2.57.0 Core 和 RocketMQ 5.5.0 与 PostgreSQL 并行订阅的实测。Broker 停机时 SQL 继续同步。原存储恢复后补发积压，并核对原 Core 消息 ID 或 RocketMQ 队列和 CommitLog 偏移、消息字节及源 LSN。[实库验收](../verification/README.md#postgresql-to-native-artemis-and-rocketmq)

`--doris-hive` 夹具增加 Hive 4.0.1 ACID ORC 目标，使用本地 Derby Metastore 并关闭查询结果缓存。Hive 保留 DECIMAL、JSON 数值和 Base64 字节，正确处理主键变更及无主键单条删除。按原 WAL 槽重启后，与 PostgreSQL、Doris 一起确认停机期间的写入。启动前需评审 Hive 的索引省略策略，并配置正确的事务管理器。 [Hive 档案](hive.md)

`--kingbase` 夹具验证金仓 V009R001C001B0025 的 PG 模式、UTF8 和单可写实例。实库核对 DECIMAL、JSON 大整数、bytea 及无主键重复行，验证跨 Schema 的主键更新，并在强制重启后沿用原 WAL 槽和两端快照。 [金仓目标档案](kingbase.md)

`--dm` 夹具覆盖 PostgreSQL 17.12 到达梦 8.1.4.80 原生模式 0、UTF8 和 `BLANK_PAD_MODE=1`。评审 JSON 转 CLOB 的计划后，显式启用 `dm.acknowledgeTextConversions`。实库验证精确 DECIMAL、JSON 大整数、bytea 写入 BLOB 及无主键重复行，重启后沿用原 WAL 槽。 [达梦目标档案](dm.md)

`--oceanbase` 夹具验证 PostgreSQL 17.12 到 OceanBase CE 4.3.5.6 MySQL 模式租户与 PostgreSQL 的双目标同步。实库核对精确 DECIMAL、JSON 大整数、BYTEA、主键变更和无主键重复行单次删除。强制重启后两个目标保留原快照，从原 WAL 槽追平。 [OceanBase 目标档案](oceanbase.md) · [验收记录](../verification/README.md#postgresql-to-native-oceanbase)

`--gbase8c` 实库夹具将 PostgreSQL 17.12 的两个 schema 同步到 GBase 8c V6 S1.3.0B19 PG/UTF8 模式和 PostgreSQL。实测 JSON 大整数、精确 DECIMAL、BYTEA、无主键重复行，以及强制重启后的原 WAL 槽和原快照续传。 [GBase 8c 目标档案](gbase8c.md) · [验收记录](../verification/README.md#postgresql-to-native-gbase-8c)

创建任务时可启用 `source.postgresql.captureSecondaryIndexes: true`，将 PostgreSQL 二级索引纳入冻结结构，并在导出的快照下复核目录。该选项属于任务身份。已有任务若需开启，要先按计划建立新的基线。

`--gauss-indexes` 实库夹具核对 openGauss 7.0.0-RC3 的普通索引、业务 UNIQUE 降为普通索引以及主键保留。部分索引、表达式、非默认排序规则或操作符类、INCLUDE、非 B-tree 和非默认排序需单独审核。复杂定义作为源元数据保存。历史 DDL 执行和商业分布式 GaussDB 由 LG-08、LG-01 继续验收。 [PostgreSQL 索引目录](https://www.postgresql.org/docs/17/catalog-pg-index.html) · [Gauss 索引策略](gaussdb-index-policy.md)

### 精确小数

源列需要声明有限精度。PostgreSQL 先按源列精度和舍入规则写入数据。Rivomesh 为目标选择能够精确容纳源列有限值范围的 `DECIMAL`。

| 源声明 | PostgreSQL 和 MySQL 目标存储 | 示例 |
| --- | --- | --- |
| `NUMERIC(p,s)` 且 `0 <= s <= p` | `DECIMAL(p,s)` | `NUMERIC(65,30)` 保留全部 65 位 |
| `NUMERIC(p,s)` 且 `s < 0` | `DECIMAL(p + abs(s),0)` | `NUMERIC(4,-2)` 映射为 `DECIMAL(6,0)`，同步源端舍入后的整数 |
| `NUMERIC(p,s)` 且 `s > p` | `DECIMAL(s,s)` | `NUMERIC(2,4)` 映射为 `DECIMAL(4,4)`，保留源端的纯小数 |

共有档案允许目标总精度最多 65 位、小数位最多 30 位。映射保留源存储值、SQL `NULL` 和行身份。源端写入沿用 PostgreSQL 自身的舍入和范围规则，目标声明的取值范围可能更宽。源适配器保留原类型修饰符用于结构检查。[PostgreSQL 数值类型](https://www.postgresql.org/docs/17/datatype-numeric.html) · [MySQL 定点类型](https://dev.mysql.com/doc/refman/8.4/en/fixed-point-types.html)

未声明精度的 `NUMERIC` 在预检中报告 `POSTGRESQL_NUMERIC_PRECISION_REQUIRED`，映射后超出精度或小数位上限会报告 `POSTGRESQL_NUMERIC_PROFILE_UNSUPPORTED`。`NaN` 等非有限值会触发 `POSTGRESQL_NUMERIC_NONFINITE`。采集保留此前的 LSN，整笔事务不写入目标。保留复制槽和日志，再通过采集恢复审阅确认保留的断点和受影响的目标订阅。后续修改源数据无法移除已有的 WAL 事务。

给下方夹具命令追加 `--source-image postgres:17.12 --numeric-values`，可验证 PostgreSQL 和 MySQL 两目标快照、主键变更、无主键重复行的更新和删除、原 LSN 重启，以及对含 `NaN` 事务的拒绝。

### 同库原生类型映射

在新建的 PostgreSQL 到 PostgreSQL 任务中，可在目标的 YAML 配置下设置 `nativeTypeProfile: postgresql-scalar-v2`。它保留 `smallint`、`integer`、有长度限制及无长度限制的 `varchar`，并核对标准 `numeric(p,s)` 的精度和小数位。负小数位和小数位大于精度的 `numeric` 沿用上表的通用转换。

新档案拥有独立的配置指纹，用于新任务或重新建立基线。已有任务继续使用原来的映射。旧选项 `preserveNativeTypes: true` 保留整数类型，与新档案互斥。当前通过 YAML 配置。[实库验收](../sdd/014-sync-performance/acceptance.md#postgresql-原生类型映射)

### 浮点类型

PostgreSQL `REAL` 和 `DOUBLE PRECISION` 分别映射成 PostgreSQL 目标的同名类型，以及 MySQL 目标的 `FLOAT`、`DOUBLE`。快照和 pgoutput 会话固定使用精确的浮点文本输出。实库对比验证相邻浮点值、次正规数、SQL NULL、无主键重复及重启续传。正零和负零统一写为零，使用同一行身份。[PostgreSQL 浮点类型](https://www.postgresql.org/docs/17/datatype-numeric.html#DATATYPE-FLOAT) · [MySQL 浮点类型](https://dev.mysql.com/doc/refman/8.4/en/floating-point-types.html)

非有限值（NaN、正负无穷）触发 `POSTGRESQL_FLOAT_NONFINITE`。增量场景保持原 LSN、两个目标的 ACK 和业务行，整笔事务暂停。复验时在原生命令追加 `--source-image postgres:17.12 --floating-values`。[验收](../verification/README.md#postgresql-real-and-double-precision-to-two-sql-targets)

### 实库验收命令

实库验证运行 `python3 tests/postgres-source-run.py --artifact <发布包> --output target/pg-source-proof`。夹具在独立容器中模拟 PostgreSQL 槽丢失。

追加 `--source-image postgres:17.12 --date-values` 可运行日期实库场景，验证 PostgreSQL 和 MySQL 两个目标、DATE 主键变更、无主键重复行的精确匹配、复用原槽与快照的重启，以及拒绝包含无穷日期的整个事务。公元前日期和超出范围的日期也会报告 `POSTGRESQL_DATE_OUT_OF_RANGE`。重试前核对源值和保留的 LSN。

追加 `--source-image postgres:17.12 --timestamp-values` 可复测两类时间戳到两个 SQL 目标。覆盖夏令时边界、主键变更、无主键重复行、原 LSN 重启，以及遇到 `POSTGRESQL_TIMESTAMP_OUT_OF_RANGE` 时整笔事务的拒绝。

追加 `--source-image postgres:17.12 --clock-values` 可复测两个 SQL 目标的钟点值、两个午夜边界、主键和无主键行、原 LSN 重启，以及 `TIMETZ` 的预检拒绝。

构建与验收夹具统一使用 Temurin 21。 [验收记录](../verification/README.md#single-temurin-21-release-baseline)

PostgreSQL 18.7 到 PostgreSQL 17.12 在 Temurin 21 下通过八项实库检查，覆盖有主键和无主键更新后的存储型生成列、目标普通列，以及发布遗漏生成列的拒绝行为。复现时追加 `--source-image postgres:18 --generated`。[生成列发布](https://www.postgresql.org/docs/18/logical-replication-gencols.html)

PostgreSQL 18.7 还验证了主库强杀后，经原写入口切换到备库，从原同步逻辑槽自动续传并保留含生成列的快照。删除原逻辑槽会在最后持久 LSN 停止。复现参数为 `--source-image postgres:18 --generated --failover`。[实库验收](../verification/README.md#postgresql-18-generated-columns-and-slot-promotion)

PostgreSQL 17.12 和 18.7 已验证原逻辑槽仍可见、所需 WAL 已回收的情况。槽状态为 `lost / wal_removed` 时，采集给出 WAL 缺失诊断，保留最后持久 LSN、目标回执及快照。隔离夹具使用 `--failover --lose-wal`。[实库验收](../verification/README.md#postgresql-source-milestone-and-native-wal-loss-boundaries)

## 在同一 WAL 切点对账 PostgreSQL 和 MySQL

设置 `source.postgresql.commonCutValidation: true`，再使用新配置重启 Worker。除原有复制和读权限外，源账号还需对发布表取得 `SHARE` 锁的权限。PostgreSQL 17 和 18 可仅对显式发布的表授予 `MAINTAIN`。该账号也需要执行 `pg_logical_emit_message(boolean,text,text,boolean)`。 [PostgreSQL 表锁](https://www.postgresql.org/docs/17/sql-lock.html) · [WAL 逻辑消息](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-REPLICATION)

进入任务详情，选择 **校验** 和 PostgreSQL、MySQL 两个订阅。Rivomesh 短时阻止发布表写入，建立同一份可重复读视图，并写入当前复制槽对应的 WAL 标记。两目标追到该 LSN 后，系统持久暂停投递，再释放源写入限制。报告基于已固定的源视图和目标切点生成。查看结果后点击 **恢复**，沿用原逻辑槽投递之后的事务。

缺少表锁权限时报告 `POSTGRESQL_COMMON_CUT_PRIVILEGE_REQUIRED`。授权后先核对任务期望状态和日志运行状态，再按需启动。未能在时限内建立表锁、快照或追平目标时，查看回执后提交新的校验请求。WAL 标记只携带校验用途，数据范围由当前发布定义决定。

使用[实库夹具](../../tests/postgres-source-run.py)和 `--source-image postgres:17.12 --common-cut` 复现 PostgreSQL 和 MySQL 双目标对账。

## 验证 TLS 连接

分别设置 PostgreSQL 源端和目标端的 JDBC URL。服务器启用支持通道绑定的 SCRAM 时，可在两个 URL 中设置 `sslmode=verify-full&sslrootcert=/run/rivomesh/trust/ca.pem&channelBinding=require`。把公开 CA 证书以只读方式挂载到执行 Agent。URL 使用的 DNS 名称必须与服务端证书匹配，使用数据库高可用服务时也要覆盖稳定写入口的名称。变更证书或挂载后，在执行 Agent 上重新执行 **检查**。[pgJDBC TLS](https://jdbc.postgresql.org/documentation/ssl/) · [pgJDBC 连接参数](https://jdbc.postgresql.org/documentation/use/)

验证 PostgreSQL 17.12 直连源和目标的 TLS 档案时，给实库夹具追加 `--source-image postgres:17.12 --tls`。夹具使用临时 CA 和服务端证书，查询真实 TLS 会话，并验证源域名或目标 CA 不匹配时预检会拒绝连接。[PostgreSQL TLS 统计](https://www.postgresql.org/docs/17/monitoring-stats.html#MONITORING-PG-STAT-SSL-VIEW)

使用已保存连接时，在 JDBC 地址中配置 TLS 参数，为所有启用的用途填写同一套账号和凭据。执行目录查询或权限预检的控制节点和连接 PostgreSQL 的 Worker 都需挂载同一路径的公开 CA。轮换密码后保存新的连接修订，暂停受影响的任务，将任务改绑到新修订后重新启动，从保留的位点继续同步。PostgreSQL 17.12 实库夹具可追加 `--verify-tls` 验证证书与主机名校验、连接凭据轮换对两个用途同时生效，以及 Worker 重启后原逻辑复制槽的 LSN 继续推进。[已保存连接实库夹具](../../tests/ratis-connection-binding-native.py)

## 同步槽与备库提升

创建新任务时在 `source.postgresql.url` 配置稳定的 PostgreSQL 写入口，在 `source.postgresql.failoverSlot` 设置 `true`。主库的 `synchronized_standby_slots` 列出用于物理备库的槽。备库设置对应的 `primary_slot_name`、`hot_standby_feedback=on`、`sync_replication_slots=on`，并在 `primary_conninfo` 配置有效的数据库名。写入口切换前，确认备库上的逻辑槽持久化、已同步且具备所需 WAL。[PostgreSQL 复制槽同步](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html#LOGICALDECODING-REPLICATION-SLOTS-SYNCHRONIZATION) · [切换检查](https://www.postgresql.org/docs/17/logical-replication-failover.html)

数据库高可用服务隔离旧主、提升备库并更新写入口，Rivomesh 通过原入口重新连接。新主需要有相同的 system ID、覆盖原持久 LSN 和快照坐标的时间线历史，以及原 failover 槽。该槽须保有所需 WAL，确认位置不能领先 Rivomesh 日志。检查失败时保留旧 WAL 和日志。下一次切换前准备下一台物理备库。

PostgreSQL 17.12 在 Temurin 21 下实测强杀原主、原生备库提升、复用快照继续投递，以及误指回旧主时保留新时间线断点并拒绝续传。夹具用 `IDENTIFY_SYSTEM` 核对当前活动时间线。测试参数为 `--source-image postgres:17.12 --failover`，追加 `--reject-old-primary` 可复现旧主路由拒绝。负载均衡产品、级联拓扑和其他版本组合单独验收。[流复制协议](https://www.postgresql.org/docs/17/protocol-replication.html)

## 清表后保留原采集断点

发布必须包含 `TRUNCATE`，采集才能在 WAL 中看到清表事件。显式配置发布操作时，使用 `publish='insert,update,delete,truncate'`。遗漏时，**检查** 返回 `POSTGRESQL_PUBLICATION_TRUNCATE_REQUIRED`。先暂停任务，再调整发布。原发布曾省略 TRUNCATE 时，先核对现有目标数据，再从保留的切点恢复。 [PostgreSQL 发布配置](https://www.postgresql.org/docs/17/sql-createpublication.html)

发布范围内的事务包含清表时，Rivomesh 记录 `POSTGRESQL_TRUNCATE_REQUIRES_PLAN` 并保留原 LSN。整笔事务保留在源端日志，包括清表前后执行的插入或更新。在 **审阅采集恢复** 中保留原 WAL。符合条件的清表可以走审批重放流程，其他场景需要另行审阅恢复方案。表结构未发生变化时，结构对比可能没有差异。重启后仍可查看两目标的原回执和快照。

被阻断事务中收到完整的 pgoutput Truncate 消息时，采集恢复页显示 **PostgreSQL 原始 TRUNCATE 消息**。API 的 `blockedTruncateEvent` 保留事务最终 LSN、按消息顺序排列的关系 OID、日志中已记录的表名，以及 `CASCADE` 和 `RESTART IDENTITY` 标志。证据绑定故障代次与前一个持久化断点，范围为该发布消息中的关系。同一事务还可能包含其他语句。证据缺失或校验失败时，页面显示对应诊断，仍可核对原故障和持久化断点。 [PostgreSQL 消息格式](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html#PROTOCOL-LOGICALREP-MESSAGE-FORMATS-TRUNCATE)

**当前发布目录**列表核对实时目录中的对象身份，对应 API 的 `blockedTruncateCatalog` 字段。列表会指出原 OID 是否已改名、同名表是否已替换，以及关系是否已移出发布。原消息只有 OID 时，页面标明表名来自当前目录。当前目录无法读取时，可继续查看保留的原消息及诊断码。

使用[实库夹具](../../tests/postgres-source-run.py)和 `--source-image postgres:17.12 --truncate-review`，可复验发布检查、发布外清表、已提交的多表清表，以及 PostgreSQL 和 MySQL 的原断点保留。夹具还会重启 Worker、在隔离日志库里损坏证据摘要，再恢复停机保存的 LOCAL 日志备份，逐次核对原断点与目标回执。 [验收记录](../verification/README.md#postgresql-original-truncate-evidence-and-local-journal-restore)

## 审阅导致采集暂停的结构变化

当 pgoutput 为行事务报告已变化的关系时，同步停在前一持久 LSN，提示 `POSTGRESQL_RELATION_CHANGED_REQUIRES_PLAN`。打开采集故障审阅，可对照当前发布与日志结构，查看表、原结构和当前结构摘要、变化的列名。如将 `TIMESTAMP` 改为 `TIMESTAMP(6)`，审阅会列出原生类型声明变化的列，也会提示已有列的相对顺序变化。当前发布可能包含故障发生后的 DDL。pgoutput 传输关系元数据和行变更，DDL 语句不在流中。当前发布超出支持范围时，审阅显示原生发现诊断并保留前一 LSN。审阅期间不执行 DDL，也不更新断点。 [PostgreSQL 逻辑复制限制](https://www.postgresql.org/docs/17/logical-replication-restrictions.html) · [Relation 消息](https://www.postgresql.org/docs/17/protocol-logical-replication.html)

如果触发暂停的事务为已知表发送了完整 Relation 消息，评审还会显示 **PostgreSQL 原始发布结构**。`blockedRelationEvent` 记录 BEGIN 消息中的事务最终 LSN、表 OID、复制标识、发布列的顺序和每列的类型 OID 与修饰符，以及日志库冻结结构的摘要。日志库将原始描述绑定到故障代次和持久断点摘要。后续 DDL 或当前目录不可读时仍可查看原始消息。缺少完整观测时，API 返回 `POSTGRESQL_RELATION_EVIDENCE_UNRECORDED`。pgoutput 消息提供当时发布列结构。还原历史 SQL、约束及索引须有额外源证据。先保留原逻辑槽和 WAL，并按采集断点评审替代基线。 [PostgreSQL 消息格式](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html)

**PostgreSQL 原始发布结构**区块显示与当前发布目录的核对结果（API 字段 `blockedRelationCatalog`）。`MATCH` 表示表 OID、带 schema 的表名、复制标识，以及发布列的名称、顺序、类型 OID 和修饰符一致。`COLUMN_LAYOUT_CHANGED` 表示同一张表的列结构发生变化。`REPLICA_IDENTITY_CHANGED` 表示原始复制标识与表当前的 `FULL` 设置不同。`RELATION_RENAMED` 表示原 OID 对应的表已改名或移动到其他 schema。`RELATION_REPLACED` 表示同名表已有不同的 OID，API 在 `currentRelationOid` 返回新值。`RELATION_NOT_PUBLISHED` 表示当前任务发布里找不到原 OID 或同名表。`UNAVAILABLE` 会附上诊断码，仍可查看原始 Relation。历史索引、默认值及执行审批需另行核验。

执行 `python3 tests/postgres-source-run.py --ddl-review --source-image postgres:17.12 --artifact <release jar> --output target/pg-ddl-review` 可复现。

### 审批并重放已保留的 TRUNCATE

管理界面和命令行均支持审批一条保留的原生 pgoutput Truncate 消息，可覆盖一张或多张已发布的有主键表。源使用 PostgreSQL 17 或 18。所有 PostgreSQL 订阅和外部日志库使用同一目标 JDBC URL 与账号。计划将每个关系 OID 绑定到原结构、原快照和相关目标断点。原事务可以在清表前后包含普通增量写入。每个订阅针对审批过的表执行一条显式 `TRUNCATE ... CONTINUE IDENTITY RESTRICT`。源端 `CASCADE` 的范围来自保留的 WAL 消息。外键两端都列在同一个订阅的审批清单时，目标可在同一条语句中清理关联表。

若要保留目标 PostgreSQL 外键，从创建任务起给对应目标配置 `postgresExistingForeignKeys: true`。原始快照完成后，可在维护窗口添加已审阅的外键。写入器只接受该订阅拥有的表之间的 `NO ACTION` 或 `RESTRICT` 外键。外部引用或已审阅外键的物理身份变化会阻断原审批。源端 `RESTART IDENTITY` 后生成的值按普通列同步。目标附属序列、无主键表、触发器或同一个 WAL 事务内有多条 Truncate 消息的场景需要另行恢复计划。

管理员打开 **审阅采集恢复**，选择 **审阅 PostgreSQL TRUNCATE 计划**。逐表核对源表、WAL 位点和相应目标列表，勾选确认后选择 **批准重放事务**。等候任务操作显示审批成功，再选择 **恢复**。

独立运行的任务可使用命令行。

```sh
java -jar rivomesh.jar plan-postgres-truncate pipeline.yml FAILURE_GENERATION
java -jar rivomesh.jar approve-postgres-truncate pipeline.yml FAILURE_GENERATION APPROVAL_SHA256 REQUEST_UUID
java -jar rivomesh.jar resume-pipeline pipeline.yml RESUME_GENERATION
```

等待完整 DDL 故障记录以及前序投递清空。计划绑定原生表 OID、WAL 边界、原快照和各映射目标的当前原生切点。确认范围后使用返回的 SHA-256 审批。批准回执提交后任务保持暂停。使用返回的恢复代次续传原 WAL。相同请求 UUID 和计划摘要会返回原审批回执。

每个目标在同一数据库事务内执行清表、前后的原始写入以及检查点更新。目标 SQL 出错会回滚该目标的整笔事务。修正原因后可重试失败订阅。日志和原逻辑槽保留完整事务，原快照 ID 保持一致。各 PostgreSQL 订阅独立提交。

实库夹具覆盖 PostgreSQL 17.12 和 18.7、单订阅和双订阅、清表后的 SQL 报错，以及 Worker 重启续传。[实库验收](../verification/README.md#postgresql-approved-native-truncate)

# ClickHouse 版本化物化

English: [ClickHouse](../en/clickhouse.md).

RivoMesh 已接入 ClickHouse HTTP/HTTPS 目标，可与事务数据库、消息目标同时配置。首批验收服务端为 ClickHouse 25.8.33.6，使用 Atomic database、MergeTree 回执及 ReplacingMergeTree 数据。业务名称对应带 `FINAL` 和删除标记过滤的查询视图。该配置服务于分析查询；写业务接管另需数据库及应用兼容性评估。

## 配置与启动

使用[完整示例](../../config/clickhouse-v1.yml)：`product: CLICKHOUSE`，直连 `http://host:8123` 或 `https://host:8443`，独立用户名/密码、专用元数据 database 和逐库显式映射。凭据不放在 URL 中；地址不接受用户信息、查询参数及非根路径。可用 多目标向导或 YAML 导入，预览会遮盖凭据。

```bash
export RIVOMESH_NODE_ID=worker-1
export MYSQL_PASSWORD='源密码'
export CLICKHOUSE_PASSWORD='目标密码'
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar check config/clickhouse-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar run config/clickhouse-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar status config/clickhouse-v1.yml
```

`check` 读取源/目标能力，检查 UInt128、查询规范化及所需 MergeTree 配置，不创建目标 database/table。`run` 需要创建 database/table/view、INSERT 和 SELECT 权限，以及相关系统目录读取权限。已有非 Atomic database、外部归属业务对象会被拒绝；已初始化对象丢失时，不会沿旧断点悄悄重建空表。

一套部署可配置多个目标实例和多库独立映射。默认 Atomic 档案使用固定服务入口。Keeper 档案使用一个复制分片和稳定 HTTP 入口。Distributed 表、Shared 引擎与 ClickHouse Cloud 仍需独立验收。

### 新建仅增量视图

MySQL 源和单实例 ClickHouse Atomic 目标可在任务向导选择 **仅增量**，或设置 `syncMode: INCREMENTAL_ONLY` 和 `clickhouse.autoCreate: true`。目标映射应使用新表名。Worker 仍读取源快照以确定切点和无主键行标识。新视图从持久化的源切点开始，初始为空。切点后插入或更新的行会出现，删除后相应行不可见。同任务中的全量目标仍执行各自的初始复制。Worker 重启使用原切点和 ClickHouse 回执。Keeper 仅增量仍待独立验收。 [实库夹具](../../tests/local-journal-migration.py)

### 从只读备份表建立已有数据基线

单实例 ClickHouse 25.8.33.6 可从本机 File 备份挂载的 `ENGINE=Backup` 表核对已有数据。DBA 保留原备份文件和 `system.backup_log`，为任务账号配置只读备份表和备份目录的读取权限。在向导选择 **仅增量**，勾选 **使用已准备的只读备份表**，填写备份数据库和表名。在表级路由中仅选择一张源表，并填写新的 Atomic 视图名称。YAML 可使用以下配置。

```yaml
syncMode: INCREMENTAL_ONLY
explicitTablesOnly: true
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: analytics
    targetTable: orders_live
clickhouse:
  autoCreate: true
  secondaryIndexes: NONE
  backupBaseline:
    database: sales_seed
    table: orders
```

此档案支持一个非空有符号 Int64 主键及 Int64/String 字段，最多 8 列、4096 行和 1 MiB 校验数据。Worker 核对原源快照的每行和原生备份身份，再登记视图。应用读取新视图。备份行保持只读，变化和删除写入 Rivomesh 的托管表。保留原文件和身份以便重启续传。已有普通可写表的直接接管使用单独迁移方案。 [实库夹具](../../tests/clickhouse-existing-baseline-native.py)

### 使用已有可写表制备基线

ClickHouse 25.8.33.6 支持让独立操作员捕获 Atomic 数据库中的一张普通
MergeTree 表，再把该表挂载为只读种子。沿用上文的 `backupBaseline`，
指定一个未使用的种子库和一个新的查询视图。Worker 与原始 MySQL 快照逐行
校验通过后，将查询切换到新视图。旧 ClickHouse 表保留原位并继续提供原有服务，
备份之后写入旧表的数据只保留在旧表。新视图从已确认的 MySQL 切点继续同步。
[ClickHouse Backup 数据库](https://clickhouse.com/docs/reference/engines/database-engines/backup)

通过本机密钥管理设置 `RIVOMESH_CLICKHOUSE_OPERATOR_USER` 和
`RIVOMESH_CLICKHOUSE_OPERATOR_PASSWORD`。为独立操作员授予原表的
`BACKUP` 和 `SHOW TABLES`，新输出库的 `SHOW TABLES`，种子库的
`CREATE DATABASE` 和 `SHOW TABLES`，`system.tables`、
`system.databases`、`system.backups` 和 `system.backup_log` 的 SELECT，
以及全局 `FILE` 和 `CREATE TEMPORARY TABLE`。Worker 使用原有最小权限。
在持久的私有目录中保存计划和同目录回执。

```bash
java -jar rivomesh-app.jar plan-clickhouse-backup-baseline flow.yml clickhouse existing orders seed-plan.json
java -jar rivomesh-app.jar prepare-clickhouse-backup-baseline flow.yml clickhouse seed-plan.json --expect-plan-sha256 已审核的摘要
```

先确认第一条命令打印的原表 UUID、服务器 UUID、输出视图、种子库和
`planSha256`，再执行第二条。制备命令按计划的操作 ID 创建一份本地 File
备份，验证其中的原表 UUID 和定义，把清单摘要保存到 `seed-plan.json.seed.json`，
再挂载种子。保留两份本地文件、原生备份和备份日志。遇到
`BACKUP_LOG_PENDING` 时，等待 ClickHouse 刷新日志后按同一已审核的计划重试。
回执丢失或内容变化时，先核对备份和计划的来源，再处理恢复。部署时为备份副本
配置可写目录和磁盘配额。制备开始前会检查原表至多 4,096 行及 16 MiB 的存储数据片，
此后并发写入可能扩大备份大小。Worker 最终逐行核对时仍会执行 1 MiB 的上限。
[原生备份状态](https://clickhouse.com/docs/concepts/features/backup-restore/overview) · [原生用例](../../tests/clickhouse-existing-baseline-native.py)

### 冻结导出迁移后保留原查询名

原业务表和新查询别名位于同一个 Atomic 数据库时，可以保留原业务名供读者查询。Rivomesh 管理的视图保留独立名称。先确认新视图追到约定切点，再排空旧表写入并核对读权限及对象依赖。为管理视图建一个普通查询视图，然后与原表交换名称。

```sql
CREATE VIEW existing.orders_previous AS SELECT id, note FROM synchronized.orders;
EXCHANGE TABLES existing.orders AND existing.orders_previous;
```

交换后，`existing.orders` 查询 Rivomesh 视图，`existing.orders_previous` 保留旧表。交换前从 `system.tables` 记录两个原生 UUID。若执行响应中断，先核对名称和 UUID 的实际对应关系。已经交换成功时，重复执行会切回原布局。25.8.33.6 真库夹具在进程强制停止和重启后复核两个 UUID，并验证 Rivomesh 管理对象和原回执保持。 [ClickHouse Atomic 数据库](https://clickhouse.com/docs/engines/database-engines/atomic) · [真库夹具](../../tests/clickhouse-existing-baseline-native.py)

### 使用原存储接管单活动实例

实库夹具停止原进程后，替代进程挂载同一 ClickHouse 数据卷并接入原 HTTP 入口。切换期间 PostgreSQL 目标继续同步，ClickHouse 保留最后确认位置。接管后核对原元数据 UUID 和已有回执，再补齐积压。部署时先隔离旧写入进程，再挂载卷并切换入口。此档案覆盖原存储完好的单活动进程替换。下文的 Keeper 档案使用相互独立的数据卷。[实库验收](../verification/README.md#clickhouse-replacement-on-original-storage)

### Keeper 单分片复制

在新建任务向导选择 **Keeper 数据副本数**，或在目标配置设置
`clickhouse.keeperReplicas: 3`。已验收档案使用 ClickHouse 25.8.33.6、
三个数据节点和独立的三节点 Keeper。各数据节点使用稳定节点名、相同的
`shard` 宏和独立的 `replica` 宏。保留标准表路径
`/clickhouse/tables/{uuid}/{shard}` 和默认的 `{replica}` 名称。

运行 Rivomesh 前，在每个数据节点创建 Replicated 元数据库及映射库。为各库
分别分配归属当前部署的 Keeper 路径，所有库使用同一组数据副本。下例需要
在各成员分别执行，第三个参数填写该成员的名称。按同样方法创建各映射库。

```sql
CREATE DATABASE sync_meta
ENGINE = Replicated('/company/cdc/sync_meta', 'main', 'replica-a');
```

目标配置使用稳定 HTTP 入口，指向单个健康且已追平的同分片副本。故障后由
部署环境切换入口。写入账号需要读取 `system.clusters` 与
`system.replicas`，并能解析当前节点宏。启动前在界面执行 **检查**。
Rivomesh 创建复制回执表、复制数据表和业务视图，已经初始化的任务切换布局
需要先审阅迁移计划。

数据与回执写入均等待多数副本确认，原生读取使用顺序一致性。数据副本或
Keeper 失去多数派时保留最后确认的日志回执。业务读请求切换副本后可使用
`SETTINGS select_sequential_consistency=1` 拒绝过期的本地 parts。
分析数据按表和批次可见。验收使用单宿主机、六个进程和独立卷。物理主机故障、
生产 TLS 和容量仍需按环境验收。
[Replicated 数据库](https://clickhouse.com/docs/reference/engines/database-engines/replicated) · [实库验收](../verification/README.md#clickhouse-keeper-and-data-majority-recovery)

## 按表路由到 ClickHouse 数据库

在任务向导的 ClickHouse 目标中打开 **表级路由**，填写源表、目标数据库和视图名。可启用“仅同步已列出的表”（`explicitTablesOnly`）。对外查询视图使用配置的名字，任务日志和版本化物化仍保留源表身份。Worker 重启后沿原回执继续。

启动前先查看路由预检结果。管理库继续保存物化数据与回执。使用 Keeper 档案时，按该档案创建每个目标的复制数据库。已启动任务变更物理路由时，使用新任务或经审核的迁移流程。

## 数据与索引

| 源表示 | 首批 ClickHouse 存储 |
|---|---|
| 布尔值 | UInt8，允许时保留 NULL |
| 有符号/无符号整数 | Int64 / UInt64 |
| 小数 | 按源精度及 scale 的 Decimal，最多 76 位 |
| Float32 / Float64 | 原生二进制浮点；拒绝非有限值 |
| 文本 / JSON | String，JSON 数字文本无损保留 |
| 二进制 / geometry | 原始 String 字节，从内部 base64 表示还原 |
| date / time / datetime / timestamp | 无损 String，覆盖原生时间范围之外的值 |
| SQL NULL | Nullable 标记，与 JSON 字面量 `null` 区分 |
| 生成列 | 保存源端/规范化器计算出的值，不重新执行目标表达式 |

时间文本避免截断 MySQL 的较宽日期范围与 TIME 时长；分析查询可显式转换。原始结构细节保留在归属元数据中，MySQL 排序规则、默认值和生成表达式的执行语义不在 ClickHouse 安装。

逻辑标识键参与稳定行标识，源序号和行序号选择最新版本。无主键相同行保留独立发生次数，删除只移除其中一次；主键变化删除旧标识并插入新标识。通过业务视图查询逻辑当前行，底层物理 parts 可能保留旧版本及重放重复记录。

必须使用 `uniquePolicy: DOWNGRADE_BUSINESS`。ClickHouse 不执行源业务 UNIQUE 约束；源主键/标识键的选择通过版本视图保留。按此前约定，同步期间目标仅由同步服务写入。

### 次级索引转换

新任务向导和示例显式设置 `clickhouse.secondaryIndexes: DATA_SKIPPING`；为兼容早期配置，省略该字段时保留原 NONE 数据布局。`check` 返回 `clickhouseIndexPlans`，列出每个源索引、转换动作、原因和目标物理索引名；确认后的 schema 元数据保存同一差异计划。

| 源次级索引 | 目标访问结构 |
|---|---|
| BTREE、业务 UNIQUE、简单列 GSI/GLOBAL/GLOBAL_BTREE | 每个索引列建立一个非唯一跳数索引 |
| 数值/布尔/小数列 | `minmax`，granularity 1 |
| 文本/二进制/时间文本列 | `bloom_filter(0.01)`，granularity 1 |
| 联合索引、降序索引 | 拆为逐列结构，不保留源索引排序 |
| 多个索引重复引用同一列 | 共享一个物理索引 |
| 表达式、前缀、全文/空间索引、不支持的列类型 | 标记 `REQUIRES_PLAN`，阻止自动建表 |
| 源主键/行身份键 | 保留稳定行身份，不降为可选加速结构 |

这些结构不执行唯一性约束，不提供 BTREE 点查语义，不保留 MySQL 排序规则或 GSI 的路由/全局唯一性。能否加速取决于查询条件与数据分布，优化器可以不使用；时间文本索引用于等值过滤，不等于原生时间范围索引。Bloom 假阳性只增加读取，不增加结果行。参见[官方跳数索引指南](https://github.com/ClickHouse/clickhouse-docs/blob/main/docs/guides/best-practices/skipping-indexes.md)。

生成的查询视图显式启用 `use_skip_indexes_if_final=1` 和 `use_skip_indexes_if_final_exact_mode=1`。精确模式会把较新的版本纳入 FINAL 去重；关闭它可能让旧版本错误地再次匹配。[已验收版本的官方设置源码](https://github.com/ClickHouse/ClickHouse/blob/v25.8.33.6-lts/src/Core/Settings.cpp)说明了这一边界。不要修改受管视图，或把物理历史表当成当前业务表查询。新表确认 schema 前会比较包含索引的完整规范化定义；确认后擅自修改索引/视图会暂停该目标。

**早期仅同步数据的 ClickHouse 任务：** 省略该字段或显式设置 `clickhouse.secondaryIndexes: NONE`，均保留原配置指纹和布局，不会自动迁移布局。这个配置代表明确省略索引，计划记录为 `OMIT_BY_CONFIGURATION`，不代表完成了索引转换。NONE 改为 DATA_SKIPPING 会改变指纹，不会自动 ALTER 已初始化的数据；需要规划新代次及全量重建，不能删除日志元数据来绕过校验。界面新任务向导采用 DATA_SKIPPING，YAML 导入支持两种模式。

## 确认与恢复

使用原生 RowBinary、有界请求和同步插入，按表合并每批行。行写入完成后记录目标原生回执，再推进受租约保护的应用日志断点。回执/数据表要求 `fsync_after_insert=1`、`fsync_part_directory=1`、`min_rows_to_fsync_after_merge=1`；真实断电与存储控制器行为仍需硬件验收。

HTTP 200 本身不能证明查询成功。客户端检查异常头、完整 JSON/行数/结构以及命令响应为空，拒绝尾部错误正文和重定向。HTTP 层在响应丢失后不自行重发，物化层通过稳定版本与回执重放，不承诺跨行 SQL 事务原子性。

`VERSIONED_MATERIALIZATION` 表示一个源事务的多行、多表可能分批可见；全量过程中也可能提前看到部分行。判断是否追平时，应观察目标持久断点和全量确认进度。

各目标有独立断点和故障代次。网络错误自动重试；永久 SQL、结构、归属错误暂停该目标并保留原始事件。其他目标继续，直到共享日志容量/背压需要处理。修复可重试的配置或权限问题后，使用界面按故障代次恢复目标，重试原数据，不跳过事件。

共享暂停返回 `UNCONFIRMED_IN_FLIGHT_MATERIALIZATION`：日志已隔离旧租约，但无法撤回服务端已在执行的 HTTP 写入。业务切换前需要确认在途请求结束并完成对账，不能据此宣称已获得事务目标的精确 SQL 写入隔离。

### 核对失败事务之前的目标回执

ClickHouse 因一笔完整增量事务的应用故障暂停后，先暂停整个任务。将该目标的错误代次传入只读核对命令。

```bash
java -jar rivomesh.jar review-clickhouse-recovery config.yml clickhouse 1
```

`PRECEDING_RECEIPT_VERIFIED` 表示当前目标回执表仍保存上一笔已确认事务的最后一个原生 `COMMIT` 回执。命令核对原回执表身份、回执摘要、ClickHouse 发布断点及日志中的失败事务摘要，返回确认序号和失败序号。目标读取结束后再次核对日志状态。返回结果只证明前一笔回执，失败事务是否已部分写入仍须另行核实。

保存的投递位置指向其他批次或后续批次时，命令返回 `CLICKHOUSE_RECOVERY_PUBLICATION_UNCERTAIN`。原生回执丢失或变化时，应恢复一致的历史，或规划新基线。保留原状态，修复可恢复的故障后使用 **恢复此目标**。ClickHouse 暂不支持事务跳过和前镜像补偿。[目标恢复方式](failed-transactions.md)

## 运维 FAQ

**为什么既有元数据表又有物理数据表？** 服务保存任务代次/指纹归属、对象 UUID、结构和原生批次回执，必须与数据一起保留，它们不是可随意删除的临时表。回执保留/压缩及大目录容量治理仍属于平台后续工作。

**消费账号怎么授权？** 视图采用调用者权限，应对业务视图及其具体底层物理数据表授予 SELECT，禁止 INSERT/ALTER/DROP。`SHOW CREATE TABLE 目标库.表` 可查看依赖对象。查询应使用业务视图的版本/删除过滤，账号和权限由数据库管理员管理。

**还原了旧的非空目标备份，能续传吗？** 启动会核对已保存原生回执、结构和对象身份；即使旧 UUID 保留，已确认历史缺失/变化也会要求重建。保留日志，核对备份边界并制定对账/重建计划；清回执或重建空视图不能修复旧断点。仅检查最新回执，不代表已排除全部早期行的任意损坏。

**日志存储丢失怎么办？** LOCAL 需要原持久目录，多机共享运行需要 EXTERNAL 事务日志。目标行本身不能还原无主键行标识、捕获位置及所有回执。应恢复协调的元数据备份或规划全量重建，不承诺单独回退元数据后的任意自动续传。

**小数字符串为什么少了尾零？** ClickHouse 格式化可能省略尾零，应核对数值及字段精度/scale；原生验收同时检查两者，覆盖 Decimal(65,30)。

**可以改结构、清删除标记或直接写目标吗？** 同步依赖服务独占写入；结构/UUID 会核对，但外部任意 DML 可能破坏物化。请保留删除标记与回执历史。源在线 DDL、非空外部目标接入、自动修复及业务接管仍需独立工作流。

## 已记录验收

`target/clickhouse-native-protocol-decimal.log`：真实服务的类型边界、二进制/JSON/NULL、UInt128 版本重放、重启身份/历史和删除过滤。

`target/clickhouse-materializer-release.log`：实际发布 JAR、不写入的能力检查、自动表/视图、主键移动、无主键次数/删除、重复重放、客户端/服务端重启，以及还原旧非空目标后拒绝较新断点。

`target/clickhouse-pipeline-first.log`：24 项执行通过，包含实际 MySQL 8.4 → ClickHouse＋PostgreSQL 发布包链路（LOCAL H2 日志），JSON/无符号/小数/二进制/生成列、目标停机时 SQL 继续、自动追平、Worker 强杀恢复及视图丢失隔离。

`target/ui-clickhouse-first.log`：18 项 DOM 通过。上述结果不代表集群/副本/TLS/断电及大目录或长期运行验收。

Temurin 21 使用真实 ClickHouse 25.8.33.6 和 LOCAL H2 日志通过了物化验收。服务沿用原数据卷重启后确认第 3 笔提交。还原旧非空卷后，较新的业务行消失，适配器以 `CLICKHOUSE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED` 拒绝写入，日志侧仍保留第 3 笔断点。测试还核对了 NONE 重开、BTREE/GSI 转换后的跳数索引、FINAL、无主键和重复重放。构建后运行 `bash tests/clickhouse-materializer-run.sh`。[确切验收记录](../verification/baseline.json)

历史兼容验收：`target/clickhouse-index-compat-unit.log`58项通过，0失败/错误/跳过；`target/ui-clickhouse-index-compat.log`19项通过。`target/clickhouse-index-native-compat.log` 历史 Java 8 发布包验收通过：NONE布局不建跳数索引且重开保留数据，以及索引FINAL、重放、重启和恢复旧非空卷保护。旧配置省略新字段时保留NONE及旧指纹，新向导/示例显式启用DATA_SKIPPING。归档产物 144098892 字节，SHA25695dbdbb462929ed1a262072e80d1db885696fa53007d5315c38c4d951c193212。此前28项联合链路验收先于这次仅默认兼容策略调整。全部本次测试资源已清理。

### Worker 到数据副本的 HTTPS

目标 URL 使用 `https://`，所有候选数据副本的证书均须覆盖同一个稳定入口名。使用私有 CA 时，将根证书装入 Controller 和 Worker 实际使用的 Java 21 运行时信任库。Docker 或 Kubernetes 可只读挂载到运行时的 `lib/security/jssecacerts`，保留该运行时中其他适配器依赖的信任根。

ClickHouse 25.8.33.6 实测验证 HTTPS 身份，拒绝不受信的 CA 和错误主机名，并在入口仍指向已停止副本时触发切换。网络中断导致 TLS 握手失败时，Worker 从已核验回执重试。证书校验失败时暂停目标投递。Keeper 与数据多数派在原卷恢复后保留断点并追平。同机档案还为三个 Keeper 客户端监听、三个 Keeper Raft 监听和三个副本数据部件传输监听启用 TLS。独立客户端核验九个端点的 CA 和 DNS 名称，并确认被替换的 Keeper 客户端和数据部件明文端口已关闭。ClickHouse 25.8.33.6 内部客户端固定信任私有 CA。该版本的 Keeper 客户端使用解析后的地址连接，DNS 名称由独立探针核验。跨主机验收仍待完成。[夹具与证据](../verification/README.md#clickhouse-keeper-https-and-failover-retry)

可使用[原生 Keeper 与副本部件传输夹具](../verification/README.md#clickhouse-keeper-and-part-transfer-tls)复验内外链路。[ClickHouse TLS 配置](https://clickhouse.com/docs/concepts/features/security/tls/configuring-tls) · [对应版本 Keeper 客户端](https://github.com/ClickHouse/ClickHouse/blob/v25.8.33.6-lts/src/Common/ZooKeeper/ZooKeeperImpl.cpp)。

## 迁移 Atomic 数据库中的回执表

独立 Atomic 数据库上的新任务使用 `rm_ch_` 回执表。收到 `CLICKHOUSE_RECEIPT_MIGRATION_REQUIRED` 时，停止任务及其自动重启。备份管理数据库和任务日志，先核对运维查询或自建视图是否引用旧回执表名，再用原 V1 任务配置执行迁移。

```sh
java -jar "$app" migrate-clickhouse-receipts task.yml clickhouse --confirm-offline
java -jar "$app" migrate-clickhouse-receipts task.yml clickhouse --confirm-offline --rollback "$checkpoint_sha256"
```

单机 Atomic 任务停止且回执根已采用当前布局时，可运行 `java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline`。此只读预检核对日志位点、原生回执、视图定义与表 UUID，最多检查 24 个已登记对象。结果区分 `CURRENT`、`VIEW_AND_METADATA_PLAN_REQUIRED` 和 `NAME_COLLISION`。保留 `CLICKHOUSE_ATOMIC_DATA_LAYOUT_V1` 报告，在同一位点复检时对照 `planSha256`。摘要变化后重新核对位点、目录对象或登记元数据。核对计划期间保留原物化数据表名称。

对已有误中断交接记录，可使用 `review-clickhouse-data-layout task.yml clickhouse --confirm-offline --recovery-intent intent.json`。该文件来自同一原始位点的单表计划，保存已核对的对象 UUID、旧/新定义摘要和 SCHEMA 哈希。工具识别原始布局、底层表改名、临时视图、已交换视图、元数据更新等待、元数据已更新和临时视图已清理。保留原配置和计划，按当前阶段核对现场。此命令仅检查状态。

在对象仍处于 `ORIGINAL` 时生成单表迁移草稿。用 `--recovery-intent draft.json` 核对内容并取得 `intentSha256`。封存目录须支持同目录硬链接和持久化写入，文件名必须尚未使用。

```sh
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --draft-recovery-intent > draft.json
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --seal-recovery-intent draft.json sealed.json --expect-intent-sha256 "$intent_sha256"
```

命令在重新核对原位点和原布局后写入新文件。将 `sealed.json` 与原任务配置一同归档，后续以 `--recovery-intent sealed.json` 识别现场阶段。封存记录保存经过核对的完整意图和摘要，实际物化表变更另行审核。

仅含一个 Atomic 目标、采用未复制本地 H2 日志的单机任务可预留封存切点。等待 Worker 释放租约、采集和投递都追平后执行。`MAINTENANCE` 状态跨进程保留，阻止重新认领和恢复。解除时需提供同一摘要，并再次核对原布局和回执。

```sh
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --reserve-recovery-maintenance sealed.json --expect-intent-sha256 "$intent_sha256"
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --release-recovery-maintenance sealed.json --expect-intent-sha256 "$intent_sha256"
```

固定的单机 ClickHouse 25.8.33.6 直连 HTTP 档案还可只读核查停写。由 DBA 将专用写入账号设置成 `HOST NONE`，另用能读取恢复对象、账号和行策略、进程、mutation 及指标的核查账号。通过 `RIVOMESH_CLICKHOUSE_OBSERVER_USER` 和 `RIVOMESH_CLICKHOUSE_OBSERVER_PASSWORD` 提供核查账号。检查期间将入口专用于维护，隔离自定义监听、代理和其他特权写入者。

```sh
java -jar "$app" review-clickhouse-data-layout task.yml clickhouse --confirm-offline \
  --observe-recovery-quiescence sealed.json --confirm-exclusive-standalone
```

禁止新登录后，已认证请求仍可能提交。命令两次采样连接数、异步插入和未完成的 mutation。`OBSERVED_CLEAR` 只描述这两次采样，封存切点继续保持预留。物理 DDL 和中断恢复需要独立验收。 [ClickHouse 连接指标](https://clickhouse.com/docs/reference/system-tables/metrics#httpconnection)

命令核对任务租约、日志已确认位点、原表 UUID 及 ClickHouse 中的确认记录，然后对当前订阅的回执表改名。保留输出的 `checkpointSha256`。回退需要相同的确认状态，回退后使用与旧布局匹配的制品。请求超时后可在同一次停机窗口重试，命令会重新验证当前布局。新旧对象同时存在时拒绝切换，应先核对两套对象的归属。业务物化表的物理名称可从管理记录定位。Keeper 档案的名称切换单独验收。 [ClickHouse Atomic 数据库](https://clickhouse.com/docs/reference/engines/database-engines/atomic) · [ClickHouse RENAME](https://clickhouse.com/docs/reference/statements/rename)

Keeper 支持的 Replicated 数据库使用同一条迁移命令。命令检查所有已配置的数据副本在线，数据库 DDL 位点及元数据摘要一致。要求数据库采用明确的 Keeper 路径，并允许读取 `system.zookeeper` 中对应的路径。维护窗口内暂停该库的其他 DDL。若改名时有副本离线，先等待副本恢复并重放 DDL，再重跑迁移核对结果。收到最终回执后再启动 Worker。 [ClickHouse Replicated 数据库](https://clickhouse.com/docs/reference/engines/database-engines/replicated) · [Keeper 目录](https://clickhouse.com/docs/reference/system-tables/zookeeper)

如果启动已暂停该目标，迁移后先用 `status task.yml` 查询该目标的 `errorGeneration`，再执行 `resume task.yml clickhouse <errorGeneration>`。启动 Worker 后核对下一条目标回执。

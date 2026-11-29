# Hive 目标、恢复与 FAQ

English：[Hive](../en/hive.md)。配置：[hive-v1.yml](../../config/hive-v1.yml)。

## 按表路由到 Hive 数据库

在 **表级路由** 中选择每张源表的目标 Hive 数据库和公开视图名。未列出的表按库级映射投递，启用“仅同步已列出的表”时只写指定表。版本化数据和回执继续保存在管理库及其仓库位置。启动前先查看路由预检。 [任务配置](pipeline.md)

## 当前状态

**Hive 4.0.1 在 Temurin 21 上已通过部分档案验收。** Rivomesh 支持 CLI 和控制台配置、隔离 JDBC、HiveServer2 原生预检、ACID ORC 历史表及最新版本视图。MySQL 8.4.13 源档案覆盖全量、增量、无主键重复行、精确类型、Worker 重启与目标故障隔离。

ARM64 Docker 档案已覆盖 HiveServer2 二进制 TLS、外置 PostgreSQL Metastore 重启、Metastore 进程切换和双 DataNode HDFS 仓库。各档案在单物理主机运行。PostgreSQL 目录和 HDFS QJM NameNode 的人工切换均有实库证据。Tez、Kerberos、HiveServer2 服务发现以及自动提升和跨主机容量须另行验收。[验证基线](../verification/README.md)

## 数据布局与一致性

Hive 是分析物化目标，不走普通事务 JDBC Sink，也不作为 Journal。每张源表在 `metadataSchema` 建立托管 ACID ORC 历史表，映射业务库使用源表名建立普通查询视图。内部列保存行身份、源序号编码版本及墓碑；视图按身份取最新版本，再排除墓碑，只暴露源业务列。

主键更新写旧身份墓碑和新身份记录；无主键重复行保留不同的标准化身份。重试可在历史表留下相同版本的重复物理记录，业务视图应只显示一行。物理历史表行数不等于源表行数。目标仅由同步服务写入；禁止直接编辑物理表、改归属属性或删除墓碑。

一次源事务可能拆成多个 Hive 语句与多张表，**不保证源事务跨表整体可见**。不能把 JDBC `commit()` 当作业务数据与断点的跨语句原子提交，也不能把全量未追平视图作为业务切换边界。该布局不能直接接管 OLTP 应用写入。

## 类型和生成列

| 源规范类型 | Hive 存储 |
|---|---|
| BOOLEAN / INT64 | BOOLEAN / BIGINT |
| UINT64 | DECIMAL(20,0)，限定无符号 64 位范围 |
| DECIMAL 精度不超过 38 | DECIMAL(P,S)，拒绝越界或需要舍入的值 |
| DECIMAL 精度超过 38 | STRING，保存原精度和小数位，不静默截断为 38 位 |
| FLOAT32 / FLOAT64 | FLOAT / DOUBLE，拒绝非有限值 |
| STRING / JSON / DATE / TIME / DATETIME / TIMESTAMP | STRING，保存规范文本；不是原生 JSON/时间类型 |
| BYTES / GEOMETRY | base64 STRING，解码后恢复原字节 |

生成列仅支持源适配器已支持的表达式，保存源端求值结果，不在 Hive 重建表达式。比较、排序和查询函数必须按目标存储类型重新评估，特别是超宽小数文本。完整行镜像与空值/字段缺失的区分继续生效。

首批标识符限定 ASCII 字母、数字、下划线，首字符不能为数字；列和表名最多 128 字符，库映射还受通用配置长度限制。不自动改写非法源表名，`_rivomesh_` 前缀列保留给内部布局。

## UNIQUE、GSI 和普通索引

Hive 3 起已移除旧式索引，不能把源 UNIQUE/GSI 伪装成 Hive 普通 B-tree。[官方索引说明](https://hive.apache.org/docs/latest/language/languagemanual-indexing/)。当前明确省略源业务次级索引，要求检查后显式设置 `acknowledgeIndexOmission: true`；未确认且源表有次级索引时拒绝初始化。

业务 UNIQUE(email) 的源约束不在 Hive 强制执行。GSI 的全局路由、唯一性、覆盖列和查询性能也不会保留；ACID、ORC 或分桶不等价于这些能力。内部行身份和版本规则仍保留，不能一并弱化。只在源为权威、目标独占写入、完整追平且转换不合并身份的条件下讨论结果一致性，详见[索引策略](gaussdb-index-policy.md)。

## 配置、权限及连接

HiveServer2 需要 `hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager`、`hive.support.concurrency=true`、`hive.query.results.cache.enabled=false`，允许创建托管全 ACID ORC 表和视图。还需部署与监控 Metastore、warehouse、事务清理和 compactor；仅启用会话开关不能代替服务端配置。[Hive 事务说明](https://hive.apache.org/docs/latest/user/hive-transactions/)。

`url` 当前只接受直接二进制 `jdbc:hive2://host:port/database`，可选 `auth=noSasl|none`、`ssl=true|false`；服务发现、HTTP、Kerberos、URL 凭据、初始化脚本和任意会话参数会被拒绝。账号密码使用独立字段或环境引用。`noSasl` 只用于对应服务配置，不是生产安全默认值。启用 `ssl=true` 时，为 HiveServer2 配置服务证书，并把信任根装入 Worker 实际使用的 JDK 21 信任库。Hive 4.0.1 二进制 TLS 实测拒绝不受信的证书与错误主机名，并验证快照、增量、Hive 重启和 Worker 重启。使用 `tests/hive-pipeline-run.sh --tls` 可复现。TLS 测试使用单主机和嵌入 Derby。[服务端 TLS 配置](https://hive.apache.org/docs/latest/admin/setting-up-hiveserver2/) · [验收证据](../verification/README.md#hiveserver2-binary-tls-and-receipt-recovery)

`queryTimeoutSeconds` 为 1–1800，默认 300；二进制 socket 超时被限制在 5–120 秒，内部连接重试为 0，不假定超时语句没有执行。SQL 默认最大 4 MiB，响应默认 16 MiB，最多读取 10,000 行；超限拒绝，不截断后确认。每条事件还受 `maxMessageBytes` 限制。

使用独立同步账号，授权创建/读写私有管理表和读取其属性、描述、建表定义，及创建/读取映射库视图；具体最小权限需按授权插件实测。业务查询账号只访问视图。`check` 检查配置和只读能力，不创建对象，也不能证明写入权限；`hiveIndexPlans` 逐表列出索引动作、是否需确认及 `columnStorage` 实际类型，不把省略描述为普通索引转换。

独立固定版本 Hive JDBC SDK 在私有类加载器运行，避免替换核心日志/Jackson/Guava 依赖。首次运行会向 `java.io.tmpdir` 解压校验后的 SDK，需要可写私有临时目录和约 42 MiB 空间；Docker/K8s 只读文件系统需提供受限可写临时卷，不要共享不可信缓存。

## 确认、故障和备份

实现顺序为：写入版本记录，回读实际键/版本/墓碑/值，保存并读回目标批次回执，再保存 Journal 传输进度，最后推进目标事务断点。超时或崩溃后的重放不能依靠只查询物理行数来确认。

重连核验归属、布局、视图定义、资源属性和最新回执；已建立目标丢失时不沿旧断点创建空目标。资源 UUID 是同步服务写入的 Metastore 属性，不是独立存储系统的防篡改证明。恢复必须协调 Metastore、warehouse 和 Journal；任意逐表/逐文件回退、外部伪造属性或部分历史丢失不能宣称全面检测。

首轮独立原生验收已包含服务重启，以及 Metastore＋warehouse 回退旧非空备份而 Journal 保留新断点时拒绝续传；具体发布包及范围见[证据](../verification/README.md)。连接错误按分类重试，确定性结构/权限/数据错误暂停本目标；修复后恢复原事务，不修改源 GTID 或跳过失败数据。暂停状态不能证明所有已提交到 Hive 的在途请求均已撤销。

Journal 按目标 ACK 回收不等于 Hive 历史自动清理。历史、墓碑、回执及 ACID delta 文件需单独监控；回执压缩、安全历史回收、compaction 长稳及硬件标准仍待完成。

## 迁移 Hive ACID 回执表

新任务使用 `rm_hive_` 回执表。已有任务收到 `HIVE_RECEIPT_MIGRATION_REQUIRED` 时，停掉 Worker，并暂停自动重启。备份任务日志、Hive Metastore 和 Warehouse。Hive 改名可能移动托管表的数据路径，执行前确认 Warehouse 有可用空间并核对旧表名的外部引用。 [Apache Hive DDL](https://hive.apache.org/docs/latest/language/languagemanual-ddl/)

```sh
java -jar "$app" migrate-hive-receipts task.yml hive --confirm-offline
java -jar "$app" migrate-hive-receipts task.yml hive --confirm-offline --rollback "$checkpoint_sha256"
```

命令验证任务日志和原生回执一致、ACID 表形状和资源标识有效，再在同一管理库改名。保存返回的 `checkpointSha256`。 停机围栏按 `queryTimeoutSeconds` 和连接读取超时预留改名时间。若结果超时，在保持停机的情况下重试并核对现有布局。位点推进后需要新的停机核验，旧凭证会被拒绝。已经暂停的订阅在迁移后使用它的当前 `errorGeneration` 恢复。

## FAQ

**为什么没有 UPDATE/DELETE 源表同构写法？** 当前用追加历史、版本和墓碑统一处理快照、重复请求、主键移动及无主键身份；业务通过视图读取最新结果。不要直接把历史表当业务表。

**Hive 可以替代关系库业务接管吗？** 当前布局适合分析同步，不提供源跨表事务或业务 UNIQUE 强制约束。迁移接管需要单独设计目标模型、对账、屏障和约束。

**其他目标会等待 Hive 吗？** 投递独立，Hive 故障时其他目标可继续；未确认数据仍占用共享 Journal，达到配额后会产生采集背压。首批联合场景已实测通过；Journal 容量耗尽与更广故障矩阵仍需验收。

**可以从 Hive 已有数据开始同步吗？** 可以从原 ACID 表制备只读快照，核验起点后建立新的 RivoMesh 查询视图。保留原表并选择尚未使用的视图名。 [快照配置](#从-hdfs-只读快照开始仅增量同步)

**如何运行隔离验收？** 构建后执行 `bash tests/hive-materializer-run.sh`。脚本只操作自己的命名卷，真实停止服务后协调备份/回退 Metastore 和 warehouse；原始失败日志保留在 `target/`，成功标记不能替代检查实际测试范围。

测试容器通过 `HIVESERVER2_PID_DIR` 把 Hive PID 文件放在独立临时运行目录，避免容器重启后遗留 PID 误匹配新进程；Metastore 和 warehouse 仍使用持久卷。此夹具修复不等于生产 Hive 高可用实现。

## 查询缓存与一致读取

联合夹具实测出现：明细查询有3行，但缓存的COUNT返回0；新会话仅关闭查询结果缓存后COUNT返回3，且统计优化仍开启。这是该配置的实际观测，不推断所有Hive版本都有同一问题。首个支持配置要求服务端默认和所有读取会话 `hive.query.results.cache.enabled=false`，同步账号会话也必须关闭；预检查及写入前校验会以 `HIVE_QUERY_CACHE_DISABLED_REQUIRED` 拒绝开启的设置，不会静默修改全局配置。

只在同步连接关闭缓存不能保护其他业务读者。不要在应用连接上重新开启，或把旧缓存结果解释为数据丢失后手工补写。修复服务端及读者设置后再检查/恢复；表中数据、任务身份和断点无需因此重置。首轮默认缓存联合用例已因该问题中止，不计为完整恢复通过；关闭缓存的新配置已通过独立物化/重启/旧备份拒绝及冻结发布包的完整联合链路，见[证据](../verification/README.md)。

## Java 21 停机与批次验证

ARM64 夹具从 MySQL 8.4.13 同步到 PostgreSQL 17.12 和 HiveServer2 4.0.1。Hive 停机期间 PostgreSQL 继续同步，Hive 保留 Journal 确认位点和精确批次回执。HiveServer2 和 Worker 重启后，夹具直接从 Hive 核对原回执和后续回执，并确认元数据所有者、资源 UUID 和仓库位置一致。Worker 重启复用原快照。修复 PostgreSQL 约束错误后，单独重放该订阅不会改变 Hive 回执。

构建 Temurin 21 JAR 后，运行 `bash tests/hive-pipeline-run.sh`。可通过 `RIVOMESH_TEST_ARTIFACT` 指定仓库内的其他候选 JAR。夹具编译验收类并重启单个 HiveServer2，复用嵌入式 Derby Metastore 和本地仓库数据卷。[Hive 事务](https://hive.apache.org/docs/latest/user/hive-transactions/) · [验收记录](../verification/README.md)

### 在原 TLS 地址替换 HiveServer2

实库替换演练保持外置 PostgreSQL 目录库、Thrift Metastore 和两个 HDFS DataNode 在线。HiveServer2 故障期间，PostgreSQL 订阅继续。原 Worker 经同一地址追平，随后重启仍保留原快照和原生回执。演练使用一台物理宿主机。[验收记录](../verification/README.md#hiveserver2-replacement-on-the-original-tls-endpoint)

### 双 Metastore 入口的 Thrift TLS

外置目录夹具可为两个 Thrift Metastore 入口启用 TLS，HiveServer2 使用夹具的信任库。原生探针核验两个受信入口，验证不受信证书和主机名不匹配均被拒绝。演练强杀首个 Metastore，同时保持 HiveServer2 和 PostgreSQL 目录在线。[Hive 4.0.1 Metastore TLS 配置](https://github.com/apache/hive/blob/rel/release-4.0.1/standalone-metastore/metastore-common/src/main/java/org/apache/hadoop/hive/metastore/conf/MetastoreConf.java)

```sh
bash tests/hive-pipeline-run.sh --tls --internal-metastore-tls --metastore-failover \
  --postgres-metastore /path/to/postgresql-jdbc.jar
```

## 外置 PostgreSQL Metastore 夹具

另行提供 PostgreSQL JDBC 驱动，使用 Java 21 流水线验收 HiveServer2 4.0.1、独立 Hive Metastore 和专用 PostgreSQL 17.12 目录库。夹具使用 Hive 自带的工具初始化并校验临时目录库。HiveServer2 端口可连接后，Rivomesh 执行正常的 JDBC 预检查。

完整实库复验通过七项检查。HiveServer2、Metastore 和目录库同时停机期间，独立的 PostgreSQL 业务目标继续推进。重启后复用原 PostgreSQL 系统标识、Hive 表 ID、资源 UUID、所有者和仓库位置。Worker 强制终止后沿用原快照，四批 Hive 回执均与原目录资源一致。修复并重放独立 PostgreSQL 订阅的约束错误后，Hive 回执保持原值。[验收记录](../verification/README.md#hive-external-postgresql-metastore-full-restart-and-recovery)

```sh
bash tests/hive-pipeline-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar
bash tests/hive-materializer-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar
```

本地仓库档案的 HiveServer2 和 Metastore 共用仓库卷，重启复用原 PostgreSQL 目录库和仓库卷。Metastore 或 PostgreSQL 自动切换需单独验收。[Apache Hive Docker 配置](https://hive.apache.org/docs/latest/admin/setting-up-hive-with-docker/)

物化夹具在第 1 批确认后对 PostgreSQL 目录库和仓库做冷备份。Hive 重启后确认第 2 批。还原较早的非空备份后，较新的行不再可见。Rivomesh 返回 `HIVE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED`，日志仍保留第 2 批的断点。[旧备份原生验收](../verification/README.md#hive-external-metastore-older-backup-refusal)

隔离夹具在 Metastore 的 Hadoop `core-site.xml` 中，只给来自 HiveServer2 Compose 主机名的 `hive` 身份授予通知接口所需的权限。缺少此配置时，PostgreSQL 目录结构即使校验通过，HiveServer2 仍可能因 `get_current_notificationEventId` 授权失败而无法启动。[Hive 4.0.1 通知接口授权](https://github.com/apache/hive/blob/rel/release-4.0.1/standalone-metastore/metastore-server/src/main/java/org/apache/hadoop/hive/metastore/HMSHandler.java#L8993-L9027)

### Metastore 进程切换

在 HiveServer2 的 `hive.metastore.uris` 填写两个 Thrift 地址，并设置 `hive.metastore.uri.selection=SEQUENTIAL`。两个 Metastore 进程使用同一个 PostgreSQL 目录和仓库。实测在全量和首批增量结束后强杀首个 Metastore，HiveServer2 和 PostgreSQL 目录保持运行。第二个入口继续使用原 Hive 表 ID、资源 UUID、所有者及仓库位置。Worker 确认后续增量，进程重启后仍沿用原快照，并核验原生回执。独立 PostgreSQL 业务目标故障修复后，Hive 回执保持原值。

```sh
bash tests/hive-pipeline-run.sh --metastore-failover --postgres-metastore /path/to/postgresql-42.7.14.jar
```

本档案在单物理主机上共享一个本地仓库卷。生产环境需单独验证共享仓库、目录数据库切换和跨主机链路安全。[Metastore 配置](https://hive.apache.org/docs/latest/admin/adminmanual-metastore-3-0-administration/) · [实库记录](../verification/README.md#hive-metastore-member-failover)

## HDFS 仓库副本恢复

此档案运行 Hadoop 3.3.6，包含一个 NameNode 和两个使用独立卷的 DataNode。MySQL CDC 同时写入 Hive ACID ORC 和 PostgreSQL。强制停止一个 DataNode 后，HiveServer2 和外置 Metastore 重启，Hive 用剩余副本读取并追平。原 DataNode 返回后，既有块和新写入的块都恢复为两份可用副本。[HDFS 操作指南](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html) · [原生验收](../verification/README.md#hive-hdfs-warehouse-replica-recovery)

```sh
bash tests/hive-pipeline-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar --hdfs
```

### PostgreSQL 目录库切换

Hive Metastore 的 pgJDBC URL 填写两台 PostgreSQL 主机，并启用 `targetServerType=primary`。夹具创建 PostgreSQL 17.12 物理备用库，以 `synchronous_commit=remote_apply` 确认目录变更。提升前先核对备用库已回放原水位，再隔离旧主。HiveServer2 和 Metastore 保持运行，并核对原 PostgreSQL 系统标识、Hive 表 ID、资源归属和仓库位置。Worker 强杀后从原快照恢复增量。

```sh
bash tests/hive-pipeline-run.sh --catalog-failover --postgres-metastore /path/to/postgresql-42.7.14.jar
```

夹具在单物理主机由运维触发提升。生产环境须验证隔离、从库复制权限、连接 TLS 和更换备用副本的过程，恢复原持久性后再结束故障窗口。[PostgreSQL 物理备库](https://www.postgresql.org/docs/17/warm-standby.html) · [pgJDBC 连接参数](https://jdbc.postgresql.org/documentation/use/) · [实库证据](../verification/README.md#hive-postgresql-catalog-promotion)

### HDFS QJM NameNode 切换

Hadoop 3.3.6 夹具使用两个 NameNode、三个 JournalNode 和两个 DataNode。Hive 始终使用逻辑地址 `hdfs://warehouse`。暂停一个 JournalNode 后强杀活动 NameNode，用剩余日志多数派提升原备用节点。核对原仓库块仍各有两个可用副本、HiveServer2 未重启且原批次回执一致。Worker 沿原快照继续增量。原活动节点随后从原卷以备用身份返回。

```sh
bash tests/hive-pipeline-run.sh --postgres-metastore /path/to/postgresql-42.7.14.jar --hdfs-ha
```

夹具在单物理主机上执行隔离和人工提升。集群成员故障时须保持各 JournalNode 地址可解析。生产隔离机制和跨主机容量须在现场验证。[HDFS QJM 配置](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

[NameNode 切换实库证据](../verification/README.md#hive-hdfs-qjm-namenode-promotion)

## 从既有 ACID 表生成只读基线的演练

隔离夹具使用 Hive 4.0.1 和 Hadoop 3.3.6，经 HiveServer2 查询将一张非分区 ACID ORC 表的业务数据逻辑导出。导出应用已提交的更新和删除，保留 NULL 与 `DECIMAL(22,2)` 精度。测试执行钩子在同一查询中记录 HMS UUID、目录、表 ID 和位置，以及查询实际使用的有效事务和写入 ID。核对原采集切点和已关闭的 ORC 文件后，将文件和清单一起封存在 HDFS 原生快照中。夹具使用合成源切点。 [Hive ACID 读快照](https://hive.apache.org/docs/latest/user/hive-transactions/) · [Hive 4.0.1 事务驱动](https://github.com/apache/hive/blob/rel/release-4.0.1/ql/src/java/org/apache/hadoop/hive/ql/DriverTxnHandler.java) · [HDFS 快照](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsSnapshots.html)

运行时使用已缓存的 Apache Hive 4.0.1 镜像、宿主机 JDK 21 和 Hive 4.0.1 standalone JDBC JAR。隔离容器不发布端口，结束后清理自身数据。

```sh
python3 tests/hive/hdfs-acid-seed-native.py \
  --java "$JAVA_HOME/bin/java" --hive-jdbc /path/to/hive-jdbc-4.0.1-standalone.jar \
  --output target/hive-acid-seed
```

Hive 外表能在原 ACID 表继续写入及服务重启后读取冻结数据。同名重建保留了原字节、HDFS 数据块和清单，但原生快照 ID 发生变化。演练夹具通过独立 NameNode 的检查点及 OIV 读取该 ID。下方 Worker 档案使用配置的 NameNode 直接核对它。 [WebHDFS 快照列表](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/WebHDFS.html#Get_Snapshot_List)

## 从 HDFS 只读快照开始仅增量同步

使用 HiveServer2 4.0.1 和直连的 Hadoop 3.4.2 NameNode。显式选择一张未分片、有单列有符号 BIGINT 主键的 MySQL 表，使用本地持久日志。基线最多 4,096 行、八个普通列和 1 MiB 规范化数据。其他列可用有符号整数、字符串或 38 位以内的 DECIMAL，保留 NULL。导出表位于独立 Hive 数据库，选择尚未使用的目标视图名。发布新视图前，Worker 将冻结数据与 MySQL 一致性采集切点核对。

1. 将原 Hive 数据追到与源库一致的切点，用同一条 Hive 查询把已提交数据导出到独立 HDFS 目录。等待 ORC 文件全部关闭。下面以三列为例。 [Hive 导出语法](https://hive.apache.org/docs/latest/language/languagemanual-dml/)

   ```sql
   INSERT OVERWRITE DIRECTORY 'hdfs://namenode:8020/exports/orders'
   STORED AS ORC SELECT id, balance, note FROM existing.orders;
   ```

2. 由存储管理员在 NameNode 开启 `dfs.namenode.snapshot.capture.openfiles=true`，创建 HDFS 快照并限制快照管理权限。在独立 Hive 数据库建立只读外表，使用非分区 ORC，列名与对应 Hive 类型一致。 [HDFS 快照命令](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HdfsSnapshots.html) · [Hive 外表语法](https://hive.apache.org/docs/latest/language/languagemanual-ddl/)

   ```sh
   hdfs dfsadmin -allowSnapshot /exports
   hdfs dfs -createSnapshot /exports initial
   ```

   ```sql
   CREATE EXTERNAL TABLE staging.orders_export (id BIGINT, balance DECIMAL(22,2), note STRING)
   STORED AS ORC LOCATION 'hdfs://namenode:8020/exports/.snapshot/initial/orders';
   ```

3. 配置 Worker JVM 信任 NameNode 的 HTTPS 证书。准备服务端证书的 SHA-256、HDFS 只读账号，以及在可快照父目录执行 `GETSNAPSHOTLIST` 返回的有效 `snapshotID`。将 WebHDFS 和 NameNode 管理接口限制在受信网络内。Worker 同时核对主机名、证书、原生 NameNode 标识、HDFS 地址和快照 ID。 [WebHDFS 快照列表](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/WebHDFS.html#Get_Snapshot_List)
4. 在向导里选择 **Hive → 仅增量**，填写快照信息。打开 **仅同步已列出的表** 并录入一张 MySQL 表，使用新的目标视图名。使用 YAML 时设 `syncMode: INCREMENTAL_ONLY`，在 `hive.hdfsBaseline` 填写 `database`、`table`、`location`、`webHdfsOrigin`、`namenodeCertificateSha256`、`reader` 和数字 `snapshotId`。使用 MySQL 当前采集切点。

发布前若任务中断，保留原快照、本地日志和配置后重启。即使路径和内容相同，重建过的快照也要重新规划。视图和确认记录均写入后，重启使用原生 Hive 回执和原日志，此时可以撤下导出。读者核对新视图前，保留原 Hive 表。

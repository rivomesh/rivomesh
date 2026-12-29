# 原生采集实施与证据

## WS-66 与 WS-74

任务的 source.captureRouteId 为可选字段。省略时沿用旧连接器逻辑，不增加旧任务的指纹字段。指定时路径参与任务指纹，不能沿用其他路径的断点。全量任务不能携带该字段。创建向导对仅全量配置省略该字段，切换回增量时保留当前产品的选择，切换产品时清空。

|产品|路径|条件|
|---|---|---|
|MariaDB|TRANSACTION_LOG|单表、ROW 与 FULL，源端 rm_binlog_config 中存在有效 replica_id 和 source_epoch。缺失时拒绝，不走变更表。|
|MariaDB|TRANSACTIONAL_OUTBOX|显式走有序变更表，需 rm_cdc_head 与配套表。|
|HBase|WAL_REPLICATION|单 Region，已有复制插件与相同协议的基线。|
|HBase|APPEND_FEED|业务维护的有序发布表。与 WAL 协议不匹配时拒绝。|
|Apache AGE|APPEND_FEED|沿用 public.rm_graph_feed 发布表。|
|Apache AGE|AGE_PGOUTPUT_V1|仅一个固定图，所有标签表完整发布，专用持久化逻辑槽，目标为 PostgreSQL。|
|Redis|APPEND_FEED|冻结基线并通过 rm_feed_redis_strings 发布变更。|
|Redis|REDIS_PSYNC_V1|专用 7.4 主库（可带副本），单库字符串或哈希表编码的 Hash，显式绑定地址和状态目录，目标为 PostgreSQL。|

CaptureProvider 复用已安装的原生和兼容 JDBC 提供方，在 captureFactories 中声明工厂。工厂接收登录与表选择、日志命名空间和事务行数限制，返回实现 BoundCapture 的 SourceAdapter。服务端按产品声明与已安装工厂的交集生成 selectableCaptureRoutes。新提供方必须显式接入打开流程，不能只改 replication-routes.json。打开后核对路径，失败时关闭适配器。引擎继续复核已采集位置和未完成事务的依赖位置。

## 可复现验证

在仓库根目录使用 JDK 21、已打包的 J 和隔离 Docker 镜像，T 为 tests/fixtures/workspace。

- `python3 $T/capture_selection.py $J` 对四个产品分别检查自动与指定路径的指纹、未知路径拒绝、仅全量拒绝及能力 API。
- `python3 $T/verify_capture.py $J` 中的 MariaRowProbe 验证 MariaDB 11.4 的路径选择、增删改、恢复与错误位点拒绝。
- `python3 $T/hbase_wal.py $J` 与 `python3 $T/hbase_workspace.py $J` 分别验证 WAL 与发布表，交叉指定路径时须拒绝。
- `node --test tests/ui/console.test.mjs` 覆盖创建向导切换产品、语言、模式及配置序列化。已有任务的路径变更不能原地复用日志。
- `python3 $T/psync_recovery.py` 在 Redis 7.4.2 单机实测基线、删除、事务、过期、断线续读、同一复制 ID 下积压区溢出和错误复制 ID。任务级恢复另见下文。

WS-67 至 WS-73 各自需要目标回读、故障恢复及来源校验，未接入的路径不对用户开放。WS-75 汇总逐产品证据，保留实库发布门槛。

## WS-67 · TiDB 8.5.4

将 source.captureRouteId 设为 TICDC_OPEN_V1。省略时仍使用同事务变更表。管理员在采集进程设置以下 JVM 属性，其中 sample 是 source.clusterId。每个标识专用于一个受信任的源和一张表。只给该采集进程分配对应主题的读取和元数据权限。

- rivomesh.ticdc.sample.brokers 指向 Kafka 引导地址，security 默认为 SSL，测试网络使用 PLAINTEXT。
- rivomesh.ticdc.sample.topic 指向专属非压缩清理主题，要求连续偏移和固定分区，保留时间覆盖停机及基线读取。使用 Open Protocol v1 和完整新旧镜像，禁用仅键删除、消息裁剪及格式转换。
- rivomesh.ticdc.sample.epoch 是运维指定的变更流代次。必须先启动覆盖该表的 changefeed，再启动任务。重置、跳过历史、变更过滤或更换源时轮换代次并重建基线。主题本身无法证明上游过滤覆盖率。

范围为单张主键表，有符号整型及 utf8mb4 varchar，基线至多 10000 行。先读取各分区尾位置，再在同一个可重复读事务获取表数据及 TSO。按分区最低 resolved-ts 释放完整事务，断点包含来源、主题身份、代次、结构、提交 TSO 与未完成记录的最早偏移。两分钟无水位进展、结构变更、偏移缺口或积压超过 10000 行均停止。尚未验证生产故障切换及完整目标连接器流水线。

运行 python3 $T/ticdc_lab.py $J。隔离 PD、TiKV、TiDB、TiCDC 8.5.4 和 Kafka 3.9.2 双分区实测通过。读取基线后连续插入、更新和删除，逐笔重启读取器，通过 JDBC 临时镜像表回读。删除 Kafka 历史后拒绝旧基线。PartitionCommitBufferTest 单独覆盖跨分区乱序、同记录多次提交、重放、缺口及超限。开发验收完成，实库验证状态保留 PARTIALLY_VERIFIED。

## WS-71 · 逻辑复制

### Apache AGE

通过 source.captureRouteId 选择 AGE_PGOUTPUT_V1。pgoutput v1 专用槽仅允许一个消费者。任务校验数据库、时间线、图和标签 OID、发布范围、完整行标识和槽的保留状态。启动时若源端已确认位置超过任务日志位置则拒绝恢复。运行中拓扑采样允许本任务已写入日志的确认位置领先于旧采样。初始扫描在固定表集合上短暂持有 SHARE 锁，固定可重复读视图后释放。按事务解码，只有任务日志持久化后才推进复制槽。数据库身份或时间线改变时停止，未实现主备自动接续。

每个图最多 128 个标签表，单帧最多 1 MiB，单笔最多 8 MiB，属性限 JSON 对象且不超过 65536 个字符。暂不处理 DDL、TRUNCATE、未展开的 TOAST 值或过滤发布。复制槽可能在空闲期积压 WAL，运维须监控保留空间。配置步骤见[部署手册](../../zh-CN/console-and-deployment.md)。

- python3 $T/age_logical.py $J 运行打包后的 Java 解码器、读取器与 PipelineEngine。测试逐帧截断、目标端快照回读、中文修改、停机修改、重启续读、删除、日志提交失败重投以及复制槽历史缺口。

- python3 $T/age_logical.py 在 AGE 1.6.0 PG16 使用 pgoutput、显式标签表发布和 REPLICA IDENTITY FULL，解码顶点、边和 agtype，在静止基线后校验中文属性更新与级联删除。探针将数据和提交结束 LSN 原子写入同一容器中发布范围外的 PostgreSQL 表。主动回滚最后一笔删除，确认镜像仍有四行，再从未确认的复制槽重读两次，核对最终只剩 seed 和 two 后才确认。
- python3 $T/vendor_logical.py kingbase 在 V009R001C001B0025 使用 decoderbufs，核对主键、字段值、删除和三次提交。该镜像未安装 pgoutput。
- python3 $T/vendor_logical.py gbase8c 在 V6 S1.3.0B19 验证 mppdb_decoding，核对事务起止、CSN 与完整前后行。
- 两个厂商探针均在测试表显式设置 REPLICA IDENTITY FULL，覆盖整数主键、中文 varchar、删除旧值。SQLite 镜像模拟删除落盘失败，关闭后重开并重放两次，核对最终状态和提交位置后才确认复制槽。
- python3 $T/vendor_logical.py kingbase gbase8c --pipeline "$J" 另用正式任务验证共享锁基线、同事务新增与中文更新、回滚、停机写入、删除、PostgreSQL 回读、日志失败重投、旧断点及行标识降级拒绝。仅支持专库单表，主备切换仍为发布门槛。

## WS-68、WS-70 · 交错事务恢复

OceanBase 的 SDK 和诊断工具分别验证。设置 OB_CDC_RPM 和空目录 OB_CDC_SDK，在 Linux ARM64 Docker 中预拉取 `gcc@sha256:e56b7ce32fedffbaa1646113c482ec411079e577e1f59b5017c61670802d49e1`，再运行 `bash "$T/build_oceanbase_sdk.sh"`。保留两个环境变量运行 `python3 "$T/oceanbase_cdc.py"`。程序直接调用 libobcdc 的 next_record，核对 DML 及事务边界的租户编号、提交时间和前后行。跨两个范围分区插入后在同一事务更新和删除，回滚第三笔写入，再插入结束标记。整秒起点曾在同秒建表后重放超时，不能依靠心跳判定恢复成功。[本轮独立 SDK 验证](oceanbase-scn-evidence.json)使用微秒接口 init_with_start_tstamp_usec，以第一笔提交时间向下取整到微秒再减一微秒作为重叠起点，逐笔比较三次提交及全部行值。厂商配置接口使用旧版 libstdc++ ABI，需用更新后的脚本重建探针。隔离租户设 undo_retention=600，按[闪回查询](https://en.oceanbase.com/docs/common-oceanbase-database-10000000003453519)对每笔提交的 SCN−1 和 SCN 分别读取两分区可见行，六次结果与预期一致。未验证同时间戳并列提交和多租户切换。租户编号来自当前测试会话，库外写入用于验证库过滤，未验证不同租户并行写入。该用例不把时间戳当作唯一 SCN。取消 OB_CDC_SDK 后运行原有诊断工具用例。


Db2 Community 11.5.9.0 在 ARM 主机的 amd64 容器完成实例创建，数据库管理器本轮复测仍报 SQL1042C，db2diag 记录 sqloWaitIPCWaitPost 超时。未建成 fixture 数据库。经许可后可运行 python3 $T/db2_native_log.py --accept-db2-license --layout-only。实测使用镜像 SDK 头文件编译二进制头解析器，正确识别合成的删除记录、事务号和两段 LRI，拒绝截断载荷。将 --layout-only 换成 --jar "$J" --overlay 将尝试创建可恢复数据库、预编译 db2log.sqc、校验两次日志读取和回滚。正式日志部分未通过实库验证，不据此开放采集。

InterleavedLog 接收由厂商读取器解码并排序的记录，使用调用方提供的下一位置，不假设 SCN 或 LRI 连续自增。未结束的工作单元会把重读位置保留在最早一行，已完成的事务按提交位置去重。提交键必须全序，不能直接使用有并列值的时间戳。支持整笔回滚及回滚至指定保存点。保存点与行共享内存计数上限，回滚保留选中的保存点并废弃内层标记。解码器必须提供稳定且不重复的标识。已用模拟记录验证重启和交错提交，厂商日志解码仍待接入。

运行 ./build/maven -o -B -pl :rivomesh-connector-api test 和 python3 $T/log_boundaries.py $J。后者还用打包的 InterleavedLog 验证同一 SCN 的不同提交、交错事务、保存点、恢复位置、错误来源和归档缺口。Db2 补测跨有符号边界的双段模拟游标、非连续下一位置、长事务回滚和换链拒绝。分析库共用分片模型验证慢分片阻塞、单条传输记录包含多笔提交、同笔跨分片更新和新增、未确认删除重放、跳号拒绝。这些测试只覆盖归一化后的协议。实际接口的覆盖范围见下文，Db2 的真实行镜像解码仍待验证。保留旧路径。

[OceanBase CDC 架构](https://docs.oceanbase.com/oceanbase-database/V4.2.2-overview-of-cdc) 中的 obcdc 和 oblogproxy 需与实际版本匹配。本轮使用独立的 [OceanBase CE 4.4.2.1 aarch64 CDC RPM](https://mirrors.oceanbase.com/community/stable/el/8/aarch64/oceanbase-ce-cdc-4.4.2.1-101000022026051219.el8.aarch64.rpm)。设置 OB_CDC_RPM 为本地包路径后运行 python3 $T/oceanbase_cdc.py。校验 SHA-256 后在临时容器运行 obcdc_tailf。验证 test.grid 的两个分区、库外过滤、回滚、更新前后值、删除旧值和按首笔提交时间回放。时间以微秒传入，首笔可重现。诊断输出只用于验收，不能代替原生日志客户端或证明跨租户隔离、SCN 完整性及主备切换。对 [Db2 11.5 db2ReadLog](https://www.ibm.com/docs/en/db2/11.5.x?topic=apis-db2readlog-read-log-records) 应使用读取结果提供的下一位置。不能用最后一条记录的偏移加一代替。

## WS-69 · Redis 7.4.2

运行 python3 $T/psync_recovery.py，需 JDK 21。将 Redis 实际输出的 RESP 记录交给 Java RedisReplicationStream，校验 SET、离线删除、MULTI/EXEC、PEXPIREAT、到期删除及下一字节位置。每笔都截断最后一字节并确认无法发出提交。RedisStringRdb 已实测 RDB 0012 的字符串、整数、LZF 压缩、绝对过期时间与损坏校验拒绝。使用 python3 $T/redis_psync_source.py $J 验证读取器与 PostgreSQL 17.12 任务。自动模式沿用 rm_feed_redis_strings，指定 APPEND_FEED 也使用旧路径。指定 REDIS_PSYNC_V1 后禁止回退。

**适用范围**。PSYNC 需要整个实例的复制权限。仅支持专用 Redis 7.4 非集群主库，连接地址选定唯一逻辑库。默认只接收字符串。可用 `-Drivomesh.psync.sample.type=hash` 选择纯 Hash 模式，要求 RDB 类型 4，使用 HSET、HMSET、HDEL 及通用删除和过期命令。目标 redis_hashes 的 redis_value 为按 Base64 字段排序的 JSON 对象，字段和值均使用 Base64。每键最多 10000 个字段。更换类型需建立新基线。集群、跨库、混合类型、listpack、未知命令和不匹配的复制 ID 都会阻止继续采集。支持 SET、SET PXAT、DEL、UNLINK、PEXPIREAT、PERSIST、MULTI 和 EXEC。单行最多 1 MiB，所有键值合计最多 4 MiB，最多 10000 个键。RDB 最高 8 MiB，接收长度前缀和校验和，不接收 EOF 标记模式。

**进程参数**。将下列属性中的 sample 换成 source.clusterId。配置的账号必须能读取 INFO 并使用 PSYNC 和 REPLCONF。

- rivomesh.psync.sample.endpoint 必须与任务的 Redis 地址完全相同。远端仅接受 rediss，明文仅允许 127.0.0.1。
- rivomesh.psync.sample.directory 指向采集进程独占的持久化目录，权限 0700。目录包含明文等价的键值和过期时间，使用加密卷并限制备份访问。目录必须随日志一同保留，不能用空目录恢复。

**故障行为**。先持久化每笔事务的状态镜像，再写入任务日志。断点包含 SHA-256、复制 ID、下一字节、会话和源标识。成功提交后删除上一笔中间镜像，保留当前快照基线。首次快照、拓扑检查和续读均核对 INFO replication 的当前主库复制 ID。复制 ID 改变、丢失或损坏的镜像、积压历史缺口均拒绝恢复，需要新基线。保留的基线及失败遗留文件只能在对应任务退役后清理。该实现每笔重写有界镜像，尚未验证高吞吐场景或跨节点故障切换。

## WS-72 · 厂商日志接口

GBase 8s V8.8_AEE_3.6.3_3X2_1_783c8d 的隔离镜像带有 syscdcv1.sql。python3 $T/gbase8s_cdc.py 在新容器内安装系统库、开启测试表完整行日志、建立采集会话、注册两列、以起始 LSN 0 激活会话、停用并关闭。现有用户连接不执行安装。追加 --records 后通过厂商 JDBC SmartBlob 读取版本 66 的二进制帧，核对三个提交事务和一个回滚事务的事务号和递增位置、整数主键及 varchar 内容，覆盖新增、更新前后值和删除前值。断开 JDBC 并重新连接，从首笔事务起始 LSN 激活新会话，逐帧核对所有事务的 LSN 和行值，由接收端按已确认的提交 LSN 去重。回滚更新也输出前后镜像，遇到类型 3 丢弃暂存状态。重放时确认之后的删除使用已提交的值。第三个会话使用无效起点 LSN 1，实测激活返回 -83722。该拒绝用例没有模拟已归档日志的实际回卷。仅限该测试表布局。日志回卷和许可范围仍需核实。

DM8 对同一批归档重复挖掘，核对三条语句和对应 SCN 的稳定性。按 XID 保存待提交记录，丢弃回滚更新，用提交 SCN 排除已处理事务并在隔离 SQLite 中逐笔检查目标行。DM8 rev288894 使用 python3 $T/dm_log_probe.py。默认 ARCH_MODE 为 N，系统包包含 ADD_LOGFILE、START_LOGMNR 和 END_LOGMNR。仅在一次性 Docker 卷中切换归档模式并设置 RLOG_APPEND_LOGIC，测试完成后清除卷。实测归档读取到三笔提交的新增、修改和删除。该版本返回的 SEG_NAME 为空，测试按固定表的 SQL_REDO 校验。正式接入仍需验证通用对象身份、并发事务、归档轮换与缺口。参见[达梦 DBMS_LOGMNR 包](https://eco.dameng.com/document/dm/zh-cn/pm/dbms_logmnr-package)。

Oscar V8.0.251217 在 python3 $T/oscar_matrix.py --log-catalog 查询到 SYS_CDC 的源表、变更表、主键、过滤条件和 DDL 等字段，未查到匹配逻辑订阅名称的系统过程。不能由目录结构推断变更表的提交次序或保留能力。

HANA Express 2.00.089.06.1792503220 在本机 amd64 隔离容器通过。经许可后运行 python3 $T/hana_matrix.py "$J" deploy/development/drivers/ngdbc-2.25.9.jar --agree-to-sap-license --rosetta。实测 HXE 行表、列表 CRUD 和精确小数分页，事务变更表全量衔接有序增删改、恢复与断点缺口，以及目标端快照、回放、回滚、更新、删除和重启。可见 M_LOG_BUFFERS、M_LOG_SEGMENTS、M_REMOTE_SUBSCRIPTIONS、M_SERVICE_REPLICATION、M_SYSTEM_REPLICATION、M_TRANSACTIONS。[SAP SDI 概述](https://help.sap.com/docs/HANA_SMART_DATA_INTEGRATION/bf2f0282053648f8a1ef873e65ded81a?locale=en-US) 说明远端适配器可向 HANA 输送变更，不能据此认定 HXE 允许将自身事务日志导出到外部消费者。仍需核实版本和许可。

## WS-73 · 分析库

[开发验收记录](analytical-evidence.json)涵盖五种产品现有的 PUBLISHED_APPEND_V1 路径。原生接口审查与发布表恢复分开验收。按本地兼容验收范围完成开发项，未开放新的原生日志模式。下列限制保留为发布门槛。

| 产品 | 原生接口核对 | 当前可靠路径 |
|---|---|---|
| Doris 4.1.3 | [UpsertRecord](https://github.com/apache/doris/blob/4.1.3/fe/fe-core/src/main/java/org/apache/doris/binlog/UpsertRecord.java) 提供提交序号、分区和行数变化，单凭该记录不能重建删除前镜像 | 发布完整行，协调端按全局批次读取 |
| StarRocks 3.5.8 | [BinlogReader](https://github.com/StarRocks/starrocks/blob/3.5.8/be/src/storage/binlog_reader.cpp) 的 Duplicate Key 分支填充 INSERT，不能证明捕获更新和删除 | 发布完整增删改，避免从插入推断删除 |
| Hive 4.0.1 | [WriteEventInfo](https://github.com/apache/hive/blob/rel/release-4.0.1/standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift) 提供写入 ID 和文件信息。[压缩清理](https://hive.apache.org/docs/latest/user/hive-transactions/)可能移除旧增量文件 | 独立保留发布历史，不能依赖元数据通知恢复前镜像 |
| ClickHouse 25.3 | 实测 mutation、轻量删除和物化视图，详见下文 | 单节点两个 MergeTree 分表合并读取，实测缺片拒绝、补齐恢复和目标镜像回读 |
| GBase 8a 9.5.3 | 实测协调端日志配置，详见下文 | 协调端读取业务发布表，不推断数据节点的日志顺序 |

上游须冻结全量基线，为每批分配连续全局序号和唯一行号，声明跨分片总行数，完整发布后才能推进头位置。更新提供前后镜像，删除提供前镜像。不能满足这些条件的表不可用此路径。分片重建或重新发布须更换 epoch。同一读取器同一 epoch 内，头位置即使仍高于持久断点也不得回退。发生 SOURCE_LOG_GAP 时停止，核对来源与分片，补齐原批次后按原断点重试。缺失历史不可恢复时重新建立全量基线。

复测命令为 `python3 tests/fixtures/workspace/analytical_routes.py "$J" /tmp/analytical.json`。可用 --sources 指定三个已下载的厂商源文件所在目录，校验版本摘要。8a 测试需要镜像既定的网络地址。五种产品均使用 H2 模拟两个分片、乱序到达、缺行、重复、更新后中断、事务回滚、删除、提交回执丢失、重放、头位置倒退和来源替换。目标为测试镜像表，未验证厂商生产目标或真实多机故障切换。发布前仍须逐产品验证真实分片、副本切换、日志保留和业务发布端一致性。


python3 $T/clickhouse_mutation.py 在 ClickHouse 25.3 MergeTree 实测，初次插入后两表一致。同步完成 UPDATE 和 DELETE 后物化视图仍保留两条原记录。删除不存在的键也会生成已完成的 system.mutations 记录。元数据无法提供受影响的完整行。同步执行轻量 DELETE 并应用删除掩码后，源表为空，视图依然保留原值。再次插入相同主键后，视图同时出现原值和新值。该方案不满足变更捕获条件。Doris、StarRocks、Hive、GBase 8a 仍需逐产品实测日志、删除和跨分片恢复。

### GBase 8a 协调节点

独立运行 `python3 $T/gbase8a_log.py` 或在 --live 后增加 --gbase8a。镜像启动依赖预置节点地址，本轮使用镜像原地址 172.17.0.5 和 start 入口。确认 vc1 节点映射初始化后，9.5.3.28.12509af275af 返回 log_bin OFF、binlog_format STATEMENT，SHOW BINARY LOGS 返回 1381，SHOW MASTER STATUS 返回 1064。证据限该镜像协调节点，不能推断其他版本或数据节点没有可用日志。保留原有增量路径。

### Doris 版本约束

[Doris 5.0 增量查询](https://doris.apache.org/docs/dev/data-operate/incremental/incremental-query/) 仍属实验能力，不能套用到现有 4.1.3 验收环境。DETAIL 在历史过期时可能从保留窗口开始，必须在查询前独立证明覆盖范围。MIN_DELTA 合并同键变化，不能用来证明逐事务重放。调试用 [CHANGELOG](https://doris.apache.org/docs/dev/sql-manual/sql-functions/table-valued-functions/changelog/) 与增量查询的删除操作码不同，解码器不能共用同一张操作码表。

## WS-75 · 回归证据

按上节构建 SDK，设置 OB_CDC_RPM 和 OB_CDC_SDK 后运行 python3 $T/native_qualification.py $J /tmp/ws-native.json --live --gbase8a。HANA 需另传 --hana-driver 和对应驱动路径、--agree-to-sap-license，ARM 上增加 --rosetta。--accept-db2-license 仅运行 SDK 合成帧测试。仅在分别接受许可后传入这些参数。缺少镜像或 RPM 时可以分别执行子项，完整开发检查要求所有已定义探针通过。脚本记录制品 SHA-256、验证范围、探针以及每项结果。一项失败后继续跑其余探针并最终返回非零。省略 --live 时只跑本地模型和配置准入，跳过的探针单列。该报告是开发证据，不作为发布批准。真实目标流水线、生产故障切换及尚未接入的产品仍需补验。

[本轮分路径开发验证](native-capture-evidence.json) 与应用制品摘要绑定。DM 的归档 SQL 和 Oscar 的目录探测只证明相应接口存在。制品在验收期间变化时本次记录无效。

### 恢复补测

[补测记录](native-recovery-20261223.json)与本轮分析库构建绑定。使用 `python3 "$T/native_qualification.py" "$J" /tmp/subset.json --live --scripts log_boundaries.py capture_selection.py test_db2_native_log.py gbase8s_cdc.py` 复测。格式 2 对已通过的检查保留输出摘要和命中断言，未运行项保持 SKIPPED。部分运行不能通过全套检查。Db2 仅验证合成日志，拒绝错误的工作单元长度、非规范 LRI 和未知行操作。GBase 8s 实测断线重连后回滚记录不会污染后续删除前镜像。

### 逐产品开发证据

运行 `python3 $T/native_coverage.py "$J" /tmp/ws-native.json` 核对制品 SHA-256 并查看 16 个产品各自的验证范围及下一项检查。未执行的已有探针标为 SKIPPED，没有对应原生路径探针的产品标为 MISSING。PASS 仅针对所列范围，负向对照通过表示已复现不满足要求的行为。脚本退出成功只表示当前开发探针完整通过，发布资格仍为 false。

|范围|验证证据|仍缺少|
|---|---|---|
|OceanBase|厂商 CDC 跨分区事务、闪回 SCN 及微秒回放|真实双租户并发、正式任务|
|Db2|打包后共用事务处理模拟，覆盖相同 SCN 的提交排序、未完成事务、保存点、错误来源和归档缺口|原厂接口与采集器|
|TiDB、Redis、Apache AGE|实库读取与恢复，Redis 和 AGE 经任务写入 PostgreSQL 后回读|主备切换后连续采集|
|KingbaseES、GBase 8c|真实复制槽到 PostgreSQL，失败重投及断点校验|故障切换|
|GBase 8s、DM、Oscar|分别验证三笔事务行值和断线续读、归档 SQL 和目录|归档回卷、通用解码或订阅|
|ClickHouse|验证两种候选方式无法提供可靠删除行|可靠增删改源|
|GBase 8a|协调节点二进制日志处于关闭状态|数据节点行级日志与恢复|
|HANA|实库监控视图、事务变更表和目标回读|受支持的日志导出接口|
|Doris、StarRocks、Hive|暂无本轮原生日志探针|产品接口与恢复验证|

## WS-68、WS-70、WS-72 开发验收范围

按获准的本机兼容模拟口径验收。开发完成不改变连接器目录的可选采集路径。只有通过真实环境验证的路径才能作为正式任务开放。工作区 SQL 读写与日志采集分别计证。

- 共用 LogDelivery 绑定产品、集群、源标识、表结构和代次。用提交坐标和行序号生成事件 ID，接收端成功返回后才推进位置。NativeDelivery 在 H2 内将前镜像比较、写入和回执放入一个事务，第二笔强制回滚，再用回读的第一笔位置恢复，验证重放内容和最终行。
- OceanBaseCdcReader 接收 CE 4.4.2.1 的 libobcdc 探针导出的单租户、单表完整 UTF-8 行。跨分区新增、更新和删除与 SCN 前后六次闪回查询对照。微秒起点回退一微秒，必须再次看见已提交 SCN。注入异租户行和删除重叠区间均拒绝。未覆盖真实双租户同时写入、同 SCN 多事务、DDL、长驻代理和生产任务注册。
- Db2LogReader 校验两段无符号 LRI、下一位置、日志链、工作单元和行操作。使用 [SDK 合成记录](db2-sdk-delivery.json) 经 IBM 11.5.9.0 头文件编译的 C 解析器输出两轮记录头，再送入打包的 Java 读取器。下一位置和测试行镜像来自固定样本。工作单元回滚、更新后删除、断点恢复、换链拒绝和归档位置过旧均属模拟。真实数据库管理器在 ARM 上启动失败，SQL1042C。仍须在兼容主机验证 db2ReadLog、真实行镜像与归档轮换。许可只用于本轮隔离验证。
- Gbase8sLogReader 处理上述厂商实库的 v66 帧，仅支持固定的 id integer 和 note varchar(40) 投影，校验元数据、事务号、成对前后镜像和 LSN。达梦只执行白名单测试表的确定语句。Oscar 仅核对 SYS_CDC 目录，HANA 沿用前述旧版独立证据，二者均维持已有变更表路径。HANA Express 需单独接受 SAP 许可。达梦、Oscar 和 GBase 8s 使用本地隔离镜像，未验证商业部署授权或日志再分发权。
- WS-75 第三版报告同时校验制品摘要、场景、断言和输出摘要。按范围补测时可传多次 `--scope`，未执行项保留 SKIPPED。不得跨制品合并，任何子集通过都不等于故障切换验收通过。

复现 Db2 的 SDK 合成用例需本机已有镜像和许可确认，运行 `python3 "$T/native_qualification.py" "$J" /tmp/sdk.json --live --accept-db2-license --scripts db2_native_log.py`。其余场景设置前述 OceanBase 两项环境变量，运行 `python3 "$T/native_qualification.py" "$J" /tmp/delivery.json --live --scripts log_boundaries.py test_db2_native_log.py capture_selection.py oceanbase_cdc.py gbase8s_cdc.py dm_log_probe.py oscar_matrix.py`。

[本轮接收端证据](native-delivery-20261223.json)及独立 SDK 报告对应制品 `77bb8006dab378da385b073c42af7927aba521e9998300d5d38230d6590af6b5`。本次通过范围为共用重放模拟、Db2 兼容模拟、选择性开放检查、GBase 8s 重放、达梦归档、Oscar 目录和 OceanBase SDK。厂商诊断工具场景由独立的早期探针覆盖，未计入该批次。后续 GaussDB 建连重试版本必须独立核验，不能复用本批发布结论。

### WS-75 · 3eda33e8 本地兼容验收

[21 条路径](ws75-3eda33e8/matrix.csv)覆盖 WS-67 至 WS-74 涉及的 16 个产品。按已确认的开发范围，允许本地模拟，厂商环境核验保留为发布条件。三个层次分别记录。

1. [共享接收层](ws75-3eda33e8/journal.txt)对运行包中全部 40 条组合路径使用合成行和基线。以同一路径身份写入插入、修改、删除，第二次提交后丢失确认。替换持有租约的进程，拒绝原进程提交、错误代际和错误路径，重放并重开持久日志，核对序列和最终行。这里从解码后开始，不涉及厂商协议或实库主备倒换。
2. [共享变更表适配器](ws75-3eda33e8/outbox.txt)使用隔离 H2 节点，检查快照、重连、备用落后、清理缺口和源身份变化。[分析库模拟](ws75-3eda33e8/analytics.txt)覆盖五个产品的分片、回滚、重放和换源。
3. [独立探针](ws75-3eda33e8/probes.json)按脚本、范围和参数区分。history 保留失败与重试。对应产品的探针不代表每条路径完成实库回放。OceanBase 诊断工具和 SDK 分开，Db2 仅有合成 LRI，Oscar 仅查目录，ClickHouse 是反例，GBase 8a 仅检查设置。没有独立探针时保留 MISSING。

从仓库根目录使用 Java 21 运行以下命令。输入报告按尝试顺序传入。SKIPPED 不覆盖先前结果。第二条命令仍按原完整探针条件返回退出码。本批 localCompatibility 为 true，completeProbeSuite 和 releaseQualified 均为 false，缺本制品 Db2 SDK 布局和 HANA 实例检查。发布前还需逐产品完成 remainingVendorCheck，包括 OceanBase 双租户与正式任务、Db2 真实日志与归档恢复、厂商主备倒换。不得据此升级正式采集能力。

```sh
python3 tests/recovery/qualify.py "$J" "$OUT"
python3 tests/recovery/evidence.py "$J" "$OUT" "$FIRST_REPORT" "$RETRY_REPORT"
python3 tests/recovery/test_evidence.py
```

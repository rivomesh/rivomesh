# T-FD-30 · 同构 Worker 实库复测

2026-12-30 的开发状态见[开发验收与实库发布记录](release-tests.md)。下文按原制品保留 Worker 实测结果。

2026-12-29，本机隔离环境。候选包 `f7893b0f94de6b6ddd7f7f3023748ed69219a6f4761e26d578fa7da170eca424`，回退包 `271b31021a01e02d55ea71fafdc7defe8f7e65dc418a1fb5aa8eeb77f7f86968`。本包独立计数，[上一批](release-recheck.md)保留。未部署。

## 两个定位结果

- 达梦在同一实例分 schema 测试触发 `SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP`。复测采用不同端口的两个临时 DM8 实例，保持回环保护。目标数据目录用 tmpfs，退出时销毁。
- GBase 8s 以前只接受 MySQL 来源。通过配置检查之后，建表准备又限定 InnoDB。两个判断都留在产品的 `Gbase8sProfile`，增加 GBASE_8S 来源及表引擎。继续要求元数据和业务表在同一个带日志的目标数据库，拒绝未知引擎和新旧回执保留名。源库 fixture 和目标库 fddest 独立。

## 验收方式

使用 JDK 23，执行 `./build/maven -o -Dmaven.test.skip=true package`，将运行包另存为 `target/fd13/candidate.jar`。执行 `bash tests/fidelity/release/contracts.sh target/fd13/candidate.jar`，11 个合约测试通过。实库命令和摘要见[独立索引](release/f7893b0f/index.json)。

1. JDBC 行接口依次执行插入、更新、删除和重开。达梦、GBase 8s 另注入有损更新，检查拒绝后仍能读到原值。
2. Worker 单独测试。变更表使用整数主键与整数值。在日志落盘和目标提交两个位置分别强停，必须得到退出码 81、82 和相同快照 ID。用独立 JDBC 读业务表和回执。恢复结果不能外推到每一种厂商原生列或其他采集路径。
3. 执行 `python3 tests/fidelity/release/matrix.py target/fd13/candidate.jar docs/sdd/022-connector-fidelity/release/f7893b0f`。全量门禁未通过时退出码为 1。

## 首批结果

首批 4 条路径执行 20 格，19 格通过、1 格阻塞。全量清单为 72 条路径、329 格，首批结束时另 309 格缺证据。归档错误和缺失前置任务均为 0，发布未放行。Kingbase 两条为复验，达梦变更表为新增五项通过路径。

|路径|实测结果|
|---|---|
|[KingbaseES 变更表](release/f7893b0f/live-KINGBASE-TRANSACTIONAL_OUTBOX.txt)和[原生槽](release/f7893b0f/live-KINGBASE-KINGBASE_DECODERBUFS_V1.txt)|各 5/5。变更表回执 1、2、3，原生槽回执 1、3、4。|
|[达梦变更表](release/f7893b0f/live-DM-TRANSACTIONAL_OUTBOX.txt)|5/5。候选、旧版、候选依次读回 11、12、13，指纹与世代稳定，回滚排除、提交插入和删除后回执到 5。|
|[GBase 8s 变更表](release/f7893b0f/live-GBASE_8S-TRANSACTIONAL_OUTBOX.txt)|4/5。候选包恢复后读回 11、12、13，排除回滚键 9，插入再删除键 2，回执到 5。[独立回退](release/f7893b0f/rollback-GBASE_8S-TRANSACTIONAL_OUTBOX.txt)在候选已写回执 1 后，旧包报 GBASE8S_ONE_LOGGED_DATABASE_REQUIRED。旧版 JDBC 行接口可读写不代表旧版 Worker 能启动。|

GBase 8s 回退需使用包含同构准入修复的可回退版本，再以不同候选制品实测原日志和原回执续传。本次没有修改旧包、改写旧任务来源、重置日志或降低门禁。DM LogMiner、GBase 8s CDC V66 的同构 Worker 见下方独立复测。

## 原生日志及版本切换续测

同一候选包 [f7893b0f 续测索引](release/f7893b0f/native.json)。表中的回执是目标端 `stream_seq`，与源端 SCN、LSN 分开核对。两次强停都要求快照 ID 与行数一致。涉及厂商类型的 JDBC 逐列回读和 Worker 的整数键、文本值测试分别执行。

|路径|实测结果|
|---|---|
|[达梦 LogMiner](release/f7893b0f/live-DM-DM_LOGMNR_V1.txt)|5/5。源和目标为两个临时 DM8 实例。按归档起点和基线提交 SCN 恢复，验证回滚、过期首段移除后重叠校验与错误前缀拒绝。候选、旧版、候选三轮回执为 4、6、7。|
|[openGauss 逻辑复制](release/f7893b0f/live-OPENGAUSS-LOGICAL_REPLICATION.txt)|5/5。7.0.0-RC3，两个 PG 兼容数据库。全行镜像和发布配置，回滚键未落入目标。旧版应用离线更新和删除，切回候选包继续写入，槽名不变，回执 1、3、4。|
|[GBase 8s CDC V66](release/f7893b0f/live-GBASE_8S-GBASE8S_CDC_V66.txt)|4/5。全行日志、断线重投及无效 LSN 拒绝通过。候选包三轮回执 1、3、4。[独立回退](release/f7893b0f/rollback-GBASE_8S-GBASE8S_CDC_V66.txt)在回执 1 后由旧版拒绝目标映射，与变更表路径相同。|
|GBase 8c [原生槽](release/f7893b0f/live-GBASE_8C-GBASE8C_MPPDB_V1.txt)及[变更表](release/f7893b0f/live-GBASE_8C-TRANSACTIONAL_OUTBOX.txt)|各 5/5。原生槽回执 1、3、4，变更表回执 1、2、3。|
|[TiCDC Open Protocol](release/f7893b0f/live-TIDB-TICDC_OPEN_V1.txt)|5/5。TiDB、TiKV、PD、TiCDC 及 Kafka 实例。常规和类型样本各强停两次，检查回滚、停机更新删除、过期位点拒绝、无符号最大值、BIT、二进制、微秒及 NULL。|

### 行接口复测

- [Oracle](release/f7893b0f/live-ORACLE-TRANSACTION_LOG.txt)、[SQL Server](release/f7893b0f/live-SQLSERVER-DATABASE_CDC.txt) 各通过反例、独立回读和 JDBC 行接口版本切换。本轮另以 [Oracle LogMiner](release/f7893b0f/worker-ORACLE.txt) 和 [SQL Server CDC](release/f7893b0f/worker-SQLSERVER.txt) 跑通同产品 Worker。两处断点复用原快照，候选版插入、旧版更新和删除、切回候选版继续插入，独立查询核对结果及回执。Oracle 的临时数据目录位于 tmpfs，实测将该容器内存上限由 5 GiB 提高至 7 GiB。
- [GaussDB PG → PostgreSQL](release/f7893b0f/FD-06-GAUSSDB-POSTGRESQL.txt) 通过正例、反例和回读，包含大文本、十进制、二进制、数组、JSONB、时间及 NULL。[独立索引](release/f7893b0f/cross.json)记录本包实际执行的三个检查。未验证跨库 Worker 恢复及版本切换。
- [GaussDB 同构](release/f7893b0f/live-GAUSSDB-LOGICAL_REPLICATION.txt) 的 JDBC 行接口通过反例、独立回读和版本切换，仍缺原生日志正例及 Worker 恢复。

## 同包补验

[逐路径矩阵](release-worker-matrix.md)按制品独立生成。执行 `python3 tests/fidelity/release/matrix.py target/fd13/candidate.jar docs/sdd/022-connector-fidelity/release/f7893b0f --markdown` 可重现，移除 `--markdown` 输出 JSON。任一未通过项使进程返回 1。原包、回退包和后续开发部署各自保留摘要，不互相补证。

- [复测索引](release/f7893b0f/rerun.json)引用本轮实际重跑的日志摘要。各用例保留原检查项、命令、输入及预期，回退包使用 `271b3102`。仅登记候选包覆盖的断言。消息工作区按子程序复跑，先前执行到 RabbitMQ，EMQX 及后续协议的独立重试见[分段记录](release/f7893b0f/rerun-messages-message_tail-classic-artemis-rocket-ibmdir-ibm_retry.txt)。
- 已通过 Redis 两条路径、MongoDB、AGE 两条路径、Elasticsearch、OpenSearch、Qdrant、CSV、Parquet、Kafka、Pulsar、其余九条消息路径、四条跨产品消息映射。控制面及工作区四项、预留契约五组均通过。
- PostgreSQL、MySQL、MariaDB 双路径、Percona、TiDB 双路径、OceanBase 双路径、H2 五项通过。OceanBase 原生路径使用独立 SDK 与类型样本，和变更表路径独立计数。
- [阻塞索引](release/f7893b0f/blocked.json)记录 ClickHouse、Cloudberry、NebulaGraph、HBase 两条路径的 Worker 在日志持久化断点前拒绝配置。独立投影、插件或业务视图测试不能替代同构恢复。GBase 8s 两项回退仍由旧版拒绝。
- [配置检查](release/f7893b0f/admission.txt)显示 Greenplum、Doris、StarRocks、Hive、GBase 8a 的源目标配对被拒绝。Greenplum 临时实例查询版本两次超时。配置检查与模拟行接口不计实库通过。
- 本地隔离环境缺少 PolarDB 专用主库。Db2 Community 11.5.9.0 初始化等待超时，Oscar 首轮认证失败，后续见下文。未使用业务库、其他产品或历史包替代。GaussDB 同构及跨库两条路径的缺项见上文。
- [SAP HANA Express](release/f7893b0f/blocked-HANA.txt) 已完成真实租户启动。ngdbc 2.25.9 报告 SECONDDATE 为 TIMESTAMP(19,0)，SMALLDECIMAL 为 DECIMAL(16,0)。回退包初始化时返回 NATIVE_ROW_UNKNOWN_TYPE，尚未执行候选包更新，版本切换记为受阻。

### 追加隔离实测

[本批索引](release/f7893b0f/isolated.json) 与此前候选包相同。只按实际执行的层次计分。

- [GaussDB → PostgreSQL](release/f7893b0f/isolated-cross.txt) 两个独立实例保留原表。旧包插入，候选包更新负数并置空，旧包校验 70,000 字符、二进制、数组与 JSON 后删除，候选包重开核对两表为空。仍缺 Worker 恢复。
- [Doris 4.1.6](release/f7893b0f/isolated-doris.txt) 在单 FE、单 BE 的 DUPLICATE KEY 表上通过正例、负例、独立读回、编解码升级回退。源表和目标表各有两条相同的大整数行及一条空值行，另加重复行后校验器拒绝。未覆盖 Worker 恢复。
- [GBase 8a](release/f7893b0f/isolated-gb.txt) DDL 接受 TIMESTAMP(6)，SHOW CREATE TABLE 返回 timestamp，写入 9 微秒后 MICROSECOND 返回 0。候选校验器拒绝了不一致的行。只计负例。
- Oscar 等待监听端口就绪后可用随机密码登录。冻结包的[行读回](release/f7893b0f/isolated-oscar4-clean.txt)不识别 int4 和 numeric，[同构 Worker](release/f7893b0f/isolated-ow-clean.txt) 在日志断点前被源端配置校验拒绝。
- [SAP HANA Express](release/f7893b0f/isolated-hana-only.txt) 候选包单独运行，SYS.TABLE_COLUMNS 还原别名，四阶段实际读回及有损写入回滚通过。未计 Worker 正例、恢复和升级回退。
- [Oscar 开发包](oscar-development.txt) 仅供定位。基于候选包替换 Oscar 适配器和 JDBC 行编解码后，V8 驱动的类型别名、微秒时间戳及四阶段逐字段读回通过。源 OSRDB 和目标 FDDEST 使用独立容器，日志落盘和目标提交时分别强停（81、82），重启快照 ID 相同，读回 11、12、13 后验证回滚排除、提交插入和删除，最终回执为 5。开发包摘要不同，未合并到发布矩阵。未验证旧包回退。

### Greenplum 和 HBase 复测

[本批索引](release/f7893b0f/native-18.json) 新增 6 项通过、1 项实测阻塞，原候选包及回退包不变。

- [Greenplum 6.25.3](release/f7893b0f/native-GREENPLUM-18.txt) 采用镜像内 gpstart 的正常协调节点参数 `-E` 启动，两个主分片在线。源表和目标表均保留精确小数、SQL NULL、数组内 NULL，故意删除数组内 NULL 后校验失败。旧包与候选包交替编解码并独立读取目标表。按业务行计正例、负例、回读及升级回退。[同构恢复](release/f7893b0f/native-GREENPLUM-worker-18.txt) 在首个断点之前返回 MPP_TARGET_PROFILE_UNSUPPORTED，未绕过准入。
- [HBase 2.1.3](release/f7893b0f/native-HBASE-18.txt) 以原生 Get 逐版本检查行、族、限定符、时间戳和值，同时由候选包 HBaseRest 经 Stargate 独立扫描最新版本。追加删除后为 102，WAL 写入后为 103，错误 Region 被拒绝后 103 和 102 均在，范围删除后只有 103，删除列族后为空。两条路径各计独立读回一项。插件单独执行的操作不计入应用包正例、负例、恢复或升级回退。
- Db2 Community 11.5.9.0 AMD64 隔离实例创建完成，启动数据库管理器失败（SQL1042C）。两个采集路径均未进入 JDBC 测试，保留缺证据。

### 分析库同构恢复复测

[三条开发路径的隔离实测](analytical-development.txt)单独归档。每条路径先在快照落盘后强停，再在目标提交后、日志确认前强停，退出码依次为 81 和 82。每条路径两次读取的快照 ID 与行数相同。

- Greenplum 6.25.3、Cloudberry 2.2.0 使用同一临时集群的 postgres 和 fddest 两个数据库。协调节点直接绑定事务变更表，原先按服务工厂查找时误拒。支持显式选择 TRANSACTIONAL_OUTBOX 的同产品组合任务，仍校验路由声明及打开后的实际绑定，拒绝跨产品的 MPP 写入和纯增量初始化。每次重启用 psql 独立读取目标值 11、12、13，回执序号为 1、2、3，任务指纹及代次稳定。
- ClickHouse 25.8.33.6 在 default 与 mirror 两个命名空间运行。只接受采集器明确支持的同产品 APPEND_FEED 组合任务。拒绝源库与目标业务库或回执库重叠。用 clickhouse-client 查业务视图，基线两行，插入后为三行，更新和删除后仅剩 1|a、3|changed。该协议要求上游发布完整镜像。
- 未使用旧版 Worker 回退，未将开发包记录混入 f7893b0f。完整构建及 13 个合约测试通过。

### HANA 同构任务

[HXE 实测](release/f7893b0f/hana-worker-19.txt)使用原候选包。租户启动并成功建表后，Worker 在第一个断点前返回 JDBC_TARGET_PROFILE_UNSUPPORTED。HanaTargetProvider 当前仅允许 MySQL、PostgreSQL 来源。同一 HXE 的两个 schema 也不能证明物理数据库隔离。后续需要独立租户和源目标身份核验，不能仅扩展来源名单。恢复由缺证据改为实测受阻。

### HBase 断点反例与分析库业务行

[本批索引](release/f7893b0f/native-20.json)沿用原候选包、回退包和冻结范围。

- [HBase 2.1.3](release/f7893b0f/handoff-HBASE-20.txt) 单 Region 实库中，旧版先读基线，两版交替从序列化的采集断点继续。APPEND_FEED 到序号 3、WAL_REPLICATION 到序号 5。随后在各自的下一条记录中注入列名、时间戳相同但值不同的两个单元格。候选包均以 SOURCE_LOG_GAP 拒绝，原断点未变。两条路径各计一个反例。源端交接不证明目标写入及 Worker 跨版本恢复。
- [Hive 4.0.1](release/f7893b0f/live-HIVE-20.txt) 由 HiveServer2 查询两个 ORC 分区。两条重复边界行和一条空值行在独立目标表读回一致，额外插入第四行后校验拒绝。旧包与候选包交替编解码，旧包核对候选输出。计业务行正例、反例、独立读回及行接口升级回退，未计 Worker 恢复。
- [StarRocks 3.5.8](release/f7893b0f/live-STARROCKS-20.txt) 本机 AMD64 后端启动崩溃，改用同版本官方 ARM64 镜像。DUPLICATE KEY 两条重复行和一条空值行读回一致，保留 LARGEINT 下界、十进制、数组内 NULL 和 JSON 整数 9007199254740993。多插一行后校验拒绝。与 Hive 一样只计业务行正反例、回读、行接口版本切换，未计 Worker 恢复。

### GBase 8a 原生行与 HBase 版本切换

[本批索引](release/f7893b0f/native-21.json)沿用原候选包和原回退包，新增四项。没有新增验收场景。

- [GBase 8a](release/f7893b0f/native-GBASE_8A-21.txt) 的 EXPRESS 表把输入的 9 微秒存为 0。以源表真实存储的三行为基准，旧包、候选包、旧包、候选包依次编解码，写入另一张表后用 gccli 独立重读，并交旧包校验。十进制、中文补空格、二进制、秒级时间、重复次数和 NULL 一致。计读回和行接口升级回退，保留原精度反例，完整正例和 Worker 恢复仍缺。
- [HBase 2.1.3](release/f7893b0f/native-HBASE-21.txt) 的两条路径沿用上批源端断点交接记录。本次在独立目标测试中，每个阶段依次由旧、新、旧、新四个 JVM 经 Stargate 扫描并交换持久化的最新可见单元格映像。快照和追加后为 102，WAL 写入、拒绝错误 Region 和范围删除后为 103，族删除后为空。六阶段共 24 次核验。两条路径各计断点与单元格接口升级回退一项。原生写入由独立插件完成，应用包端到端正例和 Worker 恢复仍未通过。

### 新版同构定向复测

2026-12-29，使用 JDK 23 和 `sh build/maven -o -Dtest=PipelineFidelityTest -Dsurefire.failIfNoSpecifiedTests=false package` 生成完整包，复制到 `target/fd22/full.jar`。本批摘要为 `33fdaeeb41cbc5cbf72c57a13ecbce4f56f1782cee36611584572ab0db1c592f`，回退包为 `f7893b0f`。三条路径的[独立证据索引](release/33fdaeeb/workers.json)含 15 项实测。其余 314 项没有在该包上重验。原 41 个缺口中有 3 个在新版通过，余 38 个仍须推进。此数仅用于跟踪问题，不合并不同制品的发布证据。

| 路径 | 新版结果 | 验收边界 |
|---|---|---|
|[GBase 8s 事务变更表](release/33fdaeeb/TRANSACTIONAL_OUTBOX.txt)|5/5|两次强停的快照 ID 一致，跨版本续读 11、12、13，排除回滚，插入后删除，回执到 5。|
|[GBase 8s CDC V66](release/33fdaeeb/GBASE8S_CDC_V66.txt)|5/5|原生日志断线重投、无效 LSN 拒绝、两次强停后恢复，三轮 Worker 回执 1、3、4。两条 GBase 路径的可回退基线均须支持同构来源，原 271b3102 仍不可用。|
|[StarRocks APPEND_FEED](release/33fdaeeb/APPEND_FEED.txt)|5/5|[原包拒绝同构任务](release/f7893b0f/starrocks-worker-22.txt)。新版只在显式同构全量加增量模式下允许，要求源目标库名分离。三行快照两次强停后恢复，单行更新和单行删除分别提交，重复行仅删除一份，重启后第 4 笔可见。混合批次与 DDL 仍拒绝。升级回退仅覆盖业务行接口。|

### 分析库同构恢复复测（开发包 d0101000）

2026-12-29，使用 JDK 23 执行 `sh build/maven -o -Dtest=PipelineFidelityTest,AnalyticalSourceConfigTest,DorisConfigTest,PublishedAppendSourceTest -Dsurefire.failIfNoSpecifiedTests=false package`，完整包复制到 `target/fd23/full.jar`。本批[独立归档](release/d0101000/workers.json)使用 `f7893b0f` 作为行接口回退基线，不与其他批次拼接。只覆盖显式 APPEND_FEED、同产品、全量加增量且业务目标与源库分离的路径。此测试不证明原生日志 CDC。

|路径|本批检查|实库结果|
|---|---|---|
|[GBase 8a](release/d0101000/GBASE_8A.txt)|4/5|日志落盘与目标提交后强停，恢复快照身份相同。更新、删除一份重复行、重启再插入均读回一致。EXPRESS 表把 9 微秒存为 0，精度正例仍缺。|
|[Hive 4.0.1](release/d0101000/HIVE.txt)|5/5|两次强停保留同一快照。独立回读确认更新和删除，重启再插入后仍保留一份重复行。另测 ORC 两分区、嵌套值、空值和重复数量漂移。|

按上批剩余问题跟踪，38 项中解决 2 项，余 36 项。新包独立归档 9 项通过，不替换原候选矩阵。

### 同一开发包续测（d0101000）

使用上批完全相同的完整包，与 `target/fd22/full.jar`（`33fdaeeb`）实际交替运行。[续测归档](release/d0101000/rechecks.json)包含四条路径各五项检查。两次强停分别发生在日志落盘和目标提交后，退出码 81、82，重启沿用相同快照 ID。沿用冻结清单，已通过的格子复测不重复扣减。

|路径|新增解决|实库结果|
|---|---:|---|
|[Oscar](release/d0101000/OSCAR.txt)|5|V8 驱动验证 int4、numeric、定长字符、微秒时间戳及 NULL。拒绝缺失和错位字段。独立源目标容器上，新旧新三轮读回 11、12、13，排除回滚后插入再删除，回执到 5。|
|[Cloudberry](release/d0101000/CLOUDBERRY.txt)|1|两个数据库间重启续传，回执 1、2、3，指纹与代次不变。不兼容范围分区被拒绝。|
|[Greenplum](release/d0101000/GREENPLUM.txt)|1|回执与 Cloudberry 相同。实表数组缺少 NULL 元素时拒绝。|
|[ClickHouse](release/d0101000/CLICKHOUSE.txt)|1|全量两行，追加后独立查询三行，重启后更新和删除，最终只保留 1/a、3/changed。跨版本仅验证行接口，Worker 恢复使用同版。|

按剩余问题跟踪，36 项中解决 8 项，余 28 项。开发包独立归档共 29 项通过，5 条路径齐备。原发布包的数字不变。

### GBase 8a 微秒正例（f98a2d17）

使用 d0101000 批次相同构建命令，运行包另存为 `target/fd24/full.jar`。[实库报告](release/f98a2d17/GBASE_8A.txt)及[五项索引](release/f98a2d17/workers.json)独立归档。按剩余问题跟踪，28 项中解决 1 项，余 27 项。

- 9.5.3.28 EXPRESS 原生 DATETIME 无精度后缀。新包在源、目标使用相同定义，交由适配器编解码后，gccli 在两表均读回 9 微秒、重复行、CHAR 尾空格、二进制值及 NULL。
- TIMESTAMP(6) 在此版本落库后仍只有秒级精度，不能作为微秒保真路径。未替用户更改表类型。与 d0101000 的行接口回退验证限双方支持的秒级 TIMESTAMP。另在 BIGINT 表验证两次强停、续传、更新、删除一份重复行以及重启后新增。

### HANA 行接口升级回退

在隔离 HXE 2.00.089.06 上以 `33fdaeeb` 初始化、`d0101000` 更新、旧包删除、新包重开。两个版本都通过 SYS.TABLE_COLUMNS 核对列的原生类型，避免仅凭 ngdbc 报告的 TIMESTAMP 与 DECIMAL 推断 SECONDDATE 和 SMALLDECIMAL。四次独立查询均一致，舍入写入被拒绝并回滚。[实测报告](release/d0101000/SAP_HANA.txt)和[索引](release/d0101000/hana.json)仅覆盖行接口。d0101000 合计 32 项通过，5 条路径齐备。问题清单新增解决升级回退一项，由 27 项降到 26 项。

### HANA 同构 Worker（82aa3996）

使用 JDK 23 执行 `sh build/maven -o -Dtest=PipelineFidelityTest,JdbcOutboxSourceTest,PipelineConfigTest -Dsurefire.failIfNoSpecifiedTests=false package`，保存完整包至 `target/fd24/hana.jar`。35 项测试和 `bash tests/fidelity/release/contracts.sh target/fd24/hana.jar` 的 14 项合约通过。[双租户实测](release/82aa3996/SAP_HANA.txt)和[五项索引](release/82aa3996/workers.json)独立归档。26 项中新增解决正例与恢复两项，余 24 项。

- 本次在同一个隔离 HXE 实例内建立 FDDEST，复用已启动的源租户做行接口检查。归档命令可分别重建夹具，启动封装未单独从零复跑。仅允许已打开连接证明源目标租户不同，别名连接到原租户被拒绝。
- 单主键表与事务变更表，未更改增量协议。同版 Worker 日志落盘、目标提交后两次强停沿用同一快照，回执从 1 至 5，独立读回 11、12、13，回滚写入未出现，已提交的插入和删除均生效。
- 升级回退仅验证 f98a2d17 与 82aa3996 的行接口，未把行接口互操作计为 Worker 跨版本续传。

### NebulaGraph 同构恢复（c2d58b4e）

使用 JDK 23 执行 `sh build/maven -o '-Dtest=PipelineFidelityTest,PipelineConfigTest,PublishedAppendSourceTest,*Nebula*Test' -Dsurefire.failIfNoSpecifiedTests=false package`，保存完整包至 `target/fd24/graph.jar`。37 项测试通过。[实测报告](release/c2d58b4e/NEBULAGRAPH.txt)和[五项索引](release/c2d58b4e/workers.json)新增解决恢复一项，余 23 项。

- 3.8.0 独立图空间，FIXED_STRING(64)，一个业务 Tag、一个 Edge，定义一致且没有 TTL，点、边分别不超过 1000。停写全量选择业务 `tag_` 对象，同构快照包含关联边。增量沿用 APPEND_FEED，每个序号发布一次完整图的前后映像。原 PostgreSQL 专用标签投影独立保留。
- 两次强停沿用同一快照，独立 MATCH 核对方向、属性、Rank 0 和 1 两条平行边及 Rank -1 自环。停机时删除依赖顶点，重启后仅余自环，随后重建顶点与平行边，再次核对完整图。旧、新、旧三轮为原生图接口互操作，未计作跨版本 Worker 恢复。

### HBase 同构和 NebulaGraph 联合复测（7c98f26f）

使用 JDK 23 执行 `sh build/maven -o '-Dtest=PipelineFidelityTest,PipelineConfigTest,PublishedAppendSourceTest,*HBase*Test,*Nebula*Test,JdbcOutboxSourceTest,AnalyticalSourceConfigTest,DorisConfigTest,AdapterCatalogTest' -Dsurefire.failIfNoSpecifiedTests=false package`，将运行包保存为 `target/fd24/combo.jar`。42 项测试及 14 项制品合约通过。[HBase 报告](release/7c98f26f/HBASE.txt)与[两条路径索引](release/7c98f26f/workers.json)、[NebulaGraph 报告](release/7c98f26f/NEBULAGRAPH.txt)与[索引](release/7c98f26f/graph.json)共 15 项通过。NebulaGraph 不重复计数，HBase 新增正例和恢复各两项，余 19 项。

- HBase 2.1.3，停写初始化，单 Region、单写者，同集群不同命名空间的同名表。目标需空表、相同列族及版本上限，双方无 TTL，源复制范围为 1，目标为 0。原 PostgreSQL 投影保持原协议。
- Stargate 读出全部可见版本，目标由 HBase SDK 以行变更写入并逐版本复核。独立 Get 确认二进制行键 `00ff00`、限定符 `ff00`、版本 101 和 102。APPEND_FEED 仅删除 101。WAL_REPLICATION 实际写入 103，删除到 102 后保留 103，再删除列族后为空。两条路径均在日志落盘和提交后强停，分别核对快照 ID 未变化。
- 旧版交接验证限普通采集断点和 Stargate 最新可见值接口，不保证旧版 Worker 读取新的多版本格式。两版轮换核对了六个阶段共 24 次，断点分别到 3 和 5，冲突时都未前移。新包还复测了上述 NebulaGraph 原生图恢复。

运行限制和复现步骤见 [HBase 原生单元格](../../../connectors/products/nosql/hbase/replication/README.md)。独立 SDK 进程和 RegionServer 插件均须另行部署，完整应用包不打入 HBase 服务端依赖。

### 原候选包门禁

原候选包 `f7893b0f` 共 288/329 项通过，13 项实测受阻，28 项缺证据。53/72 行齐备。相对上批 64 项通过、10 行齐备，新增 224 项通过及 43 行齐备。前置任务缺失和归档校验错误均为 0。九项矩阵回归通过，正式门禁退出码 1。该批次记录时 T-FD-30 为 PARTIAL，未部署。


### Db2 同构日志与恢复（b6b805b0）

[Db2 索引](release/b6b805b0/db2.json)覆盖两条独立路径。两个隔离 Db2 LUW Community 11.5.9.0 实例分别运行 FDSRC 和 FDDEST，使用合成数据。命令行夹具见 [db2_pair.py](../../../tests/fidelity/release/db2_pair.py)，仅限专用测试库。原生日志使用已启用 LOGRETAIN 且完成离线备份的源库，SDK 启动器须按登录地址绑定 DB2INST1.EVENTS，返回原始页。凭证不入配置和报告。

- [DB2_READ_LOG_V1](release/b6b805b0/db2-log.txt) 仅接受显式日志路由、同产品、纯增量、静默起步。使用单表主键、非空定长整数和 DATA CAPTURE CHANGES。独立回读确认插入和回滚隔离，停机后更新，再停机后删除和插入。LOCAL 重开两次，回执 1、2、3 连续，指纹与代次一致。旧 Worker 拒绝该组合，本项不声称支持旧 Worker 接管或全量衔接。
- [TRANSACTIONAL_OUTBOX](release/b6b805b0/db2-outbox.txt) 使用另一组独立表。日志持久化后和目标提交后分别强停，退出码 81、82 对应同一快照。切换到旧 Worker 后再升级，独立核对五笔回执、回滚排除和删除。
- 两条 Worker 路径使用包内 JCC 4.33.31。[原生字段回读](release/b6b805b0/db2-rows.txt) 另用外置 JCC 12.1.5.0（4.38.7，校验值见报告），通过 FD_DB2_JCC 指定。包内驱动对 NULL 时间戳调用 getObject(..., LocalDateTime.class) 时抛空指针异常。跨制品行接口验证覆盖 DECFLOAT、微秒时间、空串和 NULL，范围不延伸到 SDK 整数日志外的类型。
- [前一候选包](release/7c98f26f/closure.md) 的 Db2 事务变更表、字段接口、Doris 恢复及其他结果只归属该摘要。Doris 4.1.6 两次强停与独立回读见 [实测记录](release/7c98f26f/retest-wD.txt)。

### 关闭条件

2026-12-30，候选制品 `b6b805b0f063888263378e606692edd1c6fb95c4c75e8c23ed0839da27ebf7ea`。单包[关闭矩阵](release/b6b805b0/closure.md)为 321/324，69/71 行齐备。[完整发布矩阵](release/b6b805b0/matrix.md)为 321/329，另保留 PolarDB MySQL 8.0 五个未测项。两项检查均返回 1。无前置任务缺失、无归档错误，该批次记录时 T-FD-30 为 PARTIAL。

|待验路径|剩余断言|已通过|
|---|---|---|
|GaussDB 到 GaussDB|原生日志正例、Worker 恢复|反例、独立回读、升级回退|
|GaussDB 到 PostgreSQL|Worker 恢复|正例、反例、独立回读、升级回退|

同一制品的 [Hive](release/b6b805b0/retest-aH-prev-wH.txt) 和 [Doris](release/b6b805b0/retest-wD.txt) 均核对了两次强停、重复行及后续变更。[Oracle](release/b6b805b0/retest-ora.txt) 在专用实例启动时配置补充日志，分离源、目标租户。[OceanBase](release/b6b805b0/retest-ob1-ob2.txt) 用当前版本的 `tests/fixtures/workspace/oceanbase_sdk.cc` 重建 SDK 探针后，分别回读空字符串、NULL、中文与小数。[HANA](release/b6b805b0/retest-aHA-wHA.txt) 的恢复使用同制品，跨版本仅验证字段接口。[Oscar](release/b6b805b0/retest-ao-wo.txt) 的回退基线为 `d0101000`。更早的 `271b3102` 不能识别该原生行类型，未计为兼容。

2026-12-29 确认只豁免 PolarDB MySQL 8.0 同构事务日志一行。默认发布检查不变。历史缺口去重仅用来安排实测，不能合并为通过证据。历次实测尚缺 GaussDB 同构正例和恢复，以及 GaussDB 到 PostgreSQL 的恢复。开发版实例不支持逻辑解码，指定测试连接在目标 schema 具备建表权限，源端复制权限检查为否，目标角色未启用。未改动业务槽、任务或断点。

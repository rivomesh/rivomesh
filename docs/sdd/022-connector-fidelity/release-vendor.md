# FD-30 · 27 条路径补验

2026-12-29，候选包与旧包摘要见[总表](release-tests.md)。本批 6/27 行五项齐备，42/135 格通过。✓ 表示有对应范围证据，阻表示实测受阻，— 表示没有可采信的同制品证据。缺库、预检未过、单独插件通过都继续阻止发布。下表“版本”只覆盖报告中列出的接口。

|源 / 采集 / 目标 / 写入|正例|反例|恢复|回读|版本|
|---|---|---|---|---|---|
|[GAUSSDB/LOGICAL_REPLICATION/GAUSSDB/TARGET_APPLY](release/live-GAUSSDB-LOGICAL_REPLICATION.txt)|—|✓|—|✓|✓|
|POLARDB/TRANSACTION_LOG/POLARDB/TARGET_APPLY|—|—|—|—|—|
|[OCEANBASE/OBCDC_V1/OCEANBASE/TARGET_APPLY](release/live-OCEANBASE-OBCDC_V1.txt)|✓|✓|✓|✓|✓|
|[TIDB/TICDC_OPEN_V1/TIDB/TARGET_APPLY](release/live-TIDB-TICDC_OPEN_V1.txt)|✓|✓|✓|✓|✓|
|[OPENGAUSS/LOGICAL_REPLICATION/OPENGAUSS/TARGET_APPLY](release/live-OPENGAUSS-LOGICAL_REPLICATION.txt)|—|✓|—|✓|✓|
|[KINGBASE/TRANSACTIONAL_OUTBOX/KINGBASE/TARGET_APPLY](release/live-KINGBASE-TRANSACTIONAL_OUTBOX.txt)|✓|✓|✓|✓|✓|
|[KINGBASE/KINGBASE_DECODERBUFS_V1/KINGBASE/TARGET_APPLY](release/live-KINGBASE-KINGBASE_DECODERBUFS_V1.txt)|✓|✓|✓|✓|✓|
|[GBASE_8C/TRANSACTIONAL_OUTBOX/GBASE_8C/TARGET_APPLY](release/live-GBASE_8C-TRANSACTIONAL_OUTBOX.txt)|✓|✓|✓|✓|✓|
|[GBASE_8C/GBASE8C_MPPDB_V1/GBASE_8C/TARGET_APPLY](release/live-GBASE_8C-GBASE8C_MPPDB_V1.txt)|✓|✓|✓|✓|✓|
|[ORACLE/TRANSACTION_LOG/ORACLE/TARGET_APPLY](release/live-ORACLE-TRANSACTION_LOG.txt)|—|✓|—|✓|✓|
|[SQLSERVER/DATABASE_CDC/SQLSERVER/TARGET_APPLY](release/live-SQLSERVER-DATABASE_CDC.txt)|—|✓|—|✓|✓|
|IBM_DB2/TRANSACTIONAL_OUTBOX/IBM_DB2/TARGET_APPLY|—|—|—|—|—|
|IBM_DB2/DB2_READ_LOG_V1/IBM_DB2/TARGET_APPLY|—|—|—|—|—|
|[DM/TRANSACTIONAL_OUTBOX/DM/TARGET_APPLY](release/live-DM-TRANSACTIONAL_OUTBOX.txt)|阻|—|—|—|—|
|[DM/DM_LOGMNR_V1/DM/TARGET_APPLY](release/live-DM-DM_LOGMNR_V1.txt)|阻|—|—|—|—|
|[GBASE_8S/TRANSACTIONAL_OUTBOX/GBASE_8S/TARGET_APPLY](release/live-GBASE_8S-TRANSACTIONAL_OUTBOX.txt)|阻|—|—|—|—|
|[GBASE_8S/GBASE8S_CDC_V66/GBASE_8S/TARGET_APPLY](release/live-GBASE_8S-GBASE8S_CDC_V66.txt)|阻|—|—|—|—|
|OSCAR/TRANSACTIONAL_OUTBOX/OSCAR/TARGET_APPLY|—|—|—|—|—|
|[SAP_HANA/TRANSACTIONAL_OUTBOX/SAP_HANA/TARGET_APPLY](release/live-SAP_HANA-TRANSACTIONAL_OUTBOX.txt)|—|—|—|—|阻|
|GREENPLUM/TRANSACTIONAL_OUTBOX/GREENPLUM/TARGET_APPLY|—|—|—|—|—|
|DORIS/APPEND_FEED/DORIS/TARGET_APPLY|—|—|—|—|—|
|STARROCKS/APPEND_FEED/STARROCKS/TARGET_APPLY|—|—|—|—|—|
|HIVE/APPEND_FEED/HIVE/TARGET_APPLY|—|—|—|—|—|
|GBASE_8A/APPEND_FEED/GBASE_8A/TARGET_APPLY|—|—|—|—|—|
|[HBASE/WAL_REPLICATION/HBASE/TARGET_APPLY](release/live-HBASE-WAL_REPLICATION.txt)|—|—|阻|—|—|
|[HBASE/APPEND_FEED/HBASE/TARGET_APPLY](release/live-HBASE-APPEND_FEED.txt)|—|—|阻|—|—|
|[GAUSSDB/POSTGRESQL](release/live-GAUSSDB-POSTGRESQL.txt)|阻|—|—|—|—|

## 范围及未通过原因

- **TiDB** 运行两套 TiCDC Open Protocol 真集群，分别使用普通值和类型边界。初次 TiKV 报 AlmostFull，重跑时只将隔离集群的 TiKV 数据目录放入 tmpfs。通过独立 MySQL 客户端取回 UINT64 最大值、位值、HEX 和微秒，核对空行、回滚、停机更新及删除，恢复后再次写入。过期位点单独验证，未清理任何业务 Kafka 主题。
- **KingbaseES、GBase 8c** 两个事务变更表 Worker 都改用另一数据库 fddest，避免同库回路。两次强停后，候选、旧、候选三个进程复用原日志，逐次对照值和回执。原生 decoderbufs 和 mppdb_decoding 初次复用探测槽时遇到 LOGICAL_SLOT_RECORD_UNSUPPORTED。隔离环境先完成前置样本写入，随后为 Worker 单独建槽，两次强停快照 ID 一致。候选包、旧包、候选包分别读回 1:first 和 2:next、仅 1:changed、仅 1:again，回执 1、3、4。未操作业务槽。共同的行接口断言用源表、目标表分别取元数据，旧包新建并插入，候选包更新，旧包删除，再用候选包重开。每次变更重放两次，另用 SELECT * 比对结果。
- **GaussDB** 同产品为单机 B 模式。候选包将数值舍入到两位时拒绝写入，回滚后原值一致。跨库改用 PG 模式实库，目标为 PostgreSQL 17.12。两个驱动的 NVARCHAR2(8) 和 VARCHAR(8) 元数据包含不同 driverType，NativeRows.grade 在比较完整参数时拒绝 v，未写入。保留跨库失败。**openGauss、SQL Server、Oracle** 已分别核对 PG 空串与 NULL、七位时间和偏移、DATE 时间及大 CLOB。Oracle 丢失大对象内容时拒绝写入，回滚后读回原文。行接口从 JDBC 读图，未据此证明真实复制槽、CDC 表或 LogMiner 接入及 Worker 断点。
- **DM、GBase 8s** 原生驱动返回的类型名不在现有表中。DM 的 VARCHAR2 列实际报告 VARCHAR。8s 返回小写 serial、money 和带精度修饰的 interval、datetime。inspect 在计划阶段就拒绝，未写入目标。未用模拟类型名替换驱动实测。
- **HBase** 独立 RegionServer 插件的快照、精确版本删除和 WAL 范围、列族删除通过。随后两次分别用原候选包尝试同产品恢复，均在日志断点前返回 HBASE_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED。插件没有穿过应用包的全链路，单独断言不转成候选包通过。
- **分析库** [候选包配置预检](release/analytical-admission.txt)在不同源、目标地址上运行 PipelineConfig.load。Greenplum 拒绝 MPP 目标配置，独立集群 psql 在 40 秒超时。Doris、StarRocks、Hive、GBase 8a 的同产品配置均报 CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED。预检不执行网络请求，未作实库通过或实库失败登记。
- **OceanBase** 采集目录改用真实绝对路径后，OBCDC_V1 通过跨分区提交、回滚、重叠续读和两次 Worker 强停。使用隔离租户中的 grid 与 mirror 库，三次读回回执 0、2、4，世代一致。反例从真实 UPDATE 帧去掉前镜像，验证候选包拒绝。旧 SDK 探针缺少 EMPTY 和 NULL 标记，边界用例中退出 139。另用同一 GCC 清单的 ARM64 子镜像重建测试探针，未替换应用候选包。测试客户端写中文时显式使用 UTF-8 字节，核对源事件与独立目标回读。实测空串和 NULL 不混淆，金额 9999999999.99、-0.01、1.20 和中文均通过。
- **SAP HANA** 隔离 HXE 容器使用 3 GiB 临时日志盘和 64 MiB 日志段后启动成功。ngdbc 2.25.9 报告 SECONDDATE 为 TIMESTAMP(19,0)，SMALLDECIMAL 为 DECIMAL(16,0)。旧包在初始化时拒绝，后续步骤未执行。HanaRows 与 NativeRows 在两包内字节一致，报告列出摘要。仅将版本切换标为受阻。
- **IBM Db2** 本机 11.5.9.0 AMD64 容器的管理器启动报 SQL1042C，诊断包含 sqloWaitIPCWaitPost 与 SQL1032N。即使脚本打印 Setup has completed，JCC 4.33.31 仍无法连接 FIXTURE。两条路径均未计入实库证据。
- **PolarDB MySQL** 本地无专用主库，未用 MySQL 代替。**Oscar** 本地 251217-825.2 镜像未接受本次隔离随机凭证，未取得原生元数据。未使用其他环境的连接或口令。

## 复测入口

每条有证据路径的链接列出复测命令。另有以下隔离检查入口。使用两个指定制品、JDK 23、预装镜像与驱动。涉及商业镜像的运行仅限许可已接受的环境。

```sh
python3 tests/fidelity/release/admission.py target/fd7/nine.jar
bash tests/fidelity/analytics/check.sh target/fd7/nine.jar GREENPLUM
python3 tests/fidelity/release/vendor.py target/fd7/nine.jar target/fd6/verified.jar OSCAR TRANSACTIONAL_OUTBOX
python3 tests/fidelity/release/vendor.py target/fd7/nine.jar target/fd6/verified.jar IBM_DB2 both
python3 tests/fidelity/release/vendor.py target/fd7/nine.jar target/fd6/verified.jar SAP_HANA TRANSACTIONAL_OUTBOX
OB_CDC_RPM=target/connector-followup/obcdc.rpm OB_CDC_SDK=target/fd10/ob-sdk bash tests/fixtures/workspace/build_oceanbase_sdk.sh
python3 tests/fidelity/release/ocean.py target/fd7/nine.jar target/fd6/verified.jar target/connector-followup/obcdc.rpm target/connector-followup/ob-sdk
```

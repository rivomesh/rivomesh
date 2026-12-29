# FD-30 · JDBC 实库修复复测

2026-12-29，候选包 `271b31021a01e02d55ea71fafdc7defe8f7e65dc418a1fb5aa8eeb77f7f86968`，开发回归通过，发布未放行。

首批复测覆盖上批 27 条路径中的 6 条。按[冻结规则](acceptance.md)首批登记 11 格，后续复测见下文。此前的[发布矩阵](release-matrix.json)属于 `70888a41`。不能把新行接口的测试结果加到原包的 233 格上。仅使用本机隔离实例与合成数据，未部署。各行链接提供复测命令、实际驱动类型及断言。完整记录见[独立索引](release/271b3102/index.json)。

|路径|新包实测|已登记|
|---|---|---|
|[GaussDB PG → PostgreSQL](release/271b3102/FD-06-GAUSSDB-POSTGRESQL.txt)|NVARCHAR2 → VARCHAR、CLOB → TEXT，无损模式读写，严格模式拒绝。缩短字符长度、修改可空性或伪造驱动类型均拒绝。独立查询确认负小数、NULL、70,000 字符、二进制、数组及 JSON。|正例、反例、回读|
|[达梦事务变更表](release/271b3102/FD-12-DM-TRANSACTIONAL_OUTBOX-DM-TARGET_APPLY.txt)|实际驱动将 VARCHAR2 报告为 VARCHAR，保留原名，四阶段读写通过。|回读|
|[达梦 LogMiner](release/271b3102/FD-12-DM-DM_LOGMNR_V1-DM-TARGET_APPLY.txt)|同行接口。另跑归档轮转、回滚、SCN 续读、删除和损坏前缀拒绝。|回读|
|[GBase 8s 事务变更表](release/271b3102/FD-12-GBASE_8S-TRANSACTIONAL_OUTBOX-GBASE_8S-TARGET_APPLY.txt)|保留驱动上报的完整时间单位和小数位。更新仅修改 MONEY，以 SERIAL 定位。截断小数秒后拒绝并回滚。|反例、回读|
|[GBase 8s CDC V66](release/271b3102/FD-12-GBASE_8S-GBASE8S_CDC_V66-GBASE_8S-TARGET_APPLY.txt)|验证 SERIAL、MONEY 和五位时间精度。另跑完整行日志、LSN 续读与无效位点拒绝、未确认更新重投、快照、在线插入及离线删除恢复。|反例、回读|
|[SAP HANA](release/271b3102/FD-12-SAP_HANA-TRANSACTIONAL_OUTBOX-SAP_HANA-TARGET_APPLY.txt)|HXE 2.00.089，ngdbc 2.25.9。利用 SYS.TABLE_COLUMNS 确认 TIMESTAMP、DECIMAL 对应的原始声明，验证更新舍入损失会回滚。|反例、回读|

## 同一制品续测

[续测索引](release/271b3102/resume.json)新增 35 格通过，共 46/329 格，5/72 条路径五项齐全。使用 `70888a41` 作旧版。每份报告均列出复现命令。另见[后续 GBase 8s 修复](release-worker.md)，制品不同，不能跨包累计。

|范围|本包证据|
|---|---|
|KingbaseES [变更表](release/271b3102/live-KINGBASE-TRANSACTIONAL_OUTBOX.txt)和[原生槽](release/271b3102/live-KINGBASE-KINGBASE_DECODERBUFS_V1.txt)|两条均五项通过。|
|GBase 8c [变更表](release/271b3102/live-GBASE_8C-TRANSACTIONAL_OUTBOX.txt)和[原生槽](release/271b3102/live-GBASE_8C-GBASE8C_MPPDB_V1.txt)|两条均五项通过。两个产品的变更表回执均为 1、2、3，槽回执为 1、3、4。|
|[TiCDC](release/271b3102/live-TIDB-TICDC_OPEN_V1.txt)|五项通过。两次运行均执行双断点，另验过期位点拒绝及无符号最大值、二进制、微秒和 NULL。|
|[openGauss](release/271b3102/live-OPENGAUSS-LOGICAL_REPLICATION.txt) 和 [GaussDB](release/271b3102/live-GAUSSDB-LOGICAL_REPLICATION.txt) 同构|各 3 格，限 JDBC 行接口反例、回读和版本切换，未计真实日志 Worker 恢复。|
|[达梦变更表](release/271b3102/live-DM-TRANSACTIONAL_OUTBOX.txt)|另启目标实例后通过双断点及版本切换。两个达梦路径均补录原报告中已实际执行的字符损失拒绝和回滚。|

## 首批验收边界

- 同产品测试使用四个候选包进程分别插入、更新、删除、重开，按主键核对源目标全行。四次运行使用同一版本，不能证明升级回退或 Worker 两个崩溃断点的恢复。旧版识别失败仍记录在[原始报告](release-vendor.md)。
- 行接口及独立日志探针只覆盖各自的输入。不能据此推断完整类型样本已经由原生日志解码、经过 Worker 并由同产品目标应用。GBase 8s 的驱动别名仅覆盖表列的限定形式。HANA 需要当前 schema 的完整表目录权限。现有复制任务的类型配置未改动。
- 本次没有重新运行其余产品的完整发布套件。SQL 回归包括 PostgreSQL 实库快照、CDC、持久化重启及基线目标恢复。H2 兼容样本和 Db2 模拟帧不计入对应产品的实库证据。

## 复现

使用 JDK 23 编译到 Java 21，保留前一版 `target/fd7/nine.jar`。商业实例仅在许可已接受的环境中运行。先执行各报告中的隔离命令，再核对归档。重新打包产生不同摘要时必须另行建档。

```sh
./build/maven -o -Dmaven.test.skip=true package
mkdir -p target/fd11
cp runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar target/fd11/candidate.jar
bash tests/fidelity/sql/check.sh target/fd11/candidate.jar target/fd7/nine.jar target/fd11/sql
python3 tests/fidelity/release/matrix.py target/fd11/candidate.jar docs/sdd/022-connector-fidelity/release/271b3102
```

最后一条命令对应完整发布门禁。当前预期退出码为 1，归档错误为 0，ready 为 false。

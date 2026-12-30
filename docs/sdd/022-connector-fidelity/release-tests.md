# RM-SDD-022 · FD-30 发布证据盘点

## 2026-12-30 开发验收与实库发布分列

按本次确认，**T-FD-30 开发 DONE，发布仍阻塞**。FD-01 至 FD-30 开发项全部关闭。此次只关闭开发工作，不改变产品验证等级。冻结验收中的实库条件继续约束发布，同一候选包仍需逐项取证。

|开发检查|本机结果|仍需的发布证据|
|---|---|---|
|GaussDB → GaussDB 正例|B 模式两套 schema，实际表目录、8 列快照、模拟增量帧、更新和删除回读，EXACT|真实逻辑复制槽采集和投递|
|GaussDB → GaussDB 恢复|写入测试日志后强停、目标提交后回执前强停，重新启动时跳过已提交更新，删除后复查|真实槽及 Worker 断点恢复|
|GaussDB → PostgreSQL 恢复|PG 模式至 PostgreSQL 17.12，相同两个中断点，LOSSLESS，SQL 回读通过|真实槽及 Worker 断点恢复|

[开发复测记录](gauss-development.txt)对应开发包 `55c84ad1`。运行 `python3 tests/fidelity/release/gauss_development.py "$DEV_JAR"`。每条路径在临时容器内使用独立连接，测试程序从真实源表生成文本帧，使用 H2 测试日志和四个独立 JVM，检查退出码 81、82、0、0。生产表目录、元组投影和 JDBC 行镜像代码参与测试。开发版无法逻辑解码，本次未运行生产 Worker 的原生槽恢复，未改业务槽和任务。开发包的结果单独存放，不写入发布归档。

候选包 `b6b805b0` 的[完整矩阵](release/b6b805b0/matrix.md)保持 321/329，缺上列三项和 PolarDB MySQL 8.0 五项。[排除 PolarDB 的实测矩阵](release/b6b805b0/closure.md)保持 321/324。两个实测命令均按预期返回 1。其余历史数据按制品分别列出。

## 历史验收记录

2026-12-29 经确认，T-FD-30 关闭验收单独排除 PolarDB MySQL 8.0 同构事务日志一行，剩余 71 行、324 个检查点。执行 `python3 tests/fidelity/release/matrix.py "$JAR" "$ARCHIVE" --closure --markdown`。原始证据先经过相同的摘要、路径、报告及前置任务检查，剔除该行后重新计数。此例外不把缺项计作通过，不修改冻结清单，也不影响默认的 72 行、329 项发布检查。不同版本的报告仅用于追踪历史缺口。

[271b3102 实库复测](release-recheck.md)与[同构 Worker 修复](release-worker.md)单独归档。下表只统计原候选包。

2026-12-29，状态 **PARTIAL，未放行**。候选包 `70888a4104a2c4f28923571e81a1afe9295981830e9f34c8aa24658774d8c6d8`。验证范围沿用 scope.sha256。只盘点冻结用例，不修改产品等级、不部署。以下统计单位为证据格，多项断言可共用一份原生回读报告。

升级前包 `2c8d55d251943163c05dc083343630fda87081cb9409cade6bcd459e95f02dbe`。本轮增加 42 格通过证据，6 条路径补齐。当前 233/329 格通过，72 行中 48 行齐备。前置文档完整，归档错误 0。受阻格有实测失败记录，缺证据格不计通过。配置预检和独立插件记录单列。

|范围|行数|通过|运行受阻|缺证据|
|---|---:|---:|---:|---:|
|47 组同产品的源路径与对应目标路径|58|199|10|81|
|GaussDB 到 PostgreSQL 和 FD-20 四组映射|5|20|1|4|
|五类预留契约正反例|5|10|0|0|
|FD-26 至 FD-29 既有验收|4|4|0|0|
|合计|72|233|11|85|

## 27 条路径补验

[逐路径记录](release-vendor.md) · [实测索引](release/vendor.json) · [配置预检](release/analytical-admission.txt)

本轮保留冻结范围。原生日志、行接口、Worker 恢复、插件和配置预检分别记账。目录元数据不能替代日志镜像，行编码器版本切换也不证明 Worker 日志互通。

## 恢复和版本切换复测

见[本轮索引](release/resume.json)，每条记录附命令、断言和报告摘要。在 JDK 23 上使用[测试断点](../../../tests/fidelity/release/snapshot_cuts.py)，仅在前两次启动时从源码编译带断点的 SnapshotDispatcher 放在候选包之前。确认日志内快照已完成且行数大于零，首次在 beginSnapshot 前以 81 退出，第二次在 finishSnapshot 后、日志确认前以 82 退出。两次取到的快照 ID 和行数必须一致。后续使用原包恢复，不覆盖应用 JAR。

- [日志路径](../../../tests/fidelity/release/recovery.sh)覆盖 PostgreSQL、MySQL、MariaDB、Percona Server。原日志恢复后独立回读新建及复用目标，核对回滚、停机变更和重启。PostgreSQL 断点作用于标量配置，MySQL 作用于原生类型配置。旧版默认映射兼容性按上轮记录单列。
- [事务变更表](../../../tests/fidelity/release/outbox.py)覆盖 MariaDB、TiDB、OceanBase。按候选包、旧包、候选包顺序启动，共用日志，停机期间连续写入。业务值 11、12、13 与目标回执 1、2、3 一致，指纹和世代稳定。MariaDB、OceanBase 恢复样例使用冻结的 INT，TiDB 恢复样例用 BIGINT。额外尝试的有符号 BIGINT(20) 在 MariaDB 和 OceanBase 目标准备阶段报 VARIANT_COLUMN_UNSUPPORTED，不列为已支持类型。
- Cloudberry 与 ClickHouse 版本切换仅覆盖原生查询行在两版保真编码器间往返及旧版核对候选包输出。Cloudberry 另从实库读取 RANGE 分区字段，候选包拒绝不兼容布局，目标保持零行。NebulaGraph 由旧版写入两点、平行边与自环，候选版重放，旧版重新应用并核对，候选版继续更新和依赖删除。三者的 Worker 恢复均受阻。

## 本批证据

[初次消息回读](release/broker.json)与[补充索引](release/candidate.json)共同构成[候选矩阵](release-matrix.json)。每条记录引用仅保留断言输出的文本报告。JDK 23，本机隔离数据。用例输入与版本见各报告及对应开发记录。

- FD-18、19、20 的 11 种协议与四个映射方向均按 C4 核对。升级回退限定于消息原件。旧包独立类加载器和候选包交替读写同一原件，再经协议投递和独立回读。覆盖确认前重投、重复头、游标冲突和事件缺项等对应反例。此处不推断任意版本的完整 Worker 日志互通。
- MongoDB、Redis 两条路径、AGE 两条路径、Elasticsearch、OpenSearch、Qdrant、CSV、Parquet 使用测试版 SnapshotDispatcher 注入中断。旧包在落盘后停止，候选包在提交未回执时停止，旧包重放，再由候选包完成回读。两个应用包的原始 SnapshotDispatcher.class 相同。CSV 由测试扩展加载。AGE 另验仅顶点投影被共享目标拒绝。
- H2 行接口使用两个独立文件，四次 JVM 交替打开，最终一行和一份回执。MySQL 默认映射、PostgreSQL 默认及整数映射、MariaDB 和 Percona 的 Binlog Worker 均用持久化日志交替运行两版，验证切换期间的新写入。本轮已补齐这四条路径的快照中断点。
- FD-25 预留契约 5 项、FD-29 证据分级 3 项、FD-28 计划引用 1 项通过。工作区与控制面复跑 Chrome、15 项控制台和 22 项写入断言，核对包内 app.js 与测试资源一致。IBM MQ 9.4.5.1 实例重启前后 HTTP 查询深度保持 1，确认后变为 0。补齐 SDK 声明的依赖后 TLS 拒绝测试通过。Docker 磁盘使用率 98% 时 Artemis 阻塞写入、Elasticsearch 请求超时，隔离数据目录改用临时内存盘后重跑通过。

## 上一批保留的三条恢复阻塞

|路径|同构 Worker 阻塞原因|受阻格|
|---|---|---:|
|[Cloudberry](release/blocked-CLOUDBERRY.txt)|MPP_TARGET_PROFILE_UNSUPPORTED，当前源配置未通过 MPP 目标接入检查|1|
|[ClickHouse](release/blocked-CLICKHOUSE.txt)|CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED，目录分析源拒绝分析目标|1|
|[NebulaGraph](release/blocked-NEBULAGRAPH.txt)|NEBULA_SOURCE_POSTGRESQL_FULL_REQUIRED，现有源配对要求 PostgreSQL|1|

上述三行均保留恢复阻塞。没有移除生产配对校验，也没有把独立行接口或图接口验证上调为端到端 Worker 验收。

## 复现

```sh
python3 tests/fidelity/release/test_matrix.py
python3 tests/fidelity/release/matrix.py target/fd7/nine.jar docs/sdd/022-connector-fidelity/release > target/release-matrix.json
```

工作区按索引所列命令使用 [workspace.sh](../../../tests/fidelity/release/workspace.sh)，IBM 实例另需本机 SDK 与当次许可。新旧应用包分别放在索引中的候选路径和基线路径，先建好输出目录。升级回退记录需提供不同于当前包的旧包 SHA-256，缺失、格式错误或相同均拦截。

本轮工具回归通过。矩阵命令返回 1，ready 为 false。使用其他构建重跑会报告 WRONG_BUILD。完整候选清单见[矩阵](release-matrix.json)。

[盘点工具](../../../tests/fidelity/release/matrix.py)依据 baseline.json 生成路径，以源 ID、源路径、目标 ID 和目标路径区分多个采集方式。检查前置任务、归档范围、制品、结果、实测标志、必要字段和报告文件摘要。每份索引是 JSON 数组，每个路径和检查项只能出现一次。报告在归档目录内以相对路径引用。索引由测试负责人据实登记，工具只检查记录及文件一致性，不独立证明报告来源。测试构造的全绿样例仅位于临时目录。缺项、失败、模拟替代实库、范围或制品错误、重复、非法归档、文件改动均阻止通过。

# RM-SDD-023 第三批验证记录 / Batch three verification

基线为 `d0276c49` 加前两批工作树。第二批 JAR 的 SHA-256 为 `8e25d8497489b53301fd95ad3c29abdb7175b3cc1c1956528eaad6550ad7a4a1`，本批候选包为 `1b8a44cc4f15c15f3594bef7d302188fe859118732eea4d61936e37deb517849`。

## CG-11 至 CG-14 实现与边界 / Implementation and boundaries

| 任务 | 原实现和风险 | 本次处置 | 保留的差异 |
| --- | --- | --- | --- |
| CG-11 | `JdbcCatalogSnapshotProvider.SnapshotSource`、`PgCompatibleSnapshotSource`、`CoordinatedJdbcSnapshot`、`HanaSnapshotSource` 各自遍历 schema 并交接游标。 | `connector-api` 的 `JdbcSnapshotSource` 实现逐表快照流程，按配置顺序在一次事务内发现目录，返回不可变清单。读取单表仍经 `JdbcSnapshotRows.openVerified` 复核结构。 | 各产品实现 begin、baseline、tables、rows，负责隔离级别、身份、类型解码和独立数据库核验。 |
| CG-12 | 四份实现重复判断快照覆盖、拓扑和流式能力。 | 共用位置、恢复及拓扑检查。covers 只比较初始身份，恢复时必须重新连接核实身份。快照本身不接受增量流。 | `PgSlotSource` 仍用独立逻辑槽协议。Db2 的 covers 接受相等的非空位点，语义与这四条路径不同，保留独立实现。 |
| CG-13 | MPP 手写 JDBC 遍历和表标识生成，易与共用目录代码分歧。 | `CoordinatedJdbcSnapshot.tables` 复用 `JdbcSnapshotRows.catalogTables`。标识输入仍依次为集群、系统、schema、表名、OID。 | `PostgresFamilySql.snapshotRelations` 和产品过滤表达式仍在兼容模块。保留主键非空、表范围缺失与表属性拒绝。 |
| CG-14 | `JdbcOutboxSource.bind` 的回调忽略当前连接，调用 discover 再开目录连接，序号和结构可能来自两个事务。 | 支持当前事务读取的目录使用 `JdbcSnapshotSource.describe`。MPP 的原有单连接读取也委托同一方法。头部、表结构和行共用一次读取事务。 | 公共 bind 重载、独立适配器的目录入口和显式注入的 Describe 回调保留。未改造增量协议、确认或捕获方式。 |

共用行为属于已有 SourceAdapter 的逐表 JDBC 实现。无需新增服务注册、产品判断、配置格式或驱动依赖。原有初始化和关闭策略仍由事务及返回的游标承担。以两个候选包的 ZIP 条目比对，65 份 RivoMesh SPI 文件内容一致，新增加的类仅 `JdbcSnapshotSource`，未移除类。

## CG-15 验收 / Acceptance

- 在改生产代码前，先给 `OutboxProbe.upper` 添加同线程 H2 连接重叠检测。旧包在 snapshot → verify → discover → begin 报 `Nested snapshot connection`。新包以相同检查通过快照、恢复检查、增量增删改、序号缺口、旧 epoch 拒绝。改变业务表列后，恢复检查按预期拒绝并返回 `SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN`。
- 离线 Maven 定向 verify 通过 20 个测试类的 125 个用例，0 失败、0 错误、0 跳过。包括新加的多 schema 顺序、目录过滤、游标复核、空断点、依赖变化和身份失效测试。候选 JAR 通过制品检查。未将第二批全量回归数字计入本批。
- Greenplum 6.25.3 和 Cloudberry 2.2.0-incubating 使用本地双主分片夹具。实测过滤、表标识、主键、缺表拒绝和全量行读取。到 PostgreSQL 17.12 的任务覆盖快照、冲突回滚、重放、增删改、旧 epoch、缺口、崩溃重启和目标回读。WAL 核对每种操作各 1 次。
- KingbaseES 与 GBase 8c 的本地夹具通过工作区查询、审批和权限撤销，源端全量、变更表增删改、断点恢复和日志缺口，目标端回滚、重放和重启。
- H2 通过原生 TCP 全量、控制台、外部日志与重启测试。H2 到 PostgreSQL 的变更表任务通过崩溃重启、目标回读和 WAL 操作次数检查。
- 用第二批 JAR 启动、第三批候选包重启同一隔离控制器。MySQL 和 PostgreSQL 到 H2 的续传回执连续，目标端更新和删除回读符合预期。此项检查应用级跨版本兼容。

## 版本、迁移与回退 / Versions and rollback

保存连接和位点的读写格式不变，`VendorJdbcSnapshotSource` 仍读取 AnalyticalConnectionV1 的 PG_MPP 配置。没有切换既有任务的采集机制、重建复制槽或迁移现场数据。现场运行版本和历史存量未核实。回退时一并回退四个快照实现、共用类和变更表适配，不回写或倒退业务进度。

本批未实测 SAP HANA、达梦、Oscar、GBase 8s 及外部第三方 SPI。没有部署、变更发行级别或授予新的产品验证状态。双语 SDD 使用索引副本叠加三批工作树检查，未跟踪的个人草稿中有无关的电子表格链接缺失，未修改草稿或跳过仓库内的链接检查。

## 复跑 / Reproduction

使用 JDK 21，`previous` 为已留存的第二批 JAR，`out` 为新建的临时目录。Docker 使用本机隔离夹具。

```sh
./build/maven -B -o -Dtest='*Snapshot*Test,JdbcGridTransactionTest,SourceSchemaReviewTest,JdbcSinkTest,JdbcGapVerificationTest,GaussDbCdcSourceTest,GaussDbCdcSlotTest,*Fidelity*Test,WorkspaceResultReferencesTest' -Dsurefire.failIfNoSpecifiedTests=false verify
python3 tests/verify-artifact.py
jar=$(python3 build/runtime_artifact.py)
bash tests/outbox-recovery.sh "$jar"
python3 tests/h2-product-native.py --java "$JAVA_HOME/bin/java" --artifact "$jar" --output "$out/h2-native"
python3 tests/h2-product-native.py --java "$JAVA_HOME/bin/java" --artifact "$previous" --resume-artifact "$jar" --output "$out/upgrade"
for product in GREENPLUM CLOUDBERRY; do
  python3 tests/connection-workspace-greenplum-native.py "$jar" "$out/$product.json" --product "$product" --replication
done
for product in KINGBASE GBASE_8C; do
  python3 tests/fixtures/workspace/compatible_matrix.py "$jar" "$product" --outbox
done
```

## English summary

Four JDBC catalogs now share per-table discovery, verified cursor handoff, and source identity checks. MPP reuses the catalog reader while keeping its product filters and stable table IDs. The previous artifact opened a second H2 connection during outbox verification. The new artifact keeps that read on the same transaction and refuses schema drift. All 125 selected tests passed. Local H2, Greenplum, Cloudberry, KingbaseES, GBase 8c and PostgreSQL fixtures exercised full loads and recovery. MySQL and PostgreSQL tasks targeting H2 resumed across the batch two to batch three upgrade, with updates and deletes confirmed on the target. No deployment, live migration or qualification changes were performed.

# SQL Server 源与目标

| SQL Server | 实测引擎版本 | CDC 源 | JDBC 目标 |
| --- | --- | --- | --- |
| 2017 | 14.0.3570.2 | 功能已验证 | 功能已验证 |
| 2019 | 15.0.4510.2 | 功能已验证 | 功能已验证 |
| 2022 | 16.0.4325.4 | 功能已验证 | 功能已验证 |
| 2025 | 17.0.5065.9 | 功能已验证 | 功能已验证 |

Agent 使用 JDK 21 和外置 Microsoft JDBC 驱动。每个版本分别记录实际版本、版本补丁、引擎版本许可、JDBC 校验值和验收结果。Microsoft 官方支持在 x86-64 Linux 主机上运行 SQL Server 容器。连接使用可信证书和匹配的目标主机名，用户名与凭据通过独立字段传入。 [Microsoft CDC 版本约束](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/change-data-capture-and-other-sql-server-features) · [Microsoft 容器说明](https://learn.microsoft.com/en-us/sql/linux/install-upgrade/quickstart-install-docker)

通过控制台导入下方的任务样例时，LOCAL 日志保留 `mode: LOCAL` 并省略 `journal.path`，由控制台为每条数据流分配日志目录。

## 源

每个任务配置一个可写的 CDC 数据库，逐表列出 `schema.table`，`databases` 填写源 schema 名称。为数据库启用 CDC、`ALLOW_SNAPSHOT_ISOLATION` 和 CDC 捕获作业。每张表启用一个包含所有列的捕获实例。由 DBA 建立独立的快照标记表，结构为 `id uniqueidentifier NOT NULL PRIMARY KEY`，并为该表启用 CDC。为采集账号授予业务表、CDC 元数据和变更表的读取权限，以及快照标记表的 SELECT 和 INSERT 权限。标记表的 SELECT 用于计算其捕获实例最小 LSN。凭据及上下游数据库使用独立授权。 [任务示例](../../config/sqlserver-source-v1.yml)

快照期间使用表级排他锁保持源表切点，在独立连接提交标记，待 CDC 记录标记的提交 LSN 后读取整表。大表需要评估锁持有时间和超时。快照仍在写入日志时，CDC 线程会并行保留之后的提交。业务 CDC 按提交 LSN、命令顺序及序列合并，并保留更新前后镜像。重启检查数据库 GUID、捕获实例和持久 LSN。若 CDC 清理已跨过断点，保留现场并从可证明的日志位置恢复，或者创建新基线。

当前源列支持整数、`bit`、精确小数、有限长度 Unicode 字符和二进制列，可同步无主键表。计算列、LOB/MAX、原生 JSON、捕获实例轮换和 DDL 需要进一步适配。CDC 中的二级索引定义没有跨引擎复刻。高可用 listener、Always On 切换及 CDC 作业迁移保留独立验收档案。

任务中的 **检查连接与对象** 核对所选业务列及其已绑定捕获实例的变更表权限，其中包括快照标记表的捕获实例。检查还包含 `cdc.ddl_history` 所需列，以及向独立标记表写入的权限。列级 `DENY` 会反映在对应对象的结果中。此检查读取授权目录。使用测试任务另行核对实际 CDC 读流、角色调用 LSN 函数的授权、SQL Server Agent、保留窗口和原 LSN 续传。

CDC 位点预检还会报告数据库整体已处理的上界，以及各已绑定捕获实例的日志保留下界是否可读。预检区分缺少该实例的 CDC 访问角色和暂时无法确认下界。结果不返回 LSN 原值。请用任务实际保存的 LSN 和 Agent 作业状态验证续传。 [SQL Server CDC 最小 LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-min-lsn-transact-sql) · [SQL Server CDC 最大 LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-max-lsn-transact-sql)

### 从历史 CDC 提交 LSN 开始

新建仅增量的消息任务时，可在 SQL Server 源配置中填写历史 CDC 提交 LSN 和该数据库的 GUID。首次投递包含这个 LSN 之后的完整事务。历史起点保存在日志中，后续重启沿已确认位点继续。YAML 中为消息目标显式配置 `syncMode: INCREMENTAL_ONLY`。

在源数据库中查询已捕获的上界和数据库身份。需要更早起点时，使用 CDC 变更记录中的提交 LSN。

```sql
SELECT CONVERT(varchar(22), sys.fn_cdc_get_max_lsn(), 1) AS start_lsn,
       database_guid
FROM sys.database_recovery_status
WHERE database_id = DB_ID();
```

将查询结果写入 `source.sqlserver.startLsn` 和 `source.sqlserver.startDatabaseGuid`。启动前会核对数据库身份、全部捕获实例的保留下界、提交边界以及起点后的 DDL 历史。发现不一致时，目标保持无投递。 [Microsoft SQL Server CDC 有效窗口](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/about-change-data-capture-sql-server/) · [CDC 提交 LSN 查询](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-map-lsn-to-time-transact-sql)

### CDC 保留缺口

遇到 `SQLSERVER_CDC_RETENTION_GAP` 时，在任务详情记录源端 LSN 和各目标确认位点。请 DBA 在源库查询 `sys.fn_cdc_get_min_lsn(capture_instance)`，覆盖所有业务表及快照标记表的捕获实例。如果 `sys.fn_cdc_increment_lsn(原断点)` 低于任一最小 LSN，暂停任务并保存日志和目标回执。从仍包含完整区间的备份或归档复核同步连续性。若原区间无法恢复，用独立的目标 schema 建立新全量基线，通过对账后再切换。上线前检查 CDC 清理作业的保留时间，覆盖最长维护窗口及故障恢复时间。 [Microsoft CDC 最小 LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-min-lsn-transact-sql)

## 目标

目标数据库预先创建，RivoMesh 可在授权范围内创建 schema、业务表和回执表。可用投影包括 `BIGINT`、`BIT`、`DECIMAL(≤38)`、Unicode、二进制和 JSON 文本。文本主键、目标触发器、外键和不兼容的已有表需要明确迁移方案。控制表和业务写入使用同库事务，目标或 Worker 中断后从原回执重试。 [任务示例](../../config/sqlserver-target-v1.yml)

目标写入账号在目标库拥有 `CREATE SCHEMA`、`CREATE TABLE` 权限并拥有所创建的 schema，可以完成自动建表和回执写入。已有 schema 由 DBA 按对象授权。索引校验读取 SQL Server 的索引目录，无需数据库性能统计权限。

任务的只读检查分别显示初始化建表和已安装对象的授权。缺失的 Schema 检查 `CREATE SCHEMA`，并核对数据库级 `CREATE TABLE` 和现有目标 Schema 的 `ALTER`。常规写入预检检查已安装的任务回执、快照回执和归属表所需的 `SELECT`、`INSERT` 与相关列的 `UPDATE`。仅全量模式无需拥有增量序号列的更新权限。回执表尚未安装或在目录中不可见时仍显示待确认。实际 DDL 执行和可选恢复表按所选部署档案验收。 [SQL Server CREATE TABLE](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-transact-sql) · [目录可见性](https://learn.microsoft.com/en-us/sql/relational-databases/security/metadata-visibility-configuration)

MySQL 8.4.13 → SQL Server 2025 17.0.5065.9 已验证既有表仅增量。预先装载原基线并为目标账号授予数据库级 `VIEW DEFINITION`，在向导中选择 **仅增量**。 [基线核验步骤](pipeline.md#核验已有目标后仅同步增量)

四个版本均在同一个 RivoMesh Docker 开发实例中使用 Microsoft JDBC 13.2.1 通过源和目标测试，覆盖 LSN 交接、跨表提交、无主键重复行、Worker 续传、目标离线恢复、SQL 回滚重试和 CDC 清理越界拒绝。首版功能验收使用 ARM64 宿主机模拟运行的 `linux/amd64` 引擎。性能以部署环境的实测为准。 [运行证据](../verification/first-release-connectors.json)

四个版本均通过独立受限采集账号和写入账号测试，并与 PostgreSQL 17.12 并行投递。SQL Server 目标离线或因约束错误暂停期间，PostgreSQL 仍接收提交。SQL Server 恢复后重放原事务。 [运行证据](../verification/first-release-connectors.json)

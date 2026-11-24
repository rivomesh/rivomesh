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

## 目标

目标数据库预先创建，RivoMesh 可在授权范围内创建 schema、业务表和回执表。可用投影包括 `BIGINT`、`BIT`、`DECIMAL(≤38)`、Unicode、二进制和 JSON 文本。文本主键、目标触发器、外键和不兼容的已有表需要明确迁移方案。控制表和业务写入使用同库事务，目标或 Worker 中断后从原回执重试。 [任务示例](../../config/sqlserver-target-v1.yml)

目标写入账号在目标库拥有 `CREATE SCHEMA`、`CREATE TABLE` 权限并拥有所创建的 schema，可以完成自动建表和回执写入。已有 schema 由 DBA 按对象授权。索引校验读取 SQL Server 的索引目录，无需数据库性能统计权限。

四个版本均在同一个 RivoMesh Docker 开发实例中使用 Microsoft JDBC 13.2.1 通过源和目标测试，覆盖 LSN 交接、跨表提交、无主键重复行、Worker 续传、目标离线恢复、SQL 回滚重试和 CDC 清理越界拒绝。首版功能验收使用 ARM64 宿主机模拟运行的 `linux/amd64` 引擎。性能以部署环境的实测为准。 [运行证据](../verification/first-release-connectors.json)

四个版本均通过独立受限采集账号和写入账号测试，并与 PostgreSQL 17.12 并行投递。SQL Server 目标离线或因约束错误暂停期间，PostgreSQL 仍接收提交。SQL Server 恢复后重放原事务。 [运行证据](../verification/first-release-connectors.json)

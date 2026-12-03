# OceanBase 同步与 FAQ

English：[OceanBase](../en/oceanbase.md)。示例：[oceanbase-v1.yml](../../config/oceanbase-v1.yml)。

## 当前范围

OceanBase CE 4.3.5.6 MySQL 模式与 MySQL 8.4.13 在 Temurin 21 上通过全量、增量和恢复。本机真库覆盖结构浏览、逐表跨库改名、PostgreSQL 同伴独立提交及 OBD 停启后从原回执重放。Oracle 模式、OBProxy 和多节点部署需要独立验收。 [路由验收](../sdd/004-task-operations-and-routing/acceptance.md)

OceanBase 作为源端支持仅全量。可在任务向导选择整个业务数据库或指定表，读取使用强一致、可重复读事务。OceanBase 源端增量需要单独适配并验收 Binlog 服务。 [OceanBase Binlog 服务](https://docs.oceanbase.com/oblogproxy)

`product: OCEANBASE` 使用 MySQL Connector/J8.4.0 和 `jdbc:mysql://`，默认端口2881。必须连接 **MySQL 兼容的业务租户**，用户名通常为 `rivomesh@business`；不是 `root@sys`。启动和每次重新连接均核对 OceanBase 产品、兼容模式及非系统租户，并强制 `ob_read_consistency=STRONG`。MySQL 线协议版本号不代表 OceanBase 产品版本。Oracle 模式、seekdb 和其他兼容数据库不在本配置的已验证范围内。

## Oracle 模式 SQL 模型

集中式版试用包可用于后续 Oracle 租户实测。本机模型使用 Oracle Free 26ai，在同一个事务中测试业务行与回执。实测定点 `NUMBER(38,5)` 和 `RAW` 精确保留，空 `VARCHAR2` 读回为 SQL NULL。重复回执导致业务更新一起回滚。显式 `CREATE INDEX` 会提交先前的 DML，写入器需要在业务事务开始前完成 DDL。模型用 `tests/oracle-source-probe.py --oceanbase-oracle-sql-model` 复现。OceanBase 原生租户还需核对驱动、强一致读、空值行为和切换。[试用部署](https://www.oceanbase.com/docs/common-oceanbase-database-standalone-1000000003577351) · [模型证据](../verification/README.md#local-vendor-images-and-sql-models)

## 启动与恢复

先按示例填写源候选地址、业务租户和逐库映射，并提供 `MYSQL_PASSWORD`、`OCEANBASE_PASSWORD` 环境变量。源 GTID/ROW/FULL 及权限要求见 [手册](pipeline.md)，界面操作见[控制台手册](console-and-deployment.md)。CLI 入口如下：

```bash
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar check config/oceanbase-v1.yml
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar run config/oceanbase-v1.yml
```

另一终端查看 `status config/oceanbase-v1.yml`。确定性错误修复后，可在界面恢复对应目标，或执行 `resume config/oceanbase-v1.yml oceanbase-business 7`；命令前同样加 `java -jar ...`，其中7必须替换为当前状态返回的 `errorGeneration`。恢复不跳过原失败事务。首批目标接入时，在向导中选择 OceanBase 并填写用户租户身份，额外目标可继续选择 PostgreSQL 等产品。

新任务使用 `rm_sink_job`、`rm_sink_table` 和 `_rivomesh_owner`。已有任务继续读取匹配自身身份的原回执，并配对保留原日志与业务表。新任务遇到旧回执布局时，为它准备独立的管理库和业务目标。首次建表出现 JDBC 超时时，用原任务账号重新执行 **检查**，核对实际回执表和归属，再恢复。遇到新旧布局混用时，先保持停写并确认原回执。

## 接管已有表后仅同步增量

OceanBase CE 4.3.5.6 的单观察节点 MySQL 租户可从 MySQL 源接管预装表。在目标向导选择 **仅增量**，或配置 `syncMode: INCREMENTAL_ONLY`。每张目标表需是普通非分区 InnoDB 表，有一个有符号 BIGINT 主键。外键、触发器、生成或自动更新列及额外业务唯一约束需要单独规划。

使用 Connector/J 直连观察节点，关闭自动重连，启用租户的 `enable_lock_priority`。接管账号需具备读取全局依赖目录的权限、业务表的 `LOCK TABLES` 和所需写入权限，以及管理回执与归属表的权限。开始前装载与源快照一致的业务行。Worker 在原生多表读锁下逐行核对，事务提交后才确认接管。同行数但内容不同也会暂停该目标。修复到原快照后用同一日志和目标回执继续。

隔离夹具的 2 GiB 租户出现 TxShare 限流，调整到 3 GiB 后完成该轮 DDL 和基线验收。现场按实际表数、元数据开销和并发写入负载确定资源。 [复现脚本](../../tests/oceanbase-target-layout-native.py)

## 数据、事务与索引

CE 4.3.5.6 的 MySQL 模式业务租户已在 Temurin 21 上从 MySQL、PostgreSQL 和 Oracle 源通过全量、增量和进程重启验收。Oracle 的 `RAW(n)` 使用 `VARBINARY(n)`，文本主键需采用可区分尾部空格的 `utf8mb4_0900_bin`。默认小写存表名时，重启会识别目标目录中的物理名称并沿用原快照。 [Oracle 源配置](oracle-source.md#oceanbase-mysql-模式目标) · [实测记录](../verification/README.md#oracle-to-native-oceanbase)

源 database 逐库显式映射到同一业务租户内的目标 database。一个配置可同时写 PostgreSQL、OceanBase 等多个目标，各目标独立确认与暂停。服务可创建目标 database 和表，不创建集群、资源池、租户或用户。

业务修改与目标断点在同一目标事务内提交，通过元数据行锁及 epoch 隔离旧 Worker。事务响应丢失时重读目标断点决定重试，不以源采集进度代替目标应用进度。跨独立目标不提供全局原子提交。

无主键表增加内部 `_rivomesh_row_id`，保留相同值记录的数量；该字段不能由业务修改。UINT64 使用 DECIMAL(20,0)，十进制保持声明精度，JSON 使用原生 JSON，二进制使用 LONGBLOB，日期时间按当前关系目标类型映射。生成列复制源适配器已支持表达式的求值结果，在目标是普通列。不自动复制存储过程、触发器、外键、分区布局、索引物理分布或生成表达式；无法证明兼容的已有目标需要接管计划。

默认 `uniquePolicy: DOWNGRADE_BUSINESS` 将业务 UNIQUE 转成普通索引；主键和实际行身份键不能降级。普通 BTREE 和简单 GSI 可按现有计划生成普通索引，GSI 的全局路由/唯一性和源分区语义不随之保留。表达式、前缀、倒序、全文、空间等索引需要显式转换计划。可选择 `PRESERVE` 保留可表达的业务唯一性，但实际 DDL 约束仍需逐环境验证；GSI 不因此自动具备原产品语义。

降级适用于同步期间仅由服务写入、源约束持续有效、源事务完整按序应用的场景；不能把它当成允许目标任意写入的唯一性保证。既有 UNIQUE 不会自动删除，检查到冲突需制定迁移计划。接管前停止增量写入、完成一致性校验并重建所需约束；完整自动接管工作流仍待完成。

## 部署与权限

任务的 **检查** 使用空结果 SELECT 和只读 EXPLAIN，分别核对当前账号对路由业务表和已有管理回执的权限。各写入动作独立核对，DDL 标为未执行。实测范围为 OceanBase CE 4.3.5.6 MySQL 租户。 [原生夹具](../../tests/oceanbase-permission-native.py) · [OceanBase EXPLAIN](https://en.oceanbase.com/docs/common-oceanbase-database-10000000001031774)

在 Linux/Docker/Helm/原生 Kubernetes 的任务配置中使用同一份 V1 YAML。平台部署文件不负责部署 OceanBase 集群；生产集群、OBProxy、租户资源及网络隔离由数据库平台管理。目标账号需能读取相关元数据，创建映射库/表/索引，并读写业务和 Rivomesh 管理表；`check` 的连接成功不等于全部 DDL/DML 权限均已验证。通过环境引用或受保护配置提供密码。

本地 Journal 适合同机恢复。外部日志可选择 OceanBase 的 MySQL 模式业务租户，V1 配置使用 `journal.mode: EXTERNAL`、`journal.product: OCEANBASE` 及独立的日志数据库。向导可预检日志库可见性，Worker 启动时核对日志身份并验证实际写入和事务锁。单观察节点已验证日志重开和旧写入者隔离，集群接管待独立验收。

## 故障与 FAQ

- **用户名正确却提示租户不匹配？** 检查用户后缀、OBProxy 路由及租户模式。系统租户和 Oracle 租户会被拒绝，不自动修改模式。
- **目标断网或重启？** 可识别的连接类暂时错误退避重连，恢复后按目标断点追平；其他目标继续，积压达到 Journal 配额后采集背压。数据库集群自身选主由 OceanBase 完成，多节点/OBProxy 切换仍需单独验收。
- **SQL 错误？** 对应订阅 PAUSED，保留失败事务。修复权限、类型或约束后，在界面或 CLI 使用当前 `errorGeneration` 恢复原事务；重启不绕过暂停，不自动跳过。
- **目标表或元数据被删除？** 不在旧断点下偷偷建空表继续。保留现场，按数据/断点证据制定重建计划。旧备份、缺失历史和手工删数据不能用普通 resume 修复。
- **为什么强制强一致读？** 故障后必须读取可信的已提交断点，弱读可能看到旧值。连接参数请求 WEAK 不会覆盖本适配器的 STRONG 要求。
- **与 MySQL 目标是否同一种配置？** 协议相近但产品身份、租户和读一致性要求不同，应显式选择 OCEANBASE。
- **源端新增列、改表或删除表？** 初始自动建表不等于完整在线DDL。当前不支持的结构变化会保留安全断点并要求转换计划；不要靠改GTID绕过。完整DDL、校验修复与迁移工作流仍待完成。
- **已有目标能直接接管？** 兼容空表可按结构/归属检查接入；首次接入的非空表，即使看起来与源一致，也需可验证基线和接管计划。当前不自动清空，也不提供无证据续接。
- **性能能达到多少？** 测试容器配额只用于正确性测试，不是硬件容量标准。需按行宽、事务大小、索引、目标数量、积压窗口及租户资源运行基准；硬件容量报告仍待发布。

## 官方参考

- [官方 Docker 测试镜像及资源参数](https://github.com/oceanbase/docker-images/blob/main/oceanbase-ce/README.md)
- [MySQL 模式事务控制](https://docs.oceanbase.com/oceanbase-database/V4.2.1-control-mysql-transactions)
- [系统变量概览](https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000005283255)

## 测试镜像启动诊断

通过验收的官方 all-in-one 夹具使用 8 GiB 实例上限、1 GiB 系统内存、3 GiB 租户资源单元、10 GiB 容器上限和 6 CPU。实例日志盘 5 GiB，数据盘 2 GiB。这些设置用于复现正确性档案，生产容量以实际工作负载测量为准。

资源单元内存不等于业务租户独占内存：实际探针曾显示2GiB单元拆给元租户和业务租户后，业务租户约1GiB。其他租户/缓存及主机负载同样影响恢复。`boot success!` 也不保证数据库已启动；本镜像在 OBD 内存检查失败时仍可能打印该文本。应同时检查实际 observer 进程、业务租户连接、容器 health 和 OBD 日志。不要删除旧数据或跳过同步断点来解决启动资源不足，不要盲目使用 `obd cluster start -f`，该版本的 `-f` 是 force-delete，而非跳过资源检查。

## 复现实库恢复

构建当前发布包，运行 `tests/oceanbase-pipeline-run.sh`。用例检查租户、事务隔离与 epoch，再实测全量、增量、目标停机追平、Worker 强杀、两边独立 SQL 错误、修复和缺表隔离，结束后清理夹具数据库资源。`RIVOMESH_TEST_ARTIFACT` 可以指定仓库相对路径的冻结 JAR。夹具默认通过 OBD 在原容器内停启 observer，并核对业务租户可用。设置 `RIVOMESH_OB_RESTART_STYLE=container` 可测试整容器停启。通过验收的路由档案使用上面的资源配置。进程恢复期间出现 4030 等过渡错误时，目标从原回执自动重试。持续出现 4030 时检查租户与宿主的内存分配，业务约束与缺表仍需修复后恢复。 [OBD 集群命令](https://docs.oceanbase.com/obd/cluster-commands) · [OceanBase 4030](https://www.oceanbase.com/docs/enterprise-oceanbase-database-cn-10000000000372595)

## Temurin 21 原生链路

Temurin 21.0.12.1 制品 `84bce56d75ce5bff72d783e03e3abbb9fcffe8b8329b44de2ed2ab52f1520b70` 通过真实 MySQL 8.4.13 到该目标及 PostgreSQL 17.12 的全量与增量。验收覆盖 JSON、无主键重复行、原快照、目标中断与重启、Worker 强制终止恢复和独立 SQL 修复。 [验收证据](../verification/baseline.json)

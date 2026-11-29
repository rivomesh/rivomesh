# GBase 8a 分析目标

`GBASE_8A` 已验证 GBase 8a MPP Cluster 9.5.3.28.12 FREE 和 JDBC 9.5.0.7-build1。验收集群有两个协调节点、两个数据节点及两个主分片，各有一份副本。Agent 使用 JDK 21 和厂商 8a JDBC，连接协调节点。可填写 `gbase8a.expectedVersion` 指定所需补丁版本。业务数据库与元数据库分开预留，给写入账号授予创建数据库、建表、建视图和读写权限。 [任务示例](../../config/gbase8a-v1.yml) · [厂商安装包和 JDBC 手册](https://www.gbase.cn/download/gbase-8a?category=DOCUMENT)

目标使用追加历史表和只读业务视图。快照完成标记发布后，视图才读取该快照的行。增量提交要求业务事件和全部物理行已可读。主键变更追加旧行的删除标记和新行版本，视图随提交标记切换。恢复时核对原存储身份和确认记录。缺失阶段数据会拦截提交，可以在原历史上重试。业务索引由分析查询和分布策略决定。

首版投影支持整数、布尔、精确小数、文本、JSON 文本和无主键行。物理标识统一转小写。大小写折叠冲突、已有同名对象和需要迁移的数据类型会停在检查阶段或建表阶段。单条规范化消息上限为 32 KiB。当前历史保留对存储需求有直接影响，生产容量、跨宿主机故障切换和其他小版本仍需按部署验收。

Docker 开发实例已用 PostgreSQL 17.12 模型验证暂存不可见、重复批次、原存储重连、物理行缺失和主键迁移。跨两个命名空间的提交标记已经写入、应用尚未确认时，强制停止模型数据库并从原 Docker 数据卷重启，再打开原 JDBC 日志重放同一事务，两个视图都保留正确结果，确认位点只推进一次。真实 MPP 集群也通过提交标记可见性、分布键变更、物理暂存行缺失拒绝、原存储重连及原 JDBC 日志重放。测试在 ARM64 Docker 的 amd64 模拟环境运行了厂商引擎。 [实测记录](../verification/first-release-connectors.json) [Docker 验收脚本](../../deploy/development/verify-gbase8a.sh)

使用同一 Docker 制品运行 MySQL 8.4.13 → GBase 8a 任务，验证全量后正常接入增量。停止协调节点后提交一笔包含主键迁移和无主键删除的事务。原协调节点恢复后，同一个 Worker 继续投递，目标保留精确小数、中文和正确的重复行计数。

通过表级路由可把业务视图改名并放入同一虚拟集群下的其他数据库，物化数据和发布回执仍在管理库。单协调节点、单数据节点的 GBase 8a 9.5.3.28 FREE 已用 MySQL 8.4.13 验证同一事务更新两个目标库、确认丢失重放和原日志续传。使用虚拟集群时，JDBC URL 可设置 `vcName` 并填写实际连接数据库。 [逐表路由验收](../sdd/004-task-operations-and-routing/acceptance.md) · [厂商 JDBC 手册](https://cdn.gbase.cn/products/30/DOCUMENT/GBase%208a%20%E7%A8%8B%E5%BA%8F%E5%91%98%E6%89%8B%E5%86%8CJDBC%E7%AF%87.pdf)

原生验收时，将厂商 JDBC 放入开发实例的驱动目录。通过 `RIVO_GBASE8A_URL`、`RIVO_GBASE8A_USER`、`RIVO_GBASE8A_PASSWORD` 指定从 Docker 网络可访问的专用测试集群，再执行 `deploy/development/verify-gbase8a.sh native`。用例会生成独立的 `rm8a_` 测试数据库，覆盖物理行缺失后拒绝发布、原存储重连及原日志重放。


## 从已校验的导出文件开始仅增量

验收档案使用 GBase 8a 9.5.3.28.12 FREE 构建 `9.5.3.28.12509af275af`，
一个协调节点和一个数据节点。源端使用 MySQL，显式选择一张未分片的表，
指定一个新的 GBase 8a 查询视图，使用单机本地日志。已有可写表保留原位。
RivoMesh 用其只读导出与保留的源快照逐行核对，将匹配的数据写入新受管表，
再次核对完整数据后发布新视图。

导出约定切点的数据时，先暂停原表的其他写入。在已验收的单协调节点构建中，一个会话执行 `LOCK TABLES ... WRITE` 并保持连接时，另一普通账号仍可提交插入。由操作员保护切点，并把已完成的导出只读挂载。 [真库写入隔离探针](../../tests/gbase8a-export-baseline-native.py)

由操作员按源端列顺序把所选列导出为一个文件。Int64 字段使用 ASCII 十进制，
字符串使用大写 UTF-8 十六进制并加前缀 `S`，NULL 使用 `N`。字段用
`|` 分隔，记录以 LF 结尾。这样可以区分 NULL、空字符串、Unicode、分隔符
以及字符串内的换行。下面是一个主键和备注列的例子。

```sql
SELECT CAST(id AS CHAR), CASE WHEN note IS NULL THEN 'N' ELSE CONCAT('S', HEX(note)) END
FROM existing.orders ORDER BY id
INTO OUTFILE '/operator-export/retained.psv'
FIELDS TERMINATED BY '|' LINES TERMINATED BY '\n';
```

导出阶段使用操作员专用的可写目录。将完成的文件放进 Worker 专用的只读挂载，
通过 `RIVOMESH_GBASE8A_SEED_DIRECTORY` 指定挂载目录的绝对路径，并填写文件
的小写 SHA-256。Worker 拒绝符号链接，查询和发布只用新业务库与管理库的权限。
保留原文件至基线可见。后续恢复使用原始日志、原生回执表及历史表身份。

在任务向导中为 GBase 8a 选择**仅增量**，填写导出文件名和 SHA-256，再显式选择
一张表。通过 YAML 配置时使用以下目标选项。

```yaml
syncMode: INCREMENTAL_ONLY
explicitTablesOnly: true
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: analytics_new
    targetTable: orders_live
gbase8a:
  expectedVersion: '9.5.3'
  exportBaseline:
    file: retained.psv
    sha256: <小写 SHA-256>
```

该档案支持最多 4,096 行，导出文件和规范化内容各最多 1 MiB，最多八个 Int64
或 String 列，以及一个非空有符号 Int64 主键。导出后写入旧 GBase 表的数据仍在
旧表，新视图沿 MySQL 原切点同步。原地接管和集群 Worker 恢复仍需各自验收。
[厂商导出语法](https://cdn.gbase.cn/products/30/WYp0qy85K9ciqDMnYt463/GBase%208a%20MPP%20Cluster%E4%BA%A7%E5%93%81%E6%89%8B%E5%86%8C_V953.pdf) · [原生测试](../../tests/gbase8a-export-baseline-native.py)

### 在维护窗口保留原查询名

让受管视图追到约定切点，暂停原表的应用读写和 DDL，并核对行数据、查询权限和依赖。记录原表在 `information_schema.tables` 中的 `TABLE_ID`，选择空闲归档名。保持原表和视图在同一虚拟集群。

```sql
RENAME TABLE existing.orders TO existing.orders_previous;
CREATE VIEW existing.orders AS SELECT id, note FROM analytics_new.orders_live;
```

两条 DDL 中间有查询空档。连接中断时，先核对原表身份。如果原名空闲且归档表保持记录的 `TABLE_ID`，只需补建视图。如果视图已建好，核对定义及实际业务查询，再恢复读流量。旧表仍以归档名保留原数据。回退时先确认旧表符合要恢复的切点，再于维护窗口移除准确匹配的视图，最后把原表改回旧名。用业务账号核对权限和查询结果后恢复流量。 [GBase 改名语法](https://www.gbase.cn/news/4124) · [真库夹具](../../tests/gbase8a-export-baseline-native.py)

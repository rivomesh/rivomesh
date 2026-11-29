# Doris 目标、恢复与 FAQ

English：[Doris](../en/doris.md)。配置：[doris-v1.yml](../../config/doris-v1.yml)。

## 按表路由到 Doris 数据库

在 **表级路由** 中配置每张源表的目标数据库和公开视图名。未列出的表沿用库级映射，选择“仅同步已列出的表”时只投递指定表。版本化数据和回执由管理库保存，Worker 重启后沿用原路由和原生回执。启动前先查看路由预检。 [任务配置](pipeline.md)

## 当前范围

已实现原生 MySQL 协议建表/元数据与 HTTP Stream Load 写入，独立原生恢复及真实 MySQL＋PostgreSQL 联合故障链路均已通过，见[归档证据](../verification/README.md)。首批环境为官方 `apache/doris:all-in-one-4.1.3` ARM64 镜像，内部报告 `doris-4.1.3-rc02-7126cf65d96`。这不是全部 Doris 版本、集群或生产性能验收。

Doris 是分析物化目标。关系库事务目标仍使用自身事务/断点协议，Doris 不进入普通 MySQL JDBC Sink，也不作为外部 Journal。实测源包括 MySQL、PostgreSQL 和 Oracle。各档案均使用显式命名空间映射，并可同时投递其他目标。

## 数据布局与一致性

每张源表在 `metadataSchema` 内建立专属物理 Unique Key/Merge-on-Write 表，业务映射库使用源表名的查询视图，按源列顺序隐藏内部字段并排除删除标记。内部表名由任务、订阅、流代次和源表身份生成，短于64字符；完整归属信息仍保留，冲突不会覆盖其他对象。

内部身份键来自主键、身份键或标准化无主键行身份；不是业务 UNIQUE(email)。无主键相同值的多条记录拥有不同内部身份，删除一条不会删除所有重复值。源版本号和行序号编码为LARGEINT，较旧请求不能覆盖较新状态。删除保留当前版本的墓碑行，不依赖可被压缩清理的原生删除标记来阻挡旧数据。只查询业务视图，不直接修改内部表或删除墓碑。

同表单次Stream Load具有原生可见性，但源事务可能拆成多个表/行批次，因此**不提供源跨表事务的整体可见性**。全量或积压未追平的视图不可直接作为业务切换一致性边界。目标仅由同步服务写入；此分析布局不能直接当作同构OLTP库接管业务写入。

## 使用 Parquet 校验既有数据并继续增量

已验收档案使用 Doris 4.1.3 测试镜像中的原生构建
`doris-4.1.3-rc02-7126cf65d96`，部署一个 FE 和一个 BE。源端使用 MySQL，
显式选择一张表，配置一个新的 Doris 查询视图。已有可写 Doris 表保留原位。
Worker 将它的 Parquet 导出与原切点保留的 MySQL 快照逐行核对，校验通过后
把数据一次性写入独立受管表。再次核对受管表内容并写完 Doris 的可见回执后，
新视图才对外显示完整基线。之后写入旧 Doris 表的数据仍只留在旧表。

由操作员将所选列导出为一个完整的 Parquet 文件。将文件放进指定 BE 的专用只读
挂载，将该目录配置为 `user_files_secure_path`，并单独使用可写目录执行导出。
专用目录只存放同一访问范围内的数据。实测版本中，已认证账号可以直接通过
`LOCAL()` 读取该目录。Worker 仅需专用管理库和输出库的
`SELECT_PRIV`、`LOAD_PRIV`、`CREATE_PRIV`、`SHOW_VIEW_PRIV`，
以及默认的系统目录查询权限。Worker 使用原生分区标识确认受管表，
无需授予读取旧表的权限。

在任务向导中为 Doris 选择**仅增量**，填写 Parquet 文件名和 BE ID，再显式选择一张表。通过 YAML 配置时，使用以下目标选项。

```yaml
syncMode: INCREMENTAL_ONLY
explicitTablesOnly: true
tableRoutes:
  - sourceDatabase: sales
    sourceTable: orders
    targetNamespace: analytics_new
    targetTable: orders_live
doris:
  replicas: 1
  buckets: 1
  autoCreate: true
  secondaryIndexes: NONE
  parquetBaseline:
    file: retained.parquet
    backendId: 10002
```

首次复制期间在指定 BE 保留同一个只读文件。重启会从已写入的分片继续，
文件内容变化或切点不一致会拒绝续传。首次复制可见后，可以撤下种子文件。
后续恢复仍使用原日志、受管 Doris 表和持久回执。比较支持至多 4,096 行、
1 MiB 规范化数据、八个 Int64 或 String 列及一个非空 Int64 主键。
多 BE 和原地接管已有可写 Doris 表仍需单独验收。
[Doris 原生导出](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/data-modification/load-and-export/OUTFILE/) · [原生验收用例](../../tests/doris-parquet-baseline-native.py)

### Doris 4.1.3 保留原业务查询名

已有 OLAP 表可在约定维护窗口内切换为只读入口，查询独立通过校验的 Parquet 基线和后续 CDC 数据。适用版本及数据范围沿用上述基线。RivoMesh 任务始终配置为独立受管视图。本流程适用于使用明确列名查询原表的独立应用。安排维护前，单独盘点有依赖的视图、任务、权限和写入应用。

1. 在维护窗口内暂停其他客户端访问原表及两个切换名称，等待外部写入、DDL 和导入结束。将源写入停在共同切点，等两边数据追到该切点并逐行一致。将确认切点、原表 Tablet ID、空闲归档名和完整视图定义记录在变更单中。
2. 使用具备原表改名、创建转发视图及查询受管视图权限的数据库操作账号。原 OLAP 表存在且归档名空闲时执行改名。归档表已持有原 Tablet、原名空闲时创建转发视图。替换下例的库表名和列清单。

   ```sql
   SHOW TABLETS FROM warehouse.orders;
   ALTER TABLE warehouse.orders RENAME orders_retained;
   CREATE VIEW warehouse.orders AS SELECT id, note FROM synchronized.orders;
   SHOW CREATE VIEW warehouse.orders;
   ```

3. SQL 会话中断后，从 `information_schema.tables` 检查两个名称，再核对归档表 Tablet ID 和已存视图定义。原名仍持有原 Tablet、归档名空闲时，从改名继续。归档名持有原 Tablet、原名空闲时，从创建视图继续。归档表及指定转发视图都存在时，核对结果后恢复访问。其他状态保持暂停，现场对账处理。保留归档表并沿用 RivoMesh 原确认位点。
4. 使用实际业务查询账号，通过原名核对切点数据和权限，确认归档表访问符合预期。恢复查询和源写入后，再通过原名核对后续 CDC 变更。

改名和创建视图分别提交，中间有查询空档。Doris 4.1.3 的原子换表要求两边都是 OLAP 表，因此需使用上述维护流程。切换后原查询名只用于读取。[Doris 表改名](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-RENAME/) · [Doris 创建视图](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/view/CREATE-VIEW/) · [Doris 原子换表](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-REPLACE/)

使用已打包应用和本地缓存的 `apache/doris:all-in-one-4.1.3` 镜像运行验收。夹具启动隔离的 Doris 实例，使用预置源日志，在两次 DDL 之间重启 Doris，验证原查询名可以读到后续两次 CDC 投递结果。[原生验收用例](../../tests/doris-parquet-baseline-native.py)

```sh
python3 tests/doris-parquet-baseline-native.py --read-name-cutover \
  --artifact "$app" --javac "$JAVA_HOME/bin/javac" --java "$JAVA_HOME/bin/java" \
  --output target/doris-read-name/manifest.json
```

## 类型与索引

| 源规范类型 | Doris存储 |
|---|---|
| BOOLEAN / INT64 | BOOLEAN / BIGINT |
| UINT64 | LARGEINT，范围仍限定源无符号64位 |
| DECIMAL | DECIMAL(P,S)，支持配置范围1–76，SQL会话启用decimal256；MySQL65位已实测 |
| FLOAT32 / FLOAT64 | FLOAT / DOUBLE；拒绝非有限值 |
| STRING / JSON / DATE / TIME / DATETIME / TIMESTAMP | 无损文本STRING，不冒充原生JSONB/日期时间语义 |
| BYTES / GEOMETRY | base64文本STRING，可解码恢复原字节 |

生成列沿用当前源适配器支持的表达式范围，同步已求值的结果，不在目标重建生成表达式。源空值和字段缺失分别处理，要求完整行镜像。Stream Load强制 `num_as_string=true`，防止大整数/小数在JSON解析时先转成double；JSON作为字符串传输，不改变其内部数字。

默认 `secondaryIndexes: INVERTED`：普通BTREE、业务UNIQUE及通用GSI标记转换为按列非唯一倒排索引，复合索引可能拆成多列索引。此转换不保留业务唯一约束、源排序/排序规则、复合前缀或全局路由。内部行身份不降级。表达式/前缀/全文/空间及不支持类型需要明确计划，不能静默省略；`NONE`明确省略次级索引。检查结果包含 `dorisIndexPlans`，与源索引、动作和差异对应。修改初始化后的索引/分桶/副本策略会要求迁移，不能改指纹绕过。

## 连接、权限与部署

`url`是Doris FE的MySQL协议入口（通常9030），`doris.loadUrl`是HTTP源地址，可直接使用BE（通常8040）。FE HTTP入口的307/308只允许转发到 `redirectOrigins`列出的精确源地址（协议、主机、端口）；路径必须保持，禁止URL凭据、查询参数和HTTPS降级。所有入口必须属于同一Doris集群，身份/回执核验不能代替正确的网络配置。

源/目标账号和密码使用独立字段及环境引用。首批对象身份检查使用SHOW FRONTENDS/SHOW TABLETS，按Doris权限要求需要专用Doris ADMIN账号，尚无最小权限替代配置；控制台账号角色与数据库权限不同。业务查询账号应只访问业务视图。SQL和HTTP的TLS配置需单独验收。

默认3副本，需要足够BE；单BE测试必须显式配置 `replicas: 1`，程序不会自动降低副本数。`buckets`默认4、范围1–64；副本配置范围1–5。测试Compose中的资源限制是验证工具参数，不是“多少硬件达到多少吞吐”的生产标准。

CLI运行方式与其他同步任务一致；Web向导选择Apache Doris，配置SQL/HTTP入口、重定向白名单、副本、分桶、索引策略，先检查再启动。检查只读源结构并检查Doris SQL能力与HTTP健康，不创建表，也不证明LOAD/DDL权限。

SQL连接强制有限连接/socket超时，并关闭Connector/J查询取消计时器，以避开断连清理时的计时器空指针；不通过把任意程序异常当成网络错误来掩盖问题。HTTP有独立连接/读取超时、请求/响应大小上限，不在客户端内部盲目重试不确定的PUT。

## 确认与故障恢复

Stream Load要求零过滤、严格模式、完整输入行数确认。返回Publish Timeout或运行中标签时不推进断点。每次尝试使用独立加载标签；版本行和持久目标回执承担幂等性，取消/过期标签不作为永久断点。收到成功/已完成标签后，还要核对实际行的键、版本、删除状态和列值；元数据也检查实际保存内容。

业务行/元数据确认后，写入保留在目标的批次回执，再将回执位置写Journal，最后推进该订阅事务断点。网络响应不确定或进程崩溃可重放；较新版本不会被旧请求覆盖。Doris与其他目标独立确认，Doris暂时不可用时关系库目标可以继续，日志达到配额后才触发背压。

重启先检查物理Tablet身份、归属、结构、视图及最新已确认回执。已建立目标丢失不会沿旧断点自动创建空对象。完整FE＋BE恢复到旧非空备份、但Journal仍保存新断点时，最新回执缺失会阻止续传；恢复正确目标或制定重建计划。备份应协调数据、元数据和Journal，不能只恢复部分业务表；不一致的逐表回退、任意外部篡改需要对账/修复流程，当前不宣称全面检测。

暂停返回Doris `UNCONFIRMED_IN_FLIGHT_MATERIALIZATION`，表示不能撤销已经进入目标的请求；关系库目标可返回FENCED。不能据此宣称Doris已经成为业务接管屏障。确定性结构、数据、权限错误暂停该订阅，修复后按错误代次恢复；不跳过原事务。

## 迁移 Doris 回执表

新订阅使用 `rm_doris_` 回执表。已有订阅收到 `DORIS_RECEIPT_MIGRATION_REQUIRED` 时，停止任务和自动重启，备份任务日志和 Doris 管理库。核对已有查询及视图对管理表名的引用，再使用原 V1 配置和有改名权限的数据库账户执行迁移。

```sh
java -jar "$app" migrate-doris-receipts task.yml doris --confirm-offline
java -jar "$app" migrate-doris-receipts task.yml doris --confirm-offline --rollback "$checkpoint_sha256"
```

迁移检查任务租约、确认位点、原回执与 Tablet 身份，随后执行回执表改名。保留 `checkpointSha256`，位点或身份变化后旧凭证无法回退。命令超时后在同一次停机窗口重试时会重新检查当前布局。若目标此前已暂停，迁移后按当前 `errorGeneration` 恢复该订阅。业务物化表的名称切换另有验收范围。 [Apache Doris 表改名](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-RENAME/)

## FAQ

**目标UNIQUE和GSI在哪里？** 业务UNIQUE/GSI只做非唯一物理加速，源约束及独占写入保证追平状态；不支持外部应用同时向该布局写入。Doris的内部UNIQUE KEY保护行身份，与业务唯一键不同。

**为什么有视图和内部表？** 用于隐藏无主键身份、版本与删除标记，同时保持业务列顺序。不得用同名普通表替换视图或把私有物化表当源表DDL的完全等价物。

**SQL入口能连但写入失败？** HTTP健康不检查LOAD权限，且SQL/HTTP是不同入口。核对同集群地址、账号、LOAD/DDL及元数据身份权限；FE重定向需要准确白名单。

**SQL错误是否影响其他目标？** 确定性错误暂停本目标，其他目标继续。修复后使用界面独立恢复或 `resume config.yml subscriptionId expectedErrorGeneration` 重试原事务；不要修改GTID/已确认序号。

**已有非空表可以保留原查询名吗？** 独立 Parquet 基线通过校验后，可按上文的维护窗口流程切换。原可写表以归档名保留，业务通过原名的转发视图查询后续变更。

**保留空间会自动释放吗？** Source Journal按独立ACK回收；目标回执、墓碑和物理索引不计入Journal逻辑配额，需另外监控。目标回执压缩/清理、长稳与硬件基准尚未完成。

## 官方依据与验收边界

设计依据：[Stream Load](https://doris.apache.org/docs/4.x/data-operate/import/import-way/stream-load-manual/)、[Unique Key并发更新](https://doris.apache.org/docs/4.x/data-operate/update/unique-update-concurrent-control/)、[JSON导入精度](https://doris.apache.org/docs/4.x/data-operate/import/file-format/json/)、[Tablet权限与身份](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/data-and-status-management/SHOW-TABLET/)、[官方测试镜像](https://doris.apache.org/community/developer-guide/all-in-one-image/)。这些产品文档不是本项目的验收证明；实际范围见[验证记录](../validation.md)。完整集群/存算分离、FE/BE联合故障、TLS、海量表/巨型事务、接管/修复/迁移及吞吐矩阵仍待完成。

## SQL 模式与字符校验

目录、回执和行核验的值通过 MySQL 二进制服务端预编译参数传递，不拼接源表名到字符串值。适配器强制 `useServerPrepStmts=true` 和 `emulateUnsupportedPstmts=false`；不支持该协议的版本会明确失败，不回退为字符串插值。DDL 注释只允许内部安全标识。已在 Doris4.1.3/Java8 实测空 SQL 模式及 `NO_BACKSLASH_ESCAPES`，包括引号/反斜杠表名、Unicode/emoji 文本、快照、增量和会话重建。非法 UTF-16 文本以 `DORIS_TEXT_ENCODING_INVALID` 暂停，不反复重试同一非法内容，见[补充验证](../verification/README.md)。

Sources: [Doris prepared statements](https://doris.apache.org/docs/4.x/key-features/prepared-statement/), [string literals](https://doris.apache.org/docs/3.x/sql-manual/basic-element/literal/string-literal/).

参数绑定修改后，当前发布包9a087又通过实际MySQL8.4.13→PostgreSQL17.12＋Doris4.1.3联合用例，包含目标停机自动追平、Worker强杀续传、SQL修复重试及视图丢失隔离。原生特殊SQL模式/旧备份用例使用11667063；两包14个Doris适配器类逐字节一致，验收范围和包差异见[补充证据](../verification/README.md)。

## Java 21 停机与回执验证

ARM64 夹具使用 MySQL 8.4.13、PostgreSQL 17.12 和 Doris 4.1.3 单容器镜像。Doris 停机期间 PostgreSQL 继续推进，Doris 保留原确认位点和精确回执。Doris 与 Worker 重启后，仍可从同一批 Doris 元数据 Tablet 读回原回执和后续回执。PostgreSQL 约束错误修复后，单独重放该订阅不会改变 Doris 回执。夹具也验证 Doris 视图丢失时仅暂停该订阅，并将其暂停隔离标记为未确认。

构建 Java 21 发布包和测试类后，运行 `RIVOMESH_TEST_PREBUILT=1 bash tests/doris-pipeline-run.sh`。夹具使用临时数据库，停机和启动沿用原 Doris 数据卷。本场景覆盖单 FE 和单 BE 的连接器行为，多节点故障切换需单独验收。[Doris 单容器测试镜像](https://doris.apache.org/community/developer-guide/all-in-one-image/) · [验收记录](../verification/README.md)

### 三个 BE 副本

Doris 4.1.3 实库夹具使用一个 FE、三个分别挂载持久卷的 BE 进程以及 `doris.replicas: 3`。两个 BE 在线时可确认新批次。只剩一个 BE 时 Doris 保留最后回执并以 `DORIS_LOAD_REJECTED` 暂停，PostgreSQL 订阅继续。原 BE 返回后，在管理界面恢复 Doris 订阅，或向命令行 `resume` 传入当前错误代次。积压 WAL 从原回执接续。全部恢复后，三个原副本的每个 tablet 都达到同一版本。

保持 BE 注册地址与原数据卷配对。夹具使用固定写入 BE，验证其余 BE 故障。另有实库演练强杀单 FE，确认 SQL 同级订阅继续，再用原元数据卷和原地址启动新的 FE 容器。同一 Worker 核对原回执后自动补齐积压。独立三 FE、三 BE 夹具已验证 FE 选主和 Stream Load 写入节点切换。夹具将稳定 SQL 入口切到当选 FE，并将稳定 Stream Load 入口切到可用 BE。Rivomesh 重连后沿用原回执补投积压，入口路由由部署环境提供。生产 TLS、跨主机存储及容量仍需部署验收。[FE 与写入入口证据](../verification/README.md#doris-fe-election-and-load-coordinator-replacement)[FE 替换证据](../verification/README.md#doris-fe-replacement-on-original-metadata)[Doris 多数派写入](https://doris.apache.org/docs/4.x/data-operate/import/load-best-practices/load-high-availability/) · [实库验收](../verification/README.md#doris-three-backend-majority-and-original-replica-recovery)

### Stream Load HTTPS 入口

Doris 4.1.3 实测通过 Apache APISIX 3.19.0 终止 TLS 后接收 Stream Load 请求。将 `doris.loadUrl` 指向 HTTPS 入口，并在 Controller 和 Worker 信任库安装签发 CA。实库夹具在建表前验证 CA 和主机名拒绝，核对全量及增量的 HTTPS 请求，并在 Worker 强杀后保留原 WAL 槽和快照。验收覆盖 Worker 到网关，网关到 BE 使用私有 HTTP 路由。FE SQL 和集群内部链路需分别验收。 [实库夹具](../verification/README.md#doris-stream-load-through-a-tls-gateway)。

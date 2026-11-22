# 采集故障恢复

[English](../en/capture-recovery.md)

当 V3 任务进入 `ERROR` 且失败阶段位于源连接、读日志、解码、快照、发现、DDL 或转换时，管理员可以在故障卡片打开 **检查采集恢复**。固定 Agent 部署可从任一管理入口发起检查，实际读取由任务所属 Agent 执行。检查报告列出可能受影响的订阅、原断点摘要、源准入结果及后续步骤。

```sh
java -jar rivomesh.jar review-source /etc/rivomesh/tasks/pipeline.yml
```

报告校验任务身份、原采集位置和快照依赖。源端只执行准入读取。检查期间若任务代次、断点或配置发生变化，刷新任务后重新检查。

| 观察结果 | 恢复步骤 |
|---|---|
| `SOURCE_LOG_GAP` | 保留 GTID 和可取得的原始 binlog。恢复缺失日志，或由数据库运维恢复持有完整日志的合格主库。检查通过后从原位置恢复。 |
| `POSTGRESQL_REQUIRED_WAL_UNAVAILABLE` | 保留原复制槽、所需 WAL、日志库和 LSN 证据。评估恢复原槽及 WAL 的可行性。无法恢复时，审阅新基线和受影响目标范围。 |
| `SOURCE_CHECKPOINT_AVAILABLE` 且失败阶段为解码、DDL 或快照 | 保留原始事件并处理解码档案、结构变更或读取权限，再重试原断点。源准入通过只证明原断点仍满足恢复条件。 |
| `UNPROVEN_SOURCE_RANGE` | 缺口事务边界和内容待确认。继续使用原日志和断点开展核查。把所有订阅纳入影响范围。 |

MySQL 因 DDL 停止时，报告可比较日志中最新保存的结构和源端当前目录。结果列出有限数量的变更表、列差异、行身份键变化及定义摘要。源目录可能已经包含后续 DDL。保留原 binlog 位点，处理结构变更后再决定是否重试。

采集恢复页也显示触发暂停的原始 MySQL binlog Query 事件。失败代次和原日志断点绑定该 GTID、源服务 UUID、binlog 文件与起止偏移、默认库、解码 SQL 的 SHA-256 和字节数。证据及 API 只保留摘要和坐标。需要审阅原语句时须保留源 binlog。后续 DDL 可以改变当前目录差异，原始事件继续保留。审阅过程不应用结构变更，也不移动断点。[实库验收](../verification/README.md#mysql-original-binlog-query-event)

### 审批并恢复 MySQL 加列

CLI 恢复支持一条原始 `ALTER TABLE … ADD [COLUMN] … INT|BIGINT [UNSIGNED]|JSON|DECIMAL(p,s) [NULL]` 事件，为已采集的有主键表追加一个可空的有符号整数、无符号 BIGINT、JSON 或精确 DECIMAL 列。所有订阅和外部日志库均使用 PostgreSQL。目标与日志库共享同一 JDBC URL 且各目标使用同一 JDBC 账号时，审批变更在同一个数据库事务中提交。该账号须能访问日志库和目标的元数据 schema、创建日志回执表，以及锁定和修改各映射的目标表。无符号 BIGINT 使用 PostgreSQL NUMERIC(20,0)，完整保留 64 位无符号整数范围。每个映射使用独立的目标 schema。由 Rivomesh 独占目标业务写入。

DECIMAL 须显式声明精度和小数位，精度为 1 至 65 位，小数位为 0 至 30 位且不超过精度。审批摘要绑定源声明和小数位。MySQL 5.7.44 和 8.4.13 的开发包均实测 65 位数值。[实库记录](../verification/README.md#mysql-reviewed-decimal-addition)

同一审批链路也支持 `ALTER TABLE … ADD [UNIQUE] INDEX … (列名, …)`。只处理有主键表新增的普通 BTREE 次级索引。预览会显示每个 PostgreSQL 订阅保留唯一性或把业务 UNIQUE 转成普通索引的结果。原主键、列和快照保持。

计划变更时先暂停源端业务写入，等全部订阅确认最后一笔已采集事务，再执行 DDL。非计划变更发生时，源采集与目标投递须已停在同一切点。在运维私有文件中保留原始 Query 的解码文本，文件字节须与事件一致，包括事件中已有的结束符和空白。通过 `status` 或采集恢复报告查看当前故障代次。

```sh
java -jar rivomesh.jar plan-mysql-ddl pipeline.yml original-query.sql <故障代次>
java -jar rivomesh.jar apply-mysql-ddl pipeline.yml original-query.sql <故障代次> <sha256> <请求UUID>
java -jar rivomesh.jar resume-pipeline pipeline.yml <恢复代次>
```

核对源 GTID、各目标实体表及结构摘要。使用已审阅的 SHA-256，为本次操作生成一个 UUID。执行命令会重新核验计划，在同一 PostgreSQL 事务提交各映射目标的加列、新结构版本、源 GTID 和操作回执。目标既有行的新列值为 SQL NULL，原快照 ID、计数和目标事务确认保持原值。使用回执中的 `resumeGeneration` 授权恢复采集，然后重新启动已退出的独立 Worker。执行结果丢失时，用相同摘要、故障代次和 UUID 重试即可取回回执。

`MYSQL_DDL_SOURCE_HEAD_CHANGED` 表示当前目录可能已包含后续事务。源写入实例变更会触发 `MYSQL_DDL_SOURCE_AUTHORITY_CHANGED`。保留原始 binlog，在可证明的目录切点审阅恢复方案。停运 Worker 后，将日志库、目标元数据和业务 schema 放在同一份 PostgreSQL 备份里。保留恢复期间所需的 MySQL 原始 binlog。恢复备份后先核对回执、源断点和目标水位，再启动 Worker。其他 DDL 形式和仍有未修复数据缺口的流水线须另行制定恢复方案。

审批也支持 `ALTER TABLE … DROP INDEX` 删除一个既有普通 BTREE 二级索引。执行前须核对各目标的原索引定义。分库中断后复核已完成的目标，保持主键和原快照，再恢复后续增量。[实库记录](../verification/README.md#mysql-reviewed-secondary-index-removal)

审批支持用 `ALTER TABLE … RENAME INDEX old TO new` 或 `RENAME KEY` 修改一个次级 B-tree 索引名称。计划逐订阅展示投影前后的名称。PostgreSQL 保留原索引 OID 和 filenode。分库重试时，即使替代索引的列和唯一性一致，原生切点核对也会拒绝。

#### PostgreSQL 分库时恢复已批准的变更

日志库和目标分开时，原外部日志先持久化审批意图。每个目标在自己的事务内提交 DDL 和结构回执。全部目标核验通过后才推进源位点。处理中，已提交目标可以先看到列或索引变化。审批期间须隔离其他写入者和结构变更。

`MYSQL_DDL_MIGRATION_PENDING` 会阻止普通恢复。修复原目标库或连接后，在界面重新审阅，或用命令行提交原审批 SHA-256 和故障代次。有权限的管理员可以通过新请求继续同一个意图。Rivomesh 重新核对目标数据库和表身份、结构回执、列或索引形状及快照，再完成剩余目标。意图损坏、目标恢复到较早的结构回执或目标被修改时会拒绝。协调备份须包括涉及的所有数据库和原源日志。

分库档案使用原 PostgreSQL DDL 安全检查。目标账号还须能够读取 `pg_control_system()` 和 `pg_database` 中的原生身份。请使用实际部署账号预先核验。[实库记录](../verification/README.md#mysql-ddl-recovery-across-postgresql-databases)

#### 从管理界面审批

在采集故障卡片打开 **审阅采集恢复**，再选择 **审阅结构变更计划**。执行该任务的 Agent 从原 MySQL binlog 位置重读 Query，核对校验和、原始指纹、GTID 和当前目录。界面展示源对象、GTID、拟改变的结构和受影响目标。核对后勾选确认，再选择 **批准并应用**。先在操作记录查看回执，再点 **修复后恢复**。

两个管理入口共用同一审批命令。Agent 离线时，审批可先进入持久队列。原 Agent 恢复后按同一摘要复核并执行，重复提交可查询原回执。任务保留原快照和目标确认，应用后停在新的恢复代次。此路径使用原日志里可读的 CRC32 Query 事件，审批请求只包含任务修订、故障代次、批准摘要和请求 ID。

API 客户端向 `POST /api/tasks/{id}/mysql-ddl/review` 提交 `expectedRevision` 和 `failureGeneration`。向 `POST /api/tasks/{id}/mysql-ddl/apply` 另外提交审核返回的 `approvedSha256`，以标准 UUID 作为 `X-Request-ID`。浏览器会话沿用 CSRF 校验。CLI 也可在原 SQL 文件位置使用 `--binlog` 从源读取原事件。

### 常见问题

Oracle 可空列新增审批会分别显示原 DDL 的事件 SCN 和闭合归档断点。支持范围、事务回滚、重启及归档含未投递数据时的处理见 Oracle 操作指南。 [审批执行 Oracle 列新增](oracle-source.md#审批执行-oracle-列新增)

**为什么目标库有数据，采集仍停在原位置？** 目标可能仍保有之前已成功同步的数据。查看任务的采集断点和每个订阅的确认水位。

**什么时候可以使用事务跳过？** 当事件已经形成可审阅的完整目标事务、目标状态明确且符合审批条件时，使用[事务跳过](transaction-skip.md)流程。源端范围隔离和批准排除由 RC-04 的后续工作跟踪。

### MySQL 原生事务边界

受支持的 `SOURCE_DECODE` 故障可查看原断点后的第一个事务。检查从同一 MySQL 实例及同一 binlog 文件读取最多 256 条事件头，要求位移连续直到 `Xid`，展示 GTID、文件范围和涉及表。`nextTransactionHeaders` 的范围为 `BINLOG_HEADERS_ONLY`，应保留原始 binlog 供行内容审阅和审批。轮换、断档、后端变化、未知事件或不完整事务边界都可能导致证据缺失。读取权限沿用 MySQL 复制账号。[MySQL 事件说明](https://dev.mysql.com/doc/refman/8.4/en/show-binlog-events.html) · [实库证据](../verification/README.md#mysql-decode-header-review)

采集租约释放后，可验证完整事务字节范围。首批档案覆盖一个不超过 4 MiB 的 CRC32 binlog 行事务。命令通过复制连接读取原日志，逐事件校验 CRC32，核对 GTID、偏移和提交位置。终端输出为摘要和元数据。

```sh
java -jar rivomesh.jar review-source /etc/rivomesh/tasks/pipeline.yml --verify-contents
java -jar rivomesh.jar review-source /etc/rivomesh/tasks/pipeline.yml \
  --retain-contents /var/lib/rivomesh/source-evidence
```

留存前在支持硬链接的文件系统创建操作员专用的 `0700` 目录。每份 `0600` 归档保存审阅信息、断点哈希和原始二进制事件。重复保留相同证据会复用按 SHA 命名的文件。原事件包含业务行值，应按证据保留和备份策略保护该目录。两个命令均保留原采集断点。[实库验收](../verification/README.md#retained-mysql-binlog-contents)

### 从管理界面留存

管理员审阅原生事务边界后，可以选择 **留存原始事务**。分离模式下，持久命令由任务所属 Agent 执行，关联审阅的边界哈希、配置修订和采集错误代次。操作回执提供文件名和归档 SHA-256。二进制事件保存在 Agent 私有的 `capture-evidence/<taskId>` 目录，每个任务的归档预算为 256 MiB。采集断点和故障状态维持原值。使用同一请求重试时，各管理入口返回同一回执。

使用 API 时，为 `POST /api/tasks/{id}/actions` 提供 `X-Request-ID` 及审阅时的值。

```json
{
  "action": "CAPTURE_RETAIN",
  "expectedRevision": "<任务修订>",
  "errorCount": 4,
  "boundaryHash": "<nextTransactionHeaders.boundaryHash>"
}
```

通过全局任务控制新留存的归档还附带私有认证回执。原 Agent 将原始文件名、字节数和 SHA-256 与原目录身份、任务、配置指纹、日志代次、断点、故障代次和已审阅边界一起签名。原 Agent 先发布回执，再发布原始文件。若两步之间中断，重试须重新读取原 binlog，并确认字节完全一致。请在同一套私有访问控制下备份归档、回执和 Agent 本地密钥。既有归档可继续按原有流程审阅。具备可验证回执的归档可通过[迁移保管核验](global-control.md)检查。执行迁移与恢复操作仍需单独授权。

实库验收使用一笔超过配置行数上限的 MySQL 8.4.13 完整行镜像事务。原 Agent 留存原始字节，经审批提高上限后按同一 GTID 回放。两个 SQL 目标与源数据一致，日志代次、指纹和快照 ID 保持一致。任务排空后，候选 Agent 核验独立挂载的原始归档。保管核验显示原任务持有者，并返回 `executionAuthorized: false`。

内部离线暂存使用已认证的迁移准备记录、绑定的候选 Agent 身份，以及两端已核验且一致的原始归档描述。候选 Agent 将已核验的 ZIP 与密封绑定记录保存在私有 `handoff-raw-staging` 目录。完成密封后，即使共享挂载不可用也可检查归档原字节。原始事件保留在 ZIP 内，原 Agent 保管 HMAC 密钥。暂存返回 `executionAuthorized: false`。调用方在暂存前须核验迁移准备的权威与时效。

### 批准跳过源事务

留存成功后，在操作回执中选择 **审阅源事务跳过**。核对单笔 GTID、受影响表和全部受影响目标，填写原因并确认影响。跳过后任务保持暂停。

该档案要求同一 binlog 文件内完整提交的行事务，并已留存通过校验的原始字节。受影响的映射表须为已完成快照且具有主键的 InnoDB 表，目标须使用事务型 SQL。无主键表、其他目标协议、未完成快照或无法重新验证的边界，应恢复原源或制定重建方案。MySQL 已清理所需日志时，保留现有归档，并恢复日志或切换到持有所需历史的合格源。

成功后，日志库记录排除回执并把该 GTID 添加到采集断点。各目标确认序号保持原值。执行 **修复后恢复** 可继续投递后续事务，受影响目标的连续应用序号仍止于源缺口。重启 Agent 后可用 **查看源事务缺口** 查询回执。业务接管前应补齐受影响表并核对共同点，历史排除回执仍保留。

通过 API 操作时，将 `CAPTURE_EXCLUDE` 发到同一个 actions 路由，带上 `X-Request-ID`、`expectedRevision` 和计划中对应的 `errorCount`。在 `captureExclusion` 中填写 `boundaryHash`、`archiveSha256`、`planHash`、`reason` 和 `acceptDataLoss: true`。管理员可用 `GET /api/tasks/{id}/capture-exclusions?limit=20` 查询回执，下一页以 `after` 传入返回的 `nextCursor`。
